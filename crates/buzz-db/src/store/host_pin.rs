//! Scoped host-map serialization for tenant-pinned HTTP bridge requests.
//!
//! Locks are advisory transaction locks, not long-lived community row locks:
//! ingest may update the community icon on another pooled connection. Migration
//! 0042 makes every community mapping writer (including old replicas) take the
//! exclusive counterpart. Existing deletion ordering and serving leases remain.

use std::{future::Future, time::Duration};

use buzz_core::tenant::normalize_host;
use sqlx::{Postgres, Transaction};
use tokio::sync::OwnedSemaphorePermit;

use crate::{Db, DbError, Result};

/// Request-owned host-map locks, released by commit/rollback or process death.
/// A bounded permit shared by Db clones reserves writer connections for
/// ingest, its existing serving lease heartbeat and other normal requests.
pub struct HostPin {
    transaction: Transaction<'static, Postgres>,
    _capacity: OwnedSemaphorePermit,
}

impl HostPin {
    /// Probe this original transaction before first poll, periodically, and
    /// before acknowledging output. Probe failure drops the operation; it never
    /// substitutes an unlocked lookup or a replacement tenant/transaction.
    /// A heartbeat cannot undo already committed I/O or make it atomic with SQL.
    pub async fn protect<F, T>(&mut self, operation: F) -> Result<T>
    where
        F: Future<Output = T>,
    {
        protect_original(&mut self.transaction, operation).await
    }

    /// Release exactly these host locks after the original operation finishes.
    pub async fn finish(self) -> Result<()> {
        self.transaction.commit().await?;
        Ok(())
    }
}

/// Only the request-owned transaction implements this in production. Keeping
/// the probe separate lets tests force pending/error without a SQL failpoint.
trait OriginalPinConnection {
    fn check_original(&mut self) -> impl Future<Output = Result<()>> + Send;
}

impl<'c> OriginalPinConnection for Transaction<'c, Postgres> {
    async fn check_original(&mut self) -> Result<()> {
        sqlx::query("SELECT 1").execute(&mut **self).await?;
        Ok(())
    }
}

async fn protect_original<C, F, T>(connection: &mut C, operation: F) -> Result<T>
where
    C: OriginalPinConnection + Send,
    F: Future<Output = T>,
{
    // An interval's first tick can be Pending on a fresh scheduler. Biased
    // select is not a liveness check: NEVER expose the effect to its first
    // poll before this exact original transaction probe has completed.
    connection.check_original().await?;
    tokio::pin!(operation);
    let period = Duration::from_millis(250);
    let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = tick.tick() => {
                // While this original probe is pending, the effect is not
                // polled. Failure drops it; no pool/replacement is consulted.
                connection.check_original().await?;
            }
            result = &mut operation => {
                connection.check_original().await?;
                return Ok(result);
            }
        }
    }
}

impl Db {
    /// Lock normalized arrival and optional canonical fallback BEFORE resolving
    /// either. Sorted keys exclude alias/canonical lock-order cycles. No host
    /// input is interpreted as authority: callers still resolve and authenticate
    /// through row zero and acquire the original tenant's durable serving lease.
    pub async fn pin_host_mapping(
        &self,
        community: buzz_core::CommunityId,
        arrival: &str,
        fallback: Option<&str>,
    ) -> Result<HostPin> {
        let capacity = self
            .host_pin_capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| DbError::AccessDenied("tenant pin capacity unavailable".to_string()))?;
        let mut hosts = vec![normalize_host(arrival)];
        if let Some(host) = fallback {
            hosts.push(normalize_host(host));
        }
        if hosts.iter().any(String::is_empty) {
            return Err(DbError::AccessDenied("empty community host".to_string()));
        }
        hosts.sort_unstable();
        hosts.dedup();
        let mut transaction = self.pool.begin().await?;
        // All supported migrators already take the exclusive session partner.
        // This makes exact catalog qualification stable through the request.
        let schema_locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock_shared($1)")
            .bind(crate::deletion::SCHEMA_DESTRUCTION_LOCK_KEY)
            .fetch_one(&mut *transaction)
            .await?;
        if !schema_locked {
            return Err(DbError::AccessDenied(
                "tenant pin schema is changing".into(),
            ));
        }

        let expected_body =
            include_str!("../../../../migrations/0042_tenant_generation_host_pin.sql")
                .split("$tenant_pin$")
                .nth(1)
                .ok_or_else(|| DbError::InvalidData("missing compiled host fence body".into()))?;
        let qualified: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_trigger t \
             JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid \
             JOIN pg_catalog.pg_language l ON l.oid = p.prolang \
             WHERE t.tgrelid = 'public.communities'::regclass \
               AND t.tgname = 'tenant_generation_host_pin_v1' \
               AND p.oid = to_regprocedure('public.enforce_tenant_generation_host_pin_v1()') \
               AND p.prosrc = $1 AND p.prorettype = 'trigger'::regtype \
               AND NOT p.prosecdef AND p.provolatile = 'v' AND l.lanname = 'plpgsql' \
               AND p.proconfig IS NULL AND p.pronargs = 0 \
               AND t.tgenabled IN ('O','A') AND t.tgtype = 31 AND t.tgattr::text = '' \
               AND t.tgqual IS NULL AND t.tgnargs = 0 AND NOT t.tgisinternal) \
             AND current_setting('session_replication_role') = 'origin' \
             AND current_setting('transaction_isolation') = 'read committed' \
             AND to_regclass('communities') = 'public.communities'::regclass \
             AND NOT EXISTS(SELECT 1 FROM unnest(current_schemas(true)) scope(name) \
                            WHERE name NOT IN ('public','pg_catalog'))",
        )
        .bind(expected_body)
        .fetch_one(&mut *transaction)
        .await?;
        if !qualified {
            return Err(DbError::AccessDenied(
                "tenant pin schema qualification required".into(),
            ));
        }
        let community_locked: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_xact_lock_shared(public.community_deletion_lock_key($1))",
        )
        .bind(community.as_uuid())
        .fetch_one(&mut *transaction)
        .await?;
        if !community_locked {
            return Err(DbError::AccessDenied(
                "community lifecycle is changing".into(),
            ));
        }

        for host in hosts {
            let acquired: bool = sqlx::query_scalar(
                "SELECT pg_try_advisory_xact_lock_shared(hashtextextended('buzz.tenant.host.v1/' || $1, 0))",
            ).bind(host).fetch_one(&mut *transaction).await?;
            if !acquired {
                return Err(DbError::AccessDenied(
                    "community host is changing".to_string(),
                ));
            }
        }
        Ok(HostPin {
            transaction,
            _capacity: capacity,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    #[tokio::test]
    async fn one_connection_pool_refuses_before_dial_instead_of_self_deadlocking() {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
            .expect("lazy pool");
        let db = Db::from_pool(pool);
        assert!(db
            .pin_host_mapping(
                buzz_core::CommunityId::from_uuid(uuid::Uuid::from_u128(1)),
                "host.example",
                None
            )
            .await
            .is_err());
    }

    struct Probe {
        calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        first_wait: Option<tokio::sync::oneshot::Receiver<()>>,
        second_wait: Option<tokio::sync::oneshot::Receiver<()>>,
        second_started: Option<tokio::sync::oneshot::Sender<()>>,
        fail_call: Option<usize>,
        fail_after_effect: Option<std::sync::Arc<std::sync::atomic::AtomicUsize>>,
    }

    impl Probe {
        fn new() -> Self {
            Self {
                calls: Default::default(),
                first_wait: None,
                second_wait: None,
                second_started: None,
                fail_call: None,
                fail_after_effect: None,
            }
        }
    }

    impl OriginalPinConnection for Probe {
        async fn check_original(&mut self) -> Result<()> {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            let effect_marked = self
                .fail_after_effect
                .as_ref()
                .is_some_and(|effects| effects.load(std::sync::atomic::Ordering::SeqCst) > 0);
            let wait = if call == 1 {
                self.first_wait.take()
            } else if effect_marked {
                if let Some(started) = self.second_started.take() {
                    let _ = started.send(());
                }
                self.second_wait.take()
            } else {
                None
            };
            if let Some(wait) = wait {
                wait.await.expect("test controls original probe completion");
            }
            if self.fail_call == Some(call) || effect_marked {
                return Err(DbError::AccessDenied(
                    "test original connection failed".into(),
                ));
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn initial_probe_pending_keeps_ready_effect_unpolled_then_allows_original_positive() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let (complete, pending) = tokio::sync::oneshot::channel();
        let mut probe = Probe::new();
        probe.first_wait = Some(pending);
        let polled = AtomicBool::new(false);
        let result = {
            let mut protected = Box::pin(protect_original(&mut probe, async {
                polled.store(true, Ordering::SeqCst);
                17
            }));
            std::future::poll_fn(|cx| {
                assert!(protected.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            assert!(!polled.load(Ordering::SeqCst));
            complete.send(()).expect("original probe");
            protected.await.expect("same original probe positive")
        };
        assert_eq!(result, 17);
        assert!(polled.load(Ordering::SeqCst));
        assert!(
            probe.calls.load(Ordering::SeqCst) >= 2,
            "initial and final probes"
        );
    }

    #[tokio::test]
    async fn initial_probe_failure_never_polls_a_ready_effect() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let mut probe = Probe::new();
        probe.fail_call = Some(1);
        let polled = AtomicBool::new(false);
        let result = protect_original(&mut probe, async {
            polled.store(true, Ordering::SeqCst);
        })
        .await;
        assert!(result.is_err());
        assert!(!polled.load(Ordering::SeqCst));
        assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn completed_effect_final_probe_failure_is_unknown_without_replay() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let mut probe = Probe::new();
        let effects = std::sync::Arc::new(AtomicUsize::new(0));
        probe.fail_after_effect = Some(effects.clone());
        let result = protect_original(&mut probe, async {
            effects.fetch_add(1, Ordering::SeqCst);
            "original completed effect"
        })
        .await;
        assert!(
            result.is_err(),
            "failed final original probe cannot acknowledge success"
        );
        assert_eq!(
            effects.load(Ordering::SeqCst),
            1,
            "no rollback claim or retry"
        );
        assert!(probe.calls.load(Ordering::SeqCst) >= 2);
    }

    #[tokio::test]
    async fn pending_heartbeat_failure_drops_effect_without_polling_its_ready_continuation() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let (check_started, started) = tokio::sync::oneshot::channel();
        let (check_complete, check_pending) = tokio::sync::oneshot::channel();
        let (effect_complete, effect_pending) = tokio::sync::oneshot::channel();
        let mut probe = Probe::new();
        probe.second_wait = Some(check_pending);
        probe.second_started = Some(check_started);
        let effect_entered = std::sync::Arc::new(AtomicUsize::new(0));
        probe.fail_after_effect = Some(effect_entered.clone());
        let calls = probe.calls.clone();
        let effect_continued = AtomicBool::new(false);
        let mut protected = Box::pin(protect_original(&mut probe, async {
            effect_entered.fetch_add(1, Ordering::SeqCst);
            effect_pending.await.expect("original pending effect");
            effect_continued.store(true, Ordering::SeqCst);
        }));
        std::future::poll_fn(|cx| {
            assert!(protected.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        assert_eq!(effect_entered.load(Ordering::SeqCst), 1);
        // Actually drive the production heartbeat branch to its pending probe.
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::pin!(started);
            tokio::select! {
                biased;
                result = &mut started => result.expect("heartbeat entered original probe"),
                result = &mut protected => panic!("effect unexpectedly finished: {result:?}"),
            }
        })
        .await
        .expect("bounded original heartbeat observation");
        effect_complete
            .send(())
            .expect("effect becomes ready only after heartbeat began");
        std::future::poll_fn(|cx| {
            assert!(protected.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        assert!(!effect_continued.load(Ordering::SeqCst));
        let failing_call = calls.load(Ordering::SeqCst);
        assert!(failing_call >= 2);
        check_complete.send(()).expect("original probe fails");
        assert!(protected.await.is_err());
        assert!(!effect_continued.load(Ordering::SeqCst));
        assert_eq!(
            probe.calls.load(Ordering::SeqCst),
            failing_call,
            "no replacement/final probe after failure"
        );
    }
}

#[cfg(test)]
mod postgres_tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;
    use uuid::Uuid;

    async fn db(max: u32) -> Db {
        let pool = PgPoolOptions::new()
            .max_connections(max)
            .connect(
                &std::env::var("BUZZ_TENANT_PIN_TEST_DATABASE_URL")
                    .expect("explicit isolated schema-ready tenant-pin test database"),
            )
            .await
            .expect("isolated test database");
        Db::from_pool(pool)
    }

    async fn actual_waiters(db: &Db, minimum: i64) {
        // The caller supplies a disposable serial test database. Prove these
        // SQL writers actually reached PostgreSQL's lock wait; scheduling delay
        // alone must not make a removed guard appear to pass.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let waiting: i64 = sqlx::query_scalar(
                    "SELECT count(*)::bigint FROM pg_catalog.pg_locks \
                     WHERE locktype = 'advisory' AND NOT granted \
                       AND database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())",
                ).fetch_one(&db.pool).await.expect("actual owned-database waiter observation");
                if waiting >= minimum { break; }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("writers must demonstrably wait on actual locks");
    }

    #[tokio::test]
    #[ignore = "requires Postgres"]
    async fn alias_arrival_and_canonical_writers_wait_for_original_pin_then_proceed() {
        let db = db(6).await;
        let canonical = format!("pin-canonical-{}.example", Uuid::new_v4().simple());
        let alias = format!("pin-door-{}.example", Uuid::new_v4().simple());
        let owner = format!("{:064x}", Uuid::new_v4().as_u128());
        let initial = db
            .create_community_with_owner(&canonical, &owner)
            .await
            .expect("original owner/community");
        assert!(matches!(
            initial,
            crate::CreateCommunityWithOwnerResult::Created(_)
        ));
        let original = db
            .lookup_community_by_host(&canonical)
            .await
            .expect("lookup")
            .expect("original")
            .id;
        let pin = db
            .pin_host_mapping(
                original,
                &alias.to_uppercase(),
                Some(&format!("{canonical}:443")),
            )
            .await
            .expect("both normalized host pins");
        let a_db = db.clone();
        let a = alias.clone();
        let o = owner.clone();
        let mut create =
            tokio::spawn(async move { a_db.create_community_with_owner(&a, &o).await });
        let c_db = db.clone();
        let c = canonical.clone();
        let o = owner.clone();
        let mut archive = tokio::spawn(async move {
            c_db.archive_community_owned_by(&c, &o, "protected.invalid")
                .await
        });
        actual_waiters(&db, 2).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut create)
                .await
                .is_err(),
            "arrival creation must not race alias fallback"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut archive)
                .await
                .is_err(),
            "canonical archive must share the other normalized key"
        );
        pin.finish().await.expect("release exact original keys");
        assert!(tokio::time::timeout(Duration::from_secs(2), create)
            .await
            .expect("create unblocked")
            .expect("join")
            .is_ok());
        assert!(tokio::time::timeout(Duration::from_secs(2), archive)
            .await
            .expect("archive unblocked")
            .expect("join")
            .expect("archive result")
            .is_some());
        let new = db
            .lookup_community_by_host(&alias)
            .await
            .expect("lookup")
            .expect("new exact tenant");
        assert_ne!(
            new.id,
            db.lookup_community_by_host_for_management(&canonical)
                .await
                .expect("original")
                .expect("original row")
                .id
        );
    }

    #[tokio::test]
    #[ignore = "requires Postgres"]
    async fn ensure_restore_and_pool_budget_use_production_host_lock_and_release() {
        let db = db(3).await;
        let host = format!("pin-budget-{}.example", Uuid::new_v4().simple());
        let owner = format!("{:064x}", Uuid::new_v4().as_u128());
        db.create_community_with_owner(&host, &owner)
            .await
            .expect("create");
        db.archive_community_owned_by(&host, &owner, "protected.invalid")
            .await
            .expect("archive");
        let original = db
            .lookup_community_by_host_for_management(&host)
            .await
            .expect("lookup")
            .expect("original")
            .id;
        let pin = db
            .pin_host_mapping(original, &host, None)
            .await
            .expect("first budget holder");
        assert!(
            db.pin_host_mapping(original, "unrelated.example", None)
                .await
                .is_err(),
            "must reserve an ingest connection"
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(1), db.lookup_community_by_host(&host))
                .await
                .is_ok(),
            "remaining pool connection must work"
        );
        let other = db.clone();
        let h = host.clone();
        let o = owner.clone();
        let mut restore =
            tokio::spawn(async move { other.unarchive_community_owned_by(&h, &o).await });
        actual_waiters(&db, 1).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut restore)
                .await
                .is_err()
        );
        drop(pin); // original transaction rollback, not replacement acquisition
        assert!(tokio::time::timeout(Duration::from_secs(2), restore)
            .await
            .expect("drop releases")
            .expect("join")
            .expect("restore")
            .is_some());
        let pin = db
            .pin_host_mapping(original, &host, None)
            .await
            .expect("budget returns");
        let other = db.clone();
        let h = host.clone();
        let mut ensure = tokio::spawn(async move { other.ensure_configured_community(&h).await });
        actual_waiters(&db, 1).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut ensure)
                .await
                .is_err()
        );
        pin.finish().await.expect("finish");
        assert!(tokio::time::timeout(Duration::from_secs(2), ensure)
            .await
            .expect("ensure unblocked")
            .expect("join")
            .is_ok());
    }

    #[tokio::test]
    #[ignore = "requires Postgres"]
    async fn cluster_global_lost_original_pin_connection_never_polls_effect() {
        let db = db(4).await;
        let mut pin = db
            .pin_host_mapping(
                buzz_core::CommunityId::from_uuid(Uuid::new_v4()),
                "connection-loss.example",
                None,
            )
            .await
            .expect("pin");
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *pin.transaction)
            .await
            .expect("original owned connection");
        let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1, 5000)")
            .bind(pid)
            .fetch_one(&db.pool)
            .await
            .expect("terminate own isolated test session only");
        assert!(terminated);
        let polled = std::sync::atomic::AtomicBool::new(false);
        let result = pin
            .protect(async {
                polled.store(true, std::sync::atomic::Ordering::SeqCst);
            })
            .await;
        assert!(result.is_err());
        assert!(
            !polled.load(std::sync::atomic::Ordering::SeqCst),
            "no fallback/replacement lock may authorize the effect"
        );
    }
    #[tokio::test]
    #[ignore = "requires Postgres"]
    async fn cluster_global_schema_drift_disabled_or_noop_trigger_refuses_before_effect() {
        let db = db(4).await;
        let host = format!("pin-schema-{}.example", Uuid::new_v4().simple());
        let original = db
            .ensure_configured_community(&host)
            .await
            .expect("original")
            .id;
        let pin = db
            .pin_host_mapping(original, &host, None)
            .await
            .expect("qualified schema positive");
        pin.finish().await.expect("finish");
        sqlx::query("ALTER TABLE communities DISABLE TRIGGER tenant_generation_host_pin_v1")
            .execute(&db.pool)
            .await
            .expect("disable only isolated fixture trigger");
        let disabled = db.pin_host_mapping(original, &host, None).await;
        sqlx::query("ALTER TABLE communities ENABLE TRIGGER tenant_generation_host_pin_v1")
            .execute(&db.pool)
            .await
            .expect("restore before assertion");
        assert!(
            disabled.is_err(),
            "existence without enforcement is not qualification"
        );
        sqlx::raw_sql("CREATE OR REPLACE FUNCTION enforce_tenant_generation_host_pin_v1() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; RETURN NEW; END $$")
            .execute(&db.pool).await.expect("owned fixture noop mutation");
        let noop = db.pin_host_mapping(original, &host, None).await;
        let original_sql =
            include_str!("../../../../migrations/0042_tenant_generation_host_pin.sql")
                .split("CREATE TRIGGER")
                .next()
                .expect("compiled function")
                .replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION");
        sqlx::raw_sql(sqlx::AssertSqlSafe(original_sql))
            .execute(&db.pool)
            .await
            .expect("restore original exact function before assertion");
        assert!(
            noop.is_err(),
            "same name/OID with a no-op body must fail closed"
        );
        db.pin_host_mapping(original, &host, None)
            .await
            .expect("restored schema positive")
            .finish()
            .await
            .expect("finish");
    }
}

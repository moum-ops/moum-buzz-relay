//! Row-zero host binding: resolve the request's community from the connection
//! host *before* any handler observes tenant data.
//!
//! Conformance "row zero": `req.community = resolve_host(connection.host)`,
//! bound at connection establishment. The host is the authoritative selector;
//! an unknown or unmapped host fails closed with a generic rejection and never
//! falls through to a default tenant. A client-supplied community (e.g. a token
//! stamp or an `h` tag) may narrow or authenticate authority but can never
//! override the host-derived community.
//!
//! This module owns the *seam* (the [`HostResolver`] trait and the fail-closed
//! [`bind_community`] helper) and the relay-side call site. The DB-backed
//! implementation that queries the `communities` table lives in `buzz-db`
//! (`Db::resolve_host`); the relay depends on the trait, not the query, so the
//! binding is testable without a database.

use std::collections::HashMap;

use buzz_core::tenant::{normalize_host, CommunityId, TenantContext};

/// Resolves a normalized connection host to its community, or `None` when the
/// host maps to no community on this deployment.
///
/// Implementors MUST treat the input as already normalized by
/// [`buzz_core::tenant::normalize_host`] — [`bind_community`] guarantees that,
/// so the stored `communities.host` key and the lookup key agree by
/// construction (the column is `UNIQUE(lower(host))`, frozen in migration
/// `0001`).
///
/// Uses a native `async fn` in trait (no `async-trait` dependency). The relay
/// holds a concrete resolver (`Db`), so callers are generic over `R:
/// HostResolver` and never need `dyn` dispatch.
pub trait HostResolver: Send + Sync {
    /// The error type surfaced when the lookup itself fails (e.g. the database
    /// is unreachable). This is distinct from "host not mapped", which is a
    /// successful lookup returning `None`.
    type Error;

    /// Look up the community for an already-normalized host.
    ///
    /// `Ok(Some(_))` — host maps to a community.
    /// `Ok(None)` — host is valid input but maps to nothing (fail closed).
    /// `Err(_)` — the lookup could not be performed.
    fn resolve_host(
        &self,
        normalized_host: &str,
    ) -> impl std::future::Future<Output = Result<Option<CommunityId>, Self::Error>> + Send;
}

/// The outcome of attempting to bind a request to a community.
#[derive(Debug)]
pub enum BindError<E> {
    /// The host did not map to any community on this deployment. Callers MUST
    /// reject the request with a *generic* error — never echo the host back or
    /// distinguish "unmapped" from other failures, so an unauthenticated
    /// caller cannot probe which hosts exist.
    UnmappedHost,
    /// The resolution lookup itself failed (e.g. database error). Treated as
    /// fail-closed: the request is rejected, never admitted to a default tenant.
    Lookup(E),
}

/// Relay URL alias "doors": extra relay URLs that serve the deployment's own
/// community (`BUZZ_RELAY_URL_ALIASES`).
///
/// A deployment's community is keyed by the `RELAY_URL` authority
/// (`communities.host`), and a community has exactly one host. A door lets the
/// same community also answer on a second address — e.g. an internal
/// `ws://relay.svc:3000` identity plus an external `wss://relay.example` — with
/// each door keeping its *own* scheme, so NIP-42 / NIP-98 / media / invite URLs
/// match exactly what a client on that door dialled and signed.
///
/// Empty (the default, and the value when the env var is unset or blank) is
/// byte-identical to the single-URL behaviour: [`bind_community`] never
/// consults an empty door set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RelayDoors {
    /// Normalized `RELAY_URL` authority: the deployment community's host.
    canonical: String,
    /// Normalized door authority → `true` for `wss://`, `false` for `ws://`.
    doors: HashMap<String, bool>,
}

impl RelayDoors {
    /// Build a door set. `canonical` and every door key must already be
    /// normalized authorities (see `crate::config` for the validating parser);
    /// this constructor does not re-validate.
    pub fn new(canonical: impl Into<String>, doors: HashMap<String, bool>) -> Self {
        Self {
            canonical: canonical.into(),
            doors,
        }
    }

    /// No doors configured.
    pub fn is_empty(&self) -> bool {
        self.doors.is_empty()
    }

    /// The deployment community's normalized host (the `RELAY_URL` authority).
    pub fn canonical(&self) -> &str {
        &self.canonical
    }

    /// The door's scheme posture (`Some(true)` = `wss`) when `normalized_host`
    /// is a configured door, else `None`.
    pub fn door_secure(&self, normalized_host: &str) -> Option<bool> {
        self.doors.get(normalized_host).copied()
    }

    /// Whether `normalized_host` is a configured door.
    pub fn is_door(&self, normalized_host: &str) -> bool {
        self.doors.contains_key(normalized_host)
    }

    /// The configured doors as `scheme://authority` strings, sorted, for
    /// startup logging and collision checks.
    pub fn door_urls(&self) -> Vec<String> {
        let mut urls: Vec<String> = self
            .doors
            .iter()
            .map(|(host, secure)| format!("{}://{host}", if *secure { "wss" } else { "ws" }))
            .collect();
        urls.sort();
        urls
    }

    /// The configured door authorities, sorted.
    pub fn door_hosts(&self) -> Vec<&str> {
        let mut hosts: Vec<&str> = self.doors.keys().map(String::as_str).collect();
        hosts.sort_unstable();
        hosts
    }
}

/// Bind a raw connection host to a [`TenantContext`], failing closed.
///
/// This is the single row-zero entry point. It normalizes the host with the
/// one shared rule, resolves it, and on any non-success (unmapped *or* lookup
/// error) returns a [`BindError`] the caller turns into a generic rejection.
/// There is deliberately no path that yields a default or fallback community.
///
/// The returned [`TenantContext`] carries the *normalized* host, so downstream
/// NIP-05 / audit labelling and the NIP-98 `u`-host check all see the same
/// canonical form the community was resolved from.
///
/// ## Relay URL doors — the database always wins
///
/// 1. The exact `communities.host` lookup runs first. A hit binds immediately
///    and `doors` is never consulted.
/// 2. Only on a miss, if the normalized host is a configured door, the
///    deployment community is resolved through the *same* resolver (on every
///    request, so an archived or removed deployment community fails closed)
///    and bound with the door's arrival host and scheme
///    ([`TenantContext::resolved_via_door`]).
/// 3. Anything else is the unchanged, generic [`BindError::UnmappedHost`].
///
/// With an empty `doors` this is byte-identical to the single-URL behaviour.
pub async fn bind_community<R: HostResolver>(
    resolver: &R,
    raw_host: &str,
    doors: &RelayDoors,
) -> Result<TenantContext, BindError<R::Error>> {
    let host = normalize_host(raw_host);
    // Inv_RowZero (host-binding seam): an empty raw_host carries no community
    // evidence — there is no `connection.host` to resolve, so no community can
    // be derived from it. Fail closed BEFORE the resolver lookup. The schema
    // does not forbid an `host = ''` row in `communities`, so without this
    // guard a request with a missing/whitespace-only Host header would silently
    // bind to a misconfigured empty-host community. Reuse `UnmappedHost` (not a
    // distinct variant) so the rejection is byte-identical to any other unmapped
    // host — an unauthenticated caller cannot probe for an empty-host row.
    if host.is_empty() {
        return Err(BindError::UnmappedHost);
    }
    match resolver.resolve_host(&host).await {
        Ok(Some(community)) => Ok(TenantContext::resolved(community, host)),
        Ok(None) => match doors.door_secure(&host) {
            Some(secure) => match resolver.resolve_host(doors.canonical()).await {
                Ok(Some(community)) => {
                    Ok(TenantContext::resolved_via_door(community, host, secure))
                }
                Ok(None) => Err(BindError::UnmappedHost),
                Err(e) => Err(BindError::Lookup(e)),
            },
            None => Err(BindError::UnmappedHost),
        },
        Err(e) => Err(BindError::Lookup(e)),
    }
}

/// Resolve the deployment's own community from the configured relay URL host.
///
/// For server-internal paths that have no inbound request `Host` header — the
/// git Smart-HTTP transport, the localhost pre-receive hook callback, the
/// workflow execution sink, and startup tasks — the tenant cannot come from a
/// connection. A relay deployment serves a single canonical host (its
/// `relay_url`), so we resolve that host through the same fail-closed
/// [`bind_community`] path. This is deliberately NOT a default/fallback
/// community: an unmapped `relay_url` host returns the same [`BindError`] as
/// any other unmapped host.
///
/// Takes the same `doors` as [`bind_community`] so both entry points share one
/// signature. It is a no-op here: `relay_url`'s authority is the canonical
/// host, which the exact lookup resolves before doors are consulted (and the
/// config parser forbids a door equal to it), so this always yields a
/// canonical (non-door) context.
pub async fn bind_deployment_community<R: HostResolver>(
    resolver: &R,
    relay_url: &str,
    doors: &RelayDoors,
) -> Result<TenantContext, BindError<R::Error>> {
    bind_community(
        resolver,
        &buzz_core::tenant::relay_url_authority(relay_url),
        doors,
    )
    .await
}

/// Extract the relay URL authority in the same normalized shape as request
/// `Host` headers and `communities.host`: host plus an explicit non-default
/// port, if present.
///
/// `pub` so startup ([`crate::main`], a separate binary crate) can seed the
/// deployment's own community under the *same* normalized host that live request
/// resolution ([`bind_community`]) will derive — the two must agree or the
/// bootstrapped owner lands in a community no request ever resolves to.
///
/// This is a thin re-export of [`buzz_core::tenant::relay_url_authority`]: the
/// canonical implementation lives in `buzz-core` so the relay seam *and* the
/// `buzz-admin` CLI derive a byte-identical authority (same port/IPv6 handling).
pub use buzz_core::tenant::relay_url_authority;

/// Production [`HostResolver`]: the relay resolves hosts against the durable
/// `communities` host map in Postgres.
///
/// This is the *only* place the relay couples the row-zero seam to buzz-db. The
/// trait keeps `bind_community` and every call site database-free and testable;
/// this impl is the thin adapter from buzz-db's `lookup_community_by_host`
/// (which returns a `CommunityRecord`) to the seam's `CommunityId`. A lookup
/// that succeeds but finds no row is `Ok(None)` — fail-closed, never a default
/// tenant; a lookup that *fails* (DB unreachable) is `Err`, also fail-closed.
impl HostResolver for buzz_db::Db {
    type Error = buzz_db::DbError;

    async fn resolve_host(
        &self,
        normalized_host: &str,
    ) -> Result<Option<CommunityId>, Self::Error> {
        Ok(self
            .lookup_community_by_host(normalized_host)
            .await?
            .map(|record| record.id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use uuid::Uuid;

    /// In-memory resolver over a fixed host→community map, so the binding seam
    /// is testable without a database.
    struct MapResolver {
        map: HashMap<String, CommunityId>,
        fail: bool,
    }

    impl HostResolver for MapResolver {
        type Error = &'static str;
        async fn resolve_host(
            &self,
            normalized_host: &str,
        ) -> Result<Option<CommunityId>, Self::Error> {
            if self.fail {
                return Err("db down");
            }
            Ok(self.map.get(normalized_host).copied())
        }
    }

    fn resolver_with(host: &str, id: u128) -> MapResolver {
        let mut map = HashMap::new();
        map.insert(
            host.to_string(),
            CommunityId::from_uuid(Uuid::from_u128(id)),
        );
        MapResolver { map, fail: false }
    }

    /// No doors: every pre-existing test runs with this to prove an unset or
    /// blank `BUZZ_RELAY_URL_ALIASES` keeps the single-URL behaviour.
    fn no_doors() -> RelayDoors {
        RelayDoors::default()
    }

    const CANONICAL: &str = "buzz-relay.ai-ops-system.svc.cluster.local:3000";
    const DOOR: &str = "buzz.moum.internal";

    /// The deployment shape the door patch exists for: canonical internal
    /// `ws://…:3000`, one external `wss://` door.
    fn one_wss_door() -> RelayDoors {
        RelayDoors::new(CANONICAL, HashMap::from([(DOOR.to_string(), true)]))
    }

    /// Resolver that records every host it was asked about, to prove the
    /// lookup order (exact host first, canonical only on a door miss).
    struct RecordingResolver {
        inner: MapResolver,
        asked: std::sync::Mutex<Vec<String>>,
    }

    impl HostResolver for RecordingResolver {
        type Error = &'static str;
        async fn resolve_host(
            &self,
            normalized_host: &str,
        ) -> Result<Option<CommunityId>, Self::Error> {
            self.asked
                .lock()
                .expect("asked lock")
                .push(normalized_host.to_string());
            self.inner.resolve_host(normalized_host).await
        }
    }

    #[tokio::test]
    async fn door_binds_the_deployment_community_with_arrival_host_and_door_scheme() {
        let r = RecordingResolver {
            inner: resolver_with(CANONICAL, 11),
            asked: std::sync::Mutex::new(Vec::new()),
        };
        let ctx = bind_community(&r, DOOR, &one_wss_door())
            .await
            .expect("a configured door binds the deployment community");
        assert_eq!(ctx.community().as_uuid(), &Uuid::from_u128(11));
        assert_eq!(
            ctx.host(),
            DOOR,
            "host() is the ARRIVAL host, not canonical"
        );
        assert!(
            ctx.is_secure(false),
            "the wss door is secure even though RELAY_URL is ws://"
        );
        assert_eq!(
            *r.asked.lock().expect("asked lock"),
            vec![DOOR.to_string(), CANONICAL.to_string()],
            "exact lookup first, then the canonical host"
        );
    }

    #[tokio::test]
    async fn canonical_binding_is_unchanged_when_doors_are_configured() {
        let r = RecordingResolver {
            inner: resolver_with(CANONICAL, 12),
            asked: std::sync::Mutex::new(Vec::new()),
        };
        let with_doors = bind_community(&r, CANONICAL, &one_wss_door())
            .await
            .expect("canonical binds");
        let without = bind_community(&r, CANONICAL, &no_doors())
            .await
            .expect("canonical binds");
        assert_eq!(
            with_doors, without,
            "canonical context is identical with and without doors"
        );
        assert_eq!(
            with_doors,
            TenantContext::resolved(CommunityId::from_uuid(Uuid::from_u128(12)), CANONICAL)
        );
        assert!(!with_doors.is_secure(false), "follows RELAY_URL (ws)");
        assert!(with_doors.is_secure(true));
        assert_eq!(
            r.asked.lock().expect("asked lock").len(),
            2,
            "one lookup per bind; doors never consulted on a hit"
        );
    }

    #[tokio::test]
    async fn unknown_host_is_byte_identical_unmapped_with_doors_configured() {
        let r = resolver_with(CANONICAL, 13);
        let err = bind_community(&r, "evil.example", &one_wss_door())
            .await
            .unwrap_err();
        assert!(matches!(err, BindError::UnmappedHost));
    }

    #[tokio::test]
    async fn a_database_row_for_the_door_host_wins_over_the_door() {
        let mut r = resolver_with(CANONICAL, 14);
        r.map.insert(
            DOOR.to_string(),
            CommunityId::from_uuid(Uuid::from_u128(99)),
        );
        let ctx = bind_community(&r, DOOR, &one_wss_door())
            .await
            .expect("the real community row binds");
        assert_eq!(ctx.community().as_uuid(), &Uuid::from_u128(99));
        assert_eq!(
            ctx,
            TenantContext::resolved(CommunityId::from_uuid(Uuid::from_u128(99)), DOOR),
            "a DB hit is a plain resolved() context, not a door context"
        );
    }

    #[tokio::test]
    async fn door_fails_closed_when_the_deployment_community_is_unmapped() {
        // Canonical archived / removed: the resolver no longer returns it. The
        // door re-resolves on every request, so it must not keep binding.
        let r = resolver_with("some-other.example", 15);
        let err = bind_community(&r, DOOR, &one_wss_door()).await.unwrap_err();
        assert!(matches!(err, BindError::UnmappedHost));
    }

    #[tokio::test]
    async fn door_lookup_error_is_a_lookup_error() {
        let r = MapResolver {
            map: HashMap::new(),
            fail: true,
        };
        let err = bind_community(&r, DOOR, &one_wss_door()).await.unwrap_err();
        assert!(matches!(err, BindError::Lookup("db down")));

        // Error on the SECOND (canonical) lookup, too.
        struct FailOnCanonical;
        impl HostResolver for FailOnCanonical {
            type Error = &'static str;
            async fn resolve_host(&self, host: &str) -> Result<Option<CommunityId>, Self::Error> {
                if host == CANONICAL {
                    Err("canonical lookup down")
                } else {
                    Ok(None)
                }
            }
        }
        let err = bind_community(&FailOnCanonical, DOOR, &one_wss_door())
            .await
            .unwrap_err();
        assert!(matches!(err, BindError::Lookup("canonical lookup down")));
    }

    #[tokio::test]
    async fn normalized_door_variants_bind_to_the_normalized_arrival_host() {
        let r = resolver_with(CANONICAL, 16);
        for variant in [
            "BUZZ.MOUM.INTERNAL",
            "buzz.moum.internal.",
            "buzz.moum.internal:443",
            "Buzz.Moum.Internal.:443",
        ] {
            let ctx = bind_community(&r, variant, &one_wss_door())
                .await
                .unwrap_or_else(|_| panic!("variant {variant:?} should bind"));
            assert_eq!(ctx.host(), DOOR, "variant {variant:?}");
            assert!(ctx.is_secure(false), "variant {variant:?}");
        }
        // A non-default port is a different authority, not the door.
        let err = bind_community(&r, "buzz.moum.internal:8443", &one_wss_door())
            .await
            .unwrap_err();
        assert!(matches!(err, BindError::UnmappedHost));
    }

    #[tokio::test]
    async fn ws_door_carries_the_insecure_scheme() {
        let r = resolver_with(CANONICAL, 17);
        let doors = RelayDoors::new(
            CANONICAL,
            HashMap::from([("door.lan:8080".to_string(), false)]),
        );
        let ctx = bind_community(&r, "door.lan:8080", &doors)
            .await
            .expect("ws door binds");
        assert!(
            !ctx.is_secure(true),
            "a ws door stays ws on a wss deployment"
        );
    }

    #[tokio::test]
    async fn empty_host_still_fails_closed_before_door_lookup() {
        let r = resolver_with(CANONICAL, 18);
        for raw in ["", "   "] {
            let err = bind_community(&r, raw, &one_wss_door()).await.unwrap_err();
            assert!(matches!(err, BindError::UnmappedHost), "raw {raw:?}");
        }
    }

    #[tokio::test]
    async fn deployment_binding_ignores_doors() {
        let r = resolver_with(CANONICAL, 19);
        let ctx = bind_deployment_community(
            &r,
            "ws://buzz-relay.ai-ops-system.svc.cluster.local:3000",
            &one_wss_door(),
        )
        .await
        .expect("deployment community binds");
        assert_eq!(
            ctx,
            TenantContext::resolved(CommunityId::from_uuid(Uuid::from_u128(19)), CANONICAL)
        );
    }

    #[test]
    fn door_urls_render_scheme_and_authority_sorted() {
        let doors = RelayDoors::new(
            CANONICAL,
            HashMap::from([
                ("b.example".to_string(), true),
                ("a.example:8080".to_string(), false),
            ]),
        );
        assert_eq!(
            doors.door_urls(),
            vec![
                "ws://a.example:8080".to_string(),
                "wss://b.example".to_string()
            ]
        );
        assert_eq!(doors.door_hosts(), vec!["a.example:8080", "b.example"]);
        assert!(doors.is_door("b.example"));
        assert!(!doors.is_door(CANONICAL));
        assert!(no_doors().is_empty());
    }

    #[tokio::test]
    async fn maps_known_host_to_its_community() {
        let r = resolver_with("relay.example", 1);
        let ctx = bind_community(&r, "relay.example", &no_doors())
            .await
            .expect("bound");
        assert_eq!(ctx.community().as_uuid(), &Uuid::from_u128(1));
        assert_eq!(ctx.host(), "relay.example");
    }

    #[tokio::test]
    async fn normalizes_before_lookup_so_variants_resolve_to_one_tenant() {
        // The map holds the canonical form; case/dot/default-port variants must
        // all bind to the same community (they cannot split a tenant).
        let r = resolver_with("relay.example", 7);
        for variant in ["RELAY.EXAMPLE", "relay.example.", "relay.example:443"] {
            let ctx = bind_community(&r, variant, &no_doors())
                .await
                .unwrap_or_else(|_| panic!("variant {variant:?} should bind"));
            assert_eq!(
                ctx.community().as_uuid(),
                &Uuid::from_u128(7),
                "variant {variant:?}"
            );
            assert_eq!(ctx.host(), "relay.example", "variant {variant:?}");
        }
    }

    #[tokio::test]
    async fn deployment_url_keeps_nondefault_port_for_lookup() {
        let r = resolver_with("localhost:3000", 42);
        let ctx = bind_deployment_community(&r, "ws://localhost:3000", &no_doors())
            .await
            .expect("deployment host should bind with non-default port");
        assert_eq!(ctx.community().as_uuid(), &Uuid::from_u128(42));
        assert_eq!(ctx.host(), "localhost:3000");

        let wrong = resolver_with("localhost", 42);
        let err = bind_deployment_community(&wrong, "ws://localhost:3000", &no_doors())
            .await
            .unwrap_err();
        assert!(matches!(err, BindError::UnmappedHost));
    }

    #[tokio::test]
    async fn deployment_url_normalizes_default_ports() {
        let r = resolver_with("relay.example", 9);
        for url in ["ws://relay.example:80", "wss://relay.example:443"] {
            let ctx = bind_deployment_community(&r, url, &no_doors())
                .await
                .unwrap_or_else(|_| panic!("url {url:?} should bind"));
            assert_eq!(ctx.community().as_uuid(), &Uuid::from_u128(9));
            assert_eq!(ctx.host(), "relay.example", "url {url:?}");
        }
    }

    #[test]
    fn relay_url_authority_preserves_ipv6_brackets() {
        assert_eq!(relay_url_authority("ws://[::1]:3000"), "[::1]:3000");
        assert_eq!(relay_url_authority("wss://[::1]:443"), "[::1]");
    }

    #[tokio::test]
    async fn unmapped_host_fails_closed() {
        let r = resolver_with("relay.example", 1);
        let err = bind_community(&r, "evil.example", &no_doors())
            .await
            .unwrap_err();
        assert!(matches!(err, BindError::UnmappedHost));
    }

    #[tokio::test]
    async fn lookup_error_fails_closed_not_default_tenant() {
        let r = MapResolver {
            map: HashMap::new(),
            fail: true,
        };
        let err = bind_community(&r, "relay.example", &no_doors())
            .await
            .unwrap_err();
        assert!(matches!(err, BindError::Lookup("db down")));
    }

    mod redteam_attack2 {
        use super::*;

        /// RED gate. Configures a resolver with an `""→CommunityId` mapping
        /// (the schema permits it; no CHECK against empty host exists), then
        /// asks `bind_community` to bind an empty raw_host as a request with
        /// a missing/invalid Host header would. Today this returns
        /// `Ok(TenantContext{community=X})` — the fence collapses to the
        /// misconfigured row. The fix: short-circuit in `bind_community` so
        /// that `normalize_host(raw_host).is_empty()` returns
        /// `Err(BindError::UnmappedHost)` before any resolver lookup.
        ///
        /// Generic-rejection note: we reuse `UnmappedHost` (not a new
        /// `EmptyHost` variant) so the door's response is byte-identical to
        /// any other unmapped host — an unauthenticated caller cannot probe
        /// whether the deployment has an empty-host row.
        ///
        /// Delete this `#[ignore]` when the fix lands; verified RED with
        /// `cargo test -p buzz-relay --include-ignored
        ///   tenant::tests::redteam_attack2::empty_raw_host_fails_closed_even_if_db_has_empty_host_row`

        #[tokio::test]
        async fn empty_raw_host_fails_closed_even_if_db_has_empty_host_row() {
            // Simulate operator misconfig / buggy migration: an empty-host row
            // exists in `communities`. The schema does not forbid this.
            let r = resolver_with("", 0xdeadbeef);

            // A request with a missing or unreadable Host header reaches
            // `bind_community` with raw_host = "" (router.rs:169-172). The
            // fence must reject — the request never supplied a host.
            let err = bind_community(&r, "", &no_doors()).await.expect_err(
                "Inv_RowZero: an empty raw_host carries no community evidence; \
                 bind_community must fail closed regardless of the host map",
            );
            assert!(
                matches!(err, BindError::UnmappedHost),
                "fence must produce a generic UnmappedHost (no info leak about \
                 whether an empty-host row exists); got {err:?}",
            );
        }

        /// RED gate. Same property, whitespace-only host: `normalize_host`
        /// trims to empty (`buzz-core::tenant::normalize_host_empty_stays_empty`),
        /// so this is the same fence collapse via a different raw input.
        ///
        /// Delete `#[ignore]` when the fix lands.

        #[tokio::test]
        async fn whitespace_only_raw_host_fails_closed_even_if_db_has_empty_host_row() {
            let r = resolver_with("", 0xdeadbeef);

            let err = bind_community(&r, "   ", &no_doors()).await.expect_err(
                "Inv_RowZero: whitespace-only raw_host normalizes to empty \
                 (see buzz-core::tenant::normalize_host) and carries no \
                 community evidence",
            );
            assert!(
                matches!(err, BindError::UnmappedHost),
                "fence must produce a generic UnmappedHost; got {err:?}",
            );
        }

        /// Negative control: a *non-empty* unmapped host must still fail
        /// closed (this already passes — included so the redteam_attack2
        /// module documents both shapes of the fence's intended behavior and
        /// catches a fix that accidentally over-narrows to only-empty).
        #[tokio::test]
        async fn non_empty_unmapped_host_still_fails_closed_after_fix() {
            let r = resolver_with("", 0xdeadbeef);
            let err = bind_community(&r, "evil.example", &no_doors())
                .await
                .unwrap_err();
            assert!(matches!(err, BindError::UnmappedHost));
        }
    }
}

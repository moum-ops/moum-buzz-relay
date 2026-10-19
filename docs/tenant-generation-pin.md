# Tenant generation pin for durable coordinators

This is an opt-in extension to the existing NIP-98 HTTP bridge. Legacy `/events`,
`/query`, `/count` and WebSocket clients retain their original handlers. New
coordinators never fall back to legacy paths after a capability read or error.
An older server has no versioned route and returns404 without ingesting an event.

The source basis is **eed74bde2f4797714335ac10c56c0b0244c1def4**, then the existing
moum door patches0000–0003. The base image index061a90cd… has that revision in its
actual immutable index/config metadata; it does not contain the door patches.
Provider pin1c8321cd… is a different source version. This source change does not
replace an image pin, install a release or claim runtime qualification.

## Wire contract

`GET /tenant` requires an actual owner/member NIP-98 signature, exact signed `u`
and `method=GET`, an empty body and exactly one payload tag with SHA256(empty).
There is no dev `X-Pubkey` or operator privilege fallback. Durable relay
membership is checked even if legacy relay membership policy is open. Response:

```json
{"tenantId":"<canonical-lowercase-non-nil-UUID>","host":"<normalized-arrival-authority>","capability":"moum.relay-tenant-epoch.v1"}
```

The host is the actual arrival door authority; an alias never substitutes a
canonical internal URL. A coordinator persists this response and its exact
origin in its existing immutable journal **before** its first publication.
Older unresolved journals without a binding cannot acquire a new pin retroactively.

`POST /events/tenant/<UUID>` and `POST /query/tenant/<UUID>` require that same
canonical UUID in the path and **exactly one signed NIP-98 tag**
`["tenant","<UUID>"]`. Signed `u`, method and payload are also unique/exact.
Raw alternate path encodings and query strings are refused. Signature verification
uses the existing NIP-98 verifier. Path/tag UUIDs are comparisons, never tenant
selectors: the server's existing host resolver creates the sole TenantContext.
Authentication and current membership precede mismatch disclosure.

Publish success preserves `{event_id,accepted,message}` and adds `tenantId`.
Query success is `{tenantId,events:<original filtered array>}`. Clients must
check UUID and original event ID/content/signature; `accepted:false` or a generic
duplicate message alone is not commit evidence. Every replay preserves the
original signed event and UUID; only transport auth receives a fresh nonce.
A changed/recreated tenant is a conflict/refusal, never a reason to rebind.

## Actual serialization boundary

An application-only lock is insufficient: an old relay replica does not know
new locks. Additive migration0042 installs an actual `communities` BEFORE
INSERT/UPDATE/DELETE trigger. It locks the immutable community first and then
sorted old/new stored host keys. It rejects UPDATE of the community UUID.
Lifecycle changes participate; icon-only UPDATEs do not lock mapping keys, so
normal ingest does not deadlock itself on its other pooled connection.

Pinned requests take, in order:

1. The shared schema/destruction advisory lock. Existing native migration runners
   take the exclusive session counterpart, keeping qualification stable.
2. The shared original community deletion lock, then sorted arrival **and**
   configured fallback-canonical host locks. All use the existing PostgreSQL
   advisory ordering; collisions can only add serialization.
3. Only then resolve/re-resolve the current host and compare exact UUID. GET's
   first unlocked lookup is only a lock-order candidate and must match the
   second authoritative resolution. An inserted alias exact row cannot slip
   between fallback resolution and ingest.
4. Original NIP-98/membership, original durable ServingWriteGuard, then the
   original bridge post-auth handler with that *same* TenantContext. No second
   tenant is selected by downstream ingest/query.
5. Finish the original serving lease, check original host transaction liveness,
   return the UUID-bound result and release original host locks.

The trigger gates even old-replica/raw SQL mapping writers in the same database.
The existing deletion flow already uses community exclusive ordering, durable
serving-lease drain, permanent tombstones and protected fence generations. No
new table or storage service is added. Supported production host create/ensure/
archive/unarchive still execute their existing SQL, now guarded by the trigger.
There is no production host-rename or physical community-delete API in this
basis; the trigger covers those SQL operations as well. The roster-fence startup
probe inserts only a random, rolled-back/invisible row and is also triggered.

The guard checks the actual public trigger relation/function OID, exact compiled
function body, all three BEFORE ROW event bits, no column/WHEN exclusions,
activation, language/volatility/security configuration, origin replication mode,
READ COMMITTED isolation and public-only schema resolution. Missing/disabled/
no-op/wrong schema gives503 and zero new effect. This qualifies the implementation
contract; it is not an authorization grant and does not defend against a malicious
DB administrator disabling safety premises out of band. Every authorized native
migrator must preserve the existing schema advisory-lock contract.

Per-Db-clone shared permits admit at most half the writer pool, capped4, leaving
connections for ingest/lease heartbeat. A one-connection pool refuses pinning;
legacy is unaffected. Saturation/lock contention fail closed. The whole request
has a30-second deadline. The original host transaction is explicitly checked **before the operation is
ever first-polled** (not via the first interval tick), every250ms thereafter
while polling work, and after completion before acknowledging output; lost connection or serving heartbeat never acquires a
replacement lock or permits a different tenant. SQL cancellation/deadlock,
process death, timeout or lost ACK remains an unknown original outcome; clients
retain the original journal. An already committed original effect is not
rolled back by a transport failure.

A successful probe is evidence at that probe's instant, **not** a physical fence
atomically coupled to every downstream connection/SQL/external commit. Failure
can occur between probes while original I/O has already begun. During a pending
probe the operation is not polled; a failed original probe drops that future,
returns error and never acquires a replacement lock. Dropping cannot undo a
committed effect or prove cancellation of detached I/O. The immutable original
TenantContext/UUID, existing durable serving-write lifecycle and DB mapping
trigger remain load-bearing; no new tenant is resolved on connection loss, and
unknown requests retain their exact original journal. The first-probe fix is not
a claim of general physical fencing beyond those existing contracts.

Mixed old writers may hold a row lock before entering the trigger, unlike new
request lock order. PostgreSQL can abort a contending transaction; this is an
explicit transient failure/unknown, never a mismatch bypass or success. Do not
remove the DB fence to make a rolling deployment appear available.

## Migration/release boundary

0042 is new and additive; existing migrations and patches0000–0003 are immutable.
The desired-state schema contains the identical function/trigger. Install the
migration through the existing controlled native migrator before exposing the
new capability. Prior schema fails closed. Previously running old replicas are
fenced by the DB trigger but do not implement new paths. Restarting an old binary
with a shorter SQLx migration set is not a valid rollback; roll forward or restore
an owned pre-upgrade backup. Never delete migration ledger rows or disable the
trigger to downgrade. This source preparation executes no migration or deployment.

## Bounded verification inventory

Author ran parsing/format and source checks only, **not Cargo/PostgreSQL/Redis**.
Native tests are implemented and ignored until explicit disposable prerequisites
are supplied. Never point them at an operating/shared database. Supply
`BUZZ_TENANT_PIN_TEST_DATABASE_URL` with the exact eed74+door0041+0042 schema and
`BUZZ_TENANT_PIN_TEST_REDIS_URL` with an owned Redis fixture. Fixtures use generated
test keys, normal owner registration and actual router/NIP-98/admission/replay/
ingest/readers, not a test auth bypass. Schema drift tests restore their own
trigger and operate only in a disposable schema; run this lane serially.

From this source checkout, activate the existing Hermit environment, then use
the caller's existing nonzero-match wrapper (for moum integration,
`/absolute/moum-ops/scripts/ctest.sh`) for these commands:

```sh
<ctest.sh> -p buzz-db host_pin -- --nocapture
<ctest.sh> -p buzz-relay tenant_pin -- --nocapture
# Explicit native prerequisites, never an ordinary unit-suite PASS:
<ctest.sh> -p buzz-db host_pin::postgres_tests -- --ignored --test-threads=1 --nocapture
<ctest.sh> -p buzz-relay tenant_pin::postgres_tests -- --ignored --test-threads=1 --nocapture
```

Seven fast tests cover actual verifier/UUID/payload semantics, fail-before-dial
single-connection refusal, initial original probe pending/failure before a ready
effect, pending heartbeat failure without polling a ready continuation, and
final original probe failure after one completed effect (error/unknown, no replay). Four native DB cases cover alias+canonical
concurrent writers, restore/ensure/pool/drop, original backend loss before effect
polling, and disabled/no-op schema refusal with restored positives. Three native
router cases cover GET→publish→same-tenant readback plus legacy positive;
wrong-generation/missing-tag/outsider/tampered-body zero-event effects; original
9007 duplicate readback and product9008 deletion blocking late9007 resurrection.
Current old duplicate/tombstone code is unchanged: channel PK conflict includes
soft-deleted rows and `was_created=false` never resets `deleted_at`.

These tests are source candidates, not executed results. Full pinned image build,
actual old/new server rolling DB race, native DB fault tests, real TLS/ingress,
actual app journal integration and final C11 acceptance remain unverified until
those explicit native lanes run. No image tag/default pin or public registry is
changed by this document.

## Actual native-v3 failure and source-v3 correction

The preserved native-v3 run actually built production and native libtests, ran
three old fast tests, migrated1–42, and ran four native DB tests:3 passed and
`cluster_global_lost_original_pin_connection_never_polls_effect` failed because
the effect was first-polled after `pg_terminate_backend(originalPid)`. A biased
select did not force the first interval tick to become Ready on that scheduler.
This was a production ordering defect, not a reason to relax that native test.
Source-v3 explicitly awaits the original SELECT1 before effect polling and starts
the recurring timer at now+250ms. The existing actual lost-backend test is
unchanged. New deterministic private-connection regressions exercise the same
production guard loop; the only production checker is the original transaction,
never a pool lookup/reconnect or test failpoint. These new tests and native-v4
revalidation are NOT_RUN by the author; the old run remains FAIL.

## Positive original-backend termination fixture

The native lost-original-connection case keeps the exact original backend PID,
request-owned transaction, pool permission, test name, error expectation and
zero-effect assertion. Its sole SQL expression now calls
`pg_terminate_backend($1, 5000)`. [PostgreSQL17 server-signaling documentation](https://www.postgresql.org/docs/17/functions-admin.html#FUNCTIONS-ADMIN-SIGNAL)
distinguishes successful signal delivery at timeout0 from a positive timeout
that waits for actual process termination. With a 5000ms timeout, true is an
actual bounded termination observation; false remains test failure. The former
fixture could race signal handling even with correct initial-probe ordering.
This strengthens the original precondition; it does not relax effect-zero or
accept unknown termination. Original native-v3 failure and all previously frozen
source/launcher packets remain unchanged. The new fixture is NOT_RUN until the
parent's actual native-v5 lane; no PostgreSQL execution was performed by author.

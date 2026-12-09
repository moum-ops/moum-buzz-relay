# Changes from upstream

This repository is [block/buzz](https://github.com/block/buzz) at commit
`eed74bde2f4797714335ac10c56c0b0244c1def4` (git tag `upstream-eed74bde`) with the
changes below. Upstream is licensed under the Apache License 2.0; see `LICENSE`.
This file is the notice of modification that section 4(b) of the licence asks for:
**every file listed here was changed by moum-ops and is not the upstream file.**
Files not listed are unchanged from the upstream commit, apart from the `moum/`
directory, the notice at the top of `README.md` and `.github/workflows/`, which
this fork adds or replaces.

"Buzz" and "Block" are names of the upstream project and its owner. They are used
here only to say where the code comes from. This fork is not affiliated with or
endorsed by Block, Inc.

## The patch stack

`upstream-eed74bde..eed74bde-door.11-source` is eight commits. Their tree is the
same tree that the eight patch files produced when applied to the upstream commit
(`git am` and `git apply` both give tree `94e8e1ccf9cd1a6a3503f32ffe439806b08d1a97`).
Before this repository existed the patches lived as files in the moum-charts
image recipe, and the image label `moum.patches` still names them that way.

A = added, M = modified.


### 0. Enforce NIP-OA authorization time bounds (#7004)

Commit `6a6e2ff128f1` · formerly `0000-nip-oa-authorization-time-bounds-7004.patch`

- M `crates/buzz-relay/src/api/bridge.rs`
- M `crates/buzz-relay/src/api/gifs.rs`
- M `crates/buzz-relay/src/api/git/transport.rs`
- M `crates/buzz-relay/src/api/invites.rs`
- M `crates/buzz-relay/src/api/media.rs`
- M `crates/buzz-relay/src/api/mod.rs`
- M `crates/buzz-relay/src/api/operator.rs`
- M `crates/buzz-relay/src/api/workflows.rs`
- M `crates/buzz-relay/src/audio/handler.rs`
- M `crates/buzz-relay/src/handlers/auth.rs`
- M `crates/buzz-sdk/src/nip_oa.rs`


### 1. feat(relay): relay URL alias doors with a per-door scheme (BUZZ_RELAY_URL_ALIASES)

Commit `dd73b7192f5d` · formerly `0001-relay-url-alias-doors.patch`

- M `.env.example`
- M `crates/buzz-admin/src/main.rs`
- M `crates/buzz-core/src/tenant.rs`
- M `crates/buzz-relay/src/api/admin/mod.rs`
- M `crates/buzz-relay/src/api/bridge.rs`
- M `crates/buzz-relay/src/api/gifs.rs`
- M `crates/buzz-relay/src/api/git/transport.rs`
- M `crates/buzz-relay/src/api/invites.rs`
- M `crates/buzz-relay/src/api/media.rs`
- M `crates/buzz-relay/src/api/nip05.rs`
- M `crates/buzz-relay/src/api/operator.rs`
- M `crates/buzz-relay/src/api/workflows.rs`
- M `crates/buzz-relay/src/audio/handler.rs`
- M `crates/buzz-relay/src/config.rs`
- M `crates/buzz-relay/src/handlers/community_provisioning.rs`
- M `crates/buzz-relay/src/handlers/ingest.rs`
- M `crates/buzz-relay/src/handlers/product_feedback.rs`
- M `crates/buzz-relay/src/handlers/push_lease.rs`
- M `crates/buzz-relay/src/main.rs`
- M `crates/buzz-relay/src/nip11.rs`
- M `crates/buzz-relay/src/router.rs`
- M `crates/buzz-relay/src/tenant.rs`
- M `crates/buzz-relay/src/workflow_sink.rs`


### 2. Add reviewed relay membership requests using original admission primitives

Commit `40ad9cf24be4` · formerly `0002-reviewed-membership-requests.patch`

- M `crates/buzz-db/src/lib.rs`
- M `crates/buzz-db/src/runtime/migration.rs`
- M `crates/buzz-db/src/store/deletion.rs`
- A `crates/buzz-db/src/store/membership_requests.rs`
- M `crates/buzz-db/src/store/mod.rs`
- M `crates/buzz-db/src/store/relay_members.rs`
- M `crates/buzz-relay/src/api/invites.rs`
- A `crates/buzz-relay/src/api/membership_requests.rs`
- M `crates/buzz-relay/src/api/mod.rs`
- M `crates/buzz-relay/src/main.rs`
- M `crates/buzz-relay/src/router.rs`
- A `migrations/0041_membership_requests.sql`
- M `schema/schema.sql`


### 3. Advertise validated public admission guidance through existing relay discovery

Commit `4ee5c83474ad` · formerly `0003-public-admission-guidance.patch`

- A `crates/buzz-relay/src/admission_info.rs`
- M `crates/buzz-relay/src/api/membership_requests.rs`
- M `crates/buzz-relay/src/config.rs`
- M `crates/buzz-relay/src/lib.rs`
- M `crates/buzz-relay/src/nip11.rs`


### 4. relay: fence original tenant generation through the HTTP bridge

Commit `d208813c16de` · formerly `0004-tenant-generation-pinned-bridge.patch`

- M `crates/buzz-db/src/lib.rs`
- A `crates/buzz-db/src/runtime/constructors.rs`
- M `crates/buzz-db/src/runtime/mod.rs`
- A `crates/buzz-db/src/store/host_pin.rs`
- M `crates/buzz-db/src/store/mod.rs`
- M `crates/buzz-relay/src/api/bridge.rs`
- M `crates/buzz-relay/src/api/mod.rs`
- A `crates/buzz-relay/src/api/tenant_pin.rs`
- M `crates/buzz-relay/src/router.rs`
- A `docs/tenant-generation-pin.md`
- A `migrations/0042_tenant_generation_host_pin.sql`
- M `schema/schema.sql`


### 5. fix(relay): serialize metadata capture with addressable replacement

Commit `ba9b25d0d7ab` · formerly `0005-channel-metadata-publication-lock.patch`

- M `crates/buzz-db/src/runtime/migration.rs`
- M `crates/buzz-db/src/store/channel.rs`
- M `crates/buzz-relay/src/api/tenant_pin.rs`
- M `crates/buzz-relay/src/handlers/side_effects.rs`


### 6. fix(relay): recover channel metadata with community deletion fences

Commit `ce6a64f5d16b` · formerly `0006-channel-metadata-recovery.patch`

- M `crates/buzz-db/src/runtime/migration.rs`
- M `crates/buzz-db/src/store/channel.rs`
- M `crates/buzz-db/src/store/deletion.rs`
- A `crates/buzz-relay/src/handlers/channel_metadata_worker.rs`
- M `crates/buzz-relay/src/handlers/event.rs`
- M `crates/buzz-relay/src/handlers/mod.rs`
- M `crates/buzz-relay/src/handlers/side_effects.rs`
- M `crates/buzz-relay/src/main.rs`
- A `migrations/0043_channel_metadata_publication.sql`


### 7. Backport tenant-scoped revocation with cancellation-safe admission

Commit `f06a7281ddf8` · formerly `0007-live-access-revocation.patch`

- M `crates/buzz-db/src/store/moderation.rs`
- M `crates/buzz-db/src/store/relay_members.rs`
- M `crates/buzz-db/src/store/user.rs`
- M `crates/buzz-relay/src/api/invites.rs`
- M `crates/buzz-relay/src/api/mod.rs`
- A `crates/buzz-relay/src/audio/admission.rs`
- M `crates/buzz-relay/src/audio/handler.rs`
- M `crates/buzz-relay/src/audio/join.rs`
- M `crates/buzz-relay/src/handlers/auth.rs`
- M `crates/buzz-relay/src/handlers/ingest.rs`
- M `crates/buzz-relay/src/handlers/moderation_commands.rs`
- M `crates/buzz-relay/src/handlers/relay_admin.rs`
- M `crates/buzz-relay/src/main.rs`
- M `crates/buzz-relay/src/state.rs`


## After the patch stack

Commits after `eed74bde-door.11-source` do not change the relay source unless this
file says so. Add a section here, in the same form, for every later commit that
changes a file outside `moum/` and `.github/`.

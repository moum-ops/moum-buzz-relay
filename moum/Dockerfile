# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
#
# moum-buzz-relay image: block/buzz with the moum patch stack.
# The relay and the migration-aware admin are rebuilt from THIS repository's tree.
# Everything else in the image is the unchanged upstream image named in the last stage.
#
# The build context is the repository root:
#   docker buildx build --file moum/Dockerfile \
#     --build-arg MOUM_DOOR=<n> \
#     --build-arg MOUM_SOURCE_REVISION="$(git rev-parse HEAD)" \
#     --build-arg BUILD_CREATED="$(date -u +%Y-%m-%dT%H:%M:%SZ)" .
# Releases come from .github/workflows/moum-relay-image.yml, run on a release tag.
#
# Read moum/README.md before changing this image or rolling one back. It holds
# the version rule, the rollback hazards (NIP-OA, migrations 0041-0043) and the
# upstream sync steps.
#
# The build needs GitHub egress (git dependencies in the Cargo.lock resolve) and crates.io.
# It fetches nothing else: no Debian package is installed at build time (see the check below),
# and every image it starts from, this file's frontend included, is named by digest.

# Same toolchain as rust-toolchain.toml (1.95.0) and the same Debian release
# (glibc 2.36) as the upstream runtime. Never build on a newer-glibc host and copy the binary in.
# The base image is pinned by tag AND multi-arch index digest. Bump both together.
FROM rust:1.95.0-bookworm@sha256:6258907abe69656e41cd992e0b705cdcfabcbbe3db374f92ed2d47121282d4a1 AS build

# The upstream commit this tree is based on (git tag upstream-eed74bde).
ARG UPSTREAM_REVISION=eed74bde2f4797714335ac10c56c0b0244c1def4
ARG UPSTREAM_SHORT=eed74bde

# Nothing is installed here. The toolchain image above already holds the C toolchain,
# pkg-config, the OpenSSL headers, git and the CA bundle, and it is pinned by digest, so
# the build environment is exactly that image. An `apt-get install` would instead take
# whatever the Debian archive serves on the day of the build. This step only proves the
# tools are there, and fails the build if a later toolchain image drops one.
RUN for tool in cc gcc g++ make pkg-config git; do \
      command -v "$tool" > /dev/null || { echo "the toolchain image lacks $tool" >&2; exit 1; }; \
    done \
    && pkg-config --exists openssl \
    && test -s /etc/ssl/certs/ca-certificates.crt

WORKDIR /src
# The patch stack is this repository's history: upstream-eed74bde..eed74bde-door.11-source,
# then later commits. Nothing is fetched or patched at build time. The root .dockerignore
# (upstream's own) keeps .git, docs and the native UI trees out of the context.
COPY . /src

# The door number of this build. The version is <UPSTREAM_SHORT>-door.<MOUM_DOOR>.
ARG MOUM_DOOR
RUN case "${MOUM_DOOR}" in ''|0*|*[!0-9]*) \
      echo "MOUM_DOOR must be a positive door number (got '${MOUM_DOOR}')" >&2 && exit 1 ;; esac \
    && case "${UPSTREAM_REVISION}" in "${UPSTREAM_SHORT}"*) ;; *) \
      echo "UPSTREAM_SHORT '${UPSTREAM_SHORT}' is not the start of UPSTREAM_REVISION" >&2 && exit 1 ;; esac

# Upstream's own build identity inputs (Dockerfile stage "builder"): the source
# SHA stays the base revision; the build id marks the patched build.
ENV CARGO_PROFILE_RELEASE_DEBUG=line-tables-only \
    BUZZ_SOURCE_SHA=${UPSTREAM_REVISION} \
    BUZZ_BUILD_ID=moum-door.${MOUM_DOOR} \
    BUZZ_BUILD_URL=unknown

# Optional build-parallelism cap (`--build-arg CARGO_BUILD_JOBS=8`); it does
# not change the produced binary.
ARG CARGO_BUILD_JOBS

# Upstream's EXACT cargo invocation (all three packages in one build), so the
# resolver-2 feature unification — and therefore buzz-relay's dependency
# features — match the pinned upstream binary. Relay and admin share the new migration set.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p buzz-relay --bin buzz-relay \
                                   -p buzz-admin --bin buzz-admin \
                                   -p buzz-pair-relay --bin buzz-pair-relay \
    && mkdir -p /out \
    && cp target/release/buzz-relay /out/buzz-relay \
    && cp target/release/buzz-admin /out/buzz-admin \
    && strip /out/buzz-relay /out/buzz-admin

# Image creation time for the org.opencontainers.image.created label below.
# REQUIRED: without it the image would inherit the upstream build time (the
# eed74bde publish date). Declared AFTER the cargo step, so a new timestamp
# re-runs only this check, not the build. Format: RFC 3339 UTC.
ARG BUILD_CREATED
RUN case "${BUILD_CREATED}" in \
      [0-9][0-9][0-9][0-9]-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z) ;; \
      *) echo "BUILD_CREATED must be an RFC 3339 UTC time (YYYY-MM-DDTHH:MM:SSZ);" \
              "pass --build-arg BUILD_CREATED=\"\$(date -u +%Y-%m-%dT%H:%M:%SZ)\" (got '${BUILD_CREATED}')" >&2 \
         && exit 1 ;; \
    esac

# The rebuilt binaries alone: `--target binaries --output type=local,dest=<dir>`.
# The release workflow uses it to compare a build with an earlier recorded binary.
FROM scratch AS binaries
COPY --from=build /out/ /

FROM ghcr.io/block/buzz@sha256:061a90cd520174bccc239e8138fb8a9fbe71fce81aab58abb5c8df2b733fdf6b

# Provenance. The base image's OCI labels are inherited. Every inherited label
# that would describe an unpatched upstream eed74bde build is overridden here:
#   - revision:           the base commit, plus the door build id;
#   - created:            THIS build's time;
#   - source/url/documentation: this repository;
#   - title/description:  state the patch.
# The upstream values are kept under moum.upstream.* so nothing is lost.
# moum-ops e2e/buzz-relay-door/image-provenance.sh checks this contract (MO-5 row I01).
# moum.patches keeps the names and hashes the patches had as files before this
# repository held them as commits; moum/CHANGES.md maps each to its commit.
ARG BUILD_CREATED
ARG MOUM_DOOR
ARG MOUM_SOURCE_REVISION
ARG UPSTREAM_REVISION=eed74bde2f4797714335ac10c56c0b0244c1def4
ARG UPSTREAM_SHORT=eed74bde
LABEL org.opencontainers.image.revision="${UPSTREAM_REVISION}+moum-door.${MOUM_DOOR}" \
      org.opencontainers.image.version="${UPSTREAM_SHORT}-door.${MOUM_DOOR}" \
      org.opencontainers.image.created="${BUILD_CREATED}" \
      org.opencontainers.image.title="Buzz relay (moum-ops door build ${UPSTREAM_SHORT}-door.${MOUM_DOOR})" \
      org.opencontainers.image.description="Buzz relay (block/buzz eed74bde) PATCHED by moum-ops: /usr/local/bin/buzz-relay rebuilt with 0000 (#7004 NIP-OA time bounds, cherry-pick e47690c21) + 0001 (relay URL alias doors, BUZZ_RELAY_URL_ALIASES); 0002 (reviewed membership, migration 0041); 0003 (public connection guidance); 0004 (tenant generation pinned bridge, additive migration0042); 0005 (channel metadata publication lock); 0006 (durable metadata recovery, additive migration0043); 0007 (selective live root/huddle access revocation); buzz-admin rebuilt for migrations; bundles remain upstream" \
      org.opencontainers.image.source="https://github.com/moum-ops/moum-buzz-relay" \
      org.opencontainers.image.url="https://github.com/moum-ops/moum-buzz-relay" \
      org.opencontainers.image.documentation="https://github.com/moum-ops/moum-buzz-relay/tree/main/moum" \
      org.opencontainers.image.base.name="ghcr.io/block/buzz@sha256:061a90cd520174bccc239e8138fb8a9fbe71fce81aab58abb5c8df2b733fdf6b" \
      org.opencontainers.image.base.digest="sha256:061a90cd520174bccc239e8138fb8a9fbe71fce81aab58abb5c8df2b733fdf6b" \
      moum.upstream.source="https://github.com/block/buzz" \
      moum.upstream.revision="${UPSTREAM_REVISION}" \
      moum.upstream.created="2026-08-29T23:14:59.219Z" \
      moum.patched="true" \
      moum.source.revision="${MOUM_SOURCE_REVISION}" \
      moum.patched-binary="/usr/local/bin/buzz-relay /usr/local/bin/buzz-admin" \
      moum.patches="0000-nip-oa-authorization-time-bounds-7004.patch sha256:6990dc5fcbd7d836e18578b554ba72f8871ce4c2b69e7a09588e4d0d81635c87, 0001-relay-url-alias-doors.patch sha256:5a9b15780d5a8de9b934e2f7b969c24f3f792a333fd05cbdb48df3547839e1f9, 0002-reviewed-membership-requests.patch sha256:7735e3b1ab222845f4a6b05a2735cc5637980035be594d27263653ec454fda52, 0003-public-admission-guidance.patch sha256:6801693c08a6f747c67ab96aaed06bb3cccbffaf21f044daa36a82875c6a7134, 0004-tenant-generation-pinned-bridge.patch sha256:8f151e242b28606dc1bb53f8bad7ba499014c0c7a03d466b833fa118f84746c5, 0005-channel-metadata-publication-lock.patch sha256:2f114b4b891c92083daaa3e1c7ac70e4af2aa8d9565bf383d3301205bf9afbea, 0006-channel-metadata-recovery.patch sha256:9bb55441a9328085f2e6ceb284c9084e8b3c67d2ef2729255afaa04dc15990a3, 0007-live-access-revocation.patch sha256:bf12a7e77c10af55cec99334212f8429b873b7e7a80e70f7ff503ebdd865eaf9" \
      moum.membership.extension="reviewed-admission-v1" \
      moum.migrations="0001-0043" \
      moum.rollback-warning="0041-0043 require roll-forward or pre-upgrade DB restore; upstream eed74bde lacks #7004: never run it with BUZZ_ALLOW_NIP_OA_AUTH=true; an image rollback sets it 'false' in the same merge"

COPY --from=build /out/buzz-relay /usr/local/bin/buzz-relay

COPY --from=build /out/buzz-admin /usr/local/bin/buzz-admin

# Apache-2.0 section 4: recipients get the licence and a statement of what was changed.
COPY LICENSE /usr/share/licenses/moum-buzz-relay/LICENSE
COPY moum/CHANGES.md /usr/share/licenses/moum-buzz-relay/CHANGES.md

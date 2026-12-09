# moum-buzz-relay

A patched fork of [block/buzz](https://github.com/block/buzz), kept by moum-ops to build
the relay image its clusters run. It is not affiliated with or endorsed by Block, Inc.
Upstream is licensed under the Apache License 2.0 (`LICENSE`), and so is this fork.

Before this repository existed, the patches were patch files beside an image recipe, and
the image was built by fetching upstream and applying them. Here the patches are commits,
and the image is built from the tree.

## Using the image

The image is public. Refer to it by digest; no credentials or pull secret are needed:

    ghcr.io/moum-ops/moum-buzz-relay:eed74bde-door.<n>@sha256:<index digest>

The digest of each version is in its GitHub Release (`index.digest`). It names one index
that holds a linux/arm64 and a linux/amd64 image, so the same reference works on both
(`door.13` is linux/arm64 only). To check where an image was built:

    gh attestation verify oci://ghcr.io/moum-ops/moum-buzz-relay@sha256:<index digest> --repo moum-ops/moum-buzz-relay

The index also carries BuildKit's SPDX package list and SLSA provenance for each image.

## What is here

| Ref | What it is |
|---|---|
| tag `upstream-eed74bde` | The upstream commit the fork is based on, unchanged |
| tag `eed74bde-door.11-source` | Upstream plus the eight patch commits. This is the relay source of image `eed74bde-door.11` |
| branch `main` | The patch stack plus this fork's own layer: `moum/`, the notice at the top of `README.md`, and the image workflow in place of upstream's workflows |
| tag `eed74bde-door.<n>` | A release. That version's image is built from this commit |

`moum/CHANGES.md` lists every file the patches changed. The image carries the same
file beside the licence, under `/usr/share/licenses/moum-buzz-relay/`.

Upstream's workflows are deleted on `main` because they would run on every push here.
The image workflow refuses to run while any workflow file other than `moum-*.yml` exists.

## Versions

A version is `<upstream short sha>-door.<n>`, for example `eed74bde-door.13`.

- Raise `<n>` for any change to the relay source or to `moum/Dockerfile`. Once a
  version has a GitHub Release, its tag never moves and it is never built again under
  the same number. A tag whose run failed has delivered nothing; it may be deleted and
  made again on the fixed commit.
- The relay reports build id `moum-door.<n>` and the image labels carry the version,
  `<upstream sha>+moum-door.<n>` as the revision, and this repository's commit as
  `moum.source.revision`.
- `eed74bde-door.13` is the first published version, for linux/arm64 only. Its relay
  source is the source of `door.11`, the last image built from patch files. The image
  differs in its build id, its labels and the licence files. `door.12` was a trial build
  of this repository that was never published.
- `eed74bde-door.14` is the same relay source for linux/arm64 and linux/amd64. Only the
  release tooling changed. The image upstream publishes runs on both, and so must the one
  that replaces it.

## Rollback hazards

Read this before putting an older image, or the upstream image, back.

**Migrations.** The patch stack adds migrations 0041, 0042 and 0043. Once 0043 has been
applied, earlier door images and the upstream image cannot validate the migration
history and will not start on that database. Roll forward, or restore a database backup
taken before the upgrade. Never delete sqlx migration rows to downgrade.

**NIP-OA.** A database restore also changes policy. The upstream binary lacks the NIP-OA
time-bounds patch, so it admits NIP-OA tags whose `created_at` bounds have expired. This
image refuses them. Never run the upstream image with `BUZZ_ALLOW_NIP_OA_AUTH=true`. Any
change that puts the image back to the upstream digest must, in the same change, set
`BUZZ_ALLOW_NIP_OA_AUTH` to `false` and drop `BUZZ_RELAY_URL_ALIASES`. Agents admitted
only by an owner-signed tag stay locked out until the roll forward. Members added with
`buzz-admin add-member` are unaffected. This fails closed.

## Release

1. Commit to `main`. If the commit changes a file outside `moum/` and `.github/`, add it
   to `moum/CHANGES.md`. If it adds a patch or a migration, update the `description`,
   `moum.patches` and `moum.migrations` labels in `moum/Dockerfile`.
2. Tag the commit `eed74bde-door.<n>` and push the tag.
3. Run the workflow on the tag:
   `gh workflow run moum-relay-image.yml --ref eed74bde-door.<n>`
4. The run refuses a tag whose commit is not on `main`. It builds the image for
   linux/arm64 and for linux/amd64, each on a native runner, checks each archive with
   `moum/release-check.py`, and runs the binaries. `moum/release-index.py` then joins the
   two archives under one index without rebuilding anything, and the check runs again on
   the result. The run then pushes that archive, byte for byte, to
   `ghcr.io/moum-ops/moum-buzz-relay:<version>`, signs a provenance attestation for the
   pushed digest, and pulls both images back in a job that has no credentials. Only then
   does it publish a GitHub Release named after the tag. The release holds:
   - `moum-buzz-relay-<version>.oci.tar`: the index as an OCI archive, with both images
     and BuildKit's SPDX and SLSA statements, for delivery where the registry cannot be
     reached;
   - `index.digest`: the digest that identifies this version in the registry;
   - `release.json`, `binaries.sha256`, `SHA256SUMS`.
5. A consumer changes its image reference to the new version and digest. Nothing here
   deploys.

A version that is already in the registry is never replaced: the push step stops if the
tag exists with another digest.

### What is pinned

- The toolchain image, the upstream runtime image, BuildKit and the Dockerfile frontend
  are named by digest. Workflow actions are named by commit.
- No Debian package is installed at build time. The build stage proves the toolchain
  image already holds what it needs and uses it as it is.
- Rust dependencies are those of the committed `Cargo.lock` (`cargo build --locked`).
- The last stage is the image upstream published for the base commit, with the two
  rebuilt binaries and the licence files laid over it. If upstream removes that image,
  the release can no longer be rebuilt as it is.

### Comparing with an earlier binary

The workflow takes two optional inputs, `reproduce_door` and `reproduce_relay_sha256`.
With them it also builds the relay binary under that earlier door number and writes
`reproduction.txt`, which says whether the rebuilt binary has the recorded sha256. The
build id is compiled into the binary, so only a build with the same door number can be
compared. The recorded binaries are arm64 builds, so only the arm64 build is compared.
A difference is reported and does not stop the release.

## Taking a newer upstream

This has not been done in this repository yet. The shape it should take:

1. Fetch `upstream` and choose the commit. Tag it `upstream-<short sha>`.
2. Merge it into `main`. Do not rewrite `main`. Drop a patch when upstream has taken the
   same change.
3. Delete any upstream workflow the merge brings back before pushing: after the merge,
   `ls .github/workflows` must show only `moum-*.yml`.
4. In `moum/Dockerfile` update `UPSTREAM_REVISION`, `UPSTREAM_SHORT`, the upstream image
   digest of the last stage, the toolchain image if `rust-toolchain.toml` changed, and
   the labels that name the upstream build.
5. Rewrite `moum/CHANGES.md` against the new upstream commit, then release.

## Licence

Apache License 2.0, as upstream. `LICENSE` is upstream's file, unchanged. Upstream has no
top-level `NOTICE` file at the base commit. `moum/CHANGES.md` is the statement of changes
that section 4(b) of the licence asks for. "Buzz" and "Block" are used only to say where
the code comes from.

The patches add no dependency (`Cargo.lock` is upstream's), so the third-party code in
the two rebuilt binaries is what upstream's own image ships. This repository adds no
third-party notice file of its own; the SPDX statement attached to each image lists the
packages found in it.

# Releasing Nails

All five workspace crates share one version and release together
([versioning policy](docs/versioning.md)). Releases are automated by three
tools:

- **`release-plz`** (`release-plz.toml`, `.github/workflows/release-plz.yml`)
  reads Conventional Commits, opens a `chore: release` PR with version bumps
  and `CHANGELOG.md`, publishes crates to crates.io when that PR merges, and
  pushes tag `vX.Y.Z`.
- **`git-cliff`** (`cliff.toml`) groups commits into Breaking changes,
  Features, Bug fixes, Performance, Documentation, and Refactoring.
- **`cargo-dist`** (`dist-workspace.toml`, `.github/workflows/release.yml`)
  watches for `v*` tags, builds macOS and Linux `nails` binaries plus a shell
  installer, and creates the GitHub Release using notes from `CHANGELOG.md`.

## Required secrets

Configure two repository secrets under **Settings → Secrets and variables →
Actions**:

1. **`RELEASE_PLZ_TOKEN`** — a fine-grained GitHub personal access token scoped
   to `wesleygrimes/nails` with:
   - **Contents:** Read and write
   - **Pull requests:** Read and write
   Using a PAT (instead of `GITHUB_TOKEN`) lets release PRs run required CI
   checks and lets pushed `v*` tags trigger the `Release` (`cargo-dist`)
   workflow.
2. **`CARGO_REGISTRY_TOKEN`** — a crates.io API token with `publish-new` (for
   the first release of each crate) and `publish-update` scopes.

Until both secrets are set, the `Release-plz` workflow skips cleanly without
failing `main`.

## Cutting a pre-release (`0.y.0-alpha.N` / `-beta.N`)

Cargo ignores pre-release versions unless users ask for them explicitly.

1. Let `release-plz` open or update the `chore: release` PR (or run the
   **Release-plz** workflow manually via **Actions → Release-plz → Run
   workflow**).
2. Check out the release PR branch and set the pre-release version across the
   workspace (for example `0.1.0-alpha.1`):
   ```sh
   mise x release-plz -- release-plz set-version \
     nails-framework-macros@0.1.0-alpha.1 \
     nails-framework@0.1.0-alpha.1 \
     nails-framework-queue@0.1.0-alpha.1 \
     nails-framework-cable@0.1.0-alpha.1 \
     nails-framework-cli@0.1.0-alpha.1
   ```
   Update the top heading in `CHANGELOG.md` to match (`## [0.1.0-alpha.1]`),
   run `cargo check --workspace` to update `Cargo.lock`, commit, and push to
   the release PR branch.
3. Wait for all PR checks (`CI passed`, `PR title`, `Release / plan`) to pass,
   then squash-merge the release PR.
4. Watch **Actions**:
   - **Release-plz** publishes all five crates in dependency order to crates.io
     and pushes tag `v0.1.0-alpha.1`.
   - **Release** (`cargo-dist`) builds macOS and Linux binaries, generates
     `nails-framework-cli-installer.sh`, and publishes a GitHub Pre-release
     (detected automatically from the `-alpha.1` suffix).

## Cutting a full release (`0.y.z`)

1. Review the `chore: release` PR opened by `release-plz`:
   - Confirm the version bump matches [docs/versioning.md](docs/versioning.md)
     (patch for fixes/additions, minor for breaking changes while pre-1.0).
   - Confirm `CHANGELOG.md` reads cleanly and lists every breaking change with
     upgrade guidance.
2. Wait for all PR checks to pass and squash-merge the PR.
3. Watch **Release-plz** publish all five crates to crates.io and tag `v0.y.z`,
   then watch **Release** (`cargo-dist`) attach macOS and Linux binaries and
   mark it as the latest GitHub Release.

## Recovering from a bad publish

crates.io versions are immutable and cannot be overwritten or deleted.

- **Bad version published to crates.io:** Yank every crate at that version, fix
  the bug on `main`, and cut the next patch release:
  ```sh
  for crate in nails-framework-cli nails-framework-cable nails-framework-queue nails-framework nails-framework-macros; do
    cargo yank --version X.Y.Z "$crate"
  done
  ```
- **Partial crates.io publish (some crates published, one failed):** Fix the
  issue on `main` if needed, or re-run the **Release-plz** workflow.
  `release-plz` skips versions already on crates.io and publishes the rest.
- **Failed binary build or bad GitHub Release:** Re-run failed jobs in the
  **Release** workflow on GitHub Actions. If the release itself is broken,
  delete the GitHub Release, yank the crates above, and ship a fixed patch
  version instead of reusing the tag.

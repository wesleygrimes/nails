# Versioning and public API

Nails is pre-1.0. This page says what a version bump promises and which parts
of Nails those promises cover. Back to the [README](../README.md).

## What a bump means

All crates in the workspace share one version and release together.

- **Patch (0.4.1 → 0.4.2)** never breaks the public API. It fixes bugs, adds
  docs, or adds something new that existing apps don't have to touch.
- **Minor (0.4 → 0.5)** may break the public API. The changelog lists each
  break under its own heading with what to change in your app.

Cargo already reads `0.x` versions this way, so `nails = "0.4"` picks up
patches and never a breaking minor.

1.0 will come once the Rails 8.1 [scope](scope.md) is covered. After that,
Nails follows normal semver: only a major bump breaks.

## What counts as public API

These are the parts an app or a developer depends on. Changing them in a way
that breaks an existing app is a breaking change.

- **Exported Rust items.** Anything reachable from the `nails` and
  `nails-queue` crate roots: types, traits, functions, macros, attributes and
  their documented behavior. `nails-macros` is reached through `nails`, so
  its macros count through their `nails` re-exports.
- **CLI commands.** Command names, arguments, flags, and the exit code on
  success or failure for `nails` and its subcommands.
- **Generated app layout.** The folders and files `nails new` and the
  generators write, and the names generated code relies on. An app generated
  by an earlier patch release must keep building and passing its tests.
- **Config files.** Keys and meanings in `config/database.yml`, credentials
  and other files a generated app reads.
- **Database conventions.** Table and column names Nails expects, and the
  schema of tables it owns, such as the job queue's.

## What doesn't

These can change in any release:

- Items marked `#[doc(hidden)]`, and the `nails::__private` module that
  generated code uses.
- Human-readable output: log lines, error message wording, CLI help text.
- The minimum supported Rust version, `rust-version` in the workspace
  `Cargo.toml`. CI builds with it, and raising it is noted in the changelog.
- Dependencies Nails doesn't re-export.

## When in doubt

Treat a change as breaking. Ask in the pull request if you're unsure, and
give the PR title a `!` (`feat!: rename find_by_bang`) when it breaks.

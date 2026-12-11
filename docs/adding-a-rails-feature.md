# How to add a Rails feature

This walkthrough takes a new contributor from a missing Rails 8.1 feature to a
merged pull request. Back to [CONTRIBUTING](../CONTRIBUTING.md).

## 1. Pick or open an issue

1. Check the [Rails → Nails parity tracker](rails-to-nails.md) and open issues
   to see if the feature is already tracked.
2. If an issue exists, comment on it so two people don't work on it at once.
3. If no issue exists, open one with the **Rails parity gap** template and link
   the Rails 8.1 guide or API doc. Check [scope](scope.md) first to make sure
   the difference isn't a deliberate Rust departure.

## 2. Start from a clean branch

```sh
git fetch origin
git checkout -b my-feature origin/main
```

Keep one issue per branch. Follow [Setup](../CONTRIBUTING.md#setup) if this is
your first checkout.

## 3. Match Rails 8.1, then fit Rust

- Read the Rails 8.1 guide or API doc for the exact names, options, and edge
  cases.
- Place your code using the [crate map](../CONTRIBUTING.md#how-the-code-is-laid-out).
- Follow the [Rust style and patterns guide](rust-style.md) — consuming
  builders, `nails::Result`, synchronous app code, and thin macros.
- Check [versioning](versioning.md) if you are changing an existing public API.

## 4. Write parity tests first

Pick the lowest test layer that proves the behavior ([Testing](../CONTRIBUTING.md#testing)):

- **Unit test** for pure logic (parsing, routing, formatting).
- **Integration test** under `crates/<crate>/tests/` for behavior that needs
  SQLite or the public API.
- **Postgres test** when SQL dialect, column types, or locking differ from
  SQLite.
- **Generator snapshot + e2e check** if you changed `nails new` or any
  `nails generate` template.

Follow the [Rails parity test style](../CONTRIBUTING.md#rails-parity-test-style)
so every parity test cites the Rails 8.1 method or guide it matches.

## 5. Implement the feature

Implement the smallest clean change that makes your parity tests pass. Run the
targeted crate tests while iterating:

```sh
mise test nails-framework
```

If you changed a generator template, update snapshots and verify a generated app
builds and passes its tests:

```sh
INSTA_UPDATE=always mise test nails-framework-cli
mise e2e
```

## 6. Update the parity tracker

Update the matching row in [docs/rails-to-nails.md](rails-to-nails.md) from
missing/partial to done (or partial with the remaining issue link) so the
tracker stays accurate.

## 7. Check and open a pull request

Run formatting and the full workspace check:

```sh
mise format
mise check
```

If you added or updated a dependency, run `mise deny`. Push your branch and open
a pull request with:

- A [Conventional Commit](../CONTRIBUTING.md#pull-requests) title (for example,
  `feat: add upsert_all to models`).
- A short description filling in **Why**, **What changes**, and **How to
  check**, ending with `Closes #N`.

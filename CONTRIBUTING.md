# Contributing to Nails

Thanks for helping. Nails aims to feel familiar to Rails developers, so the
best changes start from "here's what Rails does" and get as close as Rust
allows.

## Before you start

For anything bigger than a small fix, open an issue first so we can agree on
the shape of the API. The [Rails parity issues](https://github.com/wesleygrimes/nails/issues?q=is%3Aissue+is%3Aopen+label%3A%22rails+parity%22)
are the backlog.

## Setup

Install [Rust with rustup](https://rustup.rs/) and a C compiler and linker
(Xcode Command Line Tools on macOS, `build-essential` on Ubuntu). Rustup
reads `rust-toolchain.toml` and installs stable Rust, rustfmt and Clippy on
the first Cargo command. SQLite is bundled.

```sh
git clone https://github.com/wesleygrimes/nails
cd nails
cargo build --locked --workspace
cargo run --locked -p nails-cli -- --help
```

## Local checks

From the checkout, run the same formatting, Clippy and workspace tests as
CI with this Bash script. Use `script/check lint` or `script/check test`
to run just one part.

```sh
script/check
```

For generator, CLI or framework changes, run the generated-app check. It
also needs Perl. It builds the CLI from this checkout, creates a temporary
SQLite app, generates code, migrates the database and runs the app's tests.

```sh
script/e2e.sh
script/e2e.sh --api
```

The generated-app check compiles browser tests. To run them from a scaffolded
app, install Chrome or Chromium and run `cargo test --test system` from the
app directory. If you installed the CLI using the [README quick start](README.md#quick-start),
you can also use `nails test:system`. Set `CHROME_PATH` to the browser executable if needed.

### Postgres

The workspace suite skips live Postgres coverage unless
`NAILS_TEST_DATABASE_URL` is set. Both integration suites **drop and
recreate the database in that URL**, so use a disposable database and a
role that can create databases. CI uses Postgres 16. Put the matching
`pg_dump` on your PATH for the schema dump test.

If you have Docker, you can start a disposable server on port 55432.

```sh
docker run --rm -d --name nails-dev-postgres -p 127.0.0.1:55432:5432 \
  -e POSTGRES_PASSWORD=postgres postgres:16
```

Once the server is ready, run the framework and queue suites. Adjust the
port and credentials if you use your own server.

```sh
NAILS_TEST_DATABASE_URL=postgres://postgres:postgres@localhost:55432/nails_test \
  cargo test --locked -p nails -p nails-queue --features postgres --test postgres
```

The Postgres generated-app check creates a fresh pair of databases on
localhost for each run and removes them with `dropdb` on exit. Keep
`dropdb` and `pg_dump` on PATH. You can reuse the same server across runs.

```sh
PGPORT=55432 PGUSER=postgres PGPASSWORD=postgres script/e2e.sh -d postgresql
```

Stop the disposable container afterward with `docker stop nails-dev-postgres`.

## How the code is laid out

```text
nails/
├── crates/
│   ├── nails/                  # the framework
│   │   ├── src/
│   │   │   ├── app.rs          # Application, boot, the HTTP server, db:* commands
│   │   │   ├── record.rs       # Active Record: Model, Relation, validations, transactions
│   │   │   ├── assoc.rs        # associations and includes
│   │   │   ├── db.rs           # Value, Row, Connection (SQLite and Postgres)
│   │   │   ├── db/             # config/database.yml, the Postgres backend
│   │   │   ├── migration.rs    # migration DSL, schema_migrations, schema dump
│   │   │   ├── controller.rs   # Controller, Ctx, respond_to, filters
│   │   │   ├── routing.rs      # resources and path helpers
│   │   │   ├── view.rs         # minijinja views and helpers
│   │   │   ├── session.rs  cookies.rs  credentials.rs  params.rs
│   │   │   ├── jobs.rs  mailer.rs
│   │   │   ├── testing.rs      # IntegrationTest, fixtures, assertions
│   │   │   └── system_testing* # SystemTest and a small Chrome DevTools client
│   │   └── tests/              # records, queries, migrations, postgres
│   ├── nails-queue/            # database-backed jobs, scheduling and workers
│   ├── nails-macros/           # #[nails::model]
│   └── nails-cli/              # the `nails` command
│       └── src/                # new, generate, dev server, runner, credentials, templates
├── .github/                    # CI, issue and PR templates
├── CONTRIBUTING.md
└── README.md
```

## Style

- Run `cargo fmt --all` to apply the formatting rules in `rustfmt.toml`.
- Match Rails names where you can (`find_by`, `assert_redirected_to`,
  `db:migrate`), and add a row to the [Rails → Nails tables](docs/rails-to-nails.md) for
  anything new.
- Keep app code synchronous, like Rails. Async stays inside the framework.
- Comments explain why, not what.

## Pull requests

Keep each pull request to one change. Say why it's needed and how you tested
it; the template asks for both. CI must pass before merge.

By contributing, you agree that your contributions are dual-licensed under
the MIT and Apache 2.0 licenses, as described in the README.

This project follows the [Code of Conduct](CODE_OF_CONDUCT.md).

## Contributor credit

We credit merged work in the [README](README.md#contributors) using
[All Contributors](https://allcontributors.org). To credit someone, leave a
comment on an issue or pull request, replacing `@username` with their GitHub handle.

```text
@all-contributors please add @username for code
```

Use the [emoji key](https://allcontributors.org/docs/en/emoji-key) to choose
the contribution type, such as `doc` for documentation or `bug` for a bug
report. The bot opens a pull request with the updated credits.

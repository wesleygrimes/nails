# What "drop-in for Rails 8.1" means

Nails aims to feel familiar to a Rails 8.1 developer, not to run Rails code.
Your Ruby won't compile, but the commands, the folders, the names and the
conventions should be the ones you already know. Back to the
[README](../README.md).

## What must match

When Nails has a feature Rails 8.1 has, these parts should match Rails unless
a departure below says otherwise:

- **CLI commands.** `nails new`, `nails g scaffold`, `nails db:migrate`,
  `nails test` and the rest take the same names, arguments and flags as
  `bin/rails`.
- **Generated app layout.** A new app has the same folders and file names:
  `app/models`, `app/controllers`, `app/views`, `config/routes.rs`,
  `config/database.yml`, `db/migrate`, `test/fixtures` and so on.
- **API names.** Methods, assertions and options keep their Rails names:
  `find_by`, `where_not`, `has_many`, `before_action`,
  `assert_redirected_to`.
- **Conventions.** Table and column naming, timestamps, RESTful routes,
  fixture ids, test isolation, and what a generator writes all follow Rails.

Anything else that differs from Rails is a gap, not a choice. Gaps are tracked
in the [Rails → Nails tables](rails-to-nails.md) and the
[Rails parity issues][parity].

## Deliberate departures

These differ on purpose because Nails is Rust. They aren't gaps to close.

- **Rust syntax for Ruby idioms.** Ruby DSLs become macros and attributes
  (`#[nails::model]`, `#[has_many(Comment)]`). Exceptions become `Result` and
  `?`. Finders like `find_by` return `Result<Option<T>>`. Use
  `find_by(...)?.or_not_found()?` when a record is required. Types are spelled out
  where Ruby infers them (`pluck::<String>("title")`). Scopes are plain
  associated functions. Views use Jinja templates instead of ERB.
- **Mail delivery.** Every delivery respects `perform_deliveries`. There is no
  override for disabled delivery. Transport failures return `Err` to the caller
  or the worker. For queued mail, `deliver_later` reports the enqueue result.
- **Synchronous app code.** Models, controllers, jobs and tests are plain
  synchronous Rust, with no `.await`. Any async stays inside the framework.
- **YAML-only locale files.** `config/locales/**/*.yml` dictionaries replace
  Ruby `.rb` locale files; custom pluralization rules are Rust functions
  registered via `I18n::plural_rule`.

A new departure needs a reason Rust forces it, and a line in this list.

[parity]: https://github.com/wesleygrimes/nails/issues?q=is%3Aissue+is%3Aopen+label%3A%22rails+parity%22

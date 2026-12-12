# Rust style and patterns in Nails

Nails follows idiomatic Rust so contributors can rely on standard patterns and
let Clippy catch mechanical issues. Back to [CONTRIBUTING](../CONTRIBUTING.md).

## Trusted references

When designing a new API or deciding between two Rust approaches, start here:

- [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/) — naming,
  trait implementations, conversions, and predictability.
- [Effective Rust](https://effective-rust.com/) — ownership, error handling,
  type design, and avoiding common pitfalls.
- Reference crates to model patterns after:
  - [`axum`](https://docs.rs/axum) — ergonomic handler traits, extractors, and
    composable routing.
  - [`tokio`](https://docs.rs/tokio) — clean builder APIs, runtime boundaries,
    and structured shutdown.

## Patterns Nails uses

### Error types

- Public operations return `nails::Result<T>` (an alias for
  `std::result::Result<T, nails::Error>`).
- `nails::Error` mirrors Rails' `ActionDispatch::ExceptionWrapper` mapping so
  errors translate cleanly into HTTP status codes (`RecordNotFound` -> 404,
  `RecordInvalid` -> 422, `ParameterMissing` -> 400).
- Subsystem errors (`JobError`, `CableError`) live in their own enums and wrap
  into `nails::Error`. Application errors use `Error::custom` and
  `Error::downcast_ref`.
- Never panic on user input, bad params, or database failures; reserve panics
  for broken internal invariants.

### Builders and method chaining

- Prefer consuming builders (`pub fn queue(mut self, ...) -> Self`) so calls
  chain like Ruby without intermediate `mut` bindings (`Application::new`,
  `Relation`, `JobBuilder`, `Mail`, `RetryPolicy`).
- Accept `impl Into<String>` or `impl AsRef<str>` on public builder methods
  where callers commonly pass `&str` or `String`.
- Keep method names aligned with Rails 8.1 ([scope](scope.md)).

### Sync app code over async internals

- Models, controllers, jobs, mailers, channels, and tests are plain synchronous
  Rust with no `.await`.
- Async I/O (`axum`, `tokio`, WebSockets) stays inside the framework. Framework
  entry points bridge into synchronous app code on blocking worker threads with
  thread-local database connections.
- Don't expose `Future`, `async fn`, or `tokio` types in app-facing traits.

### Procedural macros

- Keep macros (`#[nails::model]`, `#[nails::channel]`, `#[nails::mailer]`) thin: parse attributes,
  emit trait impls, and delegate real logic to ordinary functions in `nails`.
- Anything generated code needs from `nails` without making it public API goes
  under `#[doc(hidden)] pub mod __private` ([versioning](versioning.md)).
- Prefer clear compile-time errors (`syn::Error::new_spanned`) pointing at the
  offending attribute or field.

### Formatting, lints, and comments

- Run `mise format` and `mise lint`; workspace `clippy::pedantic` settings in
  root `Cargo.toml` enforce most mechanical rules.
- Comments explain *why*, never *what*. Skip comments that restate the next
  line.

# nails-rs

The Nails web framework: Rails 8.1 conventions in Rust. Models, controllers,
views, migrations, jobs, mailers and tests use the names and folders a Rails
developer already knows.

The package is `nails-rs` because `nails` on crates.io is an unrelated crate.
The library is still called `nails`:

```toml
[dependencies]
nails = { package = "nails-rs", version = "0.1" }
```

Most apps start from the `nails` command in
[nails-rs-cli](https://crates.io/crates/nails-rs-cli). See the [Nails README](https://github.com/wesleygrimes/nails) to get
started.

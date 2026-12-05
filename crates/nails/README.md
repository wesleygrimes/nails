# nails-framework

The Nails web framework: Rails 8.1 conventions in Rust. Models, controllers,
views, migrations, jobs, mailers and tests use the names and folders a Rails
developer already knows.

The package is `nails-framework` because `nails` on crates.io is an unrelated crate.
The library is still called `nails`:

```toml
[dependencies]
nails = { package = "nails-framework", version = "0.1" }
```

Most apps start from the `nails` command in
[nails-framework-cli](https://crates.io/crates/nails-framework-cli). See the [Nails README](https://github.com/wesleygrimes/nails) to get
started.

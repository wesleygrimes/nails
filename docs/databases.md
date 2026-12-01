# Databases

Back to the [README](../README.md).

Apps use SQLite by default, with the databases in `storage/<env>.sqlite3`.
For Postgres, pass `-d postgresql` (or `--database=postgresql`), as in Rails:

```sh
nails new blog -d postgresql
cd blog
nails db:create     # blog_development
```

That turns on the `postgres` feature in `Cargo.toml` and writes a
`config/database.yml` for a server on localhost:

```yaml
default: &default
  adapter: postgresql
  host: localhost

development:
  <<: *default
  database: blog_development

test:
  <<: *default
  database: blog_test
```

Add `username`, `password` or `port` there if your server needs them. Every
app gets a `config/database.yml`; a SQLite app's says `adapter: sqlite3`.
`DATABASE_URL` overrides the file, for example in production, and
`nails dbconsole` opens `psql` or `sqlite3` on whichever database the app
would use. `pool:` (default 5, or `NAILS_MAX_THREADS`) caps how many
requests the server runs at once, and so how many connections it opens.
`sslmode` and `sslrootcert` (in the URL or `database.yml`) work as in libpq:
`prefer` by default, `require` to insist on TLS, `verify-ca` or `verify-full`
to check the certificate (against `sslrootcert`, else the Mozilla roots).

On Postgres, migrations create `bigserial` ids, `bigint` references,
`timestamp(6)` and `numeric` columns, and `db/schema.sql` comes from
`pg_dump`, like Rails' `structure.sql`.

With a Postgres `test:` database, `nails test` recreates it on each run
(its name must contain "test"), loads the fixtures once, and rolls each test
back, like Rails' transactional tests. `DATABASE_URL` is ignored there, so it
can't point the suite at another database.


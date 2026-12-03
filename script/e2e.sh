#!/usr/bin/env bash
# Generates an app with the CLI from this checkout and runs its test suite, so
# a broken generator template fails here instead of in someone's new app.
#
#   script/e2e.sh [--api] [-d postgresql]
#
# For Postgres, PGPORT, PGUSER and PGPASSWORD (if set) are written into the app's
# config/database.yml.
set -euo pipefail

repo="$(cd "$(dirname "$0")/.." && pwd)"
cd "$repo"
unset DATABASE_URL DATABASE_PATH NAILS_ENV
export NAILS_PATH="$repo/crates/nails"
export NAILS_QUEUE_PATH="$repo/crates/nails-queue"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$repo/target}"
if [[ "$CARGO_TARGET_DIR" != /* ]]; then
  export CARGO_TARGET_DIR="$repo/$CARGO_TARGET_DIR"
fi

cargo build --locked --quiet -p nails-cli
nails="$CARGO_TARGET_DIR/debug/nails"

work="$(mktemp -d "${TMPDIR:-/tmp}/nails_e2e_XXXXXXXXXX")"
# Cargo can cache dependencies across runs. Give the generated crate its own
# name so simultaneous runs don't reuse another app's compiled migrations.
app_name=$(basename "$work" | tr '[:upper:]' '[:lower:]')
cleanup_databases=false
cleanup() {
  local status=$?
  if [[ $cleanup_databases == true ]]; then
    dropdb --if-exists --host=localhost "${app_name}_development" || status=1
    dropdb --if-exists --host=localhost "${app_name}_test" || status=1
  fi
  rm -rf "$work"
  exit "$status"
}
trap cleanup EXIT
# Each app's generated runner has the same example name.
export CARGO_BUILD_BUILD_DIR="${CARGO_BUILD_BUILD_DIR:-$CARGO_TARGET_DIR}"
export CARGO_TARGET_DIR="$work/target"
cd "$work"
cp "$repo/rust-toolchain.toml" .
"$nails" new "$app_name" "$@"
cd "$app_name"

adapter=sqlite3
api=false
while (( $# )); do
  case "$1" in
    --api) api=true ;;
    -d|--database) adapter="$2"; shift ;;
    --database=*) adapter="${1#*=}" ;;
  esac
  shift
done
case "$adapter" in
  postgres) adapter=postgresql ;;
  sqlite) adapter=sqlite3 ;;
esac

if [[ "$adapter" == postgresql ]]; then
  command -v dropdb >/dev/null || { echo "Postgres checks need dropdb on PATH" >&2; exit 1; }
  # JSON strings are valid YAML scalars, including passwords with punctuation.
  perl -MJSON::PP -i -pe '
    if (/^  host: localhost$/) {
      my $json = JSON::PP->new->allow_nonref;
      $_ .= "  port: "     . $json->encode($ENV{PGPORT})     . "\n" if length $ENV{PGPORT};
      $_ .= "  username: " . $json->encode($ENV{PGUSER})     . "\n" if length $ENV{PGUSER};
      $_ .= "  password: " . $json->encode($ENV{PGPASSWORD}) . "\n" if length $ENV{PGPASSWORD};
    }
  ' config/database.yml
fi

E2E_DB_PREFIX="$app_name" EXPECTED_ADAPTER="$adapter" "$nails" runner '
  for env in ["development", "test"] {
      let config = nails::db::Config::load_file(std::path::Path::new("."), env)?;
      let actual = match &config {
          nails::db::Config::Postgres(_) => "postgresql",
          nails::db::Config::Sqlite(_) => "sqlite3",
      };
      assert_eq!(std::env::var("EXPECTED_ADAPTER").unwrap(), actual, "generated {env} adapter");
      if actual == "postgresql" {
          let prefix = std::env::var("E2E_DB_PREFIX").unwrap();
          assert_eq!(config.name(), format!("{prefix}_{env}"), "per-run {env} database");
      }
  }'

if [[ "$adapter" == postgresql ]]; then
  cleanup_databases=true
  "$nails" db:create
fi

"$nails" g model Author name:string
"$nails" g scaffold Post author:references title:string body:text published:boolean views:integer rating:float 'price:decimal{10,2}' published_on:date
"$nails" g scaffold Comment 'commentable:references{polymorphic}' body:text
# Like Rails, the polymorphic fixture names a placeholder type; point it at a real model.
perl -pi -e 's/commentable_type: Commentable/commentable_type: Post/' test/fixtures/comments.yml
"$nails" g job ProcessPost
"$nails" g job SendDigest --queue=mailers
"$nails" g mailer Notifier welcome
if [[ "$api" == false ]]; then
  "$nails" g authentication
fi
"$nails" db:migrate
"$nails" test
"$nails" runner 'Post::count()?'
# System tests need Chrome; here they only have to compile.
if [[ -f test/system/main.rs ]]; then
  cargo test --quiet --test system --no-run
fi

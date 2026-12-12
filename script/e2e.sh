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
export NAILS_CABLE_PATH="$repo/crates/nails-cable"
export NAILS_CACHE_PATH="$repo/crates/nails-cache"
export NAILS_STORAGE_PATH="$repo/crates/nails-storage"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$repo/target}"
if [[ "$CARGO_TARGET_DIR" != /* ]]; then
  export CARGO_TARGET_DIR="$repo/$CARGO_TARGET_DIR"
fi

cargo build --locked --quiet -p nails-framework-cli
nails="$CARGO_TARGET_DIR/debug/nails"

work="$(mktemp -d "${TMPDIR:-/tmp}/nails_e2e_XXXXXXXXXX")"
# Parallel Postgres runs need distinct database names.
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
# Remove the generated app's binaries and intermediate files together on exit.
export CARGO_TARGET_DIR="$work/target"
export CARGO_BUILD_BUILD_DIR="$CARGO_TARGET_DIR"
# Fail on warnings in Nails' crates and the generated code. Cargo caps lints
# for registry dependencies, so their warnings stay quiet.
export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }-D warnings"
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

cargo run --quiet --locked --manifest-path "$repo/Cargo.toml" -p nails-framework \
  --example prepare_e2e -- "$PWD" "$adapter"

if [[ "$adapter" == postgresql ]]; then
  command -v dropdb >/dev/null || { echo "Postgres checks need dropdb on PATH" >&2; exit 1; }
  cleanup_databases=true
  "$nails" db:create
fi

"$nails" g model Author name:string
"$nails" g scaffold Post author:references title:string body:text published:boolean views:integer rating:float 'price:decimal{10,2}' published_on:date
"$nails" g scaffold Comment 'post:references{polymorphic}' body:text
"$nails" g job ProcessPost
"$nails" g job SendDigest --queue=mailers
"$nails" g channel Chat speak
"$nails" g mailer Notifier welcome
"$nails" g action_mailbox:install
"$nails" g mailbox Support
if [[ "$api" == false ]]; then
  "$nails" g authentication
fi
"$nails" active_storage:install
"$nails" db:migrate
"$nails" storage:status
"$nails" test
"$nails" runner 'Post::count()?'
"$nails" dev:cache
test -f tmp/caching-dev.txt
"$nails" dev:cache
test ! -f tmp/caching-dev.txt
if [[ "$adapter" == sqlite3 ]]; then
  NAILS_ENV=production "$nails" cache:status
  NAILS_ENV=production "$nails" cache:expire
  NAILS_ENV=production "$nails" cache:clear
fi
# Verify --cache=redis and --cache=memcache template generation.
"$nails" new "$work/redis_app" --cache=redis >/dev/null
grep -q 'adapter: redis' "$work/redis_app/config/cache.yml"
grep -q 'features = \["redis"\]' "$work/redis_app/Cargo.toml"
"$nails" new "$work/mc_app" --cache=memcache >/dev/null
grep -q 'adapter: memcache' "$work/mc_app/config/cache.yml"
# System tests need Chrome; here they only have to compile.
if [[ -f test/system/main.rs ]]; then
  cargo test --quiet --test system --no-run
fi

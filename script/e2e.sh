#!/usr/bin/env bash
# Generates an app with the CLI from this checkout and runs its test suite, so
# a broken generator template fails here instead of in someone's new app.
#
#   script/e2e.sh [--api] [-d postgresql]
#
# For Postgres, PGUSER and PGPASSWORD (if set) are written into the app's
# config/database.yml.
set -euo pipefail

repo="$(cd "$(dirname "$0")/.." && pwd)"
export NAILS_PATH="$repo/crates/nails"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$repo/target}"

cargo build --quiet -p nails-cli
nails="$CARGO_TARGET_DIR/debug/nails"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
cd "$work"
"$nails" new e2e_app "$@"
cd e2e_app

if [[ " $* " == *" postgresql "* ]]; then
  if [[ -n "${PGUSER:-}" ]]; then
    perl -0pi -e "s/  host: localhost\n/  host: localhost\n  username: $PGUSER\n  password: ${PGPASSWORD:-}\n/" config/database.yml
  fi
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
if [[ " $* " != *" --api "* ]]; then
  "$nails" g authentication
fi
"$nails" db:migrate
"$nails" test
"$nails" runner 'Post::count()?'
# System tests need Chrome; here they only have to compile.
if [[ -f test/system/main.rs ]]; then
  cargo test --quiet --test system --no-run
fi

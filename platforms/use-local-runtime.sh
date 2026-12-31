#!/usr/bin/env bash
# Build this workspace against the runtime crates in ../crates instead of
# the published ones: adds a [patch.crates-io] table to Cargo.toml and
# updates Cargo.lock. Undo with `git checkout Cargo.toml Cargo.lock`.
set -euo pipefail
cd "$(dirname "$0")"

{
  printf '\n[patch.crates-io]\n'
  for c in store core cells fabric jail engine; do
    printf 'sieveplate-%s = { path = "../crates/sieveplate-%s" }\n' "$c" "$c"
  done
} >> Cargo.toml

# Cargo.lock names the published version. Until those entries are updated,
# cargo leaves a patch with another version (1.1.0 for 1.0.0) unused.
cargo update --quiet $(printf -- '-p sieveplate-%s ' store core cells fabric jail engine)

# Cargo ignores a patch whose version does not fit (a runtime 2.x while
# this workspace asks for 1.x), so say so instead of testing the
# published crates under the wrong name.
published=$(cargo metadata --format-version 1 \
  | jq -r '.packages[] | select((.name | startswith("sieveplate-")) and .source != null) | .name + " " + .version')
if [ -n "$published" ]; then
  echo "error: still using published crates (update the versions in os/Cargo.toml, or the list above):" >&2
  echo "$published" >&2
  exit 1
fi

#!/usr/bin/env bash
# Publish the workspace crates to crates.io in dependency order.
#   CARGO_REGISTRY_TOKEN=... scripts/publish-crates.sh            # publish
#   scripts/publish-crates.sh --dry-run                            # verify only
# Crates whose current version is already on crates.io are skipped, so a
# run that stopped half way can simply be started again. crates.io allows a
# burst of 5 NEW crates, then about one every 10 minutes: on HTTP 429 the
# script waits and retries.
set -euo pipefail
ORDER=(sieveplate-store sieveplate-core sieveplate-cells sieveplate-fabric sieveplate-jail
       sieveplate-engine sieveplate-hearth sieveplate-senses sieveplate-sysdef
       sieveplate-microvm sieveplate-ctl sieveplate)

if [ "${1:-}" = "--dry-run" ]; then
  # Packages every crate and builds each against the others as if they
  # were already on crates.io (local overlay registry).
  cargo publish --workspace --dry-run --locked
  exit 0
fi
: "${CARGO_REGISTRY_TOKEN:?set CARGO_REGISTRY_TOKEN (a crates.io API token)}"
version=$(cargo metadata --format-version 1 --no-deps | python3 -c 'import json,sys; print([p["version"] for p in json.load(sys.stdin)["packages"] if p["name"]=="sieveplate-core"][0])')
for c in "${ORDER[@]}"; do
  if curl -sf -A "sieveplate-publish (github.com/ssmurfgg04-gif/sieveplate)" \
      "https://crates.io/api/v1/crates/$c/$version" > /dev/null; then
    echo "skip $c $version (already published)"
    continue
  fi
  for attempt in 1 2 3 4; do
    if out=$(cargo publish -p "$c" --locked 2>&1); then
      echo "$out" | tail -2
      break
    fi
    echo "$out" | tail -5
    if echo "$out" | grep -qi "429\|rate limit\|too many"; then
      echo "rate limited; waiting 11 minutes (attempt $attempt)"
      sleep 660
    else
      exit 1
    fi
  done
done
echo "published $version"

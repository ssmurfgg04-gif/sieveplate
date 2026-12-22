#!/usr/bin/env bash
# The README's "Write a cell" code must be exactly the marked part of
# crates/sieveplate-engine/examples/hello_cell.rs (which CI builds and runs).
set -euo pipefail
cd "$(dirname "$0")/.."
ex=crates/sieveplate-engine/examples/hello_cell.rs
want=$(sed -n '/^\/\/ README:hello_cell:start$/,/^\/\/ README:hello_cell:end$/p' "$ex" | sed '1d;$d')
got=$(awk '/^## Write a cell/{s=1} s&&/^```rust$/{c=1;next} c&&/^```$/{exit} c{print}' README.md)
if [ "$want" != "$got" ]; then
  echo "README 'Write a cell' code differs from $ex:" >&2
  diff <(echo "$want") <(echo "$got") >&2 || true
  exit 1
fi
echo "README example matches $ex"

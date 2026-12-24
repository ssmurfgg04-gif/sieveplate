#!/usr/bin/env bash
# Build the publishable packages of both kits from ready-made sieve programs.
#
#   kits/pack.sh BIN_DIR OUT_DIR
#
# BIN_DIR holds sieve-<platform> for any of linux-x64, linux-arm64,
# darwin-x64, darwin-arm64 (static musl on Linux). OUT_DIR gets, per
# program found, a Python wheel and an npm package, plus the npm package
# with the TypeScript kit itself. Needs `python -m build`, Node and npm.
set -euo pipefail
bins=$(cd "$1" && pwd)
mkdir -p "$2"
out=$(cd "$2" && pwd)
kits=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf -- "${work:?}"' EXIT

version=$(node -p "require('$kits/typescript/package.json').version")
py=$(sed -n 's/^version = "\(.*\)"$/\1/p' "$kits/python/pyproject.toml")
if [ "$version" != "$py" ]; then
  echo "the kits have different versions: npm $version, Python $py" >&2
  exit 1
fi

declare -A wheel=(
  [linux-x64]=manylinux2014_x86_64.manylinux_2_17_x86_64.musllinux_1_1_x86_64
  [linux-arm64]=manylinux2014_aarch64.manylinux_2_17_aarch64.musllinux_1_1_aarch64
  [darwin-x64]=macosx_11_0_x86_64
  [darwin-arm64]=macosx_11_0_arm64
)

found=0
for p in "${!wheel[@]}"; do
  bin="$bins/sieve-$p"
  [ -f "$bin" ] || continue
  found=1
  chmod +x "$bin"
  SIEVE_BIN="$bin" SIEVE_WHEEL_PLATFORM="${wheel[$p]}" \
    python3 -m build --wheel --outdir "$out" "$kits/python" >/dev/null

  mkdir -p "$work/$p/bin"
  cp "$bin" "$work/$p/bin/sieve"
  cp "$kits/typescript/LICENSE" "$work/$p/"
  PLATFORM=$p VERSION=$version node -e '
    const { PLATFORM: p, VERSION: version } = process.env;
    const [os, cpu] = p.split("-");
    const kit = JSON.parse(require("fs").readFileSync(process.argv[1], "utf8"));
    console.log(JSON.stringify({
      name: `sieveplate-${p}`, version,
      description: `The sieve program for ${p}, installed by the sieveplate package`,
      license: kit.license, repository: kit.repository, homepage: kit.homepage,
      os: [os], cpu: [cpu], files: ["bin"],
    }, null, 2));' "$kits/typescript/package.json" > "$work/$p/package.json"
  echo "The \`sieve\` program for $p. Install [\`sieveplate\`](https://www.npmjs.com/package/sieveplate) instead; it brings this along." > "$work/$p/README.md"
  npm pack --silent --pack-destination "$out" "$work/$p" >/dev/null
done
if [ "$found" = 0 ]; then
  echo "no sieve-<platform> in $bins" >&2
  exit 1
fi

(cd "$kits/typescript" && npm run --silent build && npm pack --silent --pack-destination "$out" >/dev/null)
ls -l "$out"

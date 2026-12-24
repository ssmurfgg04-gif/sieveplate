#!/usr/bin/env bash
# Install the built packages the way a newcomer does and follow both quick
# starts to the letter: the code comes out of the READMEs, the expected
# answers too. Then the same for the agent examples.
#
#   kits/smoke.sh DIST_DIR
set -euo pipefail
dist=$(cd "$1" && pwd)
kits=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
app=
stop() { if [ -n "$app" ]; then kill -INT "$app" 2>/dev/null || true; wait "$app" || true; app=; fi; }
trap 'stop; rm -rf -- "${work:?}"' EXIT
unset SIEVE_BIN PYTHONPATH

want() { # expected, command...
  local e=$1 got; shift
  got=$("$@" 2>&1) || true
  if [ "$got" != "$e" ]; then echo "FAILED: $* gave '$got', not '$e'" >&2; exit 1; fi
  echo "ok: ${*: -3} -> $got"
}
start() { # command...
  "$@" > log 2>&1 & app=$!
  for _ in $(seq 100); do
    grep -q "ready on" log && return
    kill -0 "$app" 2>/dev/null || break
    sleep 0.1
  done
  cat log >&2; exit 1
}
# The first code block of LANGUAGE in README, and the calls of the quick start.
block() { awk -v l="\`\`\`$1" '$0==l{on=1;next} /^```$/{if(on)exit} on' "$2"; }
quickstart() { # README, prefix of the commands, run command...
  local readme=$1 prefix=$2; shift 2
  start "$@"
  local n=0
  while IFS= read -r line; do
    n=$((n + 1))
    # shellcheck disable=SC2086 # the README's words, split like a shell would
    want "$(sed 's/.*# //' <<<"$line")" $prefix $(sed 's/^[a-z ]*sieveplate call//; s/ *#.*//' <<<"$line")
  done < <(grep "sieveplate call Account" "$readme")
  [ "$n" = 3 ]
  stop
  start "$@"
  want 5 $prefix Account/alice withdraw 65   # she still has 70
  stop
}
agent() { # prefix, run command...
  local prefix=$1; shift
  start "$@"
  # shellcheck disable=SC2086
  want '"You asked: hi"' $prefix Assistant/alice ask hi
  # shellcheck disable=SC2086
  { $prefix Assistant/bob ask 1; $prefix Assistant/bob ask 2; } >/dev/null
  # shellcheck disable=SC2086
  want '"Sorry, the budget is used up."' $prefix Assistant/alice ask again
  # shellcheck disable=SC2086
  [ "$($prefix Assistant/alice read | grep -c role)" = 2 ]
  stop
}

echo "== Python: $(python3 --version)"
mkdir "$work/py"; cd "$work/py"
python3 -m venv v
v/bin/pip install --quiet --no-index --find-links "$dist" sieveplate
block python "$kits/python/README.md" > app.py
PATH="$PWD/v/bin:$PATH" quickstart "$kits/python/README.md" "v/bin/sieveplate call" v/bin/sieveplate run app.py
cp "$kits/python/examples/agent.py" .
agent "v/bin/sieveplate call" v/bin/sieveplate run agent.py --data agent-data

echo "== TypeScript: node $(node --version)"
mkdir "$work/ts"; cd "$work/ts"
npm init -y >/dev/null
npm pkg set type=module
here=$(node -p '`${process.platform}-${process.arch}`')
npm install --silent --no-audit --no-fund "$dist"/sieveplate-[0-9]*.tgz "$dist/sieveplate-$here"-*.tgz
bin=node_modules/.bin/sieveplate
block ts "$kits/typescript/README.md" > app.ts
quickstart "$kits/typescript/README.md" "$bin call" $bin run app.ts
cp "$kits/typescript/examples/agent.ts" .
agent "$bin call" $bin run agent.ts --data agent-data
echo "all good"

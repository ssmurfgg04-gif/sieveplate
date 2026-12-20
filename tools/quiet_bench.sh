#!/usr/bin/env bash
# Quiet-machine bench prep (backlog item 21 preparation).
#
# Stamps the machine state that makes headline numbers believable,
# refuses to run quietly on a noisy machine, runs a documented subset
# of `sieve bench` suites, and writes ONE stamped JSON combining the
# machine stamp with every suite result.
#
# Usage:
#   tools/quiet_bench.sh [--suites LIST] [--out FILE] [--yes] [--skip-build]
#
#   --suites LIST  comma list from: wake,turns,store,cells,jail,
#                  handshake,linux,million (default: wake,turns,store,linux)
#                  million is excluded from the default on purpose: it
#                  creates and destroys 100k then 1M cells per run.
#   --out FILE     stamped JSON path (default: ./quiet-bench-<utc>.json)
#   --yes          proceed even when the governor is not performance or
#                  the load average is high. The warning is still printed
#                  and the override is recorded in the JSON stamp.
#   --skip-build   reuse target/release/sieve (or $SIEVE_BIN).
#
# Stamp contents: timestamp, hostname, kernel, git sha, cpu governor,
# load average (1 min) and core count, RAM total/available, THP mode,
# disk fsync class (measured fdatasync median on the output filesystem,
# classed by latency; see fsync_class below), and whether a noisy-machine
# override was confirmed.
#
# Noisy-machine rule: governor != performance, or 1-minute load above
# half the core count, prints a loud warning and asks for an exact "yes"
# on stdin unless --yes was given. There is no silent path past it: a
# number taken on a throttled or loaded machine is not a headline number.
#
# Scope: this prepares dedicated-hardware reruns (a quiet governor-pinned
# machine). Running it on a shared laptop still only proves the runner
# was quiet at stamp time; it does not replace needing that hardware.
set -euo pipefail

SUITES="wake,turns,store,linux"
OUT_FILE=""
ASSUME_YES=0
SKIP_BUILD=0
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

usage() {
    sed -n '2,38p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

while [ $# -gt 0 ]; do
    case "$1" in
        --suites) SUITES="$2"; shift 2 ;;
        --out) OUT_FILE="$2"; shift 2 ;;
        --yes) ASSUME_YES=1; shift ;;
        --skip-build) SKIP_BUILD=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
    esac
done

# Resolve output path first: the fsync probe runs on its filesystem.
if [ -z "$OUT_FILE" ]; then
    OUT_FILE="./quiet-bench-$(date -u +%Y%m%dT%H%M%SZ).json"
fi
OUT_DIR="$(dirname "$OUT_FILE")"
mkdir -p "$OUT_DIR"
OUT_ABS="$(cd "$OUT_DIR" && pwd)/$(basename "$OUT_FILE")"

# --- machine stamp -------------------------------------------------------
GOVERNOR="unknown"
for f in /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor; do
    [ -r "$f" ] && GOVERNOR="$(cat "$f")"
done
LOAD1="$(awk '{print $1}' /proc/loadavg 2>/dev/null || echo unknown)"
NPROC_N="$(nproc 2>/dev/null || echo 1)"
RAM_TOTAL_KIB="$(awk '/^MemTotal:/{print $2}' /proc/meminfo 2>/dev/null || echo 0)"
RAM_AVAIL_KIB="$(awk '/^MemAvailable:/{print $2}' /proc/meminfo 2>/dev/null || echo 0)"
THP_RAW="$(cat /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null || echo unknown)"
THP_MODE="$(printf '%s' "$THP_RAW" | awk '{for(i=1;i<=NF;i++) if ($i ~ /^\[/) print $i}' | tr -d '[]')"
[ -n "$THP_MODE" ] || THP_MODE="$THP_RAW"
ROTATIONAL="unknown"
for f in /sys/block/*/queue/rotational; do
    [ -r "$f" ] && ROTATIONAL="$(cat "$f")" && break
done

# Disk fsync class: measured median fdatasync latency on a scratch file
# in the output directory. Classes are by measured latency only (this
# does not identify the device): fast < 200 us, mid < 2000 us, slow else.
FSYNC_MEDIAN_US="unknown"
FSYNC_CLASS="unknown"
if command -v python3 >/dev/null 2>&1; then
    FSYNC_MEDIAN_US="$(python3 - "$OUT_DIR" <<'PYEOF'
import os, statistics, sys, tempfile, time
d = sys.argv[1]
fd, path = tempfile.mkstemp(dir=d, prefix=".fsync-probe-")
try:
    os.write(fd, b"x" * 4096)
    os.fdatasync(fd)
    samples = []
    for _ in range(50):
        t0 = time.perf_counter_ns()
        os.fdatasync(fd)
        samples.append((time.perf_counter_ns() - t0) / 1000)
    print(int(statistics.median(samples)))
finally:
    os.close(fd)
    os.unlink(path)
PYEOF
)"
    case "$FSYNC_MEDIAN_US" in
        ''|*[!0-9]*) FSYNC_MEDIAN_US="unknown"; FSYNC_CLASS="unknown" ;;
        *)
            if [ "$FSYNC_MEDIAN_US" -lt 200 ]; then FSYNC_CLASS="fast"
            elif [ "$FSYNC_MEDIAN_US" -lt 2000 ]; then FSYNC_CLASS="mid"
            else FSYNC_CLASS="slow"; fi
            ;;
    esac
fi

echo "== quiet bench stamp"
echo "   governor:      $GOVERNOR"
echo "   loadavg(1m):   $LOAD1 on $NPROC_N cores"
echo "   ram KiB:       total=$RAM_TOTAL_KIB available=$RAM_AVAIL_KIB"
echo "   thp:           $THP_MODE"
echo "   rotational:    $ROTATIONAL"
echo "   fdatasync:     median ${FSYNC_MEDIAN_US} us (class: $FSYNC_CLASS)"
echo "   suites:        $SUITES"
echo "   output:        $OUT_ABS"

# --- noisy-machine gate ---------------------------------------------------
OVERRIDE=0
NOISY=0
[ "$GOVERNOR" = "performance" ] || NOISY=1
LOAD_HIGH="$(awk -v l="$LOAD1" -v n="$NPROC_N" 'BEGIN{print (l+0 > 0.5*n) ? 1 : 0}' 2>/dev/null || echo 0)"
[ "$LOAD_HIGH" = "1" ] && NOISY=1

if [ "$NOISY" -eq 1 ]; then
    echo "************************************************************************" >&2
    echo "WARNING: this machine does NOT look quiet:" >&2
    [ "$GOVERNOR" = "performance" ] || echo "  governor is '$GOVERNOR', not 'performance' (cpu may be throttled or powersaving)" >&2
    [ "$LOAD_HIGH" = "1" ] && echo "  load average $LOAD1 is above half of $NPROC_N cores (machine is busy)" >&2
    echo "Numbers taken now are NOT headline-grade reruns." >&2
    echo "************************************************************************" >&2
    if [ "$ASSUME_YES" -eq 1 ]; then
        echo "quiet_bench: --yes given, proceeding with override (recorded in JSON)." >&2
        OVERRIDE=1
    else
        printf 'Type exactly "yes" to run anyway on this noisy machine: '
        read -r REPLY || REPLY=""
        if [ "$REPLY" = "yes" ]; then
            OVERRIDE=1
        else
            echo "quiet_bench: not confirmed; refusing to run. Pin the governor to performance and quiet the load first." >&2
            exit 1
        fi
    fi
fi

# --- build + run suites ----------------------------------------------------
SIEVE_BIN="${SIEVE_BIN:-$REPO_ROOT/target/release/sieve}"
if [ "$SKIP_BUILD" -ne 1 ]; then
    echo "quiet_bench: building sieve (release)..."
    (cd "$REPO_ROOT" && cargo build --release -p sieveplate-ctl)
fi
[ -x "$SIEVE_BIN" ] || { echo "error: sieve binary not found: $SIEVE_BIN (build first or drop --skip-build)" >&2; exit 1; }

STAMP_TMP="$(mktemp -d "${TMPDIR:-/tmp}/quiet-bench-suites.XXXXXX")"
cleanup() {
    case "$STAMP_TMP" in
        */quiet-bench-suites.*) rm -rf -- "$STAMP_TMP" ;;
    esac
}
trap cleanup EXIT INT TERM

RESULT_FILES=""
IFS=','
for suite in $SUITES; do
    case "$suite" in
        wake|turns|store|cells|jail|handshake|linux|million) ;;
        *) echo "error: unknown bench suite: $suite (valid: wake,turns,store,cells,jail,handshake,linux,million)" >&2; exit 2 ;;
    esac
    echo "== sieve bench --suite $suite"
    _f="$STAMP_TMP/$suite.json"
    "$SIEVE_BIN" bench --suite "$suite" --json "$_f"
    if [ ! -f "$_f" ]; then
        # The million suite returns before writing its JSON file.
        echo "{\"suite\": \"$suite\", \"rows\": [], \"note\": \"suite wrote no json file\"}" > "$_f"
    fi
    RESULT_FILES="$RESULT_FILES $_f"
done
unset IFS

GIT_SHA="unknown"
if git -C "$REPO_ROOT" rev-parse HEAD >/dev/null 2>&1; then
    GIT_SHA="$(git -C "$REPO_ROOT" rev-parse HEAD)"
fi

# Merge stamp + per-suite JSON into the one output file.
python3 - "$OUT_ABS" "$RESULT_FILES" <<PYEOF
import json, sys, glob
out_path = sys.argv[1]
result_files = sys.argv[2].split() if len(sys.argv) > 2 else []
suites = {}
for path in result_files:
    with open(path) as fh:
        doc = json.load(fh)
    suites[doc.get("suite", path)] = doc
stamp = {
    "timestamp_utc": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
    "hostname": "$(hostname 2>/dev/null || echo unknown)",
    "kernel": "$(uname -r 2>/dev/null || echo unknown)",
    "git_sha": "$GIT_SHA",
    "governor": "$GOVERNOR",
    "loadavg_1m": "$LOAD1",
    "cores": $NPROC_N,
    "ram_total_kib": $RAM_TOTAL_KIB,
    "ram_available_kib": $RAM_AVAIL_KIB,
    "thp_mode": "$THP_MODE",
    "block_rotational_first": "$ROTATIONAL",
    "fdatasync_median_us": "$FSYNC_MEDIAN_US",
    "fdatasync_class": "$FSYNC_CLASS",
    "suites_requested": "$SUITES".split(","),
    "noisy_machine_override": $OVERRIDE,
    "sieve_bin": "$SIEVE_BIN",
}
with open(out_path, "w") as fh:
    json.dump({"stamp": stamp, "suites": suites}, fh, indent=2)
    fh.write("\n")
print(f"quiet_bench: wrote {out_path}")
PYEOF

echo "quiet_bench: done. Stamped JSON: $OUT_ABS"

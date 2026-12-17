#!/usr/bin/env bash
# Backup/restore drill: populate a store at scale, back it up whole,
# restore it into a fresh empty directory on the same machine, and prove
# the restored store wakes cells again. Prints timings and sizes for
# every step and deletes all drill stores on exit (trap).
#
# Usage:
#   tools/drill_backup_restore.sh [--cells N] [--sample K] [--workdir DIR]
#                                 [--skip-build]
#
#   --cells N     cells to populate (default: 100000). Each cell is a
#                 builtin:echo thread cell, created then scaled to zero,
#                 so the store under test is a sleeping store at rest.
#   --sample K    cells to wake from the restored store (default: 32).
#   --workdir DIR scratch parent; the script makes one unique subdir in
#                 it and removes it on exit. Default: ${TMPDIR:-/tmp}.
#   --skip-build  reuse target/release binaries (sieve, drill_cells).
#
# Disk safety: the script refuses to start unless free disk on the
# workdir filesystem covers three drill copies (source + backup +
# restored) at 16 KiB per cell plus a 2 GiB floor. The 16 KiB per cell
# figure is a planning estimate, not a measurement; the refusal check
# runs before anything is written either way.
#
# Scale note: this machine profile is for small runs (100k cells and
# below). A 10M-cell drill belongs on CI or Kaggle (see the durability
# workflow and kaggle-run), not on a laptop under load: populate,
# recover_cells on the restored store, and three on-disk copies at that
# size need dedicated hardware and time. This script is the same script
# to run there, with --cells 10000000.
set -euo pipefail

CELLS=100000
SAMPLE=32
WORKDIR_PARENT=""
SKIP_BUILD=0
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

usage() {
    sed -n '2,32p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

while [ $# -gt 0 ]; do
    case "$1" in
        --cells) CELLS="$2"; shift 2 ;;
        --sample) SAMPLE="$2"; shift 2 ;;
        --workdir) WORKDIR_PARENT="$2"; shift 2 ;;
        --skip-build) SKIP_BUILD=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
    esac
done

case "$CELLS" in
    ''|*[!0-9]*) echo "error: --cells must be a positive integer, got: $CELLS" >&2; exit 2 ;;
esac
case "$SAMPLE" in
    ''|*[!0-9]*) echo "error: --sample must be a non-negative integer, got: $SAMPLE" >&2; exit 2 ;;
esac
[ "$CELLS" -ge 1 ] || { echo "error: --cells must be at least 1" >&2; exit 2; }

if [ -z "$WORKDIR_PARENT" ]; then
    WORKDIR_PARENT="${TMPDIR:-/tmp}"
fi
mkdir -p "$WORKDIR_PARENT"
WORKDIR="$(mktemp -d "$WORKDIR_PARENT/sieve-drill.XXXXXX")"

cleanup() {
    # Only ever delete the unique dir mktemp just made for this drill.
    case "$WORKDIR" in
        */sieve-drill.*)
            rm -rf -- "$WORKDIR"
            ;;
        *)
            echo "warning: refusing cleanup of unexpected path: $WORKDIR" >&2
            ;;
    esac
}
trap cleanup EXIT INT TERM

SRC="$WORKDIR/store"
BACKUP="$WORKDIR/backup"
RESTORED="$WORKDIR/restored"

# Disk safety check, before any build output or store is written.
# Free KiB on the workdir filesystem (df -Pk is portable across GNU/BSD).
FREE_KIB="$(df -Pk "$WORKDIR_PARENT" | tail -1 | awk '{print $4}')"
MIN_FREE_KIB=$(( CELLS * 48 + 2 * 1024 * 1024 ))  # 16 KiB/cell x 3 copies, plus 2 GiB floor
echo "drill: cells=$CELLS sample=$SAMPLE workdir=$WORKDIR"
echo "drill: free disk ${FREE_KIB} KiB, required at least ${MIN_FREE_KIB} KiB (16 KiB/cell x 3 copies + 2 GiB floor)"
if [ "$FREE_KIB" -lt "$MIN_FREE_KIB" ]; then
    echo "error: not enough free disk for $CELLS cells; refusing to start." >&2
    echo "       free a disk, pick a bigger --workdir filesystem, or lower --cells." >&2
    exit 1
fi

now_ns() { date +%s%N; }
elapsed_s() { # start_ns end_ns -> seconds with millisecond precision
    awk -v s="$1" -v e="$2" 'BEGIN{printf "%.3f", (e - s) / 1000000000}'
}
dir_bytes() { du -sb "$1" 2>/dev/null | awk '{print $1}'; }

SIEVE_BIN="${SIEVE_BIN:-$REPO_ROOT/target/release/sieve}"
DRILL_BIN="${DRILL_BIN:-$REPO_ROOT/target/release/examples/drill_cells}"

if [ "$SKIP_BUILD" -ne 1 ]; then
    echo "drill: building sieve + drill_cells (release)..."
    (cd "$REPO_ROOT" && cargo build --release -p sieveplate-ctl -p sieveplate-engine --example drill_cells)
fi
[ -x "$SIEVE_BIN" ] || { echo "error: sieve binary not found or not executable: $SIEVE_BIN (build first or drop --skip-build)" >&2; exit 1; }
[ -x "$DRILL_BIN" ] || { echo "error: drill_cells binary not found or not executable: $DRILL_BIN (build first or drop --skip-build)" >&2; exit 1; }

echo "== populate: $CELLS cells into $SRC"
T0="$(now_ns)"
"$DRILL_BIN" populate "$SRC" "$CELLS"
T1="$(now_ns)"
POPULATE_S="$(elapsed_s "$T0" "$T1")"
SRC_BYTES="$(dir_bytes "$SRC")"

echo "== backup (whole store, timed)"
T0="$(now_ns)"
"$SIEVE_BIN" store backup --root "$SRC" --destination "$BACKUP"
T1="$(now_ns)"
BACKUP_S="$(elapsed_s "$T0" "$T1")"
BACKUP_BYTES="$(dir_bytes "$BACKUP")"

echo "== backup verify"
T0="$(now_ns)"
"$SIEVE_BIN" store backup-verify --backup "$BACKUP"
T1="$(now_ns)"
BACKUP_VERIFY_S="$(elapsed_s "$T0" "$T1")"

echo "== restore into fresh empty directory (timed)"
T0="$(now_ns)"
"$SIEVE_BIN" store restore --backup "$BACKUP" --destination "$RESTORED"
T1="$(now_ns)"
RESTORE_S="$(elapsed_s "$T0" "$T1")"
RESTORED_BYTES="$(dir_bytes "$RESTORED")"

echo "== store verify on restored root"
T0="$(now_ns)"
"$SIEVE_BIN" store verify --root "$RESTORED"
T1="$(now_ns)"
VERIFY_S="$(elapsed_s "$T0" "$T1")"

echo "== reopen restored store, count cells, wake sample of $SAMPLE"
T0="$(now_ns)"
"$DRILL_BIN" verify "$RESTORED" "$CELLS" "$SAMPLE"
T1="$(now_ns)"
WAKE_VERIFY_S="$(elapsed_s "$T0" "$T1")"

cat <<EOF

== drill summary (cells=$CELLS, sample=$SAMPLE)
populate_s        $POPULATE_S
backup_s          $BACKUP_S
backup_verify_s   $BACKUP_VERIFY_S
restore_s         $RESTORE_S
store_verify_s    $VERIFY_S
wake_verify_s     $WAKE_VERIFY_S
source_bytes      $SRC_BYTES
backup_bytes      $BACKUP_BYTES
restored_bytes    $RESTORED_BYTES
bytes_per_cell    $(( SRC_BYTES / CELLS ))
result            PASS (backup verified, restore verified, cells counted, sample woke)
EOF
echo "drill: PASS. Cleaning up $WORKDIR on exit."

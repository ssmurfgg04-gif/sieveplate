#!/usr/bin/env python3
"""Limit hunt: two stages, disk cleared between every run.

Stage A (simultaneous): million_cells at doubling cell counts starting at
50M (50M, 100M, 200M, ...). Each rung gets a fresh store and the store is
deleted after the rung, so disk never accumulates across rungs.

Stage B (batch-and-clear): the runner invokes million_cells in batches,
deletes the batch store after each invocation, and counts cells
cumulatively toward --max-cumulative (default 1B). Disk stays bounded by
one batch store at a time.

Run both stages in one invocation with --stage both (Stage B then only
runs if Stage A passes everything), or split them across parallel
GitHub runners with --stage simultaneous (single rung via
--start/--max-cells) and --stage batch, which start at the same time
instead of waiting for each other.

Safety caps apply in both stages. A watchdog polls the probe process
every second and stops it gracefully, naming the bottleneck, when:

- disk: store size over --disk-cap-bytes (default 15 GiB) - emergency
  kill only; a live store cannot be deleted safely while the probe is
  writing to it, so clearing happens between runs, not mid-run.
- ram: probe RSS over --ram-soft-cap-bytes (default 90% of MemTotal)
- time: rung older than --rung-timeout-minutes, or Stage B older than
  --overall-timeout-minutes

Stale stores are cleared before the free-disk precheck, so leftovers from
a killed run never block the next rung. Results append to
<out>/results.jsonl, per-run logs land in <out>/<stage>-<n>/, and
<out>/summary.md is written at the end. Exit 0 means the hunt reached a
conclusion (limit found, or all stages passed). Exit 2 means the hunt
itself could not start (missing binary).
"""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

GIB = 1024 ** 3


def mem_total_bytes() -> int:
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemTotal:"):
            return int(line.split()[1]) * 1024
    return 16 * GIB


def rss_bytes(pid: int) -> int:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        pass
    return 0


def dir_size(path: Path) -> int:
    total = 0
    stack = [path]
    while stack:
        current = stack.pop()
        try:
            entries = list(os.scandir(current))
        except (FileNotFoundError, NotADirectoryError, PermissionError):
            try:
                total += current.stat().st_size
            except OSError:
                pass
            continue
        for entry in entries:
            try:
                if entry.is_dir(follow_symlinks=False):
                    stack.append(Path(entry.path))
                else:
                    total += entry.stat(follow_symlinks=False).st_size
            except OSError:
                continue
    return total


def kill_group(proc: subprocess.Popen, grace_s: float = 10.0) -> None:
    if proc.poll() is not None:
        return
    for sig in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(os.getpgid(proc.pid), sig)
        except (ProcessLookupError, PermissionError):
            break
        try:
            proc.wait(timeout=grace_s)
            return
        except subprocess.TimeoutExpired:
            continue


def clear_disk() -> int:
    """Delete every leftover probe store. Returns freed bytes (approx)."""
    base = Path(tempfile.gettempdir())
    freed = 0
    for stale in base.glob("sieve-mc-*"):
        freed += dir_size(stale)
        shutil.rmtree(stale, ignore_errors=True)
    return freed


def run_rung(args, n: int, out_dir: Path, stage: str, label: str,
             cumulative_before=None) -> dict:
    rung_dir = out_dir / label
    rung_dir.mkdir(parents=True, exist_ok=True)
    result = {
        "stage": stage,
        "label": label,
        "cells_target": n,
        "cumulative_before": cumulative_before,
        "cumulative_after": None,
        "mode": args.mode,
        "vats": args.vats,
        "passed": False,
        "bottleneck": None,
        "exit_code": None,
        "elapsed_s": 0.0,
        "peak_rss_bytes": 0,
        "peak_disk_bytes": 0,
        "disk_cap_bytes": args.disk_cap_bytes,
        "ram_soft_cap_bytes": args.ram_soft_cap_bytes,
        "rung_timeout_s": args.rung_timeout_minutes * 60,
        "disk_cleared_after": False,
        "probe": None,
    }

    base = Path(tempfile.gettempdir())
    result["disk_freed_before_bytes"] = clear_disk()
    free_disk = shutil.disk_usage(base).free
    result["free_disk_bytes_before"] = free_disk
    if free_disk < args.disk_cap_bytes + 2 * GIB:
        result["bottleneck"] = "runner_disk_low_before_rung"
        result["disk_cleared_after"] = True
        return result

    out_path = rung_dir / "out.json"
    err_path = rung_dir / "err.log"
    started = time.monotonic()
    with open(out_path, "w") as out_f, open(err_path, "w") as err_f:
        proc = subprocess.Popen(
            [str(args.bin), str(n), args.mode, str(args.vats)],
            stdout=out_f,
            stderr=err_f,
            start_new_session=True,
        )
    store_root = base / f"sieve-mc-{proc.pid}"
    bottleneck = None
    last_progress = 0.0
    tick = 0
    while True:
        rc = proc.poll()
        if rc is not None:
            result["exit_code"] = rc
            break
        tick += 1
        now = time.monotonic()
        peak_rss = rss_bytes(proc.pid)
        result["peak_rss_bytes"] = max(result["peak_rss_bytes"], peak_rss)
        if tick % 5 == 0:
            result["peak_disk_bytes"] = max(
                result["peak_disk_bytes"], dir_size(store_root)
            )
        if now - last_progress >= 30:
            last_progress = now
            print(
                f"  {label}: elapsed {now - started:6.0f}s "
                f"rss {result['peak_rss_bytes'] / GIB:5.2f} GiB "
                f"disk {result['peak_disk_bytes'] / GIB:5.2f} GiB",
                flush=True,
            )
        if args.ram_soft_cap_bytes and peak_rss > args.ram_soft_cap_bytes:
            bottleneck = "ram_soft_cap"
        elif tick % 5 == 0 and result["peak_disk_bytes"] > args.disk_cap_bytes:
            bottleneck = "disk_cap"
        elif now - started > args.rung_timeout_minutes * 60:
            bottleneck = "rung_timeout"
        if bottleneck is not None:
            result["bottleneck"] = bottleneck
            kill_group(proc)
            result["exit_code"] = proc.poll()
            break
        time.sleep(1.0)

    result["elapsed_s"] = round(time.monotonic() - started, 1)
    result["peak_disk_bytes"] = max(
        result["peak_disk_bytes"], dir_size(store_root)
    )

    if out_path.stat().st_size > 0:
        try:
            parsed = json.loads(out_path.read_text())
            keep = (
                "cells", "awake_bytes_per_cell", "asleep_bytes_per_cell",
                "create_us_per_cell", "evict_us_per_cell",
                "wake_us_per_cell", "wake_throughput_cells_per_s",
                "destroy_total_s", "store_bytes_all",
                "store_bytes_after_compact", "disk_bytes_per_cell",
                "event_log_records",
            )
            result["probe"] = {k: parsed.get(k) for k in keep if k in parsed}
        except (json.JSONDecodeError, OSError):
            result["probe"] = None

    if bottleneck is None:
        rc = result["exit_code"]
        if rc == 0:
            result["passed"] = True
        elif rc == -signal.SIGKILL:
            result["bottleneck"] = "ram_oom_kernel"
        elif rc is not None and rc < 0:
            result["bottleneck"] = f"signal_{-rc}"
        else:
            result["bottleneck"] = "probe_error"

    if cumulative_before is not None:
        result["cumulative_after"] = (
            cumulative_before + n if result["passed"] else cumulative_before
        )

    shutil.rmtree(store_root, ignore_errors=True)
    clear_disk()
    result["disk_cleared_after"] = True
    return result


def synthetic_timeout(label: str, cumulative: int, args) -> dict:
    return {
        "stage": "batch",
        "label": label,
        "cells_target": args.batch_cells,
        "cumulative_before": cumulative,
        "cumulative_after": cumulative,
        "mode": args.mode,
        "vats": args.vats,
        "passed": False,
        "bottleneck": "overall_timeout",
        "exit_code": None,
        "elapsed_s": 0.0,
        "peak_rss_bytes": 0,
        "peak_disk_bytes": 0,
        "disk_cap_bytes": args.disk_cap_bytes,
        "ram_soft_cap_bytes": args.ram_soft_cap_bytes,
        "rung_timeout_s": args.rung_timeout_minutes * 60,
        "disk_cleared_after": True,
        "probe": None,
    }


def write_summary(out_dir: Path, results: list, args) -> None:
    lines = [
        "# Limit hunt summary",
        "",
        f"- Binary: `{args.bin}`",
        f"- Stages run by this invocation: {args.stage}",
        f"- Stage A (simultaneous): start {args.start:,}, factor "
        f"{args.factor}, max {args.max_cells:,}, store cleared between rungs",
        f"- Stage B (batch-and-clear): batches of {args.batch_cells:,} cells, "
        f"store deleted after every batch, cumulative max "
        f"{args.max_cumulative:,}",
        f"- Disk safety cap: {args.disk_cap_bytes / GIB:.1f} GiB of store "
        f"per run (emergency kill; clearing happens between runs)",
        (f"- RAM soft cap: {args.ram_soft_cap_bytes / GIB:.1f} GiB ({args.ram_soft_fraction:.0%} of MemTotal)" if args.ram_soft_cap_bytes else "- RAM soft cap: disabled"),
        f"- Per-rung timeout: {args.rung_timeout_minutes} minutes; "
        f"Stage B overall timeout: {args.overall_timeout_minutes} minutes",
        "",
        "| Stage | Target cells | Cumulative | Passed | Bottleneck | "
        "Elapsed | Peak RSS | Peak disk | Exit |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for r in results:
        cum = r.get("cumulative_after")
        elapsed = r["elapsed_s"] if r["elapsed_s"] is not None else "-"
        lines.append(
            f"| {r['stage']} | {r['cells_target']:,} | "
            f"{cum if cum is not None else '-'} | {r['passed']} | "
            f"{r['bottleneck'] or '-'} | {elapsed}s | "
            f"{r['peak_rss_bytes'] / GIB:.2f} GiB | "
            f"{r['peak_disk_bytes'] / GIB:.2f} GiB | "
            f"{r['exit_code'] if r['exit_code'] is not None else '-'} |"
        )
    lines.append("")
    sim_failed = next(
        (r for r in results if r["stage"] == "simultaneous" and not r["passed"]),
        None,
    )
    batch_failed = next(
        (r for r in results if r["stage"] == "batch" and not r["passed"]), None
    )
    batch_done = [
        r for r in results if r["stage"] == "batch" and r["passed"]
    ]
    cumulative = sum(r["cells_target"] for r in batch_done)
    has_sim = any(r["stage"] == "simultaneous" for r in results)
    if sim_failed is not None:
        completed = "completed" if sim_failed.get("probe") else "no completion result (killed before finishing)"
        lines.append(
            f"Stage A stopped at target {sim_failed['cells_target']:,} "
            f"simultaneous cells: **{sim_failed['bottleneck']}** "
            f"after {sim_failed.get('elapsed_s', '?')}s "
            f"(peak RSS {sim_failed.get('peak_rss_bytes', 0) / GIB:.2f} GiB, "
            f"peak disk {sim_failed.get('peak_disk_bytes', 0) / GIB:.2f} GiB, "
            f"{completed})."
            + ("" if has_sim and args.stage == "batch" else
               " Stage B was not run by this invocation.")
        )
    elif batch_failed is not None:
        prefix = "Stage A passed every rung. " if has_sim else ""
        lines.append(
            f"{prefix}Stage B stopped at cumulative "
            f"{cumulative:,} cells: **{batch_failed['bottleneck']}**."
        )
    elif batch_done:
        prefix = "Both stages completed. " if has_sim else "Stage B completed. "
        lines.append(
            f"{prefix}Stage B processed {cumulative:,} "
            f"cumulative cells in batches. No limit found at or below "
            f"the tested maxima."
        )
    elif has_sim:
        lines.append("Stage A passed every rung in this invocation.")
    else:
        lines.append("No rung completed in this invocation.")
    lines.append(
        "\nNote: `disk_cap` and `ram_soft_cap` are safety caps chosen for "
        "this hunt, not physical runner limits. The physical limit sits "
        "at or above the cap that tripped. Stores are deleted between "
        "runs, so disk use is bounded by one run at a time."
    )
    (out_dir / "summary.md").write_text("\n".join(lines) + "\n")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--bin", required=True, help="Path to million_cells binary")
    ap.add_argument("--stage", default="both",
                    choices=["both", "simultaneous", "batch"],
                    help="Which stage to run. GitHub parallel jobs use "
                    "simultaneous (one rung) and batch (cumulative) separately")
    ap.add_argument("--start", type=int, default=50_000_000,
                    help="Stage A first rung (simultaneous cells)")
    ap.add_argument("--max-cells", type=int, default=1_600_000_000,
                    help="Stage A largest rung")
    ap.add_argument("--factor", type=float, default=2.0)
    ap.add_argument("--batch-cells", type=int, default=5_000_000,
                    help="Stage B batch size (simultaneous cells per batch)")
    ap.add_argument("--max-cumulative", type=int, default=1_000_000_000,
                    help="Stage B cumulative cell target")
    ap.add_argument("--mode", default="bulk", choices=["bulk", "single"])
    ap.add_argument("--vats", type=int, default=4)
    ap.add_argument("--disk-cap-gb", type=float, default=80.0,
                    help="Store size cap per run, in GiB (safety)")
    ap.add_argument("--disk-cap-bytes", type=int, default=None,
                    help="Store size cap per run, bytes (overrides --disk-cap-gb)")
    ap.add_argument("--ram-soft-fraction", type=float, default=0.0,
                    help="Fraction of MemTotal treated as the RAM soft cap (0 disables)")
    ap.add_argument("--ram-soft-cap-bytes", type=int, default=None,
                    help="RAM soft cap, bytes (overrides --ram-soft-fraction; 0 disables)")
    ap.add_argument("--rung-timeout-minutes", type=int, default=45)
    ap.add_argument("--overall-timeout-minutes", type=int, default=300,
                    help="Stage B overall wall-clock budget")
    ap.add_argument("--out", default="hunt-results")
    args = ap.parse_args()

    args.bin = Path(args.bin).resolve()
    if not args.bin.exists():
        print(f"binary not found: {args.bin}", file=sys.stderr)
        return 2
    args.disk_cap_bytes = (
        args.disk_cap_bytes
        if args.disk_cap_bytes is not None
        else int(args.disk_cap_gb * GIB)
    )
    if args.ram_soft_cap_bytes is None:
        if args.ram_soft_fraction and args.ram_soft_fraction > 0:
            args.ram_soft_cap_bytes = int(args.ram_soft_fraction * mem_total_bytes())
        else:
            args.ram_soft_cap_bytes = 0
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    jsonl_path = out_dir / "results.jsonl"

    print(
        f"limit hunt: stage={args.stage} stageA start={args.start:,} max={args.max_cells:,} "
        f"factor={args.factor}; stageB batch={args.batch_cells:,} "
        f"max_cumulative={args.max_cumulative:,}; mode={args.mode} "
        f"vats={args.vats} disk_cap={args.disk_cap_bytes / GIB:.1f} GiB "
        (f"ram_soft_cap={args.ram_soft_cap_bytes / GIB:.1f} GiB " if args.ram_soft_cap_bytes else "ram_soft_cap=disabled ")
        f"rung_timeout={args.rung_timeout_minutes}m "
        f"overall_timeout={args.overall_timeout_minutes}m",
        flush=True,
    )

    results = []

    def record(result: dict) -> None:
        results.append(result)
        line = json.dumps(result)
        with open(jsonl_path, "a") as f:
            f.write(line + "\n")
        print(f"RESULT {line}", flush=True)
        flag = "PASS" if result["passed"] else f"STOP ({result['bottleneck']})"
        cum = result.get("cumulative_after")
        cum_txt = f" cumulative={cum:,}" if cum is not None else ""
        print(
            f"{result['label']}: {flag}{cum_txt} "
            f"elapsed={result['elapsed_s']}s "
            f"peak_rss={result['peak_rss_bytes'] / GIB:.2f} GiB "
            f"peak_disk={result['peak_disk_bytes'] / GIB:.2f} GiB "
            f"exit={result['exit_code']}",
            flush=True,
        )

    hunt_started = time.monotonic()

    stage_b_blocked = False
    if args.stage in ("both", "simultaneous"):
        n = args.start
        while n <= args.max_cells:
            print(f"stage A rung {n:,} simultaneous cells...", flush=True)
            result = run_rung(args, n, out_dir, "simultaneous", f"sim-{n}")
            record(result)
            if not result["passed"]:
                stage_b_blocked = True
                break
            nxt = int(n * args.factor)
            if nxt <= n:
                break
            n = nxt

    if not stage_b_blocked and args.stage in ("both", "batch"):
        cumulative = 0
        index = 0
        overall_deadline = hunt_started + args.overall_timeout_minutes * 60
        while cumulative < args.max_cumulative:
            if time.monotonic() > overall_deadline:
                record(synthetic_timeout(f"batch-{index + 1:04d}", cumulative, args))
                break
            index += 1
            batch_n = min(args.batch_cells, args.max_cumulative - cumulative)
            label = f"batch-{index:04d}-{batch_n}"
            print(
                f"stage B {label}: cumulative {cumulative:,} + {batch_n:,}",
                flush=True,
            )
            result = run_rung(
                args, batch_n, out_dir, "batch", label,
                cumulative_before=cumulative,
            )
            record(result)
            if not result["passed"]:
                break
            cumulative = result["cumulative_after"]

    write_summary(out_dir, results, args)
    print(f"summary written to {out_dir / 'summary.md'}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

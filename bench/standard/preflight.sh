#!/usr/bin/env bash
# Bench preflight stamp: everything that silently moves benchmark numbers.
# Writes JSON to $1 (default preflight.json); every result row is joined
# with this stamp by summarize.py.
out=${1:-preflight.json}
gov=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo "n/a (no cpufreq: VM)")
thp=$(sed -n 's/.*\[\(.*\)\].*/\1/p' /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null || echo "?")
cpu=$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | sed 's/^ //')
free_gb=$(df -P --block-size=1G "${TMPDIR:-/tmp}" | awk 'NR==2{print $4}')
read -r l1 l5 l15 _ < /proc/loadavg
mem=$(awk '/MemAvailable/{printf "%.1f", $2/1048576}' /proc/meminfo)
cat > "$out" <<J
{"ts":"$(date -u +%FT%TZ)","cpu_model":"$cpu","cores":$(nproc),"governor":"$gov","thp":"$thp",
 "free_disk_gb":$free_gb,"mem_available_gb":$mem,"load1":$l1,"load5":$l5,"load15":$l15,
 "kernel":"$(uname -r)","sha":"${GITHUB_SHA:-$(git rev-parse HEAD 2>/dev/null)}"}
J
cat "$out"

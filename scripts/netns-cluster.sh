#!/usr/bin/env bash
# Simulated multi-host network on ONE Linux machine (needs root).
#
# Every node gets its own network namespace sv<i> with its own IP
# 10.77.0.<10+i>, joined to a bridge sv-br (10.77.0.1, the root namespace,
# where object stores and the test driver run). Optional netem shaping on
# every node's egress makes links behave like a LAN or WAN. Partitions are
# SILENT (iptables DROP: no RST, no ICMP), as on a real network fault.
#
#   netns-cluster.sh up <n> [delay_ms] [jitter_ms] [loss_pct]
#   netns-cluster.sh cut <i>        # node i loses all traffic
#   netns-cluster.sh cutbucket <i>  # node i loses only the object stores
#   netns-cluster.sh heal <i>
#   netns-cluster.sh down
#
# With delay D, a node-to-node round trip carries 2D (D on each sender's
# egress) and a node-to-bucket round trip D.
set -euo pipefail
BR=sv-br
STORE_PORTS=${STORE_PORTS:-9000,9101,9102,9103}

ip_of() { echo "10.77.0.$((10 + $1))"; }

up() {
  local n=$1 delay=${2:-0} jitter=${3:-0} loss=${4:-0}
  ip link add "$BR" type bridge 2>/dev/null || true
  ip addr add 10.77.0.1/24 dev "$BR" 2>/dev/null || true
  ip link set "$BR" up
  # Docker leaves FORWARD at DROP; with br_netfilter that also hits bridged
  # frames. Let the bridge forward.
  iptables -C FORWARD -i "$BR" -o "$BR" -j ACCEPT 2>/dev/null || iptables -I FORWARD 1 -i "$BR" -o "$BR" -j ACCEPT
  sysctl -qw net.bridge.bridge-nf-call-iptables=0 2>/dev/null || true
  for i in $(seq 0 $((n - 1))); do
    ip netns add "sv$i"
    ip link add "svh$i" type veth peer name "svn$i"
    ip link set "svh$i" master "$BR" up
    ip link set "svn$i" netns "sv$i"
    ip -n "sv$i" addr add "$(ip_of "$i")/24" dev "svn$i"
    ip -n "sv$i" link set lo up
    ip -n "sv$i" link set "svn$i" up
    ip -n "sv$i" route add default via 10.77.0.1
    if [ "$delay" != 0 ] || [ "$loss" != 0 ]; then
      local args="delay ${delay}ms"
      [ "$jitter" != 0 ] && args="$args ${jitter}ms distribution normal"
      [ "$loss" != 0 ] && args="$args loss ${loss}%"
      # shellcheck disable=SC2086
      ip netns exec "sv$i" tc qdisc add dev "svn$i" root netem $args limit 100000
    fi
  done
  if command -v ping > /dev/null; then
    for i in $(seq 0 $((n - 1))); do
      ping -c1 -W2 "$(ip_of "$i")" > /dev/null
    done
  fi
  echo "netns cluster up: $n nodes, delay=${delay}ms jitter=${jitter}ms loss=${loss}%"
}

cut() {
  ip netns exec "sv$1" iptables -I INPUT 1 ! -i lo -j DROP
  ip netns exec "sv$1" iptables -I OUTPUT 1 ! -o lo -j DROP
}

cutbucket() {
  ip netns exec "sv$1" iptables -I OUTPUT 1 -p tcp -m multiport --dports "$STORE_PORTS" -j DROP
}

heal() {
  ip netns exec "sv$1" iptables -F INPUT
  ip netns exec "sv$1" iptables -F OUTPUT
}

down() {
  for ns in $(ip netns list | awk '{print $1}' | grep '^sv[0-9]'); do ip netns del "$ns"; done
  ip link del "$BR" 2>/dev/null || true
}

cmd=${1:?usage: up|cut|cutbucket|heal|down}
shift
"$cmd" "$@"

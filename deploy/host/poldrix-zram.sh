#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
# Compressed swap in memory (zram): what programs hold but don't touch is kept at about a third of its size, so a full
# server slows down a little instead of the kernel stopping someone's run. Nothing is written to disk. Installed by
# scripts/install-zram.sh as poldrix-zram.service (at boot, before Docker).
#   poldrix-zram.sh start | stop | status
# Half the memory, 8 GB at most; a zram swap that's there already (the distribution's own) is left alone.
set -eu
STATE=${POLDRIX_ZRAM_STATE:-/run/poldrix-zram}
SWAPS=${POLDRIX_ZRAM_SWAPS:-/proc/swaps}
MEMINFO=${POLDRIX_ZRAM_MEMINFO:-/proc/meminfo}

size_mb() { awk '/^MemTotal:/ {m = int($2 / 2048); print (m > 8192 ? 8192 : m)}' "$MEMINFO"; }
on() { grep -q '^/dev/zram' "$SWAPS"; }

case "${1:-}" in
  start)
    if on; then echo "compressed swap is on already"; exit 0; fi
    modprobe zram || { echo "this kernel has no zram module (Ubuntu: apt install linux-modules-extra-$(uname -r))" >&2; exit 1; }
    mb=$(size_mb)
    dev=$(zramctl --find --size "${mb}M" --algorithm zstd 2>/dev/null) || dev=$(zramctl --find --size "${mb}M")
    mkswap "$dev" >/dev/null
    swapon --priority 100 "$dev"              # (ahead of a swap file or partition, which is far slower)
    # swap this fast is worth using early, one page at a time; the values from before come back with stop
    : > "$STATE"
    echo "dev $dev" >> "$STATE"
    for kv in vm.swappiness=100 vm.page-cluster=0 vm.watermark_scale_factor=50; do
      echo "sysctl ${kv%%=*}=$(sysctl -n "${kv%%=*}")" >> "$STATE"
      sysctl -q "$kv"
    done
    echo "compressed swap: ${mb} MB on $dev" ;;
  stop)
    [ -f "$STATE" ] || { echo "not started by this script"; exit 0; }
    dev=$(sed -n 's/^dev //p' "$STATE")
    swapoff "$dev"
    zramctl --reset "$dev"
    sed -n 's/^sysctl //p' "$STATE" | while read -r kv; do sysctl -q "$kv"; done
    rm -f "$STATE"
    echo "compressed swap: off" ;;
  status)
    on ;;
  *) sed -n '6,7p' "$0"; exit 2 ;;
esac

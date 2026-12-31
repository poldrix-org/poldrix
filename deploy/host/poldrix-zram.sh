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
settle() { udevadm settle --timeout=10 2>/dev/null || true; }
# udev looks at a device that's new or changed, and while it does the device is busy (at boot this failed one time in
# two): wait for it, and try for about 20 seconds
retry() { n=0; until "$@"; do n=$((n + 1)); [ $n -lt 100 ] || return 1; sleep 0.2; settle; done; }
reset() { { echo 1 > "/sys/block/$1/reset"; } 2>/dev/null; }     # (zramctl's fails when it's done twice)
on() { grep -q '^/dev/zram' "$SWAPS"; }

case "${1:-}" in
  start)
    if on; then echo "compressed swap is on already"; exit 0; fi
    modprobe zram || { echo "this kernel has no zram module (Ubuntu: apt install linux-modules-extra-$(uname -r))" >&2; exit 1; }
    mb=$(size_mb)
    settle
    alg=zstd; grep -qs zstd /sys/block/zram0/comp_algorithm || alg=lzo-rle
    dev=$(retry zramctl --find --size "${mb}M" --algorithm "$alg" 2>/dev/null) || { echo "no zram device to be had (zramctl)" >&2; exit 1; }
    settle
    retry mkswap "$dev" >/dev/null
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
    settle
    retry reset "${dev#/dev/}"
    sed -n 's/^sysctl //p' "$STATE" | while read -r kv; do sysctl -q "$kv"; done
    rm -f "$STATE"
    echo "compressed swap: off" ;;
  status)
    on ;;
  *) sed -n '6,7p' "$0"; exit 2 ;;
esac

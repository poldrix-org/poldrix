#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Compressed swap in memory (scripts/install-zram.sh), which setup adds since 2027.01.0: for servers set up before.
# The platform runs without it, so a server that can't have it is told so and the upgrade goes on.
set -euo pipefail
cd "$(dirname "$0")/.."
SWAPS=${POLDRIX_ZRAM_SWAPS:-/proc/swaps}
case "${1:-}" in
  needed)
    [ ! -e .poldrix/no-zram ] || exit 1                                     # (taken out with install-zram.sh --remove)
    command -v systemctl >/dev/null || exit 1
    if systemd-detect-virt --quiet --container 2>/dev/null; then exit 1; fi # (a container's swap is its host's)
    if grep -q '^/dev/zram' "$SWAPS"; then exit 1; fi ;;
  before)                                                                   # (before the start, which needs the most memory)
    POLDRIX_HOST='' POLDRIX_SITE='' scripts/install-zram.sh ||
      echo "  no compressed swap: the upgrade goes on without it (scripts/install-zram.sh tries again)" ;;
  after)                                                                    # (still needed, so it didn't work before)
    echo "  compressed swap isn't in place: scripts/install-zram.sh says why (docs/operate.md)" ;;
  *) sed -n '3,4p' "$0"; exit 2 ;;
esac

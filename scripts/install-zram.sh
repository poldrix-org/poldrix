#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Compressed swap in memory on the stack's host (deploy/host/poldrix-zram.*): now and at every boot.
#   scripts/install-zram.sh            # install + start
#   scripts/install-zram.sh --remove   # off, and out again
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib/site.sh
case "${1:-}" in
  --remove)
    on_host 'sudo systemctl disable --now poldrix-zram.service 2>/dev/null || true
      sudo rm -f /etc/systemd/system/poldrix-zram.service /usr/local/sbin/poldrix-zram.sh
      sudo systemctl daemon-reload; echo removed'
    mkdir -p .poldrix && touch .poldrix/no-zram      # (an upgrade doesn't put it back)
    exit ;;
  "") ;;
  *) sed -n '3,5p' "$0"; exit 2 ;;
esac
rm -f .poldrix/no-zram
NEW=$(new_dir_on_host)
to_host deploy/host/poldrix-zram.sh deploy/host/poldrix-zram.service "$NEW/"
on_host "NEW=$NEW"'; set -e
  trap "rm -rf $NEW" EXIT
  if systemd-detect-virt --quiet --container; then echo "a container has no swap of its own: set it up on its host"; exit 1; fi
  # (some cloud kernels keep the module in a package of its own)
  if ! sudo modprobe zram 2>/dev/null && command -v apt-get >/dev/null; then
    sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq "linux-modules-extra-$(uname -r)" >/dev/null || true
  fi
  sudo install -m 755 $NEW/poldrix-zram.sh /usr/local/sbin/poldrix-zram.sh
  sudo install -m 644 $NEW/poldrix-zram.service /etc/systemd/system/
  sudo systemctl daemon-reload && sudo systemctl enable poldrix-zram.service >/dev/null 2>&1
  sudo systemctl start poldrix-zram.service || { sudo journalctl -u poldrix-zram.service -n 3 -o cat; exit 1; }
  awk "/^.dev.zram/ {printf \"compressed swap: %.1f GB on %s\\n\", \$3 / 1048576, \$1}" /proc/swaps'

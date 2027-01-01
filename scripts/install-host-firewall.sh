#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Install / update the user-code firewall on the stack's host (deploy/host/poldrix-egress.*).
#   scripts/install-host-firewall.sh            # install + apply
#   scripts/install-host-firewall.sh --remove   # take it out again (rules and unit)
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib/site.sh
if [ "${1:-}" = --remove ]; then
  on_host 'sudo systemctl disable --now poldrix-egress.path 2>/dev/null || true
    sudo systemctl disable --now poldrix-egress.service 2>/dev/null || true
    sudo systemctl disable --now poldrix-egress-helper.service 2>/dev/null || true
    sudo nft delete table inet poldrix_egress 2>/dev/null || true
    for b in poldrix-nb poldrix-pl; do
      sudo iptables -D DOCKER-USER -i $b -j POLDRIX-EGRESS 2>/dev/null || true
      sudo iptables -D INPUT -i $b -j POLDRIX-HOST 2>/dev/null || true
      sudo ip6tables -D DOCKER-USER -i $b -j REJECT 2>/dev/null || true
      sudo ip6tables -D INPUT -i $b -j REJECT 2>/dev/null || true
    done
    sudo iptables -F POLDRIX-EGRESS 2>/dev/null; sudo iptables -X POLDRIX-EGRESS 2>/dev/null
    sudo iptables -F POLDRIX-HOST 2>/dev/null; sudo iptables -X POLDRIX-HOST 2>/dev/null
    sudo rm -f /etc/systemd/system/poldrix-egress.service /etc/systemd/system/poldrix-egress.path /etc/systemd/system/poldrix-egress-reload.service /etc/systemd/system/poldrix-egress-helper.service /usr/local/sbin/poldrix-egress.sh /usr/local/sbin/poldrix-egress-helper.py
    sudo systemctl daemon-reload; echo removed'
  exit
fi
# (a host that got poldrix-egress-helper from a build before 2027.01 loses it: nothing used it)
NEW=$(new_dir_on_host)
to_host deploy/host/poldrix-egress.sh deploy/host/poldrix-egress.service deploy/host/poldrix-egress.path deploy/host/poldrix-egress-reload.service "$NEW/"
on_host "NEW=$NEW"'; trap "rm -rf $NEW" EXIT
  if [ -e /etc/systemd/system/poldrix-egress-helper.service ]; then
    sudo systemctl disable --now poldrix-egress-helper.service >/dev/null 2>&1 || true
    sudo nft delete table inet poldrix_egress 2>/dev/null || true
    sudo rm -f /etc/systemd/system/poldrix-egress-helper.service /usr/local/sbin/poldrix-egress-helper.py
  fi
  sudo install -m 755 $NEW/poldrix-egress.sh /usr/local/sbin/poldrix-egress.sh
  sudo install -m 644 $NEW/poldrix-egress.service $NEW/poldrix-egress.path $NEW/poldrix-egress-reload.service /etc/systemd/system/
  sudo systemctl daemon-reload && sudo systemctl enable poldrix-egress.service >/dev/null 2>&1
  sudo systemctl enable --now poldrix-egress.path >/dev/null 2>&1
  sudo systemctl restart poldrix-egress.service && sudo journalctl -u poldrix-egress.service -n 1 -o cat'

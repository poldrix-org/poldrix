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
# (poldrix-egress-helper.py isn't installed: nothing uses it yet, see its description. A host that got it earlier loses it.)
to_host deploy/host/poldrix-egress.sh deploy/host/poldrix-egress.service deploy/host/poldrix-egress.path deploy/host/poldrix-egress-reload.service /tmp/
on_host 'if [ -e /etc/systemd/system/poldrix-egress-helper.service ]; then
    sudo systemctl disable --now poldrix-egress-helper.service >/dev/null 2>&1 || true
    sudo nft delete table inet poldrix_egress 2>/dev/null || true
    sudo rm -f /etc/systemd/system/poldrix-egress-helper.service /usr/local/sbin/poldrix-egress-helper.py
  fi
  sudo install -m 755 /tmp/poldrix-egress.sh /usr/local/sbin/poldrix-egress.sh
  sudo install -m 644 /tmp/poldrix-egress.service /tmp/poldrix-egress.path /tmp/poldrix-egress-reload.service /etc/systemd/system/
  sudo systemctl daemon-reload && sudo systemctl enable poldrix-egress.service >/dev/null 2>&1
  sudo systemctl enable --now poldrix-egress.path >/dev/null 2>&1
  sudo systemctl restart poldrix-egress.service && sudo journalctl -u poldrix-egress.service -n 1 -o cat'

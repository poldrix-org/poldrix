#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# The whole end-to-end suite every night on a test site (scripts/nightly-e2e.py), as a systemd timer on this machine.
#   scripts/install-nightly-e2e.sh ["03:00:00 Europe/Amsterdam"]      # systemd's OnCalendar after the date; default 03:00 here
#   scripts/install-nightly-e2e.sh --remove
set -euo pipefail
cd "$(dirname "$0")/.."
if [ "${1:-}" = --remove ]; then
  sudo systemctl disable --now poldrix-nightly-e2e.timer 2>/dev/null || true
  sudo rm -f /etc/systemd/system/poldrix-nightly-e2e.timer /etc/systemd/system/poldrix-nightly-e2e.service
  sudo systemctl daemon-reload
  echo "removed"
  exit 0
fi
grep -q '^POLDRIX_TEST_SITE=1' .env || { echo "not a test site (./poldrix setup --test-site): the suite restarts Studio and switches features off" >&2; exit 2; }
command -v uv >/dev/null || [ -x "$HOME/.local/bin/uv" ] || { echo "install uv first (https://docs.astral.sh/uv/)" >&2; exit 2; }
when="*-*-* ${1:-03:00:00}"
systemd-analyze calendar "$when" >/dev/null || { echo "systemd doesn't know that time: $when" >&2; exit 2; }
sudo tee /etc/systemd/system/poldrix-nightly-e2e.service >/dev/null <<UNIT
[Unit]
Description=poldrix: the end-to-end suite (scripts/nightly-e2e.py)
After=docker.service

[Service]
Type=oneshot
User=$(id -un)
WorkingDirectory=$PWD
ExecStart=/usr/bin/python3 -u $PWD/scripts/nightly-e2e.py
TimeoutStartSec=5h
Nice=5
UNIT
sudo tee /etc/systemd/system/poldrix-nightly-e2e.timer >/dev/null <<UNIT
[Unit]
Description=poldrix: the end-to-end suite every night

[Timer]
OnCalendar=$when

[Install]
WantedBy=timers.target
UNIT
sudo systemctl daemon-reload
sudo systemctl enable --now poldrix-nightly-e2e.timer
systemctl list-timers poldrix-nightly-e2e.timer --no-pager | head -2

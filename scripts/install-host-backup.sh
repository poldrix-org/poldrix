#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Install / update the backups on the stack's host (deploy/host/poldrix-backup.*, docs/backup.md). Two ways:
#
# Push (BACKUP_TARGET in .env; the repository on the stack's host itself, as ./poldrix setup installs it): restic, the
#   script, poldrix-backup.timer (BACKUP_SCHEDULE: hourly or daily) and the freshness check. ./poldrix backups setup
#   asks the settings and runs this.
#     sudo scripts/install-host-backup.sh
# Pull (NAS_IP in the site's settings: a backup server logs in and fetches; set up by a site: deploy/sites/<site>/): the script, a
#   `poldrixbackup` user whose key can only run it, only from NAS_IP, and the freshness check. BACKUP_AGE_PUB: the age
#   public key the secrets in the backups are encrypted to.
#     scripts/install-host-backup.sh "<the backup server's public key>"   # first time
#     scripts/install-host-backup.sh                                      # update the script and units
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib/site.sh
target=$(sed -n 's/^BACKUP_TARGET=//p' .env 2>/dev/null | tail -1)

if [ -z "${NAS_IP:-}" ]; then
  # ── push ──
  [ -n "$target" ] || { echo "no BACKUP_TARGET in .env (./poldrix backups setup), and no NAS_IP for a pull" >&2; exit 2; }
  [ -z "$POLDRIX_HOST" ] || { echo "push backups read this repository's .env on the host itself: run this there (POLDRIX_HOST=$POLDRIX_HOST)" >&2; exit 2; }
  [ "$(id -u)" = 0 ] || exec sudo "$PWD/scripts/install-host-backup.sh" "$@"
  schedule=$(sed -n 's/^BACKUP_SCHEDULE=//p' .env | tail -1); schedule=${schedule:-hourly}
  case "$schedule" in
    hourly) cal='*-*-* *:05:00' ;;
    daily) cal='*-*-* 01:30:00' ;;                       # (before the nightly table maintenance at 02:00)
    *) echo "BACKUP_SCHEDULE=$schedule: hourly or daily" >&2; exit 2 ;;
  esac
  if ! command -v restic >/dev/null; then
    command -v apt-get >/dev/null || { echo "install restic (https://restic.net) first" >&2; exit 2; }
    DEBIAN_FRONTEND=noninteractive apt-get install -y -qq restic >/dev/null
  fi
  install -m 755 deploy/host/poldrix-backup.sh /usr/local/sbin/poldrix-backup
  install -m 644 deploy/host/poldrix-backup-check.service deploy/host/poldrix-backup-check.timer deploy/host/poldrix-backup.service /etc/systemd/system/
  sed "s|^OnCalendar=.*|OnCalendar=$cal|" deploy/host/poldrix-backup.timer > /etc/systemd/system/poldrix-backup.timer
  install -d -m 755 /etc/poldrix-backup
  echo "$PWD" > /etc/poldrix-backup/repo-dir
  install -d -m 700 /var/backups/poldrix
  # the SeaweedFS mirror (the seaweed-backup service, user 1000) writes here; Docker made it root's if it came first
  install -d -m 700 -o 1000 -g 1000 /var/backups/poldrix/seaweed
  chown 1000:1000 /var/backups/poldrix/seaweed
  docker restart poldrix-seaweed-backup-1 >/dev/null 2>&1 || true
  systemctl daemon-reload
  systemctl enable --now poldrix-backup.timer poldrix-backup-check.timer >/dev/null 2>&1
  echo "installed: $schedule backups to $target ($(restic version | cut -d' ' -f2)); first one: sudo poldrix-backup run"
  exit 0
fi

# ── pull ──
KEY=${1:-}
# one public key on one line: it becomes a line of the backup user's authorized_keys
[ -z "$KEY" ] || [[ $KEY =~ ^[a-z0-9@.-]+\ [A-Za-z0-9+/=]+(\ [^[:cntrl:]]*)?$ ]] ||
  { echo "the backup server's key: one SSH public key on one line (ssh-ed25519 AAAA... comment)" >&2; exit 2; }
AGE_PUB=${BACKUP_AGE_PUB:?BACKUP_AGE_PUB: the age public key of the backups (site.env)}
to_host deploy/host/poldrix-backup.sh deploy/host/poldrix-backup-check.service deploy/host/poldrix-backup-check.timer /tmp/
to_host "$AGE_PUB" /tmp/backup-age.pub
# (%q: the key's comment may hold any character, and the host's shell reads these as words, not as code)
on_host "$(printf 'KEY=%q NAS_IP=%q' "$KEY" "$NAS_IP") bash -s" <<'REMOTE'
set -euo pipefail
sudo install -m 755 /tmp/poldrix-backup.sh /usr/local/sbin/poldrix-backup
sudo install -m 644 /tmp/poldrix-backup-check.service /tmp/poldrix-backup-check.timer /etc/systemd/system/
sudo install -d -m 700 /var/backups/poldrix
# secrets in the backups are encrypted to the platform owner's age key: only its public half is here (docs/backup.md)
command -v age >/dev/null || sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq age >/dev/null
sudo install -d -m 755 /etc/poldrix-backup && sudo install -m 644 /tmp/backup-age.pub /etc/poldrix-backup/age.pub
id poldrixbackup >/dev/null 2>&1 || sudo useradd --system --create-home --shell /bin/bash poldrixbackup
echo 'poldrixbackup ALL=(root) NOPASSWD: /usr/local/sbin/poldrix-backup *' | sudo tee /etc/sudoers.d/poldrix-backup >/dev/null
sudo chmod 440 /etc/sudoers.d/poldrix-backup && sudo visudo -cf /etc/sudoers.d/poldrix-backup >/dev/null
if [ -n "$KEY" ]; then
  sudo install -d -m 700 -o poldrixbackup -g poldrixbackup ~poldrixbackup/.ssh
  echo "restrict,from=\"$NAS_IP\",command=\"sudo /usr/local/sbin/poldrix-backup \\\"\$SSH_ORIGINAL_COMMAND\\\"\" $KEY" |
    sudo tee ~poldrixbackup/.ssh/authorized_keys >/dev/null
  sudo chown poldrixbackup:poldrixbackup ~poldrixbackup/.ssh/authorized_keys && sudo chmod 600 ~poldrixbackup/.ssh/authorized_keys
fi
sudo systemctl daemon-reload && sudo systemctl enable --now poldrix-backup-check.timer >/dev/null 2>&1
rm -f /tmp/poldrix-backup.sh /tmp/poldrix-backup-check.service /tmp/poldrix-backup-check.timer /tmp/backup-age.pub
echo "installed; authorized key: $(sudo test -s ~poldrixbackup/.ssh/authorized_keys && echo yes || echo 'none yet')"
REMOTE

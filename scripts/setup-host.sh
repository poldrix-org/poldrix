#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Prepare a fresh Ubuntu host for the Poldrix stack: Docker CE from Docker's repository, the few tools the scripts use
# and, on a site deployed through Portainer (POLDRIX_DEPLOY=portainer), the Portainer agent.
#   scripts/setup-host.sh                    # the site's host (scripts/lib/site.sh), or this machine
#   scripts/setup-host.sh --auto-updates     # also: security updates every night, and a reboot at 04:30 when one needs it
#   POLDRIX_HOST=me@10.0.0.9 scripts/setup-host.sh
# Then the restore (docs/backup.md), the host firewall and the backup endpoint.
set -euo pipefail
AUTO=
case "${1:-}" in
  --auto-updates) AUTO=1 ;;
  "") ;;
  *) sed -n '3,8p' "$0"; exit 2 ;;
esac
. "$(dirname "$0")/lib/site.sh"
AGENT=portainer/agent:2.45.4@sha256:481254e877ca278b8d6e4ffd37e352ee221fbf712dfb4635edf93c6378ae8c35
t0=$(date +%s)
# The Portainer agent holds the Docker socket and the host's /: one without AGENT_SECRET pairs with the first Portainer
# server that reaches it after each start. The secret (the one your Portainer server runs with, site.env's
# PORTAINER_AGENT_SECRET) goes to the host in a root-only file, never on a command line; PORTAINER_AGENT_ADDR (the host's
# address on the network the Portainer server is on) keeps the port off the others (a published port skips ufw).
AGENT_ADDR=${PORTAINER_AGENT_ADDR:-}
if [ "$POLDRIX_DEPLOY" = portainer ]; then
  [ -n "${PORTAINER_AGENT_SECRET:-}" ] || { echo "POLDRIX_DEPLOY=portainer needs PORTAINER_AGENT_SECRET in the site's site.env: the AGENT_SECRET your Portainer server runs with" >&2; exit 1; }
  [[ -z $AGENT_ADDR || $AGENT_ADDR =~ ^[0-9.]+$|^\[[0-9a-fA-F:]+\]$ ]] || { echo "PORTAINER_AGENT_ADDR=$AGENT_ADDR: an IPv4 address, or [an IPv6 one]" >&2; exit 1; }
  printf 'AGENT_SECRET=%s\n' "$PORTAINER_AGENT_SECRET" | on_host "sudo install -D -m 600 /dev/stdin /etc/poldrix/portainer-agent.env"
fi
on_host "AGENT='$AGENT' AGENT_ADDR='$AGENT_ADDR' DEPLOY='$POLDRIX_DEPLOY' AUTO='$AUTO' bash -s" <<'REMOTE'
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
echo "── packages"
sudo apt-get update -qq
sudo apt-get install -y -qq ca-certificates curl gnupg jq rsync python3 age >/dev/null
# (age: deploy.py encrypts the stack env for the backups on the host, from the first deploy on)
case "$(systemd-detect-virt 2>/dev/null || true)" in
  kvm|qemu)   # a VM on KVM (Proxmox, OpenStack, most clouds): its host sees its address and can shut it down cleanly
    sudo apt-get install -y -qq qemu-guest-agent >/dev/null
    sudo systemctl enable --now --no-block qemu-guest-agent >/dev/null 2>&1 || true ;;   # (--no-block: without the VM's agent device it would wait 90 s)
esac
if ! command -v docker >/dev/null; then
  echo "── Docker CE"
  sudo install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor --yes -o /etc/apt/keyrings/docker.gpg
  sudo chmod a+r /etc/apt/keyrings/docker.gpg
  . /etc/os-release
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu $VERSION_CODENAME stable" |
    sudo tee /etc/apt/sources.list.d/docker.list >/dev/null
  sudo apt-get update -qq
  sudo apt-get install -y -qq docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin >/dev/null
fi
sudo usermod -aG docker "${SUDO_USER:-$USER}"
sudo systemctl enable --now docker >/dev/null
sudo install -d -m 700 /var/backups/poldrix && sudo install -d -m 700 -o 1000 -g 1000 /var/backups/poldrix/seaweed   # mirror (image user 1000)
if [ -z "$AUTO" ]; then
  echo "── OS updates: yours to run (scripts/setup-host.sh --auto-updates: security updates nightly, a reboot at 04:30 when needed)"
else
echo "── OS patching"
# Ubuntu security updates every night (unattended-upgrades, installed at 03:30); a reboot when
# one needs it (kernel, libc) at 04:30, clear of the hourly backups; the stack comes back by
# itself (restart policies). Docker's own packages are held back: a Docker update restarts
# every container, so that's a deliberate step (docs/operate.md).
sudo apt-get install -y -qq unattended-upgrades >/dev/null
sudo tee /etc/apt/apt.conf.d/20auto-upgrades >/dev/null <<'APT'
APT::Periodic::Update-Package-Lists "1";
APT::Periodic::Download-Upgradeable-Packages "1";
APT::Periodic::Unattended-Upgrade "1";
APT::Periodic::AutocleanInterval "7";
APT
sudo tee /etc/apt/apt.conf.d/52poldrix-upgrades >/dev/null <<'APT'
// poldrix (scripts/setup-host.sh): security updates only, Docker held back, reboot at 04:30
Unattended-Upgrade::Allowed-Origins {
        "${distro_id}:${distro_codename}-security";
        "${distro_id}ESMApps:${distro_codename}-apps-security";
        "${distro_id}ESM:${distro_codename}-infra-security";
};
Unattended-Upgrade::Package-Blacklist {
        "docker-ce"; "docker-ce-cli"; "docker-ce-rootless-extras"; "containerd.io";
        "docker-buildx-plugin"; "docker-compose-plugin"; "docker-model-plugin";
};
Unattended-Upgrade::Remove-Unused-Kernel-Packages "true";
Unattended-Upgrade::Remove-Unused-Dependencies "true";
Unattended-Upgrade::Automatic-Reboot "true";
Unattended-Upgrade::Automatic-Reboot-WithUsers "true";
Unattended-Upgrade::Automatic-Reboot-Time "04:30";
APT
sudo mkdir -p /etc/systemd/system/apt-daily-upgrade.timer.d
printf '[Timer]\nOnCalendar=\nOnCalendar=*-*-* 03:30\nRandomizedDelaySec=0\n' |
  sudo tee /etc/systemd/system/apt-daily-upgrade.timer.d/poldrix.conf >/dev/null
sudo systemctl daemon-reload
sudo systemctl enable --now unattended-upgrades apt-daily.timer apt-daily-upgrade.timer >/dev/null 2>&1
# a new host starts patched: the pending security updates now (the same policy as at night)
sudo unattended-upgrade >/dev/null 2>&1 && echo "unattended-upgrades: security updates installed (nightly from now on, reboot 04:30 if needed)" \
  || echo "unattended-upgrades: FAILED (sudo unattended-upgrade --debug; /var/log/unattended-upgrades/)"
fi
if [ "$DEPLOY" = portainer ]; then
echo "── Portainer agent"
if ! sudo docker ps -a --format '{{.Names}}' | grep -qx portainer_agent; then
  sudo docker run -d --name portainer_agent --restart=always -p "${AGENT_ADDR:+$AGENT_ADDR:}9001:9001" \
    --env-file /etc/poldrix/portainer-agent.env \
    -v /var/run/docker.sock:/var/run/docker.sock -v /var/lib/docker/volumes:/var/lib/docker/volumes -v /:/host \
    "$AGENT" >/dev/null
elif ! sudo docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' portainer_agent | grep -q '^AGENT_SECRET=.'; then
  echo "WARNING: portainer_agent runs without AGENT_SECRET (any Portainer server that reaches port 9001 first takes the host):"
  echo "  give your Portainer server the same AGENT_SECRET, then: sudo docker rm -f portainer_agent; scripts/setup-host.sh"
fi
sudo docker ps --format '{{.Names}} {{.Status}}' | grep portainer_agent
fi
echo "docker $(sudo docker version --format '{{.Server.Version}}'), $(nproc) cores, $(awk '/MemTotal/ {printf "%d", $2 / 1048576 + 0.5}' /proc/meminfo) GB, $(df -h / | awk 'NR==2 {print $4}') free"
REMOTE
echo "── compressed swap in memory"
"$(dirname "$0")/install-zram.sh" || echo "not in place: a full server stops people's runs instead of slowing down (scripts/install-zram.sh tries again)"
if [ -z "$AUTO" ]; then
  : # (no reboot unless asked for: --auto-updates)
elif on_host test -e /var/run/reboot-required && [ -z "$POLDRIX_HOST" ]; then
  echo "── the updates need a reboot: sudo reboot (then the stack comes back by itself)"
elif on_host test -e /var/run/reboot-required; then
  echo "── reboot (the updates need it: $(on_host 'tr "\n" " " < /var/run/reboot-required.pkgs 2>/dev/null' | cut -c1-80))"
  boot=$(on_host 'cat /proc/sys/kernel/random/boot_id')
  on_host 'sudo systemctl reboot' || true
  for _ in $(seq 1 60); do
    sleep 5
    now=$(on_host_quick 'cat /proc/sys/kernel/random/boot_id' 2>/dev/null || true)
    [ -n "$now" ] && [ "$now" != "$boot" ] && break
  done
  [ -n "$now" ] && [ "$now" != "$boot" ] || { echo "the host didn't come back within 5 minutes"; exit 1; }
  on_host 'echo "up again: kernel $(uname -r)"; for i in $(seq 1 30); do docker ps --format "{{.Names}}" 2>/dev/null | grep -qx portainer_agent && break; sleep 2; done; docker ps --format "{{.Names}} {{.Status}}" | grep portainer_agent || true'
fi
echo "── host set up in $(( $(date +%s) - t0 ))s"

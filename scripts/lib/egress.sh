# SPDX-License-Identifier: AGPL-3.0-only
# shellcheck shell=bash
# The user-code firewall on this machine (deploy/host/poldrix-egress.sh, the systemd unit poldrix-egress.service,
# installed by scripts/install-host-firewall.sh): is it in place, and putting it in place. Sourced by ./poldrix and
# scripts/restore.sh, which start people's code (notebooks, pipeline runs, functions, apps) only when it is:
#
#   . scripts/lib/egress.sh
#   egress_ensure || <refuse to start>
#
# POLDRIX_EGRESS_SH: where the installed script is (tests point it elsewhere).
POLDRIX_EGRESS_SH=${POLDRIX_EGRESS_SH:-/usr/local/sbin/poldrix-egress.sh}
_EGRESS_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)

# egress_in_place: its unit is enabled (it puts the rules back at every boot and every Docker start) and the rules are
# in place now (poldrix-egress.sh --check, as root: with sudo when not root, which may ask for a password). A copy
# installed before --check existed counts as not in place: installing it again updates it.
egress_in_place() {
  local as=()
  [ "$(id -u)" = 0 ] || as=(sudo)
  systemctl is-enabled --quiet poldrix-egress.service 2>/dev/null || return 1
  [ -x "$POLDRIX_EGRESS_SH" ] && grep -q -- '--check' "$POLDRIX_EGRESS_SH" 2>/dev/null || return 1
  ${as[@]+"${as[@]}"} "$POLDRIX_EGRESS_SH" --check >/dev/null 2>&1
}

# egress_ensure: in place, or installed now (from this repository, on this machine whatever .env's site says) and in
# place after that; says what it does
egress_ensure() {
  egress_in_place && return 0
  echo "  not in place here: installing it (scripts/install-host-firewall.sh)"
  POLDRIX_HOST='' "$_EGRESS_ROOT/scripts/install-host-firewall.sh" || true
  egress_in_place
}

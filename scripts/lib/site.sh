# SPDX-License-Identifier: AGPL-3.0-only
# shellcheck shell=bash
# Which installation the operator scripts work on. Sourced by scripts/*.sh:
#
#   . "$(dirname "$0")/lib/site.sh"
#
# POLDRIX_SITE (from the environment, else from .env) names a site: a folder deploy/sites/<site>/, or a path to the
# site's folder anywhere (with a /: relative to this repository, or absolute; e.g. ../my-ops, kept in its own
# repository). Its site.env says where the stack runs and how it's deployed. Without a site the scripts work on this machine itself, with plain
# `docker compose`: what someone who installed Poldrix on their own server has.
#
# site.env holds KEY=value lines (no quoting, no expansion except a leading ~/ and a leading ./ for the site's folder). The environment wins over it, so
# POLDRIX_HOST=user@10.0.0.9 scripts/logs.sh studio points one run elsewhere. The keys the scripts know:
#   POLDRIX_HOST      user@host the stack runs on, over SSH (empty: this machine)
#   POLDRIX_DEPLOY    compose (default) or portainer
#   PORTAINER_URL, PORTAINER_API_KEY, PORTAINER_CONFIG (a JSON file with base_url and api_key), PORTAINER_ENDPOINT,
#   PORTAINER_CA_FILE (the CA or self-signed certificate Portainer's is checked against, PEM), PORTAINER_INSECURE (1: not checked)
#   PORTAINER_AGENT_SECRET  the AGENT_SECRET of your Portainer server (scripts/setup-host.sh starts the agent with it)
#   PORTAINER_AGENT_ADDR    the host's address the agent's port 9001 is published on (empty: every address)
#   BACKUP_CONFIG_HOST  where scripts/deploy.py leaves the stack's env, encrypted, for the backups (empty: nowhere)
#   NAS_IP            the backup server that may call the host's backup endpoint (scripts/install-host-backup.sh)
#   BACKUP_AGE_PUB    the age public key the backups' secrets are encrypted to
POLDRIX_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
# (no .env yet on a fresh clone: then no site; the || true keeps set -e -o pipefail callers going)
POLDRIX_SITE=${POLDRIX_SITE:-$( { sed -n 's/^POLDRIX_SITE=//p' "$POLDRIX_ROOT/.env" 2>/dev/null || true; } | tail -1)}
POLDRIX_SITE_DIR=""
if [ -n "$POLDRIX_SITE" ]; then
  case "$POLDRIX_SITE" in
    /*) POLDRIX_SITE_DIR=$POLDRIX_SITE ;;
    */*) POLDRIX_SITE_DIR=$POLDRIX_ROOT/$POLDRIX_SITE ;;
    *) POLDRIX_SITE_DIR=$POLDRIX_ROOT/deploy/sites/$POLDRIX_SITE ;;
  esac
  [ -r "$POLDRIX_SITE_DIR/site.env" ] || { echo "POLDRIX_SITE=$POLDRIX_SITE: no $POLDRIX_SITE_DIR/site.env" >&2; exit 2; }
  while IFS= read -r _line || [ -n "$_line" ]; do
    [[ $_line =~ ^[A-Za-z_][A-Za-z0-9_]*= ]] || continue
    _k=${_line%%=*}; _v=${_line#*=}
    [[ $_v == \~/* ]] && _v=$HOME/${_v:2}
    [[ $_v == ./* ]] && _v=$POLDRIX_SITE_DIR/${_v:2}
    [ -n "${!_k+x}" ] || export "$_k=$_v"
  done < "$POLDRIX_SITE_DIR/site.env"
  unset _line _k _v
fi
export POLDRIX_SITE POLDRIX_SITE_DIR POLDRIX_ROOT
POLDRIX_HOST=${POLDRIX_HOST:-}
POLDRIX_DEPLOY=${POLDRIX_DEPLOY:-compose}
# the tag of Poldrix's own images the scripts use: STUDIO_TAG (the environment, then .env), else the one this checkout
# deploys (a release's own, else latest: scripts/render_compose.py)
POLDRIX_IMAGE_TAG=${STUDIO_TAG:-$( { sed -n 's/^STUDIO_TAG=//p' "$POLDRIX_ROOT/.env" 2>/dev/null || true; } | tail -1)}
POLDRIX_IMAGE_TAG=${POLDRIX_IMAGE_TAG:-$(python3 "$POLDRIX_ROOT/scripts/render_compose.py" --release 2>/dev/null || echo latest)}
# for messages: where the stack is
HOST_NAME=${POLDRIX_HOST#*@}; HOST_NAME=${HOST_NAME:-this host}

# on_host <command...>: run a shell command where the stack is (stdin passes through), like `ssh host <command>`
on_host() {
  if [ -n "$POLDRIX_HOST" ]; then ssh "$POLDRIX_HOST" "$@"; else bash -c "$*"; fi
}
# on_host_quick: the same, but fails fast when the host doesn't answer (for polling and checks)
on_host_quick() {
  if [ -n "$POLDRIX_HOST" ]; then ssh -o ConnectTimeout=10 -o BatchMode=yes "$POLDRIX_HOST" "$@"; else bash -c "$*"; fi
}
# to_host <file...> <dir>: copy files to a directory where the stack is
# (to install something as root: into a folder of "$(new_dir_on_host)", never a fixed name in /tmp another account can make first)
new_dir_on_host() { on_host 'mktemp -d /tmp/poldrix-install.XXXXXXXXXX'; }
to_host() {
  local dest=${*: -1}
  if [ -n "$POLDRIX_HOST" ]; then scp -q "${@:1:$#-1}" "$POLDRIX_HOST:$dest"; else cp "${@:1:$#-1}" "$dest"; fi
}

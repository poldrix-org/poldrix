#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# A new installation of this very commit, tried before a release: on an EMPTY server (a rented one, 16 GB or more, Ubuntu,
# root over SSH), which you throw away afterwards. Builds every image there, installs as an evaluation (setup --try), and
# runs the sections that a new installation breaks first: signing in to notebooks, every page (here without a directory),
# reports, pipelines, the Excel feed. About 30 minutes.
#   scripts/fresh-install-check.sh root@203.0.113.7 [sections]
set -euo pipefail
cd "$(dirname "$0")/.."
host=${1:?the empty server: root@address}; sections=${2:-pages,notebooks,tokens,reports,pipelines,excel_odata}
[ -z "$(git status --porcelain --untracked-files=no)" ] || { echo "commit your changes first: this tries a commit" >&2; exit 2; }
ssh=(ssh -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=20)
"${ssh[@]}" "$host" '[ "$(id -u)" = 0 ] || { echo "sign in as root"; exit 1; }; ! command -v docker >/dev/null && [ ! -e /root/poldrix ]' ||
  { echo "$host isn't an empty server: nothing done" >&2; exit 2; }
git bundle create -q /dev/stdout HEAD | "${ssh[@]}" "$host" 'cat > /root/poldrix.bundle'
"${ssh[@]}" "$host" 'cat > /root/fresh-check.sh' <<'REMOTE'
set -euo pipefail
export HOME=/root DEBIAN_FRONTEND=noninteractive DOCKER_BUILDKIT=1 T=fresh-check STUDIO_TAG=fresh-check
t0=$(date +%s); say() { echo "[$(( ($(date +%s)-t0) / 60 )) min] $*"; }
cloud-init status --wait >/dev/null 2>&1 || true
apt-get update -qq; apt-get install -y -qq ca-certificates curl git python3 python3-yaml jq >/dev/null
curl -LsSf https://astral.sh/uv/install.sh | sh >/dev/null 2>&1
git init -q /root/poldrix; cd /root/poldrix; git fetch -q /root/poldrix.bundle HEAD; git checkout -q --detach "$commit"
./scripts/setup-host.sh > /root/setup-host.log 2>&1 || { tail -20 /root/setup-host.log; exit 1; }
say "server ready; building the images"
R=ghcr.io/poldrix-org/poldrix
b() { local n=$1; shift; docker build -q "$@" -t "$R-$n:$T" > "/root/build-$n.log" 2>&1 || { echo "✗ image $n"; tail -5 "/root/build-$n.log"; return 1; }; }
p=()
for i in jupyterhub metadata mlflow functions tools directory-sim docker-guard sysmon filesql apps superset; do b "$i" "images/$i" & p+=($!); done
b studio studio & p+=($!)
( b notebook images/notebook; N=$R-notebook:$T
  b pipelines --build-arg BASE="$N" --build-context studio-app=studio/app images/pipelines
  b models --build-arg BASE="$N" images/models; b notebook-collab --build-arg BASE="$N" images/notebook-collab ) & p+=($!)
bad=0; for x in "${p[@]}"; do wait "$x" || bad=1; done; [ $bad = 0 ]
say "images built; installing"
go() { ./poldrix setup --try --test-site --yes --admin-email admin@poldrix.test > /root/setup.log 2>&1; }
go || { say "✗ setup failed the first time"; tail -15 /root/setup.log; exit 1; }
say "installed; testing"
E2E_STATE=/root/e2e python3 -u scripts/nightly-e2e.py --only "$sections" --no-mail -j 2
REMOTE
"${ssh[@]}" "$host" "commit=$(git rev-parse HEAD) sections='$sections' bash /root/fresh-check.sh < /dev/null"

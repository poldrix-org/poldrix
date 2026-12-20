#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Pull CI-built images on the stack's host and redeploy without pulling: only the services whose image
# changed are recreated (instead of PULL=1, which recreates the whole stack).
# Private images: the host needs a `docker login` to the registry once (docker login ghcr.io).
#
#   scripts/pull-on-host.sh studio superset        # or: all
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib/site.sh
[ $# -gt 0 ] || { sed -n '3,8p' "$0"; exit 2; }
imgs="$*"; [ "$imgs" = all ] && imgs="studio jupyterhub notebook pipelines models notebook-collab superset metadata mlflow docker-guard sysmon functions filesql apps tools directory-sim"
for i in $imgs; do
  echo "── pulling poldrix-$i:$POLDRIX_IMAGE_TAG"
  on_host "docker pull -q ghcr.io/poldrix-org/poldrix-$i:$POLDRIX_IMAGE_TAG"
done
scripts/deploy.py
# the images these pulls replaced stay behind untagged: drop the unused ones
on_host "docker image prune -f >/dev/null" && echo "── pruned dangling images on $HOST_NAME"

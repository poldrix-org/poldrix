#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Copy changed source into a running container and restart only that container.
# For fast iteration; the change lasts until the container is recreated, so finish with a
# commit (CI builds the image) and a normal deploy.
#
#   scripts/hotpatch.sh studio | jupyterhub | superset | metadata | notebooks
#
#   (pipeline runs: each starts a new container from the pipelines image, so a change there needs the image)
#
#   notebooks  copies poldrix.py / poldrix_contents.py into every running per-user notebook
#              server (no restart: restart the kernel / server yourself)
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib/site.sh

# service -> "container|source dir|files (relative to source dir)|destination dir"
case "${1:-}" in
  studio)     spec="poldrix-studio-1|studio|app|/srv/studio" ;;
  jupyterhub) spec="poldrix-jupyterhub-1|images/jupyterhub|jupyterhub_config.py|/srv/jupyterhub" ;;
  superset)   spec="poldrix-superset-1|images/superset|superset_config.py poldrix_bootstrap.py|/app/pythonpath" ;;
  metadata)   spec="poldrix-metadata-sync-1|images/metadata|sync.py|/opt/poldrix" ;;
  notebooks)
    for c in $(on_host "docker ps --filter name=poldrix-nb- --format '{{.Names}}'"); do
      tar -C images/notebook -cf - poldrix.py poldrix_contents.py | on_host "docker cp - $c:/opt/poldrix/"
      echo "patched $c (restart its kernel/server to load)"
    done
    exit 0 ;;
  *) sed -n '3,12p' "$0"; exit 2 ;;
esac
IFS='|' read -r container src files dest <<<"$spec"

# shellcheck disable=SC2086  # $files is a list
tar -C "$src" --exclude '__pycache__' -cf - $files | on_host "docker cp - $container:$dest/"
on_host "docker restart $container >/dev/null"
echo "patched + restarted $container; waiting for it..."
for _ in $(seq 1 60); do
  st=$(on_host "docker inspect -f '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}}' $container")
  case "$st" in
    "running healthy"|"running ") echo "$container: $st"; exit 0 ;;
    exited*|dead*) echo "$container: $st" >&2; on_host "docker logs --tail 30 $container" >&2; exit 1 ;;
  esac
  sleep 3
done
echo "$container did not become healthy: $st" >&2
exit 1

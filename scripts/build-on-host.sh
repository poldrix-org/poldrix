#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Build images directly on the stack's host (no CI, no registry round trip) under the same tags the
# stack uses, then redeploy without pulling: compose recreates only the services whose image
# changed. A later CI build + `PULL=1 scripts/deploy.py` replaces them with the registry copy.
#
#   scripts/build-on-host.sh studio [jupyterhub notebook pipelines superset metadata directory-sim]
#   NO_DEPLOY=1 scripts/build-on-host.sh studio      # build only
#   DEPLOY_TEST_NOT_STARTED=1 …                       # tries the recovery: the first check pretends Studio wasn't started
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib/site.sh
REG=ghcr.io/poldrix-org
[ $# -gt 0 ] || { sed -n '3,9p' "$0"; exit 2; }

context() {
  case "$1" in
    studio) echo studio ;;
    jupyterhub|notebook|notebook-collab|pipelines|superset|metadata|mlflow|docker-guard|sysmon|functions|filesql|models|apps|tools|directory-sim) echo "images/$1" ;;
    *) echo "unknown image: $1" >&2; exit 2 ;;
  esac
}

for name in "$@"; do
  ctx=$(context "$name")
  remote="/tmp/poldrix-build/$name"
  echo "── $name: sending $ctx"
  on_host "rm -rf '$remote' && mkdir -p '$remote'"
  tar -C "$ctx" --exclude '__pycache__' --exclude '.venv' -cf - . | on_host "tar -C '$remote' -xf -"
  args=""
  if [ "$name" = pipelines ]; then              # (its template module is Studio's: images/pipelines/Dockerfile)
    on_host "rm -rf '$remote-studio-app' && mkdir -p '$remote-studio-app'"
    tar -C studio/app -cf - pipeline_templates.py | on_host "tar -C '$remote-studio-app' -xf -"
    args="--build-arg BASE=$REG/poldrix-notebook:latest --build-context studio-app=$remote-studio-app"
  fi
  [ "$name" = models ] && args="--build-arg BASE=$REG/poldrix-notebook:latest"
  [ "$name" = notebook-collab ] && args="--build-arg BASE=$REG/poldrix-notebook:latest"
  echo "── $name: building on $HOST_NAME"
  [ "${CONSTRAINTS:-}" = off ] && args="$args --build-arg PIP_CONSTRAINT=/dev/null --build-arg UV_CONSTRAINT=/dev/null"   # (after bumping a pin: scripts/freeze-constraints.sh)
  on_host "docker build -q $args -t $REG/poldrix-$name:latest '$remote'" | tail -1
done

if [ -z "${NO_DEPLOY:-}" ] && [ -z "${FORCE:-}" ]; then
  running=$(on_host "docker ps -q --filter label=poldrix.role=pipeline-run" | wc -l)
  if [ "$running" -gt 0 ]; then
    echo "!! $running pipeline run(s) in progress: a redeploy can restart the services they use." >&2
    echo "   Images are built; deploy later with scripts/build-on-host.sh (no changes rebuild fast)," >&2
    echo "   or FORCE=1 to deploy now." >&2
    exit 3
  fi
fi
deploy() { scripts/deploy.py; }
# a deploy is "ok" once it's accepted: whether everything starts is only known after it (a failed poldrix-init leaves what
# depends on it in Created, i.e. down). Prints why not, and exits 2 when only containers that weren't started are the matter.
came_up() {
  # (Portainer deploys in the background, seconds after it answers: all well counts once it holds for a while)
  on_host "fake=${DEPLOY_TEST_NOT_STARTED:-}"'; ok=0; for i in $(seq 1 80); do
      created=$(docker ps -a --filter name=poldrix- --filter status=created --format "{{.Names}}")
      failed=$(docker ps -a --filter name=poldrix- --filter status=exited --format "{{.Names}} {{.Status}}" | grep -v "Exited (0)")
      [ -n "$fake" ] && [ $i -le 21 ] && created="poldrix-studio-1 (pretend: DEPLOY_TEST_NOT_STARTED)"
      studio=$(docker inspect -f "{{.State.Health.Status}}" poldrix-studio-1 2>/dev/null)
      old=""; [ "$(docker inspect -f "{{.Image}}" poldrix-studio-1 2>/dev/null)" = "$(docker image inspect -f "{{.Id}}" ghcr.io/poldrix-org/poldrix-studio:latest)" ] || old="studio: not the new image yet"
      if [ -z "$created$failed$old" ] && [ "$studio" = healthy ]; then ok=$((ok + 1)); else ok=0; fi
      [ $ok -ge 9 ] && exit 0
      # what never started while nothing failed: worth deploying again (below); give it a minute first
      [ $i -ge 20 ] && [ -n "$created$old" ] && [ -z "$failed" ] && { echo "!! not started: $created $old" >&2; exit 2; }
      sleep 3
    done; echo "!! after 4 minutes: studio $studio; not started or failed: $created $failed $old" >&2; exit 1'
}
# why Portainer's last deploy failed, when it did (e.g. "dependency failed to start: container … is unhealthy")
why() {
  [ "$POLDRIX_DEPLOY" = portainer ] || return 0     # (docker compose prints its own errors)
  python3 - <<'EOF'
import json, sys, urllib.request
sys.path.insert(0, "scripts")
from poldrix_site import portainer_tls, site
s = site()
url, key = s.get("PORTAINER_URL", ""), s.get("PORTAINER_API_KEY", "")
if not (url and key) and s.get("PORTAINER_CONFIG"):
    c = json.load(open(s["PORTAINER_CONFIG"]))
    url, key = url or c["base_url"], key or c["api_key"]
req = urllib.request.Request(url.rstrip("/") + "/api/stacks", headers={"X-API-Key": key})
st = next((s for s in json.load(urllib.request.urlopen(req, context=portainer_tls(s), timeout=20)) if s["Name"] == "poldrix"), {})
last = (st.get("DeploymentStatus") or [{}])[-1]
if last.get("Message"):
    print(f"   Portainer: {last['Message'][:300]}")
EOF
}
if [ -z "${NO_DEPLOY:-}" ]; then
  echo "── redeploying (no pull: only services with a new image are recreated)"
  deploy
  came_up && rc=0 || rc=$?
  if [ $rc = 2 ]; then
    # compose stops at the first dependency that isn't healthy at that moment (a busy Kafka, say) and leaves the rest
    # unstarted. Once nothing is unhealthy or still starting, the same deploy again starts what's left.
    why || true
    echo "── deploying again once nothing is unhealthy or starting (up to 3 minutes)"
    on_host 'for i in $(seq 1 60); do n=$(docker ps --filter name=poldrix- --filter health=unhealthy -q; docker ps --filter name=poldrix- --filter health=starting -q); [ -z "$n" ] && exit 0; sleep 3; done; echo "!! still unhealthy or starting:" $(docker ps --filter name=poldrix- --filter health=unhealthy --format "{{.Names}}") >&2'
    deploy
    DEPLOY_TEST_NOT_STARTED='' came_up && rc=0 || rc=$?
  fi
  if [ $rc != 0 ]; then
    why || true
    echo "!! the deploy did not come up: look at docker logs poldrix-poldrix-init-1, and docker ps -a on $HOST_NAME" >&2; exit 4
  fi
  echo "── everything started"
fi
# replaced :latest images stay behind untagged ("dangling"); drop the unused ones, and the build cache that was
# used longest ago above a size (by age it grew to 100 GB in days; what's used stays, so rebuilds are fast)
on_host "docker image prune -f >/dev/null; docker builder prune -af --max-used-space ${BUILD_CACHE:-25GB} >/dev/null" \
  && echo "── pruned dangling images on $HOST_NAME"

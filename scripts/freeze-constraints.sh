#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Pin every Python package an image installs, dependencies too (docs/security.md, "Pinned inputs"): each image's
# constraints.txt is what its current build has (pip freeze, run on the build host). The Dockerfiles install with it
# as a build-time constraint (ARG PIP_CONSTRAINT / UV_CONSTRAINT: not in the running image, so notebooks' %pip stays
# free). After bumping a direct dependency in a Dockerfile: build once without the constraint (CONSTRAINTS=off
# scripts/build-on-host.sh <image>), then run this for that image to pin what it resolved to.
#   scripts/freeze-constraints.sh [image ...]      (default: all of them)
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib/site.sh
ALL="apps docker-guard filesql functions jupyterhub metadata mlflow notebook pipelines sysmon studio superset"
[ $# -gt 0 ] || set -- $ALL
for n in "$@"; do
  img=ghcr.io/poldrix-org/poldrix-$n:$POLDRIX_IMAGE_TAG
  dir=images/$n; [ "$n" = studio ] && dir=studio
  if [ "$n" = superset ]; then
    out=$(on_host "docker run --rm --entrypoint uv $img pip freeze --python /app/.venv/bin/python")
  else
    out=$(on_host "docker run --rm --entrypoint python $img -m pip freeze")
  fi
  { echo "# what $n's build installed (scripts/freeze-constraints.sh): every package pinned, dependencies too"
    grep -E '^[A-Za-z0-9._-]+==' <<<"$out" | sort -f; } > "$dir/constraints.txt"
  echo "$n: $(grep -c '==' "$dir/constraints.txt") pinned"
done

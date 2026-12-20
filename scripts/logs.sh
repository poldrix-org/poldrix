#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Logs of a stack service (on the site's host, scripts/lib/site.sh), optionally just the errors.
#
#   scripts/logs.sh studio                 # last 100 lines
#   scripts/logs.sh studio --since 10m     # last 10 minutes
#   scripts/logs.sh lakekeeper --errors    # only error-ish lines (deduplicated, counted)
#   scripts/logs.sh                        # list services
#
# A name is a compose service (studio, trino, ...) or a full container name (poldrix-nb-...).
set -euo pipefail
. "$(dirname "$0")/lib/site.sh"
if [ $# -eq 0 ]; then
  on_host "docker ps -a --filter label=com.docker.compose.project=poldrix --format '{{.Label \"com.docker.compose.service\"}}\t{{.Status}}'" | sort
  exit 0
fi
name=$1; shift
since="" ; errors=""
while [ $# -gt 0 ]; do
  case "$1" in
    --since) since="--since $2"; shift 2 ;;
    --errors) errors=1; shift ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
case "$name" in
  poldrix-*) container=$name ;;          # (a full container name: a service's, or a notebook server's)
  *) container="poldrix-$name-1" ;;
esac
tail="--tail 100"; [ -n "$since" ] && tail=""
if [ -n "$errors" ]; then
  # shellcheck disable=SC2086
  on_host "docker logs $tail $since $container 2>&1" \
    | grep -iE 'error|exception|panic|fatal|denied|refused|traceback|failed| 5[0-9][0-9] ' \
    | sed -E 's/^[0-9TZ:.+ -]{19,35}//' | cut -c1-300 | sort | uniq -c | sort -rn | head -40
else
  # shellcheck disable=SC2086
  on_host "docker logs $tail $since $container 2>&1"
fi

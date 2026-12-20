#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Wait until the Poldrix stack (on the site's host, scripts/lib/site.sh) was (re)created after a given time and is healthy.
#   scripts/wait-ready.sh [since-epoch] [all]
#   all: every key service must have been recreated after <since> (use after PULL=1);
#   default: poldrix-init finished cleanly and the services are healthy (partial deploys).
# The comparison happens locally; the remote side only prints `docker inspect` output.
set -euo pipefail
. "$(dirname "$0")/lib/site.sh"
since=${1:-$(date +%s)}
mode=${2:-changed}
deadline=$(( $(date +%s) + 900 ))

state() {  # name -> "<created-epoch> <status> <health> <exitcode>"
  on_host_quick docker inspect -f \
    "'{{.Created}} {{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{else}}-{{end}} {{.State.ExitCode}}'" \
    "$1" 2>/dev/null | { read -r created rest || return 1; echo "$(date -d "$created" +%s) $rest"; }
}
ok() {  # name expected-status expected-health [must-be-new]
  local s; s=$(state "$1") || return 1
  read -r created status health code <<<"$s"
  local fresh=1; [[ ${4:-$mode} == all || ${4:-} == new ]] && fresh=0
  [[ ( $fresh == 1 || $created -ge $since ) && $status == "$2" && ( $3 == "*" || $health == "$3" ) ]] \
    && [[ $2 != exited || $code == 0 ]]
}

until ok poldrix-poldrix-init-1 exited "*" && ok poldrix-studio-1 running healthy \
      && ok poldrix-trino-1 running healthy && ok poldrix-superset-1 running healthy && ok poldrix-openmetadata-server-1 running healthy; do
  (( $(date +%s) < deadline )) || { echo "timed out" >&2; exit 1; }
  sleep 5
done
echo ready

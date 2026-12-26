#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Unified pre-release live E2E gate: runs smoke, governance, core studio_e2e,
# high-risk feature sections, and optional Playwright UI flows against a target host.
#
# Usage:
#   scripts/pre-release-e2e.sh [--tunnel-host poldrix-staging] [--with-ui] [--sections "mcp_tools,files_sql"]
set -euo pipefail
cd "$(dirname "$0")/.."

TUNNEL_HOST=""
WITH_UI=0
EXTRA_SECTIONS="superset_csp,embed_reports,user_functions,apps,table_security,files_sql,shared_connection,ui_cleanup,mcp_tools,product_rules"
TUNNEL_PID=""

while [ $# -gt 0 ]; do
  case "$1" in
    --tunnel-host) TUNNEL_HOST="$2"; shift ;;
    --with-ui) WITH_UI=1 ;;
    --sections) EXTRA_SECTIONS="$2"; shift ;;
    -h|--help)
      echo "Usage: $0 [--tunnel-host <ssh-host>] [--with-ui] [--sections <csv>]"
      exit 0
      ;;
    *) echo "Unknown arg: $1" >&2; exit 2 ;;
  esac
  shift
done

cleanup() {
  if [ -n "$TUNNEL_PID" ]; then
    kill "$TUNNEL_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

if [ -n "$TUNNEL_HOST" ]; then
  KC_PORT="${E2E_KC_TUNNEL_PORT:-18080}"
  KC_IP=$(ssh "$TUNNEL_HOST" "docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' poldrix-keycloak-1 2>/dev/null" || true)
  KC_TARGET="${KC_IP:-127.0.0.1}:8080"
  echo "── opening Keycloak admin SSH tunnel via ${TUNNEL_HOST} (127.0.0.1:${KC_PORT} -> ${KC_TARGET})"
  ssh -N -L "127.0.0.1:${KC_PORT}:${KC_TARGET}" "$TUNNEL_HOST" &
  TUNNEL_PID=$!
  sleep 2
  export E2E_KC_ADMIN_URL="http://127.0.0.1:${KC_PORT}"
fi

echo "── 1/4 smoke.py"
uv run tests/smoke.py

echo "── 2/4 governance_check.py"
uv run tests/governance_check.py

echo "── 3/4 studio_e2e.py (core + high-risk sections)"
uv run tests/studio_e2e.py --only "notebooks,tokens,isolation,reports,pipelines,realtime,sharing,${EXTRA_SECTIONS}"

if [ "$WITH_UI" -eq 1 ]; then
  echo "── 4/4 ui_flows.py (Playwright)"
  uv run tests/ui_flows.py
else
  echo "── 4/4 ui_flows.py skipped (pass --with-ui to enable)"
fi

echo "✓ PRE-RELEASE E2E GATE GREEN"

#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# A real SQL Server for the `sql_server` live test (Microsoft's Developer edition: testing only; starting it accepts
# Microsoft's licence, https://go.microsoft.com/fwlink/?LinkId=746388). Up to 2 GB of memory: stop it after the tests.
#   scripts/test-mssql.sh start | stop
set -euo pipefail
. "$(dirname "$0")/lib/site.sh"
case "${1:-}" in
  stop) on_host 'docker rm -f poldrix-test-mssql >/dev/null 2>&1 || true; echo stopped' ;;
  start) on_host 'bash -s' <<'REMOTE' ;;
set -euo pipefail
IMG=mcr.microsoft.com/mssql/server:2022-latest
docker rm -f poldrix-test-mssql >/dev/null 2>&1 || true
umask 077; [ -s ~/.poldrix-test-mssql.pw ] || echo "Aa1-$(openssl rand -hex 12)" > ~/.poldrix-test-mssql.pw
docker run -d --name poldrix-test-mssql --label poldrix.role=test-source --network poldrix_pipelines -m 2g -e ACCEPT_EULA=Y -e MSSQL_PID=Developer \
  -e MSSQL_MEMORY_LIMIT_MB=1400 -e MSSQL_AGENT_ENABLED=true -e MSSQL_SA_PASSWORD="$(cat ~/.poldrix-test-mssql.pw)" "$IMG" >/dev/null
docker network connect --alias poldrix-test-mssql poldrix_testsrc poldrix-test-mssql
for _ in $(seq 1 60); do docker logs poldrix-test-mssql 2>&1 | grep -q "SQL Server is now ready" && { echo ready; exit 0; }; sleep 2; done
echo "not ready after 2 minutes"; exit 1
REMOTE
  *) sed -n 3,6p "$0"; exit 1 ;;
esac

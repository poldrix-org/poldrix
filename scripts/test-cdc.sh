#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Sources with a change log for the `cdc` live test: poldrix-test-cdc-pg (Postgres, wal_level=logical) and poldrix-test-mysql
# (MySQL 8.4, row-format binary log). Their data is the test's; stop them after it.
#   scripts/test-cdc.sh start | stop
set -euo pipefail
. "$(dirname "$0")/lib/site.sh"
case "${1:-}" in
  stop) on_host 'docker rm -fv poldrix-test-cdc-pg poldrix-test-mysql >/dev/null 2>&1 || true; echo stopped' ;;
  start) on_host 'bash -s' <<'REMOTE' ;;
set -euo pipefail
docker rm -fv poldrix-test-cdc-pg poldrix-test-mysql >/dev/null 2>&1 || true
umask 077; [ -s ~/.poldrix-test-cdc.pw ] || openssl rand -hex 16 > ~/.poldrix-test-cdc.pw
PW=$(cat ~/.poldrix-test-cdc.pw)
docker run -d --name poldrix-test-cdc-pg --label poldrix.role=test-source --network poldrix_pipelines -m 512m -e POSTGRES_PASSWORD="$PW" -e POSTGRES_DB=crm \
  postgres:17-alpine@sha256:526f86d93c6ea08fd3f1fe5605650cacc781b2c6013169a0ad8f42c7d3d84f32 -c wal_level=logical >/dev/null
docker run -d --name poldrix-test-mysql --label poldrix.role=test-source --network poldrix_pipelines -m 1g -e MYSQL_ROOT_PASSWORD="$PW" -e MYSQL_DATABASE=crm \
  mysql:8.4 --innodb-buffer-pool-size=64M --performance-schema=OFF >/dev/null
for c in poldrix-test-cdc-pg poldrix-test-mysql; do docker network connect --alias $c poldrix_testsrc $c; done
for _ in $(seq 1 60); do
  docker exec poldrix-test-cdc-pg pg_isready -U postgres -d crm -q 2>/dev/null && docker exec -e MYSQL_PWD="$PW" poldrix-test-mysql mysql -h127.0.0.1 -uroot -e 'select 1' crm >/dev/null 2>&1 && { echo ready; exit 0; }
  sleep 2
done
echo "not ready after 2 minutes"; exit 1
REMOTE
  *) sed -n 3,6p "$0"; exit 1 ;;
esac

#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# The restore drill (scripts/dr_verify_drill.py) against real Postgres dumps: a small server makes them as
# deploy/host/poldrix-backup.sh does, the drill restores them. A good snapshot must pass; one with a dump cut short, or with
# a statement that fails in the workspaces' SQL databases, must not; and no container may stay behind. Needs Docker and
# Python only; about 20 seconds. The other checks of the drill: tests/unit/test_dr_verify_drill.py.
set -euo pipefail
cd "$(dirname "$0")/.."
img=$(grep -m1 -oE 'postgres:[0-9]+-alpine@sha256:[0-9a-f]{64}' compose.yaml)
src=poldrix-drill-test-$$
T=$(mktemp -d); trap 'docker rm -f -v "$src" >/dev/null 2>&1 || true; rm -rf "$T"' EXIT
fail() { echo "✗ restore drill: $1"; cat "$T/out"; exit 1; }
R=$T/snap/var/backups/poldrix                       # (where `poldrix-backup fetch` puts it)
mkdir -p "$R"/{stage/db,stage/volumes/poldrix_studio-data,config,seaweed}

docker run -d --rm --network none --name "$src" -e POSTGRES_HOST_AUTH_METHOD=trust "$img" >/dev/null
for _ in $(seq 120); do docker exec "$src" pg_isready -q -h 127.0.0.1 -U postgres && break; sleep 0.5; done
sql() { docker exec "$src" psql -v ON_ERROR_STOP=1 -U "$1" -d "$2" -qc "$3"; }
sql postgres postgres "create role lakekeeper login"
sql postgres postgres "create database lakekeeper owner lakekeeper"
sql lakekeeper lakekeeper "create table warehouse as select i, 'w' || i as name from generate_series(1, 5000) i"
docker exec "$src" pg_dump -U postgres -Fc lakekeeper > "$R/stage/db/lakekeeper.dump"
docker exec "$src" pg_dumpall -U postgres --globals-only > "$R/stage/db/globals.sql"
sql postgres postgres "create role sqldb superuser login"
sql postgres postgres "create database sqldb owner sqldb"
sql postgres postgres "create database ws_sales owner sqldb"
sql sqldb ws_sales "create table orders (id int primary key)"
docker exec "$src" pg_dumpall -U sqldb > "$R/stage/db/sqldb.sql"
python3 - "$R/stage/volumes/poldrix_studio-data/studio.db" <<'PY'
import sqlite3, sys
c = sqlite3.connect(sys.argv[1]); c.execute("create table lakehouses (catalog text)"); c.commit()
PY
printf 'databases=lakekeeper \nseaweed_files=0\n' > "$R/stage/BACKUP_INFO"
echo DOMAIN=data.example.com > "$R/config/env"
cp compose.yaml "$R/config/compose.yaml"

drill() { local rc=0; python3 scripts/dr_verify_drill.py --from-dir "$T/snap" --timeout 120 > "$T/out" 2>&1 || rc=$?; echo "$rc"; }
[ "$(drill)" = 0 ] || fail "a good snapshot didn't pass"
grep -q 'lakekeeper (1 tables)' "$T/out" || fail "the database wasn't restored"
grep -q 'sqldb.sql (' "$T/out" || fail "the workspaces' SQL databases weren't restored"

cp "$R/stage/db/lakekeeper.dump" "$T/whole"
head -c "$(( $(stat -c %s "$T/whole") / 2 ))" "$T/whole" > "$R/stage/db/lakekeeper.dump"
[ "$(drill)" = 1 ] || fail "a dump cut in half wasn't noticed"
cp "$T/whole" "$R/stage/db/lakekeeper.dump"

echo 'insert into no_such_table values (1);' >> "$R/stage/db/sqldb.sql"
[ "$(drill)" = 1 ] || fail "an error in sqldb.sql wasn't noticed"
grep -q no_such_table "$T/out" || fail "it doesn't say which statement failed"

left=$(docker ps -a --format '{{.Names}}' | grep -E '^poldrix-drill-(postgres|sqldb)-' || true)
[ -z "$left" ] || { echo "$left" > "$T/out"; fail "containers stayed behind"; }
echo "✓ restore drill: restores real dumps, and notices a damaged one"

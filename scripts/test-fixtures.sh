#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# The test helpers next to the stack (label poldrix.role=test-source), recreated:
#   poldrix-test-pg    stands in for an outside Postgres ("crm": customers, orders) for the
#                    connection and mirrored-database tests; data from tests/fixtures/crm.sql.gz.
#                    Connections use user crm_reader (read-only), password POLDRIX_TEST_PG_PASSWORD;
#                    the superuser postgres has POLDRIX_TEST_PG_ADMIN_PASSWORD (fixture upkeep only).
#                    On the pipelines network (runs) and poldrix_testsrc (Studio's connection
#                    test), never on the core network: a connection runs a contributor's SQL there.
#   poldrix-test-hook  a webhook receiver that logs POSTs (Real-Time tutorial alerts)
#   poldrix-test-s3    stands in for an outside S3 service (Files shortcuts to a bucket): its own
#                    SeaweedFS, access key "poldrixtest", secret POLDRIX_TEST_PG_PASSWORD, plain HTTP :8333
#   poldrix-test-kafka a Kafka (Apache Kafka, plain, no SASL), poldrix-test-mqtt a Mosquitto (user "poldrixtest", password
#                    POLDRIX_TEST_PG_PASSWORD, plain :1883, persistence on) and poldrix-test-rabbit a RabbitMQ (same login,
#                    plain :5672): outside stream sources for eventstreams (e2e stream_sources)
#   poldrix-test-api   a small REST API (tests/fixtures/test_api.py; bearer token POLDRIX_TEST_PG_PASSWORD, plain :8080) and
#   poldrix-test-sftp  an SFTP server (user "poldrixtest", same password; /outgoing/a.csv, b.csv): copy sources (e2e rest_sftp)
# Needs the stack's networks (run after the stack is up). Existing helpers are left alone.
#   scripts/test-fixtures.sh
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib/site.sh
PW=$(sed -n 's/^POLDRIX_TEST_PG_PASSWORD=//p' .env | tail -1)
[ -n "$PW" ] || { echo "POLDRIX_TEST_PG_PASSWORD missing in .env (a test site's: ./poldrix setup --test-site)"; exit 1; }
APW=$(sed -n 's/^POLDRIX_TEST_PG_ADMIN_PASSWORD=//p' .env | tail -1)
[ -n "$APW" ] || { echo "POLDRIX_TEST_PG_ADMIN_PASSWORD missing in .env (a test site's: ./poldrix setup --test-site)"; exit 1; }
PG=postgres:17-alpine@sha256:526f86d93c6ea08fd3f1fe5605650cacc781b2c6013169a0ad8f42c7d3d84f32
PY=python:3.13-alpine@sha256:9ef1a599f863231c3d91e941389bfdc4a2d6070557243d54df1a4e57015b960e
SW=chrislusf/seaweedfs:4.58@sha256:f26673b1a6c7545d8b68f70513ebe07b71d2c5d1173357039e5b679bcb5ea168
KF=$(sed -n 's/^ *image: \(apache\/kafka:[^ ]*\)$/\1/p' compose.yaml | head -1)     # (the stack's own Kafka image)
MQ=eclipse-mosquitto:2.0.20
SF=atmoz/sftp:alpine
on_host 'cat > ~/.poldrix-test-api.py' < tests/fixtures/test_api.py
RB=rabbitmq:4.0.5-alpine
on_host "PW='$PW' APW='$APW' PG='$PG' PY='$PY' SW='$SW' KF='$KF' MQ='$MQ' RB='$RB' SF='$SF' bash -s" <<'REMOTE'
set -euo pipefail
have() { docker ps -a --format '{{.Names}}' | grep -qx "$1"; }
for i in $(seq 1 24); do      # the stack's networks (Portainer may still be creating the stack)
  docker network inspect poldrix poldrix_pipelines poldrix_testsrc >/dev/null 2>&1 && break; sleep 5
done
docker network inspect poldrix poldrix_pipelines poldrix_testsrc >/dev/null 2>&1 || { echo "the stack's networks don't exist: start the stack first"; exit 1; }
for c in poldrix-test-pg poldrix-test-hook poldrix-test-s3 poldrix-test-kafka poldrix-test-mqtt poldrix-test-rabbit poldrix-test-api poldrix-test-sftp; do   # one that isn't running (e.g. a failed earlier run): start over
  if have "$c" && [ "$(docker inspect -f '{{.State.Running}}' "$c")" != true ]; then
    docker rm -f "$c" >/dev/null; [ "$c" = poldrix-test-pg ] && docker volume rm poldrix-test-pg >/dev/null 2>&1
    echo "$c wasn't running: removed, recreating it from the fixture"
  fi
done
if ! have poldrix-test-pg; then
  docker run -d --name poldrix-test-pg --label poldrix.role=test-source --restart unless-stopped --network poldrix_pipelines \
    -e POSTGRES_PASSWORD="$APW" -e POSTGRES_DB=crm -v poldrix-test-pg:/var/lib/postgresql/data "$PG" >/dev/null
  docker network connect --alias poldrix-test-pg poldrix_testsrc poldrix-test-pg
  for _ in $(seq 1 60); do docker exec poldrix-test-pg pg_isready -U postgres -d crm -q 2>/dev/null && break; sleep 1; done
  echo "poldrix-test-pg created"
  touch /tmp/poldrix-test-pg.new
fi
# (an older poldrix-test-pg: off the core network, onto testsrc)
if docker inspect -f '{{json .NetworkSettings.Networks}}' poldrix-test-pg | grep -q '"poldrix"'; then
  docker network disconnect poldrix poldrix-test-pg
  echo "poldrix-test-pg: left the core network"
fi
docker inspect -f '{{json .NetworkSettings.Networks}}' poldrix-test-pg | grep -q '"poldrix_testsrc"' ||
  docker network connect --alias poldrix-test-pg poldrix_testsrc poldrix-test-pg
# roles (idempotent): the superuser's own password; connections log in as read-only crm_reader
docker exec -i poldrix-test-pg psql -q -U postgres -d crm -v ON_ERROR_STOP=1 -v apw="$APW" -v pw="$PW" >/dev/null <<'SQL'
ALTER ROLE postgres PASSWORD :'apw';
SELECT 'CREATE ROLE crm_reader LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'crm_reader')
\gexec
ALTER ROLE crm_reader WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'pw';
GRANT CONNECT ON DATABASE crm TO crm_reader;
GRANT USAGE ON SCHEMA public TO crm_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO crm_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO crm_reader;
SQL
if ! have poldrix-test-hook; then
  docker run -d --name poldrix-test-hook --label poldrix.role=test-source --restart unless-stopped --network poldrix_pipelines "$PY" python -u -c '
from http.server import BaseHTTPRequestHandler, HTTPServer
class H(BaseHTTPRequestHandler):
    def do_POST(self):
        n = int(self.headers.get("content-length", 0)); print("POST", self.path, self.rfile.read(n).decode()[:2000], flush=True)
        self.send_response(204); self.end_headers()
HTTPServer(("", 8080), H).serve_forever()
' >/dev/null
  echo "poldrix-test-hook created"
fi
if ! have poldrix-test-s3; then
  printf '{"identities":[{"name":"poldrixtest","credentials":[{"accessKey":"poldrixtest","secretKey":"%s"}],"actions":["Admin","Read","Write","List","Tagging"]}]}' "$PW" > $HOME/.poldrix-test-s3.json
  docker volume create poldrix-test-s3 >/dev/null
  docker run -d --name poldrix-test-s3 --label poldrix.role=test-source --restart unless-stopped --network poldrix \
    -v poldrix-test-s3:/data -v $HOME/.poldrix-test-s3.json:/etc/s3.json:ro "$SW" \
    server -dir=/data -ip=poldrix-test-s3 -s3 -s3.port=8333 -s3.config=/etc/s3.json >/dev/null
  echo "poldrix-test-s3 created"
fi
on_testsrc() { docker inspect -f '{{json .NetworkSettings.Networks}}' "$1" | grep -q '"poldrix_testsrc"' || docker network connect --alias "$1" poldrix_testsrc "$1"; }
if ! have poldrix-test-kafka; then
  docker run -d --name poldrix-test-kafka --label poldrix.role=test-source --restart unless-stopped --network poldrix_pipelines \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://localhost:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://poldrix-test-kafka:9092 \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 -e KAFKA_HEAP_OPTS='-Xmx256m -Xms64m' "$KF" >/dev/null
  echo "poldrix-test-kafka created"
fi
on_testsrc poldrix-test-kafka
if ! have poldrix-test-mqtt; then
  docker run -d --name poldrix-test-mqtt --label poldrix.role=test-source --restart unless-stopped --network poldrix_pipelines -e PW="$PW" "$MQ" \
    sh -c 'printf "listener 1883\nallow_anonymous false\npassword_file /mosquitto/config/pw\npersistence true\npersistence_location /mosquitto/data/\nmax_queued_messages 100000\n" > /mosquitto/config/m.conf \
           && mosquitto_passwd -b -c /mosquitto/config/pw poldrixtest "$PW" && chown mosquitto /mosquitto/config/pw && chmod 0700 /mosquitto/config/pw \
           && exec mosquitto -c /mosquitto/config/m.conf' >/dev/null
  echo "poldrix-test-mqtt created"
fi
on_testsrc poldrix-test-mqtt
if ! have poldrix-test-rabbit; then
  docker run -d --name poldrix-test-rabbit --label poldrix.role=test-source --restart unless-stopped --network poldrix_pipelines \
    -e RABBITMQ_DEFAULT_USER=poldrixtest -e RABBITMQ_DEFAULT_PASS="$PW" "$RB" >/dev/null
  echo "poldrix-test-rabbit created"
fi
on_testsrc poldrix-test-rabbit
if ! have poldrix-test-api; then
  docker run -d --name poldrix-test-api --label poldrix.role=test-source --restart unless-stopped --network poldrix_pipelines -e PW="$PW" \
    -v "$HOME/.poldrix-test-api.py:/app/api.py:ro" "$PY" python -u /app/api.py >/dev/null
  echo "poldrix-test-api created"
fi
on_testsrc poldrix-test-api
if ! have poldrix-test-sftp; then
  docker run -d --name poldrix-test-sftp --label poldrix.role=test-source --restart unless-stopped --network poldrix_pipelines "$SF" "poldrixtest:$PW:1001:1001:outgoing" >/dev/null
  for _ in $(seq 1 30); do docker exec poldrix-test-sftp test -d /home/poldrixtest/outgoing 2>/dev/null && break; sleep 1; done
  docker exec poldrix-test-sftp sh -c 'printf "id,item,amount\n1,apple,3\n2,pear,4\n" > /home/poldrixtest/outgoing/a.csv && printf "id,item,amount\n3,fig,5\n" > /home/poldrixtest/outgoing/b.csv && chown -R 1001:1001 /home/poldrixtest/outgoing'
  echo "poldrix-test-sftp created"
fi
on_testsrc poldrix-test-sftp
REMOTE
if on_host 'test -e /tmp/poldrix-test-pg.new && rm /tmp/poldrix-test-pg.new'; then
  gunzip -c tests/fixtures/crm.sql.gz | on_host 'docker exec -i poldrix-test-pg psql -q -U postgres -d crm -v ON_ERROR_STOP=1' >/dev/null
  on_host 'docker exec poldrix-test-pg psql -q -U postgres -d crm -c "GRANT SELECT ON ALL TABLES IN SCHEMA public TO crm_reader"' >/dev/null
  echo "loaded: $(on_host 'docker exec poldrix-test-pg psql -U postgres -d crm -Atc "select count(*) from customers"') customers, $(on_host 'docker exec poldrix-test-pg psql -U postgres -d crm -Atc "select count(*) from orders"') orders"
fi

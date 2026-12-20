#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Check the user-code firewall (deploy/host/poldrix-egress.sh) from throwaway containers on the
# notebook and pipeline networks: LAN, host and other Docker networks refused; the internet and
# the platform's public names (via Traefik on the same network) reachable. And that Trino has no
# route out (internal networks only) but still reaches what it needs.
#   scripts/check-egress.sh
set -uo pipefail
. "$(dirname "$0")/lib/site.sh"
DOMAIN=${DOMAIN:-$(sed -n 's/^DOMAIN=//p' .env | tail -1)}
on_host DOMAIN="$DOMAIN" TAG="$POLDRIX_IMAGE_TAG" 'bash -s' <<'REMOTE'
img=ghcr.io/poldrix-org/poldrix-notebook:$TAG
gw=$(ip -4 route | awk "/default/ {print \$3; exit}")
lan=$(ip -4 -o addr show scope global | awk "{print \$4}" | grep -v "^172\." | head -1 | cut -d/ -f1)
fail=0
for net in poldrix_nb poldrix_pipelines; do
  out=$(docker run --rm --network $net --entrypoint sh "$img" -c "
    probe() { timeout 6 curl -sk -o /dev/null -w %{http_code} \"\$1\" 2>/dev/null; true; }
    for u in http://$gw/ https://$lan/ http://172.17.0.1/ http://100.100.100.100/ http://169.254.169.254/; do
      echo \"block \$u \$(probe \$u)\"; done
    for u in https://pypi.org/simple/pip/ https://$DOMAIN/healthz https://trino.$DOMAIN/v1/info \
             https://catalog.$DOMAIN/health https://auth.$DOMAIN/realms/poldrix; do
      echo \"allow \$u \$(probe \$u)\"; done")
  while read -r want url code; do
    ok=0
    { [ "$want" = block ] && [ "$code" = 000 ]; } && ok=1
    { [ "$want" = allow ] && [ "$code" != 000 ] && [ "${code:0:1}" != 5 ]; } && ok=1
    [ $ok = 1 ] && echo "✓ $net $want $url ($code)" || { echo "✗ $net $want $url ($code)"; fail=1; }
  done <<< "$out"
done
# Trino: no route out (its networks are internal); Keycloak / Lakekeeper through Traefik, S3 direct
trino_out=$(docker exec poldrix-trino-1 sh -c '
  probe() { timeout 6 curl -sk -o /dev/null -w %{http_code} "$1" 2>/dev/null; true; }
  echo "block https://pypi.org/simple/pip/ $(probe https://pypi.org/simple/pip/)"
  echo "block http://1.1.1.1/ $(probe http://1.1.1.1/)"
  echo "allow https://auth.'"$DOMAIN"'/realms/poldrix $(probe https://auth.'"$DOMAIN"'/realms/poldrix)"
  echo "allow https://catalog.'"$DOMAIN"'/health $(probe https://catalog.'"$DOMAIN"'/health)"
  echo "allow http://seaweed-s3:8333/ $(probe http://seaweed-s3:8333/)"
  echo "allow http://studio:8000/healthz $(probe http://studio:8000/healthz)"')
while read -r want url code; do
  ok=0
  { [ "$want" = block ] && [ "$code" = 000 ]; } && ok=1
  { [ "$want" = allow ] && [ "$code" != 000 ] && [ "${code:0:1}" != 5 ]; } && ok=1
  [ $ok = 1 ] && echo "✓ trino $want $url ($code)" || { echo "✗ trino $want $url ($code)"; fail=1; }
done <<< "$trino_out"
# compose can drop network aliases when it reattaches a container to a recreated network
for spec in "poldrix-traefik-1 poldrix_nb $DOMAIN" "poldrix-traefik-1 poldrix_pipelines $DOMAIN" \
            "poldrix-jupyterhub-1 poldrix_nb jupyterhub" \
            "poldrix-traefik-1 poldrix_query auth.$DOMAIN" "poldrix-traefik-1 poldrix_query catalog.$DOMAIN"; do
  set -- $spec
  docker inspect -f "{{json (index .NetworkSettings.Networks \"$2\").DNSNames}}" "$1" | grep -q "\"$3\"" \
    && echo "✓ $1 answers as $3 on $2" || { echo "✗ $1 lost its alias $3 on $2 (reconnect with --alias)"; fail=1; }
done
[ $fail = 0 ] && echo OK || { echo FAILED; exit 1; }
REMOTE

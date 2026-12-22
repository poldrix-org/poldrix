set -eu
say() { echo "[poldrix-init] $*"; }
# A test installation (./poldrix setup --test-site): only there are the tests' own accounts made (the smoke test's service
# account, the group poldrix-test whose automated test accounts skip the second factor). Anywhere else they're taken away.
TEST_SITE=''
[ "${POLDRIX_TEST_SITE:-}" = 1 ] && TEST_SITE=1
# (curl, jq and psql are in the image: images/tools)

# ── databases for services added after the first install (idempotent) ──
ensure_db() { db=$1; pw=$2
  psql -h poldrix-db -U postgres -v ON_ERROR_STOP=1 -qtA \
    -v db="$db" -v pw="$pw" <<'SQL'
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'db', :'pw')
  WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'db') \gexec
SELECT format('CREATE DATABASE %I OWNER %I', :'db', :'db')
  WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'db') \gexec
SQL
  say "database $db ready"; }
ensure_db superset "$SUPERSET_DB_PASSWORD"
ensure_db openmetadata "$OPENMETADATA_DB_PASSWORD"
ensure_db mlflow "$MLFLOW_DB_PASSWORD"

# ── RisingWave: a fresh cluster's root has no password; give it one ──
# (the password through psql's stdin (printf is the shell's own), never on a command line; and no going on without it:
# a root without a password is open to everything on the realtime network)
rw_root=""
for _ in $(seq 1 60); do
  if printf "ALTER USER root WITH PASSWORD '%s';\n" "$(printf '%s' "$RISINGWAVE_ROOT_PASSWORD" | sed "s/'/''/g")" |
       PGPASSWORD="" psql -h risingwave -p 4566 -U root -d dev -qtA -v ON_ERROR_STOP=1 >/dev/null 2>&1; then
    say "risingwave root password initialised"; rw_root=1; break
  fi
  if PGPASSWORD="$RISINGWAVE_ROOT_PASSWORD" psql -h risingwave -p 4566 -U root -d dev -qtAc "select 1" >/dev/null 2>&1; then
    say "risingwave root password set"; rw_root=1; break
  fi
  sleep 3
done
[ -n "$rw_root" ] || { say "risingwave FAILED: its root password isn't set and RisingWave didn't answer in 3 minutes"; exit 1; }

# ── bucket ──
code=$(curl -s -o /tmp/out -w '%{http_code}' -X PUT \
  --aws-sigv4 "aws:amz:us-east-1:s3" --user "$S3_ACCESS_KEY:$S3_SECRET_KEY" \
  "http://seaweed-s3:8333/$S3_BUCKET")
case "$code" in
  200) say "bucket $S3_BUCKET created" ;;
  409) say "bucket $S3_BUCKET exists" ;;
  *)   say "bucket FAILED ($code)"; cat /tmp/out; exit 1 ;;
esac

# ── token for the operator service account ──
TOKEN=$(curl -sf "https://auth.$DOMAIN/realms/poldrix/protocol/openid-connect/token" \
  -d grant_type=client_credentials -d client_id=poldrix-ops \
  --data-urlencode "client_secret=$OPS_CLIENT_SECRET" -d scope=openid | jq -r .access_token)
LK=http://lakekeeper:8181/management/v1
api() { m=$1; p=$2; shift 2
  curl -sS --fail-with-body -X "$m" "$LK$p" -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' "$@"; }

# ── bootstrap: poldrix-ops becomes the initial (operator) admin ──
if [ "$(api GET /info | jq -r .bootstrapped)" = "true" ]; then
  say "lakekeeper already bootstrapped"
else
  say "bootstrapping lakekeeper"
  api POST /bootstrap --data '{"accept-terms-of-use": true, "is-operator": true}' >/dev/null
fi

# ── warehouse (storage settings are re-applied on every run) ──
jq -n --arg b "$S3_BUCKET" --arg wh "$WAREHOUSE" --arg ep "https://s3.$DOMAIN" \
      --arg ak "$LAKEKEEPER_S3_ACCESS_KEY" --arg sk "$LAKEKEEPER_S3_SECRET_KEY" '{
  "storage-profile": { type: "s3", bucket: $b, "key-prefix": $wh, endpoint: $ep,
    region: "us-east-1", "path-style-access": true, flavor: "s3-compat",
    "sts-enabled": true, "sts-endpoint": $ep,
    "sts-role-arn": "arn:aws:iam::000000000000:role/LakekeeperVending" },
  "storage-credential": { type: "s3", "credential-type": "access-key",
    "access-key-id": $ak, "secret-access-key": $sk } }' > /tmp/storage.json
WH_ID=$(api GET /warehouse | jq -r --arg n "$WAREHOUSE" '.warehouses[] | select(.name==$n) | .id')
if [ -n "$WH_ID" ]; then
  api POST "/warehouse/$WH_ID/storage" --data @/tmp/storage.json >/dev/null
  say "warehouse $WAREHOUSE exists ($WH_ID), storage settings applied"
else
  say "creating warehouse $WAREHOUSE"
  jq --arg wh "$WAREHOUSE" '. + {"warehouse-name": $wh}' /tmp/storage.json > /tmp/wh.json
  WH_ID=$(api POST /warehouse --data @/tmp/wh.json | jq -r .id)
fi

# ── permissions (only written when missing) ──
grant() { scope=$1; type=$2; user=$3
  if api GET "/permissions/$scope/assignments" | jq -e --arg t "$type" --arg u "oidc~$user" \
       '.assignments[] | select(.type==$t and .user==$u)' >/dev/null; then
    say "  $scope $type -> $user (exists)"
  else
    api POST "/permissions/$scope/assignments" \
      --data "{\"writes\":[{\"type\":\"$type\",\"user\":\"oidc~$user\"}]}" >/dev/null
    say "  $scope $type -> $user (granted)"
  fi; }
# ── Keycloak clients added after the initial realm import (create or update) ──
# admin API + master realm directly (Traefik's lan-only route admits no Docker network)
KC=http://keycloak:8080
KTOKEN=$(curl -sf "$KC/realms/master/protocol/openid-connect/token" -d grant_type=password \
  -d client_id=admin-cli -d username=admin --data-urlencode "password=$KEYCLOAK_ADMIN_PASSWORD" | jq -r .access_token)
# (no admin token: the clients below stay as they were. Loud, not fatal: a failing poldrix-init keeps the whole platform down)
[ -n "$KTOKEN" ] && [ "$KTOKEN" != null ] || say "WARNING: no Keycloak admin token: Keycloak clients NOT updated (redirect URIs, mappers)"
aud() { jq -n --arg a "$1" '{name: ("aud-" + $a), protocol: "openid-connect", protocolMapper: "oidc-audience-mapper",
          config: {"included.client.audience": $a, "access.token.claim": "true", "id.token.claim": "false"}}'; }
groups_mapper='{"name":"groups","protocol":"openid-connect","protocolMapper":"oidc-group-membership-mapper","config":{"claim.name":"groups","full.path":"false","access.token.claim":"true","id.token.claim":"true","userinfo.token.claim":"true"}}'
ensure_client() { cid=$1; file=$2
  H="Authorization: Bearer $KTOKEN"
  id=$(curl -sf "$KC/admin/realms/poldrix/clients?clientId=$cid" -H "$H" | jq -r '.[0].id // empty')
  if [ -n "$id" ]; then
    jq 'del(.protocolMappers)' "$file" | curl -sf -X PUT "$KC/admin/realms/poldrix/clients/$id" \
      -H "$H" -H 'Content-Type: application/json' --data @- && say "keycloak client $cid updated"
    # mappers are not part of a client PUT: add the ones that are missing
    have=$(curl -sf "$KC/admin/realms/poldrix/clients/$id/protocol-mappers/models" -H "$H" | jq -c '[.[].name]')
    jq -c --argjson have "$have" '.protocolMappers[] | select(.name as $n | $have | index($n) | not)' "$file" |
    while read -r m; do
      echo "$m" | curl -sf -X POST "$KC/admin/realms/poldrix/clients/$id/protocol-mappers/models" \
        -H "$H" -H 'Content-Type: application/json' --data @- \
        && say "  mapper $(echo "$m" | jq -r .name) added to $cid"
    done
  else
    curl -sf -X POST "$KC/admin/realms/poldrix/clients" -H "$H" \
      -H 'Content-Type: application/json' --data @"$file" && say "keycloak client $cid created"
  fi; }
jq -n --arg d "$DOMAIN" --arg s "$STUDIO_CLIENT_SECRET" \
  --argjson m1 "$(aud lakekeeper)" --argjson m2 "$(aud trino)" --argjson m3 "$groups_mapper" '{
  clientId: "studio", name: "Studio", secret: $s, publicClient: false, standardFlowEnabled: true,
  directAccessGrantsEnabled: false, redirectUris: ["https://\($d)/callback", "https://\($d)/"],
  attributes: {"post.logout.redirect.uris": "https://\($d)/*", "pkce.code.challenge.method": "S256"},
  protocolMappers: [$m1, $m2, $m3] }' > /tmp/studio.json
# (Studio sends PKCE on every sign-in; Keycloak refuses a sign-in to Studio without it, so a stolen code is no use alone)
ensure_client studio /tmp/studio.json
jq -n --arg d "$DOMAIN" --arg nb "${NOTEBOOKS_HOST:-notebooks.$DOMAIN}" --arg s "$JUPYTERHUB_CLIENT_SECRET" \
  --argjson m1 "$(aud lakekeeper)" --argjson m2 "$(aud trino)" --argjson m3 "$groups_mapper" '{
  clientId: "jupyterhub", name: "Notebooks", secret: $s, publicClient: false, standardFlowEnabled: true,
  directAccessGrantsEnabled: false, redirectUris: ["https://\($nb)/hub/oauth_callback"],
  attributes: {"access.token.lifespan": "7200", "post.logout.redirect.uris": "https://\($nb)/*"},
  protocolMappers: [$m1, $m2, $m3] }' > /tmp/jupyterhub.json
ensure_client jupyterhub /tmp/jupyterhub.json
jq -n --arg d "$DOMAIN" --arg s "$SUPERSET_CLIENT_SECRET" \
  --argjson m1 "$(aud trino)" --argjson m2 "$(aud lakekeeper)" --argjson m3 "$groups_mapper" '{
  clientId: "superset", name: "Reports", secret: $s, publicClient: false, standardFlowEnabled: true,
  directAccessGrantsEnabled: false,
  redirectUris: ["https://reports.\($d)/oauth-authorized/keycloak", "https://reports.\($d)/api/v1/database/oauth2/"],
  attributes: {"post.logout.redirect.uris": "https://reports.\($d)/*"},
  protocolMappers: [$m1, $m2, $m3] }' > /tmp/superset.json
ensure_client superset /tmp/superset.json
jq -n --arg d "$DOMAIN" --arg s "$OPENMETADATA_CLIENT_SECRET" '{
  clientId: "openmetadata", name: "Governance", secret: $s, publicClient: false,
  standardFlowEnabled: true, directAccessGrantsEnabled: false,
  redirectUris: ["https://governance.\($d)/callback"], webOrigins: ["https://governance.\($d)"],
  attributes: {"post.logout.redirect.uris": "https://governance.\($d)/*"}, protocolMappers: [] }' > /tmp/om.json
ensure_client openmetadata /tmp/om.json
# Exact callback paths for the clients of the initial realm import (it doesn't run again on an existing realm): what
# Lakekeeper's UI and Trino's web UI really send, no wildcards
for c in "lakekeeper|https://catalog.$DOMAIN/ui/callback|https://catalog.$DOMAIN/ui/logout##https://catalog.$DOMAIN/ui/" \
         "trino|https://trino.$DOMAIN/oauth2/callback|https://trino.$DOMAIN/ui/logout/logout.html"; do
  cid=${c%%|*}; rest=${c#*|}; cb=${rest%%|*}; out=${rest#*|}          # (POSIX sh: this runs in alpine's /bin/sh)
  id=$(curl -sf "$KC/admin/realms/poldrix/clients?clientId=$cid" -H "Authorization: Bearer $KTOKEN" | jq -r '.[0].id // empty')
  [ -n "$id" ] && jq -n --arg cb "$cb" --arg out "$out" --argjson a "$(curl -sf "$KC/admin/realms/poldrix/clients/$id" -H "Authorization: Bearer $KTOKEN" | jq .attributes)" \
      '{redirectUris: [$cb], attributes: ($a + {"post.logout.redirect.uris": $out, "oauth2.device.authorization.grant.enabled": "false"})}' |
    curl -sf -X PUT "$KC/admin/realms/poldrix/clients/$id" -H "Authorization: Bearer $KTOKEN" -H 'Content-Type: application/json' --data @- \
    && say "keycloak client $cid: callback $cb" || say "WARNING: keycloak client $cid: callback NOT updated"
done
jq -n --arg s "$OPENMETADATA_SYNC_SECRET" --argjson m1 "$(aud trino)" --argjson m2 "$(aud openmetadata)" '{
  clientId: "openmetadata-sync", name: "Governance: metadata scanner", secret: $s,
  publicClient: false, standardFlowEnabled: false, directAccessGrantsEnabled: false,
  serviceAccountsEnabled: true, attributes: {"access.token.lifespan": "7200"},
  protocolMappers: [$m1, $m2] }' > /tmp/om-sync.json
ensure_client openmetadata-sync /tmp/om-sync.json
# audience scopes Studio attaches to workspace identities (it may not manage mappers itself)
for a in lakekeeper trino; do
  if ! curl -sf "$KC/admin/realms/poldrix/client-scopes" -H "Authorization: Bearer $KTOKEN" |
       jq -e --arg n "poldrix-aud-$a" '.[] | select(.name == $n)' >/dev/null; then
    jq -n --arg a "$a" --argjson m "$(aud $a)" '{name: ("poldrix-aud-" + $a), protocol: "openid-connect",
      attributes: {"include.in.token.scope": "false", "display.on.consent.screen": "false"},
      protocolMappers: [$m]}' | curl -sf -X POST "$KC/admin/realms/poldrix/client-scopes" \
      -H "Authorization: Bearer $KTOKEN" -H 'Content-Type: application/json' --data @- \
      && say "client scope poldrix-aud-$a created"
  fi
done
# Studio manages workspace identities (one service-account client per workspace)
jq -n --arg s "$STUDIO_KC_SECRET" '{clientId: "studio-kc", name: "Studio: workspace identities", secret: $s,
  publicClient: false, standardFlowEnabled: false, directAccessGrantsEnabled: false,
  serviceAccountsEnabled: true, protocolMappers: []}' > /tmp/studio-kc.json
ensure_client studio-kc /tmp/studio-kc.json
KH="Authorization: Bearer $KTOKEN"
# The realm's name on the sign-in page: a realm is imported only once, so later changes to it are made here
curl -sf -X PUT "$KC/admin/realms/poldrix" -H "$KH" -H 'Content-Type: application/json' -d '{"displayName": "Poldrix"}' >/dev/null ||
  say "WARNING: the sign-in page's name (the realm's display name) wasn't set"
kcid=$(curl -sf "$KC/admin/realms/poldrix/clients?clientId=studio-kc" -H "$KH" | jq -r '.[0].id')
sa=$(curl -sf "$KC/admin/realms/poldrix/clients/$kcid/service-account-user" -H "$KH" | jq -r .id)
rm=$(curl -sf "$KC/admin/realms/poldrix/clients?clientId=realm-management" -H "$KH" | jq -r '.[0].id')
# Only create-client: Studio registers workspace identities through the client registration
# endpoint and manages each with that client's own registration access token, so it can't read
# or change any other client (studio, trino, jupyterhub, ...). Older deployments granted the
# client-management roles: those are taken away again.
roles=$(curl -sf "$KC/admin/realms/poldrix/clients/$rm/roles" -H "$KH")
printf '%s' "$roles" | jq '[.[] | select(.name == "create-client")]' |
  curl -sf -X POST "$KC/admin/realms/poldrix/users/$sa/role-mappings/clients/$rm" \
    -H "$KH" -H 'Content-Type: application/json' --data @- && say "  studio-kc may register clients"
printf '%s' "$roles" | jq '[.[] | select(.name == "manage-clients" or .name == "view-clients" or .name == "query-clients")]' |
  curl -sf -X DELETE "$KC/admin/realms/poldrix/users/$sa/role-mappings/clients/$rm" \
    -H "$KH" -H 'Content-Type: application/json' --data @- && say "  studio-kc may not manage other clients"
# Client registration (authenticated): allow the audience scopes workspace identities need on
# top of the realm's default scopes.
pol=$(curl -sf "$KC/admin/realms/poldrix/components?type=org.keycloak.services.clientregistration.policy.ClientRegistrationPolicy" -H "$KH" |
  jq -c '.[] | select(.subType == "authenticated" and .providerId == "allowed-client-templates")')
[ -n "$pol" ] && printf '%s' "$pol" | jq '.config["allowed-client-scopes"] = ["poldrix-aud-lakekeeper", "poldrix-aud-trino"]' |
  curl -sf -X PUT "$KC/admin/realms/poldrix/components/$(printf '%s' "$pol" | jq -r .id)" \
    -H "$KH" -H 'Content-Type: application/json' --data @- && say "  client registration may use poldrix-aud-* scopes"
# Keycloak 26.8+: admin-API tokens need the kc-admin-api scope (audience .../admin/realms/poldrix)
scope=$(curl -sf "$KC/admin/realms/poldrix/client-scopes" -H "$KH" | jq -r '.[] | select(.name == "kc-admin-api") | .id')
[ -n "$scope" ] && curl -sf -X PUT "$KC/admin/realms/poldrix/clients/$kcid/default-client-scopes/$scope" \
  -H "$KH" && say "  studio-kc gets the kc-admin-api scope"
# Refused sign-ins in Studio's audit log: the realm keeps these events for a week, Studio may read them (only that)
jq -n '{eventsEnabled: true, eventsExpiration: 604800, enabledEventTypes: ["LOGIN_ERROR", "RESET_PASSWORD_ERROR",
  "UPDATE_CREDENTIAL", "USER_DISABLED_BY_TEMPORARY_LOCKOUT", "USER_DISABLED_BY_PERMANENT_LOCKOUT"]}' |
  curl -sf -X PUT "$KC/admin/realms/poldrix/events/config" -H "$KH" -H 'Content-Type: application/json' --data @- && say "  refused sign-ins are kept"
printf '%s' "$roles" | jq '[.[] | select(.name == "view-events")]' |
  curl -sf -X POST "$KC/admin/realms/poldrix/users/$sa/role-mappings/clients/$rm" \
    -H "$KH" -H 'Content-Type: application/json' --data @- && say "  studio-kc may read them"

say "sign-in policy"
# docs/onboarding.md: invite-only, password policy, brute-force lockout, 2FA for every person.
# Password reset and email verification need outgoing mail: the SMTP server in SMTP_* (as Studio's mailer: config.py),
# RESEND_API_KEY alone being short for Resend's. Without one the realm's mail settings are cleared (a drill's copy mails nobody).
s_host=${SMTP_HOST:-}; s_port=${SMTP_PORT:-}; s_user=${SMTP_USER:-}; s_pass=${SMTP_PASSWORD:-}
if [ -z "$s_host" ] && [ -n "${RESEND_API_KEY:-}" ]; then
  s_host=smtp.resend.com; s_port=${s_port:-465}; s_user=${s_user:-resend}; s_pass=${s_pass:-$RESEND_API_KEY}
fi
s_port=${s_port:-587}
s_sec=${SMTP_SECURITY:-}; [ -n "$s_sec" ] || { [ "$s_port" = 465 ] && s_sec=ssl || s_sec=starttls; }
if [ -n "$s_host" ]; then
  smtp=$(jq -n --arg h "$s_host" --arg p "$s_port" --arg sec "$s_sec" --arg u "$s_user" --arg pw "$s_pass" \
    --arg f "${MAIL_FROM:-noreply@${MAIL_DOMAIN:-$DOMAIN}}" '{host: $h, port: $p, from: $f, fromDisplayName: "poldrix",
    ssl: (if $sec == "ssl" then "true" else "false" end), starttls: (if $sec == "starttls" then "true" else "false" end)}
    + (if $u != "" then {auth: "true", user: $u, password: $pw} else {auth: "false"} end)')
  mail=true
else
  smtp='{}'; mail=false
fi
# How long a sign-in lasts: it ends after POLDRIX_SESSION_IDLE_DAYS (1-30, default 7) days without use, and after 30
# days in any case (Studio's own session cookie lasts 30 days). One length for everyone, so no "Keep me signed in" box.
# Admin pages still ask for a fresh sign-in after 24 h (auth.require_recent_auth).
days=${POLDRIX_SESSION_IDLE_DAYS:-7}
case "$days" in
  ''|*[!0-9]*) say "  POLDRIX_SESSION_IDLE_DAYS=$days isn't a number of days: 7"; days=7 ;;
  *) [ "$days" -ge 1 ] || days=1; [ "$days" -le 30 ] || days=30 ;;
esac
idle=$((days * 86400)); max=2592000
# With a directory, no "Forgot password?": its accounts sign in there only, and an address the directory sent proves
# nothing here (a password set by mail would get round the directory). A break-glass admin who forgot theirs gets a
# new one from Keycloak's console (master realm's admin).
reset=$mail
case "${DIRECTORY_SOURCE:-}" in
  scim|sim) reset=false ;;
esac
jq -n --argjson smtp "$smtp" --argjson mail "$reset" --argjson idle "$idle" --argjson max "$max" '{
  registrationAllowed: false, resetPasswordAllowed: $mail, verifyEmail: false, loginWithEmailAllowed: true,
  passwordPolicy: "length(12) and notUsername and notEmail and passwordHistory(3)",
  bruteForceProtected: true, permanentLockout: false, failureFactor: 10, waitIncrementSeconds: 60,
  maxFailureWaitSeconds: 900, maxDeltaTimeSeconds: 43200, quickLoginCheckMilliSeconds: 1000,
  minimumQuickLoginWaitSeconds: 60,
  rememberMe: false, ssoSessionIdleTimeout: $idle, ssoSessionMaxLifespan: $max,
  ssoSessionIdleTimeoutRememberMe: $idle, ssoSessionMaxLifespanRememberMe: $max,
  webAuthnPolicyRpEntityName: "poldrix", smtpServer: $smtp, loginTheme: "poldrix"}' |
  curl -sf -X PUT "$KC/admin/realms/poldrix" -H "$KH" -H 'Content-Type: application/json' --data @- \
  && say "  password policy, lockout, sessions ($days idle days, 30 at most)$( [ "$mail" = true ] && echo ", email ($s_host)" )$( [ "$reset" = true ] && echo ", password reset" )"
# An email address is who someone is to Poldrix (invitations, group pickers, approvals find people by it): only admins
# change it. Someone who could set their own to a newcomer's address would be added in their place.
prof=$(curl -sf "$KC/admin/realms/poldrix/users/profile" -H "$KH") &&
  printf '%s' "$prof" | jq '.attributes |= map(if .name == "email" then .permissions.edit = ["admin"] else . end)' |
  curl -sf -X PUT "$KC/admin/realms/poldrix/users/profile" -H "$KH" -H 'Content-Type: application/json' --data @- >/dev/null \
  && say "  email addresses: changed by admins only" || say "WARNING: people can still change their own email address"
# The first admin's email (./poldrix setup asks for it): platform alerts and mail reach them. Set once, while the account
# has none (an admin changes it later, in Keycloak's console).
if [ -n "${POLDRIX_ADMIN_EMAIL:-}" ]; then
  A=8c3e7a10-0c10-4c10-8c10-00000000a001
  cur=$(curl -sf "$KC/admin/realms/poldrix/users/$A" -H "$KH" | jq -r '.email // empty') || cur=unknown
  if [ -z "$cur" ]; then
    jq -n --arg e "$POLDRIX_ADMIN_EMAIL" '{email: $e, emailVerified: true}' |
      curl -sf -X PUT "$KC/admin/realms/poldrix/users/$A" -H "$KH" -H 'Content-Type: application/json' --data @- \
      && say "  the first admin's email: $POLDRIX_ADMIN_EMAIL"
  fi
fi
# The master realm (Keycloak's own admins) gets the same lockout; its console is LAN-only at Traefik
curl -sf -X PUT "$KC/admin/realms/master" -H "$KH" -H 'Content-Type: application/json' --data '{
  "bruteForceProtected": true, "permanentLockout": false, "failureFactor": 10, "waitIncrementSeconds": 60,
  "maxFailureWaitSeconds": 900, "maxDeltaTimeSeconds": 43200, "minimumQuickLoginWaitSeconds": 60}' \
  && say "  master realm: brute-force lockout"
# Sessions (docs/onboarding.md, "Sessions and 2FA"; their length is set above): 2FA once per device and
# session, not on every sign-in. Passkeys (WebAuthn) as an alternative second factor.
wa=$(curl -sf "$KC/admin/realms/poldrix/authentication/flows/browser/executions" -H "$KH" |
     jq -c '.[] | select(.providerId == "webauthn-authenticator") | {id, requirement: "ALTERNATIVE"}')
[ -n "$wa" ] && echo "$wa" | curl -sf -X PUT "$KC/admin/realms/poldrix/authentication/flows/browser/executions" \
  -H "$KH" -H 'Content-Type: application/json' --data @- && say "  passkeys as 2FA"
# Step-up for the admin console (docs/onboarding.md): password + 2FA (or a passkey) within the last 24 hours in this
# browser. Its own flow with levels of authentication: the browser's session is taken only when its password (level 1)
# and its 2FA (level 2) are both less than 24 hours old, else Keycloak asks again; the console wants level 2. Made once
# (# >>> admin-loa ... # <<< admin-loa: also run on its own to apply it to a live Keycloak).
# >>> admin-loa
KF="$KC/admin/realms/poldrix/authentication"
exe_of() { curl -sf "$KF/flows/$(printf '%s' "$1" | jq -sRr @uri)/executions" -H "$KH"; }
req() {   # flow, display name or provider, requirement
  exe_of "$1" | jq -c --arg n "$2" --arg r "$3" '[.[] | select(.displayName == $n or .providerId == $n)][0] | {id, requirement: $r}' |
    curl -sf -X PUT "$KF/flows/$(printf '%s' "$1" | jq -sRr @uri)/executions" -H "$KH" -H 'Content-Type: application/json' --data @-
}
add() { curl -sf -X POST "$KF/flows/$(printf '%s' "$1" | jq -sRr @uri)/executions/execution" -H "$KH" -H 'Content-Type: application/json' --data "{\"provider\": \"$2\"}"; }
sub() { curl -sf -X POST "$KF/flows/$(printf '%s' "$1" | jq -sRr @uri)/executions/flow" -H "$KH" -H 'Content-Type: application/json' \
          --data "{\"alias\": \"$2\", \"type\": \"basic-flow\", \"provider\": \"registration-page-form\", \"description\": \"\"}"; }
loa() {   # flow, level: its "Condition - Level of authentication", 24 hours
  add "$1" conditional-level-of-authentication
  id=$(exe_of "$1" | jq -r '[.[] | select(.providerId == "conditional-level-of-authentication")][0].id')
  curl -sf -X POST "$KF/executions/$id/config" -H "$KH" -H 'Content-Type: application/json' \
    --data "{\"alias\": \"admin-loa-$2\", \"config\": {\"loa-condition-level\": \"$2\", \"loa-max-age\": \"86400\"}}"
  req "$1" conditional-level-of-authentication REQUIRED
}
if ! curl -sf "$KF/flows" -H "$KH" | jq -e '.[] | select(.alias == "browser-admin")' >/dev/null; then
  curl -sf -X POST "$KF/flows" -H "$KH" -H 'Content-Type: application/json' \
    --data '{"alias": "browser-admin", "providerId": "basic-flow", "topLevel": true, "builtIn": false, "description": "Admin console: password and 2FA within 24 hours"}' &&
  add browser-admin auth-cookie && req browser-admin auth-cookie ALTERNATIVE &&
  sub browser-admin "browser-admin forms" && req browser-admin "browser-admin forms" ALTERNATIVE &&
  sub "browser-admin forms" "browser-admin password" && req "browser-admin forms" "browser-admin password" CONDITIONAL &&
  loa "browser-admin password" 1 && add "browser-admin password" auth-username-password-form &&
  req "browser-admin password" auth-username-password-form REQUIRED &&
  sub "browser-admin forms" "browser-admin 2fa" && req "browser-admin forms" "browser-admin 2fa" CONDITIONAL &&
  loa "browser-admin 2fa" 2 && sub "browser-admin 2fa" "browser-admin 2fa choice" && req "browser-admin 2fa" "browser-admin 2fa choice" REQUIRED &&
  add "browser-admin 2fa choice" webauthn-authenticator && req "browser-admin 2fa choice" webauthn-authenticator ALTERNATIVE &&
  add "browser-admin 2fa choice" auth-otp-form && req "browser-admin 2fa choice" auth-otp-form ALTERNATIVE &&
  say "  admin console flow made (levels of authentication, 24 hours)" || say "WARNING: the admin console's flow wasn't made fully"
fi
adminflow=$(curl -sf "$KF/flows" -H "$KH" | jq -r '.[] | select(.alias == "browser-admin") | .id')
ac=$(curl -sf "$KC/admin/realms/poldrix/clients?clientId=security-admin-console" -H "$KH" | jq -r '.[0].id')
[ -n "$adminflow" ] && curl -sf "$KC/admin/realms/poldrix/clients/$ac" -H "$KH" |
  jq --arg f "$adminflow" '.authenticationFlowBindingOverrides.browser = $f
      | .attributes["acr.loa.map"] = "{\"password\":1,\"2fa\":2}" | .attributes["minimum.acr.value"] = "2fa"
      | .attributes["client.session.idle.timeout"] = "86400" | .attributes["client.session.max.lifespan"] = "86400"' |
  curl -sf -X PUT "$KC/admin/realms/poldrix/clients/$ac" -H "$KH" -H 'Content-Type: application/json' --data @- \
  && say "  admin console: password + 2FA within 24 hours in this browser" || say "WARNING: admin console step-up not set"
# <<< admin-loa
# account kinds (poldrix-admins comes with the realm) and the automated test accounts
# Where people come from (docs/directory.md): builtin (Poldrix's own accounts), scim (a
# customer's directory pushes) or sim (the test directory). With a directory, Studio's own Keycloak account for its accounts
# is studio-directory (STUDIO_DIRECTORY_SECRET).
DIR_SOURCE=${DIRECTORY_SOURCE:-builtin}
DIR_SECRET=${STUDIO_DIRECTORY_SECRET:-}
DIR_ON=
[ "$DIR_SOURCE" != builtin ] && [ -n "$DIR_SECRET" ] && DIR_ON=1
DIR_PUSHED=
case "$DIR_SOURCE" in scim|sim) DIR_PUSHED=1 ;; esac
for g in poldrix-guests poldrix-creators ${TEST_SITE:+poldrix-test} poldrix-groups poldrix-directory ${DIR_ON:+poldrix-local}; do
  curl -sf "$KC/admin/realms/poldrix/groups?search=$g&exact=true" -H "$KH" | jq -e 'length > 0' >/dev/null || {
    curl -sf -X POST "$KC/admin/realms/poldrix/groups" -H "$KH" -H 'Content-Type: application/json' \
      --data "{\"name\": \"$g\"}" && say "  group $g created"; }
done
gid() { curl -sf "$KC/admin/realms/poldrix/groups?search=$1&exact=true" -H "$KH" | jq -r '.[0].id // empty'; }
test_gid=$(gid poldrix-test)          # (empty on a site that isn't a test site and never was one)
creators_gid=$(gid poldrix-creators)
if [ -n "$TEST_SITE" ]; then
  for u in poldrix-dev poldrix-dev2; do
    uid=$(curl -sf "$KC/admin/realms/poldrix/users?username=$u&exact=true" -H "$KH" | jq -r '.[0].id // empty')
    [ -n "$uid" ] && curl -sf -X PUT "$KC/admin/realms/poldrix/users/$uid/groups/$test_gid" -H "$KH" >/dev/null
  done
  # the automated test accounts: poldrix-dev builds the tutorials (a creator), poldrix-dev2 is a guest
  uid=$(curl -sf "$KC/admin/realms/poldrix/users?username=poldrix-dev&exact=true" -H "$KH" | jq -r '.[0].id // empty')
  [ -n "$uid" ] && curl -sf -X PUT "$KC/admin/realms/poldrix/users/$uid/groups/$creators_gid" -H "$KH" >/dev/null
fi
# Studio tells account kinds apart (admin / creator / guest) by the groups claim
sid=$(curl -sf "$KC/admin/realms/poldrix/clients?clientId=studio" -H "$KH" | jq -r '.[0].id')
curl -sf "$KC/admin/realms/poldrix/clients/$sid/protocol-mappers/models" -H "$KH" | jq -e '[.[].name] | index("groups")' >/dev/null || {
  printf '%s' "$groups_mapper" | curl -sf -X POST "$KC/admin/realms/poldrix/clients/$sid/protocol-mappers/models" \
    -H "$KH" -H 'Content-Type: application/json' --data @- && say "  groups claim for studio added"; }
# Invitations (Studio): studio-kc may create and manage people *only* in poldrix-guests and
# poldrix-creators (Keycloak fine-grained admin permissions v2), never poldrix-admins, other users,
# service accounts or clients. Verified: it can't read or reset an admin's account.
curl -sf -X PUT "$KC/admin/realms/poldrix" -H "$KH" -H 'Content-Type: application/json' \
  --data '{"adminPermissionsEnabled": true}' >/dev/null
ap=$(curl -sf "$KC/admin/realms/poldrix/clients?clientId=admin-permissions" -H "$KH" | jq -r '.[0].id // empty')
kcid=$(curl -sf "$KC/admin/realms/poldrix/clients?clientId=studio-kc" -H "$KH" | jq -r '.[0].id')
if [ -n "$ap" ]; then
  AZ="$KC/admin/realms/poldrix/clients/$ap/authz/resource-server"
  upsert_perm() {   # name, body (JSON)
    enc=$(printf '%s' "$1" | jq -sRr @uri)
    id_=$(curl -sf "$AZ/permission?name=$enc&exact=true" -H "$KH" | jq -r '.[0].id // empty')
    if [ -n "$id_" ]; then
      printf '%s' "$2" | jq --arg id "$id_" '. + {id: $id}' | curl -sf -X PUT "$AZ/permission/scope/$id_" \
        -H "$KH" -H 'Content-Type: application/json' --data @-
    else
      printf '%s' "$2" | curl -sf -X POST "$AZ/permission/scope" -H "$KH" -H 'Content-Type: application/json' --data @- >/dev/null
    fi
  }
  del_perm() {   # name: a permission that's no more
    id_=$(curl -sf "$AZ/permission?name=$(printf '%s' "$1" | jq -sRr @uri)&exact=true" -H "$KH" | jq -r '.[0].id // empty')
    [ -z "$id_" ] || curl -sf -X DELETE "$AZ/policy/$id_" -H "$KH" || true
  }
  upsert_pol() {   # name, client ids (JSON list), POSITIVE|NEGATIVE: prints the policy's id
    enc=$(printf '%s' "$1" | jq -sRr @uri)
    body=$(jq -n --arg n "$1" --argjson c "$2" --arg l "$3" '{name: $n, clients: $c, logic: $l}')
    id_=$(curl -sf "$AZ/policy?name=$enc&exact=true" -H "$KH" | jq -r '.[0].id // empty')
    if [ -n "$id_" ]; then
      printf '%s' "$body" | jq --arg id "$id_" '. + {id: $id}' | curl -sf -X PUT "$AZ/policy/client/$id_" \
        -H "$KH" -H 'Content-Type: application/json' --data @- >/dev/null && echo "$id_"
    else
      printf '%s' "$body" | curl -sf -X POST "$AZ/policy/client" -H "$KH" -H 'Content-Type: application/json' --data @- | jq -r .id
    fi
  }
  # How Keycloak decides (FGAP v2): a permission for a group itself counts before the one for all groups (per scope), and
  # every permission that applies has to allow: one that doesn't name the caller refuses it. For an account, that holds for
  # each of its groups: one group that refuses is enough. So each group and scope below has one permission, naming every
  # Studio account it allows; "nobody" refuses all.
  #
  # With a directory (docs/directory.md) Studio has a second Keycloak account, studio-directory (directory/kc.py): it
  # applies what the directory says to the accounts that came from it (group poldrix-directory), directory admins included,
  # which studio-kc may never touch: it disables, enables and signs them out, and moves them between the guests', creators'
  # and rules' groups; with a directory that pushes (SCIM), it also makes their accounts, in poldrix-directory. Neither
  # changes who is in poldrix-admins (Keycloak's mappers do, at sign-in), nor who else is in poldrix-directory. The local
  # admins (the break-glass accounts: in poldrix-admins, not from the directory) are put in poldrix-local at each deploy,
  # closed to both.
  ecid=
  if [ -n "$DIR_ON" ]; then
    jq -n --arg s "$DIR_SECRET" '{clientId: "studio-directory", name: "Studio: accounts from the directory", secret: $s,
      publicClient: false, standardFlowEnabled: false, directAccessGrantsEnabled: false, serviceAccountsEnabled: true,
      protocolMappers: []}' > /tmp/studio-directory.json
    ensure_client studio-directory /tmp/studio-directory.json
    ecid=$(curl -sf "$KC/admin/realms/poldrix/clients?clientId=studio-directory" -H "$KH" | jq -r '.[0].id // empty')
    [ -n "$scope" ] && [ -n "$ecid" ] && curl -sf -X PUT "$KC/admin/realms/poldrix/clients/$ecid/default-client-scopes/$scope" -H "$KH" >/dev/null
  fi
  both=$(jq -n --arg k "$kcid" --arg e "$ecid" '[$k, $e] | map(select(. != ""))')
  pol=$(upsert_pol studio-kc "$(jq -n --arg k "$kcid" '[$k]')" POSITIVE)
  bpol=$pol
  [ -n "$ecid" ] && bpol=$(upsert_pol "studio-kc and studio-directory" "$both" POSITIVE)
  # "nobody": a client that can never get a token (Keycloak's own realm-management, bearer-only). Not a NEGATIVE policy:
  # one of those permits every other client, a Studio account left over from an earlier setting included.
  deny=$(upsert_pol "nobody" "$(jq -n --arg r "$rm" '[$r]')" POSITIVE)
  [ -n "$rm" ] || deny=
  perm=$(jq -n --arg p "$bpol" --arg g1 "$(gid poldrix-guests)" --arg g2 "$creators_gid" '{name: "studio-kc: guests and creators",
    resourceType: "Groups", resources: [$g1, $g2], policies: [$p], decisionStrategy: "UNANIMOUS",
    scopes: ["view", "manage-members", "view-members", "manage-membership", "manage-membership-of-members"]}')
  upsert_perm "studio-kc: guests and creators" "$perm" && say "  studio-kc${ecid:+ and studio-directory}: manage guests and creators"
  # Groups for row and column security (Studio: Configuration > People & Groups, studio/app/groups.py): studio-kc makes, renames and deletes the
  # groups under poldrix-groups and puts guests and creators in them (studio-directory: the directory's). A permission on a
  # group doesn't reach the groups made under it later, so the grant is on all groups, and every other group (poldrix-admins,
  # poldrix-test, ..., and any group beneath them) is closed again by a permission of its own: Studio may read them (who's in
  # them, whether their accounts are enabled: the people pickers leave a disabled admin out) and never change them;
  # poldrix-guests and poldrix-creators keep theirs, above. The closing comes first, and the grant only when it worked.
  # closed: every other top-level group, and every group beneath any top-level group but poldrix-groups, at any depth
  # (a group made under poldrix-admins, or under the guests' and creators' groups, would otherwise fall under the grant)
  kids() { curl -sf "$KC/admin/realms/poldrix/groups/$1/children?briefRepresentation=true&max=1000" -H "$KH" | jq -r '.[].id' |
    while read -r c; do echo "$c"; kids "$c"; done; }
  top=$(curl -sf "$KC/admin/realms/poldrix/groups?briefRepresentation=true&max=1000" -H "$KH" | jq -c '[.[] | {id, name}]')
  # (with studio-directory, poldrix-admins and poldrix-directory have permissions of their own, below)
  open_top='["poldrix-groups", "poldrix-guests", "poldrix-creators", "poldrix-directory"]'
  [ -n "$ecid" ] && open_top='["poldrix-groups", "poldrix-guests", "poldrix-creators", "poldrix-directory", "poldrix-admins"]'
  others=$( { echo "$top" | jq -r --argjson o "$open_top" '.[] | select(.name as $n | $o | index($n) | not) | .id'
              echo "$top" | jq -r '.[] | select(.name != "poldrix-groups") | .id' | while read -r g; do kids "$g"; done; } |
            jq -R . | jq -sc 'unique')
  [ -n "$top" ] || others=
  closed_ok=
  # (never an empty list: a permission without groups is one for all of them)
  if [ -n "$deny" ] && [ -n "$others" ] && [ "$others" != "[]" ] && upsert_perm "studio-kc: other groups closed" "$(jq -n --arg p "$deny" --argjson r "$others" \
      '{name: "studio-kc: other groups closed", resourceType: "Groups", resources: $r, policies: [$p], decisionStrategy: "UNANIMOUS",
        scopes: ["manage", "manage-members", "manage-membership", "manage-membership-of-members", "impersonate-members"]}')"; then
    closed_ok=1
  fi
  ent=$(gid poldrix-directory)
  if [ -n "$closed_ok" ] && [ -n "$ent" ]; then
    # poldrix-directory itself, and (with studio-directory) poldrix-admins itself: nobody changes who is in them but Keycloak;
    # with a directory that pushes, studio-directory puts the accounts it makes in poldrix-directory
    dscopes='["manage", "manage-membership", "impersonate-members"]'
    [ -n "$ecid" ] && [ -n "$DIR_PUSHED" ] && dscopes='["manage", "impersonate-members"]'
    upsert_perm "Studio: poldrix-directory closed" "$(jq -n --arg p "$deny" --arg e "$ent" --argjson s "$dscopes" '{name:
      "Studio: poldrix-directory closed", resourceType: "Groups", resources: [$e], policies: [$p], decisionStrategy: "UNANIMOUS",
      scopes: $s}')" || closed_ok=
    if [ -n "$ecid" ]; then
      upsert_perm "Studio: poldrix-admins closed" "$(jq -n --arg p "$deny" --arg a "$(gid poldrix-admins)" '{name:
        "Studio: poldrix-admins closed", resourceType: "Groups", resources: [$a], policies: [$p], decisionStrategy: "UNANIMOUS",
        scopes: ["manage", "manage-membership", "impersonate-members"]}')" || closed_ok=
    fi
    # the accounts from the directory: both read them and put them in groups; only studio-directory disables and signs them out
    upsert_perm "Studio: the accounts from the directory" "$(jq -n --arg p "$bpol" --arg e "$ent" '{name: "Studio: the accounts from the directory",
      resourceType: "Groups", resources: [$e], policies: [$p], decisionStrategy: "UNANIMOUS",
      scopes: ["view", "view-members", "manage-membership-of-members"]}')" || closed_ok=
    epol=$pol
    [ -n "$ecid" ] && epol=$(upsert_pol studio-directory "$(jq -n --arg e "$ecid" '[$e]')" POSITIVE)
    [ -z "$ecid" ] && epol=$deny     # (without a directory: nobody)
    upsert_perm "studio-directory: the accounts from the directory" "$(jq -n --arg p "$epol" --arg e "$ent" '{name: "studio-directory: the accounts from the directory",
      resourceType: "Groups", resources: [$e], policies: [$p], decisionStrategy: "UNANIMOUS", scopes: ["manage-members"]}')" || closed_ok=
    if [ -n "$ecid" ] && [ -n "$DIR_PUSHED" ]; then
      upsert_perm "studio-directory: puts its accounts in poldrix-directory" "$(jq -n --arg p "$epol" --arg e "$ent" '{name:
        "studio-directory: puts its accounts in poldrix-directory", resourceType: "Groups", resources: [$e], policies: [$p],
        decisionStrategy: "UNANIMOUS", scopes: ["manage-membership"]}')" || closed_ok=
    else
      del_perm "studio-directory: puts its accounts in poldrix-directory"
    fi
    if [ -n "$ecid" ]; then
      upsert_perm "studio-directory: platform admins from the directory" "$(jq -n --arg p "$epol" --arg a "$(gid poldrix-admins)" '{name:
        "studio-directory: platform admins from the directory", resourceType: "Groups", resources: [$a], policies: [$p], decisionStrategy: "UNANIMOUS",
        scopes: ["manage-members", "manage-membership-of-members"]}')" || closed_ok=
      # the local admins: poldrix-local (closed to both, with the other groups)
      loc=$(gid poldrix-local)
      ent_members=$(curl -sf "$KC/admin/realms/poldrix/groups/$ent/members?briefRepresentation=true&max=100000" -H "$KH" | jq -c '[.[].id]')
      locals=$(curl -sf "$KC/admin/realms/poldrix/groups/$(gid poldrix-admins)/members?briefRepresentation=true&max=100000" -H "$KH" |
        jq -r --argjson e "${ent_members:-[]}" '.[] | select(.id as $i | $e | index($i) | not) | .id')
      [ -n "$loc" ] && [ -n "$ent_members" ] || closed_ok=
      for u in $locals; do
        curl -sf -X PUT "$KC/admin/realms/poldrix/users/$u/groups/$loc" -H "$KH" >/dev/null || closed_ok=
      done
      [ -n "$closed_ok" ] && say "  directory: the local admins ($(printf '%s\n' "$locals" | grep -c .)) are in poldrix-local, out of Studio's reach"
    fi
  fi
  if [ -n "$closed_ok" ]; then
    old_=$(curl -sf "$AZ/policy?name=studio-kc%20%28not%29&exact=true" -H "$KH" | jq -r '.[0].id // empty')
    [ -n "$old_" ] && curl -sf -X DELETE "$AZ/policy/$old_" -H "$KH" && say "  the old policy studio-kc (not) removed (it let every other client through)"
    # (both accounts: Keycloak weighs every permission for all groups together, so one for studio-kc alone would refuse
    # studio-directory the rest. Both secrets are in Studio's container, so splitting these between them would protect nothing.)
    upsert_perm "studio-kc: groups for row and column security" "$(jq -n --arg p "$bpol" '{name: "studio-kc: groups for row and column security",
      resourceType: "Groups", resources: [], policies: [$p], decisionStrategy: "UNANIMOUS", scopes: ["view", "manage", "view-members", "manage-membership"]}')" &&
      say "  studio-kc: manages the groups for row and column security (poldrix-groups), no other group${ecid:+; studio-directory the same, and it alone disables and signs out the accounts from the directory}"
  else
    say "WARNING: Studio may not manage groups (the other groups couldn't be closed to it first): Configuration > People & Groups won't work"
  fi
fi
# 2FA (docs/onboarding.md): everybody has a second factor, of their choice. Studio asks people without one to pick a
# passkey or an authenticator app (its /second-factor page, through Keycloak's own setup pages), and lets them do nothing
# else until then. The other apps (notebooks, reports, governance, the catalog's and Trino's UIs) sign in through the
# browser-apps flow: the realm's own (password, then the second factor someone has), plus a refusal for who has none
# yet, pointing at Studio. Service accounts don't sign in through a browser; on a test site the automated test accounts
# (poldrix-test) are exempt (role poldrix-2fa-exempt). The role exists everywhere, as the flows below name it (a role
# Keycloak can't find would make their condition false, and skip the second factor for everybody); only a test site
# gives it to anyone.
curl -sf "$KC/admin/realms/poldrix/roles/poldrix-2fa-exempt" -H "$KH" >/dev/null || {
  curl -sf -X POST "$KC/admin/realms/poldrix/roles" -H "$KH" -H 'Content-Type: application/json' \
    --data '{"name": "poldrix-2fa-exempt", "description": "No second factor asked (the automated test accounts of a test site)"}' &&
  say "  role poldrix-2fa-exempt"; }
exempt_role=$(curl -sf "$KC/admin/realms/poldrix/roles/poldrix-2fa-exempt" -H "$KH" | jq -c '[.]')
if [ -n "$TEST_SITE" ]; then
  printf '%s' "$exempt_role" |
    curl -sf -X POST "$KC/admin/realms/poldrix/groups/$test_gid/role-mappings/realm" -H "$KH" -H 'Content-Type: application/json' --data @- >/dev/null
else
  # not a test site: nobody skips the second factor (a poldrix-test group or an account given the role earlier loses it)
  if [ -n "$test_gid" ]; then
    printf '%s' "$exempt_role" |
      curl -sf -X DELETE "$KC/admin/realms/poldrix/groups/$test_gid/role-mappings/realm" -H "$KH" -H 'Content-Type: application/json' --data @- >/dev/null &&
      say "  group poldrix-test: no longer exempt from the second factor (not a test site)"
  fi
  curl -sf "$KC/admin/realms/poldrix/roles/poldrix-2fa-exempt/users?max=1000" -H "$KH" | jq -r '.[].id' | while read -r u_; do
    printf '%s' "$exempt_role" |
      curl -sf -X DELETE "$KC/admin/realms/poldrix/users/$u_/role-mappings/realm" -H "$KH" -H 'Content-Type: application/json' --data @- >/dev/null &&
      say "  an account given poldrix-2fa-exempt: no longer exempt (not a test site)"
  done
fi
cfg() {   # flow, provider, alias, config (JSON)
  id=$(exe_of "$1" | jq -r --arg p "$2" '[.[] | select(.providerId == $p)][0].id')
  curl -sf -X POST "$KF/executions/$id/config" -H "$KH" -H 'Content-Type: application/json' \
    --data "{\"alias\": \"$3\", \"config\": $4}"
}
if ! curl -sf "$KF/flows" -H "$KH" | jq -e '.[] | select(.alias == "browser-apps")' >/dev/null; then
  curl -sf -X POST "$KF/flows" -H "$KH" -H 'Content-Type: application/json' \
    --data '{"alias": "browser-apps", "providerId": "basic-flow", "topLevel": true, "builtIn": false, "description": "Apps other than Studio: password, then the second factor, refused without one"}' &&
  add browser-apps identity-provider-redirector && req browser-apps identity-provider-redirector ALTERNATIVE &&
  sub browser-apps "browser-apps forms" && req browser-apps "browser-apps forms" ALTERNATIVE &&
  add "browser-apps forms" auth-username-password-form && req "browser-apps forms" auth-username-password-form REQUIRED &&
  sub "browser-apps forms" "browser-apps 2fa" && req "browser-apps forms" "browser-apps 2fa" CONDITIONAL &&
  add "browser-apps 2fa" conditional-user-configured && req "browser-apps 2fa" conditional-user-configured REQUIRED &&
  add "browser-apps 2fa" webauthn-authenticator && req "browser-apps 2fa" webauthn-authenticator ALTERNATIVE &&
  add "browser-apps 2fa" auth-otp-form && req "browser-apps 2fa" auth-otp-form ALTERNATIVE &&
  sub "browser-apps forms" "browser-apps no 2fa" && req "browser-apps forms" "browser-apps no 2fa" CONDITIONAL &&
  add "browser-apps no 2fa" conditional-user-role && req "browser-apps no 2fa" conditional-user-role REQUIRED &&
  cfg "browser-apps no 2fa" conditional-user-role apps-not-exempt '{"condUserRole": "poldrix-2fa-exempt", "negate": "true"}' &&
  add "browser-apps no 2fa" conditional-sub-flow-executed && req "browser-apps no 2fa" conditional-sub-flow-executed REQUIRED &&
  cfg "browser-apps no 2fa" conditional-sub-flow-executed apps-no-2fa '{"flow_to_check": "browser-apps 2fa", "check_result": "not-executed"}' &&
  add "browser-apps no 2fa" deny-access-authenticator && req "browser-apps no 2fa" deny-access-authenticator REQUIRED &&
  cfg "browser-apps no 2fa" deny-access-authenticator apps-no-2fa-deny "{\"denyErrorMessage\": \"Set up a passkey or an authenticator app in Studio first: https://$DOMAIN/\"}" &&
  say "  browser-apps flow made (the second factor, or set it up in Studio first)" || say "WARNING: the browser-apps flow wasn't made fully"
fi
appsflow=$(curl -sf "$KF/flows" -H "$KH" | jq -r '.[] | select(.alias == "browser-apps") | .id')
for cid in jupyterhub superset openmetadata lakekeeper trino oauth2-proxy; do   # (oauth2-proxy: the admin pages and raw storage)
  id=$(curl -sf "$KC/admin/realms/poldrix/clients?clientId=$cid" -H "$KH" | jq -r '.[0].id // empty')
  [ -n "$appsflow" ] && [ -n "$id" ] || continue
  curl -sf "$KC/admin/realms/poldrix/clients/$id" -H "$KH" | jq --arg f "$appsflow" '.authenticationFlowBindingOverrides.browser = $f' |
    curl -sf -X PUT "$KC/admin/realms/poldrix/clients/$id" -H "$KH" -H 'Content-Type: application/json' --data @- \
    || say "WARNING: $cid: the browser-apps flow not bound"
done
say "  apps other than Studio: second factor required (set up in Studio)"
# Recovery codes (docs/onboarding.md): wherever a passkey or an authenticator app is asked for, a recovery code works too,
# for who made them (Studio offers them after the setup; Account → Password and 2FA). On every deploy, so existing
# installations get them: the form goes into the sub-flow that holds the authenticator app, as one more alternative.
codes_in() {   # a top-level flow
  codes_parent=$(exe_of "$1" | jq -r '. as $a | [range(length) | select($a[.].providerId == "auth-otp-form") | . as $i
             | [range($i) | select($a[.].authenticationFlow == true and $a[.].level == ($a[$i].level - 1))] | last | $a[.].displayName]
           | map(select(endswith("cookie 2fa") | not)) | first // empty')   # (not the cookie's check: it asks for nothing)
  [ -n "$codes_parent" ] || { say "WARNING: $1: no authenticator-app step, so no recovery codes there"; return 0; }
  exe_of "$codes_parent" | jq -e '.[] | select(.providerId == "auth-recovery-authn-code-form")' >/dev/null || add "$codes_parent" auth-recovery-authn-code-form >/dev/null
  req "$codes_parent" auth-recovery-authn-code-form ALTERNATIVE || say "WARNING: $1: recovery codes not switched on"
}
for f in browser browser-apps browser-admin; do codes_in "$f"; done
curl -sf "$KF/required-actions/CONFIGURE_RECOVERY_AUTHN_CODES" -H "$KH" | jq '.enabled = true' |
  curl -sf -X PUT "$KF/required-actions/CONFIGURE_RECOVERY_AUTHN_CODES" -H "$KH" -H 'Content-Type: application/json' --data @- \
  && say "  recovery codes accepted in place of a second factor"
# A browser signed in already (Keycloak's cookie, from Studio or another app) gets into the other apps only as the
# forms would let it: someone without a second factor (not exempt) is refused
# there too, though Studio let them in to choose one. Who has one goes straight in (it was asked for at that sign-in, or
# they set it up since, in that session). How "has one" is told without asking for it: "Condition - user configured"
# looks at the passkey and app steps beside it, and a required step beside them (allow) makes Keycloak skip those
# (alternatives next to a required step are ignored); the refusal looks whether that ran. The cookie and these steps in
# a sub-flow of their own: without a cookie it fails quietly and the directory or the forms come next. The cookie alone
# never lets an account in.
# (# >>> apps-cookie-2fa ... # <<< apps-cookie-2fa: also run on its own to apply it to a live Keycloak)
# >>> apps-cookie-2fa
if ! exe_of browser-apps | jq -e '.[] | select(.displayName == "browser-apps cookie")' >/dev/null; then
  sub browser-apps "browser-apps cookie" && req browser-apps "browser-apps cookie" ALTERNATIVE &&
  add "browser-apps cookie" auth-cookie && req "browser-apps cookie" auth-cookie REQUIRED &&
  sub "browser-apps cookie" "browser-apps cookie 2fa" && req "browser-apps cookie" "browser-apps cookie 2fa" CONDITIONAL &&
  add "browser-apps cookie 2fa" conditional-user-configured && req "browser-apps cookie 2fa" conditional-user-configured REQUIRED &&
  add "browser-apps cookie 2fa" webauthn-authenticator && req "browser-apps cookie 2fa" webauthn-authenticator ALTERNATIVE &&
  add "browser-apps cookie 2fa" auth-otp-form && req "browser-apps cookie 2fa" auth-otp-form ALTERNATIVE &&
  sub "browser-apps cookie 2fa" "browser-apps cookie 2fa set" && req "browser-apps cookie 2fa" "browser-apps cookie 2fa set" REQUIRED &&
  add "browser-apps cookie 2fa set" allow-access-authenticator && req "browser-apps cookie 2fa set" allow-access-authenticator REQUIRED &&
  sub "browser-apps cookie" "browser-apps cookie no 2fa" && req "browser-apps cookie" "browser-apps cookie no 2fa" CONDITIONAL &&
  add "browser-apps cookie no 2fa" conditional-user-role && req "browser-apps cookie no 2fa" conditional-user-role REQUIRED &&
  cfg "browser-apps cookie no 2fa" conditional-user-role apps-cookie-not-exempt '{"condUserRole": "poldrix-2fa-exempt", "negate": "true"}' >/dev/null &&
  add "browser-apps cookie no 2fa" conditional-sub-flow-executed && req "browser-apps cookie no 2fa" conditional-sub-flow-executed REQUIRED &&
  cfg "browser-apps cookie no 2fa" conditional-sub-flow-executed apps-cookie-no-2fa '{"flow_to_check": "browser-apps cookie 2fa", "check_result": "not-executed"}' >/dev/null &&
  add "browser-apps cookie no 2fa" deny-access-authenticator && req "browser-apps cookie no 2fa" deny-access-authenticator REQUIRED &&
  cfg "browser-apps cookie no 2fa" deny-access-authenticator apps-cookie-no-2fa-deny "{\"denyErrorMessage\": \"Set up a passkey or an authenticator app in Studio first: https://$DOMAIN/\"}" >/dev/null &&
  say "  browser-apps: a browser signed in already gets in only with a second factor (or set it up in Studio first)" ||
  say "WARNING: browser-apps: the cookie's second-factor check wasn't made fully"
fi
# (in this order; steps made through the API all have priority 0)
prio_in() {   # flow, step:priority ... (a step by provider or display name, at the flow's own level)
  f_=$1; shift
  for step in "$@"; do
    what=${step%:*} prio=${step##*:}
    exe_of "$f_" | jq -c --arg w "$what" --argjson p "$prio" \
      '[.[] | select(.level == 0 and (.providerId == $w or .displayName == $w))][0] | select(. != null) | .priority = $p' |
      curl -sf -X PUT "$KF/flows/$(printf '%s' "$f_" | jq -sRr @uri)/executions" -H "$KH" -H 'Content-Type: application/json' --data @- >/dev/null ||
      say "WARNING: $f_: the order of its steps wasn't set ($what)"
  done
}
prio_in "browser-apps cookie" auth-cookie:10 "browser-apps cookie 2fa:20" "browser-apps cookie no 2fa:30"
# the cookie at the top admitted anybody: it goes once its sub-flow is complete (on installations from before)
if exe_of "browser-apps cookie no 2fa" | jq -e '.[] | select(.providerId == "deny-access-authenticator")' >/dev/null; then
  for id in $(exe_of browser-apps | jq -r '.[] | select(.level == 0 and .providerId == "auth-cookie") | .id'); do
    curl -sf -X DELETE "$KF/executions/$id" -H "$KH" >/dev/null && say "  browser-apps: the cookie alone no longer lets anybody in" ||
      say "WARNING: browser-apps: the old cookie step NOT removed (anybody signed in elsewhere still gets in)"
  done
fi
prio_in browser-apps "browser-apps cookie:10" identity-provider-redirector:20 "browser-apps forms:30"
# <<< apps-cookie-2fa
# An account from a directory (its attribute sign_in: directory) signs in there only, never with a password here
# (a password an admin gave it in Keycloak's console would make a session the directory never saw). The other apps' and
# the admin console's password forms refuse such an account straight after the password, before a second factor is
# asked. Studio's own sign-in is Keycloak's built-in flow, which can't take a step more: there Studio goes by how the
# session was made (identity_provider: none for a password), audits it and tells the platform admins (directory/engine.py).
# (# >>> directory-no-password ... # <<< directory-no-password: also run on its own to apply it to a live Keycloak)
# >>> directory-no-password
nopw() {   # nopw <flow holding a password form> <alias for its refusal> <steps:priorities, password form first>
  f_=$1 n_=$2; shift 2
  if ! exe_of "$f_" | jq -e --arg n "$n_" '.[] | select(.displayName == $n)' >/dev/null; then
    sub "$f_" "$n_" && req "$f_" "$n_" CONDITIONAL &&
    add "$n_" conditional-user-attribute && req "$n_" conditional-user-attribute REQUIRED &&
    cfg "$n_" conditional-user-attribute "$n_-cond" '{"attribute_name": "sign_in", "attribute_expected_value": "directory", "not": "false"}' >/dev/null &&
    add "$n_" deny-access-authenticator && req "$n_" deny-access-authenticator REQUIRED &&
    cfg "$n_" deny-access-authenticator "$n_-deny" "{\"denyErrorMessage\": \"This account signs in through your organisation's sign-in page, not with a password here: https://$DOMAIN/\"}" >/dev/null &&
    say "  $f_: an account from the directory can't sign in with a password" ||
    { say "WARNING: $f_: an account from the directory may still sign in with a password"; return 0; }
  fi
  prio_in "$f_" "$@"
}
nopw "browser-apps forms" "browser-apps forms directory account" auth-username-password-form:10 \
  "browser-apps forms directory account:15" "browser-apps 2fa:20" "browser-apps no 2fa:30"
exe_of "browser-admin password" >/dev/null 2>&1 &&
  nopw "browser-admin password" "browser-admin directory account" conditional-level-of-authentication:5 \
    auth-username-password-form:10 "browser-admin directory account:15"
# <<< directory-no-password
# Studio offers the choice now: a pending authenticator-app setup that nobody started yet goes (from before the choice)
curl -sf "$KC/admin/realms/poldrix/users?max=2000&briefRepresentation=false" -H "$KH" |
  jq -c '.[] | select((.requiredActions // []) | index("CONFIGURE_TOTP")) | {id, username, requiredActions}' |
  while read -r u; do
    printf '%s' "$u" | jq '{requiredActions: (.requiredActions - ["CONFIGURE_TOTP"])}' |
      curl -sf -X PUT "$KC/admin/realms/poldrix/users/$(printf '%s' "$u" | jq -r .id)" -H "$KH" -H 'Content-Type: application/json' --data @- \
      && say "  $(printf '%s' "$u" | jq -r .username): chooses a passkey or an authenticator app in Studio"
  done

# A passkey, where there is one, is asked for first (the others stay under "Try another way"): Keycloak goes by each person's own
# order of methods, and the authenticator app is usually the older. (Studio does it when one is added, for who it manages.)
curl -sf "$KC/admin/realms/poldrix/users?max=2000&briefRepresentation=true" -H "$KH" |
  jq -r '.[] | select((.username | startswith("service-account-")) | not) | .id' |
  while read -r id; do
    key=$(curl -sf "$KC/admin/realms/poldrix/users/$id/credentials" -H "$KH" |
          jq -r '([.[].type] | index("webauthn")) as $w | ([.[].type] | index("otp")) as $o
                 | if $w != null and $o != null and $w > $o then .[$w].id else empty end')
    [ -n "$key" ] || continue
    curl -sf -X POST "$KC/admin/realms/poldrix/users/$id/credentials/$key/moveToFirst" -H "$KH" \
      && say "  passkey asked for first: one account"
  done || true                                           # (the order of methods is never worth a deploy)

# ── Sign-in at the directory (docs/directory.md): Keycloak brokers it ──
# scim and sim: any OpenID Connect provider (DIRECTORY_OIDC_ISSUER, _CLIENT_ID, _CLIENT_SECRET:
# ./poldrix setup --sign-in scim|sim), its people pushed to Studio by SCIM. Every app goes to the
# directory directly (Studio sends kc_idp_hint; the other apps' flow has it as its default); a first sign-in finds the
# account by the directory's id (dir_id), never by e-mail. The local accounts (the first admin) stay for emergencies:
# Studio's /login?local=1.
R="$KC/admin/realms/poldrix"
# the directory's id for the person (dir_id), and how they sign in: attributes only admins (and the mappers) see and set
curl -sf "$R/users/profile" -H "$KH" | jq '
    def attr($n; $d): {name: $n, displayName: $d, permissions: {view: ["admin"], edit: ["admin"]}, multivalued: false};
    .attributes |= (map(select(.name != "dir_id" and .name != "sign_in"))
                    + [attr("dir_id"; "Directory id"), attr("sign_in"; "Signs in with")])' |
  curl -sf -X PUT "$R/users/profile" -H "$KH" -H 'Content-Type: application/json' --data @- >/dev/null \
  || say "WARNING: user attributes dir_id and sign_in NOT set (sign-in from a directory would lose its id)"
put_idp() {   # alias, body (JSON)
  if curl -sf "$R/identity-provider/instances/$1" -H "$KH" >/dev/null; then
    printf '%s' "$2" | curl -sf -X PUT "$R/identity-provider/instances/$1" -H "$KH" -H 'Content-Type: application/json' --data @- \
      && say "  $1: identity provider updated" || say "WARNING: $1: identity provider NOT updated"
  else
    printf '%s' "$2" | curl -sf -X POST "$R/identity-provider/instances" -H "$KH" -H 'Content-Type: application/json' --data @- \
      && say "  $1: identity provider made" || say "WARNING: $1: identity provider NOT made"
  fi
}
unmap() {   # provider, name: a mapper not wanted any more (never stops the deploy)
  id_=$(curl -sf "$R/identity-provider/instances/$1/mappers" -H "$KH" 2>/dev/null |
        jq -r --arg n "$2" '.[] | select(.name == $n) | .id' 2>/dev/null) || id_=""
  [ -z "$id_" ] || curl -sf -X DELETE "$R/identity-provider/instances/$1/mappers/$id_" -H "$KH" >/dev/null || say "WARNING: $1: mapper $2 NOT removed"
}
mapper() {   # provider, name, type, sync mode, config (JSON)
  have=$(curl -sf "$R/identity-provider/instances/$1/mappers" -H "$KH" | jq -c '[.[] | {key: .name, value: .id}] | from_entries')
  body=$(jq -n --arg a "$1" --arg n "$2" --arg t "$3" --arg m "$4" --argjson c "$5" '{name: $n, identityProviderAlias: $a,
          identityProviderMapper: $t, config: ($c + {syncMode: $m})}')
  id_=$(printf '%s' "$have" | jq -r --arg n "$2" '.[$n] // empty')
  if [ -n "$id_" ]; then
    printf '%s' "$body" | jq --arg id "$id_" '. + {id: $id}' | curl -sf -X PUT "$R/identity-provider/instances/$1/mappers/$id_" \
      -H "$KH" -H 'Content-Type: application/json' --data @-
  else
    printf '%s' "$body" | curl -sf -X POST "$R/identity-provider/instances/$1/mappers" -H "$KH" -H 'Content-Type: application/json' --data @-
  fi || say "WARNING: $1: mapper $2 NOT set"
}
refuse_flow() {   # alias, what, message: a first sign-in is refused. The accounts come from the directory's push, linked
                  # to its sign-in already: someone without one is someone the directory didn't send (never made here)
  f="$1 unknown account"
  curl -sf "$KF/flows" -H "$KH" | jq -e --arg a "$f" '.[] | select(.alias == $a)' >/dev/null && return 0
  curl -sf -X POST "$KF/flows" -H "$KH" -H 'Content-Type: application/json' --data "$(jq -n --arg a "$f" --arg d "$2" \
    '{alias: $a, providerId: "basic-flow", topLevel: true, builtIn: false, description: $d}')" >/dev/null &&
  add "$f" deny-access-authenticator && req "$f" deny-access-authenticator REQUIRED &&
  cfg "$f" deny-access-authenticator "$1-unknown-deny" "$(jq -nc --arg m "$3" '{denyErrorMessage: $m}')" >/dev/null &&
  say "  $1: a sign-in without an account is refused" || say "WARNING: $1: the refusal of unknown sign-ins wasn't made fully"
}
drop_idp() {   # alias: not set up any more; the provider goes, so nobody signs in through it (the accounts it made stay,
               # disabled by nothing: a platform admin decides). Never stops the deploy.
  curl -sf "$R/identity-provider/instances/$1" -H "$KH" >/dev/null || return 0
  if curl -sf -X DELETE "$R/identity-provider/instances/$1" -H "$KH" >/dev/null; then
    say "  $1: identity provider removed (not set up any more)"
  else
    say "WARNING: $1: identity provider NOT removed (Keycloak's console: Identity providers)"
  fi
}
APPS_IDP=
if [ -n "$DIR_PUSHED" ] && [ -n "${DIRECTORY_OIDC_ISSUER:-}" ] && [ -n "${DIRECTORY_OIDC_CLIENT_ID:-}" ] && [ -n "${DIRECTORY_OIDC_CLIENT_SECRET:-}" ]; then
  DO=${DIRECTORY_OIDC_ISSUER%/}                                           # (where browsers sign in: the tokens' issuer)
  DI=${DIRECTORY_OIDC_INTERNAL:-$DO}; DI=${DI%/}                          # (where Keycloak fetches tokens and keys)
  # the provider's own addresses (its discovery document), the back-channel ones through DI; the test directory's known
  # ones when it isn't up yet
  # (not JSON, or without the three addresses: as not read; never stops the deploy)
  eps=$(curl -sf "$DI/.well-known/openid-configuration" 2>/dev/null | jq -c --arg o "$DO" --arg i "$DI" '
          def back: if startswith($o) then $i + ltrimstr($o) else . end;
          select(type == "object" and (.authorization_endpoint | type) == "string" and (.token_endpoint | type) == "string"
                 and (.jwks_uri | type) == "string") |
          {authorizationUrl: .authorization_endpoint, tokenUrl: (.token_endpoint | back), jwksUrl: (.jwks_uri | back),
           userInfoUrl: ((.userinfo_endpoint // "") | back), logoutUrl: (.end_session_endpoint // "")}' 2>/dev/null) || eps=""
  if [ -z "$eps" ] && [ "$DIR_SOURCE" = sim ]; then
    eps=$(jq -nc --arg o "$DO" --arg i "$DI" '{authorizationUrl: "\($o)/authorize", tokenUrl: "\($i)/token", jwksUrl: "\($i)/jwks",
          userInfoUrl: "\($i)/userinfo", logoutUrl: "\($o)/logout"}')
  fi
  if [ -z "$eps" ]; then
    say "WARNING: directory: $DI/.well-known/openid-configuration couldn't be read: sign-in at the directory NOT set up (deploy again once it answers)"
  else
    name="Your directory"
    [ "$DIR_SOURCE" = sim ] && name="Test directory"
    refuse_flow directory "The directory: accounts come from its SCIM push, linked by the directory's id; nobody else gets one" \
      "There is no Poldrix account for you yet: your directory hasn't sent it. Ask your administrator to assign you to Poldrix in the directory, then try again in a minute."
    # Poldrix's own second factor after the directory's sign-in (docs/directory.md): the factor someone has is asked
    # (as the realm's own flow asks local accounts);
    # someone without one yet goes on to Studio only, which asks them to set one up, and the other apps refuse them (as
    # browser-apps refuses local accounts without one). Studio is told apart by a client scope only it has. As
    # browser-apps' own: the condition and the methods side by side; a nested choice made Keycloak refuse everybody.
    # (# >>> directory-2fa ... # <<< directory-2fa: also run on its own to apply it to a live Keycloak)
    # >>> directory-2fa
    post="directory second factor"
    if ! curl -sf "$KF/flows" -H "$KH" | jq -e '.[] | select(.alias == "directory second factor")' >/dev/null; then
      curl -sf -X POST "$KF/flows" -H "$KH" -H 'Content-Type: application/json' \
        --data '{"alias": "directory second factor", "providerId": "basic-flow", "topLevel": true, "builtIn": false, "description": "After the directory: the second factor someone has; without one, Studio only (to set one up)"}' &&
      sub "directory second factor" "directory 2fa" && req "directory second factor" "directory 2fa" CONDITIONAL &&
      add "directory 2fa" conditional-user-configured && req "directory 2fa" conditional-user-configured REQUIRED &&
      add "directory 2fa" webauthn-authenticator && req "directory 2fa" webauthn-authenticator ALTERNATIVE &&
      add "directory 2fa" auth-otp-form && req "directory 2fa" auth-otp-form ALTERNATIVE &&
      say "  directory: second factor after the directory's sign-in" || say "WARNING: directory: the second-factor flow wasn't made fully"
    fi
    # (someone without a second factor, not exempt, signing in to anything but Studio: refused; added to a flow that
    # lacks it, so no directory flow lets them through to the other apps)
    if ! exe_of "directory second factor" | jq -e '.[] | select(.displayName == "directory no 2fa")' >/dev/null; then
      sub "directory second factor" "directory no 2fa" && req "directory second factor" "directory no 2fa" CONDITIONAL &&
      add "directory no 2fa" conditional-user-role && req "directory no 2fa" conditional-user-role REQUIRED &&
      cfg "directory no 2fa" conditional-user-role dir-not-exempt '{"condUserRole": "poldrix-2fa-exempt", "negate": "true"}' >/dev/null &&
      add "directory no 2fa" conditional-sub-flow-executed && req "directory no 2fa" conditional-sub-flow-executed REQUIRED &&
      cfg "directory no 2fa" conditional-sub-flow-executed dir-no-2fa '{"flow_to_check": "directory 2fa", "check_result": "not-executed"}' >/dev/null &&
      add "directory no 2fa" conditional-client-scope && req "directory no 2fa" conditional-client-scope REQUIRED &&
      cfg "directory no 2fa" conditional-client-scope dir-not-studio '{"client_scope": "poldrix-studio-signin", "negate": "true"}' >/dev/null &&
      add "directory no 2fa" deny-access-authenticator && req "directory no 2fa" deny-access-authenticator REQUIRED &&
      cfg "directory no 2fa" deny-access-authenticator dir-no-2fa-deny "{\"denyErrorMessage\": \"Set up a passkey or an authenticator app in Studio first: https://$DOMAIN/\"}" >/dev/null &&
      say "  directory: no second factor yet, Studio only (to set one up)" || say "WARNING: directory: people without a second factor aren't refused by the other apps"
    fi
    # (and a step that lets the others through: a flow where nothing ran refuses everybody)
    exe_of "directory second factor" | jq -e '.[] | select(.providerId == "allow-access-authenticator")' >/dev/null ||
      { add "directory second factor" allow-access-authenticator && req "directory second factor" allow-access-authenticator REQUIRED; } >/dev/null ||
      say "WARNING: directory: people without a second factor can't sign in through the directory"
    # (in this order: the factor, then the refusal that looks whether it ran; steps made through the API all have priority 0)
    for step in "directory 2fa:10" "directory no 2fa:20" allow-access-authenticator:30; do
      what=${step%:*} prio=${step##*:}
      exe_of "directory second factor" | jq -c --arg w "$what" --argjson p "$prio" \
        '[.[] | select(.level == 0 and (.providerId == $w or .displayName == $w))][0] | select(. != null) | .priority = $p' |
        curl -sf -X PUT "$KF/flows/$(printf '%s' "directory second factor" | jq -sRr @uri)/executions" -H "$KH" \
          -H 'Content-Type: application/json' --data @- >/dev/null ||
        say "WARNING: directory: the order of the second-factor flow's steps wasn't set ($what)"
    done
    # Studio's mark: a client scope only the studio client has (a default scope: on every sign-in to it; no claims)
    ss_=$(curl -sf "$R/client-scopes" -H "$KH" | jq -r '.[] | select(.name == "poldrix-studio-signin") | .id')
    [ -n "$ss_" ] || {
      curl -sf -X POST "$R/client-scopes" -H "$KH" -H 'Content-Type: application/json' --data '{"name": "poldrix-studio-signin",
        "protocol": "openid-connect", "description": "Signing in to Studio (who has no second factor yet sets one up there)",
        "attributes": {"include.in.token.scope": "false", "display.on.consent.screen": "false"}}' >/dev/null || true
      ss_=$(curl -sf "$R/client-scopes" -H "$KH" | jq -r '.[] | select(.name == "poldrix-studio-signin") | .id'); }
    sc_=$(curl -sf "$R/clients?clientId=studio" -H "$KH" | jq -r '.[0].id // empty')
    if [ -n "$ss_" ] && [ -n "$sc_" ] && curl -sf -X PUT "$R/clients/$sc_/default-client-scopes/$ss_" -H "$KH" >/dev/null; then
      say "  directory: Studio admits people without a second factor (to set one up); the other apps refuse them"
    else
      say "WARNING: directory: Studio's client scope poldrix-studio-signin NOT set: who has no second factor yet may be refused by Studio too, or let into the other apps"
    fi
    codes_in "directory second factor"                   # (recovery codes in place of the factor, as everywhere)
    # <<< directory-2fa
    put_idp directory "$(jq -n --argjson e "$eps" --arg iss "$DO" --arg c "$DIRECTORY_OIDC_CLIENT_ID" --arg s "$DIRECTORY_OIDC_CLIENT_SECRET" \
        --arg n "$name" --arg post "$post" '{alias: "directory", displayName: $n, providerId: "oidc", enabled: true,
      trustEmail: false, storeToken: false, addReadTokenRoleOnCreate: false, linkOnly: false, hideOnLogin: false,
      firstBrokerLoginFlowAlias: "directory unknown account", postBrokerLoginFlowAlias: $post,
      config: ($e + {issuer: $iss, useJwksUrl: "true", validateSignature: "true", clientId: $c, clientSecret: $s,
        clientAuthMethod: "client_secret_post", defaultScope: "openid profile email", syncMode: "FORCE", pkceEnabled: "true",
        pkceMethod: "S256", disableUserInfo: "true", backchannelSupported: "false", guiOrder: "1", passMaxAge: "true"})}')"
    # what a sign-in brings: sign_in=directory and the admin role (the token's roles claim: Studio can't make admins
    # itself). The account, its username, name, address (never marked verified: trustEmail off) and dir_id come from
    # the SCIM push; nothing is made at a sign-in. (Earlier builds' mappers for a sign-in that made accounts: gone.)
    unmap directory "username"; unmap directory "subject"; unmap directory "guest"
    unmap directory "email"; unmap directory "first name"; unmap directory "last name"
    mapper directory "signs in with" hardcoded-attribute-idp-mapper FORCE '{"attribute": "sign_in", "attribute.value": "directory"}'
    mapper directory "from the directory" oidc-hardcoded-group-idp-mapper FORCE '{"group": "/poldrix-directory"}'
    mapper directory "role admin" oidc-advanced-group-idp-mapper FORCE '{"claims": "[{\"key\":\"roles\",\"value\":\"Poldrix.Admin\"}]", "are.claim.values.regex": "false", "group": "/poldrix-admins"}'
    old_=$(curl -sf "$KF/flows" -H "$KH" 2>/dev/null | jq -r '.[] | select(.alias == "directory first sign-in") | .id' 2>/dev/null) || old_=""
    [ -z "$old_" ] || curl -sf -X DELETE "$KF/flows/$old_" -H "$KH" >/dev/null || say "WARNING: directory: the old first sign-in flow (it made accounts) NOT removed"
    say "  directory: sign-in at $DO (accounts from the SCIM push only; role Poldrix.Admin)"
    APPS_IDP=directory
  fi
else
  drop_idp directory
fi
# "Sign out and sign in as someone else" on Keycloak's pages after the username and on its error page
# (deploy/keycloak-theme/login/footer.ftl): the directory's own sign-out, back to Studio's front door. A directory
# remembers who signed in in this browser, so Keycloak's "Restart login" brings back the same person: someone asked
# for another person's passkey, or told that person has no account here, had no way out. Only while a directory is
# connected (the theme shows nothing without the address). Providers that want an ID token to sign out (Okta) show
# their own sign-out page instead, which does the same.
signout_=
if [ "$APPS_IDP" = directory ]; then
  lo_=$(printf '%s' "$eps" | jq -r '.logoutUrl // empty' 2>/dev/null) || lo_=""
  case "$lo_" in
    https://*) case "$lo_" in *\?*) sep_='&' ;; *) sep_='?' ;; esac
               signout_="$lo_$sep_$(jq -nr --arg u "https://$DOMAIN/" --arg c "$DIRECTORY_OIDC_CLIENT_ID" \
                 '"post_logout_redirect_uri=\($u | @uri)&client_id=\($c | @uri)"')" ;;
  esac
fi
if [ -n "$signout_" ]; then
  printf '%s' "$signout_" | curl -sf -X PUT "$R/localization/en/poldrixSignOutUrl" -H "$KH" -H 'Content-Type: text/plain' \
    --data-binary @- >/dev/null && say "  directory: \"sign in as someone else\" on the sign-in pages" ||
    say "WARNING: directory: no \"sign in as someone else\" on the sign-in pages (realm message poldrixSignOutUrl NOT set)"
else
  curl -sf -X DELETE "$R/localization/en/poldrixSignOutUrl" -H "$KH" >/dev/null 2>&1 || true
fi
# the other apps (notebooks, reports, ...) go to the directory without asking: the redirector right after the cookie,
# before the forms. Keycloak sorts a flow's steps by priority, and the steps of a flow made through the API all have 0
# (their order then is anybody's guess): set them.
# (the flow's own redirector, at its top)
rid=$(exe_of browser-apps | jq -r '[.[] | select(.level == 0 and .providerId == "identity-provider-redirector")][0] | .authenticationConfig // empty')
if [ -n "$APPS_IDP" ]; then
  for step in "browser-apps cookie:10" identity-provider-redirector:20 "browser-apps forms:30"; do
    what=${step%:*} prio=${step##*:}
    exe_of browser-apps | jq -c --arg w "$what" --argjson p "$prio" \
      '[.[] | select(.level == 0 and (.providerId == $w or .displayName == $w))][0] | select(. != null) | .priority = $p' |
      curl -sf -X PUT "$KF/flows/browser-apps/executions" -H "$KH" -H 'Content-Type: application/json' --data @- >/dev/null ||
      say "WARNING: $APPS_IDP: the order of the browser-apps flow's steps wasn't set ($what)"
  done
  if [ -n "$rid" ]; then
    curl -sf "$KF/config/$rid" -H "$KH" | jq --arg p "$APPS_IDP" '.config.defaultProvider = $p' |
      curl -sf -X PUT "$KF/config/$rid" -H "$KH" -H 'Content-Type: application/json' --data @- >/dev/null
  else
    rx_=$(exe_of browser-apps | jq -r '[.[] | select(.level == 0 and .providerId == "identity-provider-redirector")][0].id')
    curl -sf -X POST "$KF/executions/$rx_/config" -H "$KH" -H 'Content-Type: application/json' \
      --data "$(jq -nc --arg p "$APPS_IDP" '{alias: ("apps-" + $p), config: {defaultProvider: $p}}')" >/dev/null
  fi && say "  $APPS_IDP: the other apps sign in at the directory" || say "WARNING: $APPS_IDP: the other apps still show Keycloak's sign-in"
elif [ -n "$rid" ]; then
  curl -sf "$KF/config/$rid" -H "$KH" | jq 'del(.config.defaultProvider)' |
    curl -sf -X PUT "$KF/config/$rid" -H "$KH" -H 'Content-Type: application/json' --data @- >/dev/null || true
fi
# Studio sees how someone signed in and their directory id. identity_provider: the provider this sign-in went through
# (Keycloak's note on the session; none for a password here), which Studio goes by (any password sign-in while a
# directory is connected is a break-glass one), never by the account's attributes
sid=$(curl -sf "$R/clients?clientId=studio" -H "$KH" | jq -r '.[0].id')
curl -sf "$R/clients/$sid/protocol-mappers/models" -H "$KH" | jq -e '[.[].name] | index("identity_provider")' >/dev/null ||
  jq -n '{name: "identity_provider", protocol: "openid-connect", protocolMapper: "oidc-usersessionmodel-note-mapper",
      config: {"user.session.note": "identity_provider", "claim.name": "identity_provider", "jsonType.label": "String",
               "access.token.claim": "true", "id.token.claim": "true", "userinfo.token.claim": "false"}}' |
  curl -sf -X POST "$R/clients/$sid/protocol-mappers/models" -H "$KH" -H 'Content-Type: application/json' --data @- \
  && say "  claim identity_provider for studio" || say "WARNING: studio: claim identity_provider NOT set"
for a in sign_in dir_id; do
  curl -sf "$R/clients/$sid/protocol-mappers/models" -H "$KH" | jq -e --arg n "$a" '[.[].name] | index($n)' >/dev/null ||
    jq -n --arg a "$a" '{name: $a, protocol: "openid-connect", protocolMapper: "oidc-usermodel-attribute-mapper",
        config: {"user.attribute": $a, "claim.name": $a, "jsonType.label": "String", "access.token.claim": "true",
                 "id.token.claim": "true", "userinfo.token.claim": "true"}}' |
    curl -sf -X POST "$R/clients/$sid/protocol-mappers/models" -H "$KH" -H 'Content-Type: application/json' --data @- \
    && say "  claim $a for studio"
done

say "permissions"
grant server admin "$ADMIN_ID"
grant project project_admin "$ADMIN_ID"
grant project data_admin "$ADMIN_ID"
grant server admin "$TRINO_ID"           # trusted engine: OPA enforces per-user access,
grant project data_admin "$TRINO_ID"     #   so Trino itself may read/write all data
grant project security_admin "$TRINO_ID" #   and may inspect other users' permissions
# The smoke test's service account (tests/smoke.py): a data contributor in the warehouse (create namespaces and tables,
# read and write data). Test sites only; anywhere else the account and its grants go (an install from before kept them).
revoke() { scope=$1; type=$2; user=$3
  if api GET "/permissions/$scope/assignments" | jq -e --arg t "$type" --arg u "oidc~$user" \
       '.assignments[] | select(.type==$t and .user==$u)' >/dev/null; then
    api POST "/permissions/$scope/assignments" \
      --data "{\"deletes\":[{\"type\":\"$type\",\"user\":\"oidc~$user\"}]}" >/dev/null
    say "  $scope $type -> $user (revoked)"
  fi; }
smoke_cid=$(curl -sf "$KC/admin/realms/poldrix/clients?clientId=smoke" -H "$KH" | jq -r '.[0].id // empty')
if [ -n "$TEST_SITE" ] && [ -n "${SMOKE_CLIENT_SECRET:-}" ]; then
  jq -n --arg s "$SMOKE_CLIENT_SECRET" --argjson m1 "$(aud lakekeeper)" --argjson m2 "$(aud trino)" '{
    clientId: "smoke", name: "Smoke test (test sites only)", secret: $s, publicClient: false, standardFlowEnabled: false,
    serviceAccountsEnabled: true, directAccessGrantsEnabled: false, protocolMappers: [$m1, $m2] }' > /tmp/smoke.json
  ensure_client smoke /tmp/smoke.json
  smoke_cid=$(curl -sf "$KC/admin/realms/poldrix/clients?clientId=smoke" -H "$KH" | jq -r '.[0].id // empty')
  sa_=$(curl -sf "$KC/admin/realms/poldrix/clients/$smoke_cid/service-account-user" -H "$KH" | jq -r '.id // empty')
  SMOKE_ID=${sa_:-$SMOKE_ID}
  grant "warehouse/$WH_ID" create "$SMOKE_ID"
  grant "warehouse/$WH_ID" write "$SMOKE_ID"
else
  if [ -n "$smoke_cid" ]; then
    sa_=$(curl -sf "$KC/admin/realms/poldrix/clients/$smoke_cid/service-account-user" -H "$KH" | jq -r '.id // empty')
    SMOKE_ID=${sa_:-$SMOKE_ID}
    curl -sf -X DELETE "$KC/admin/realms/poldrix/clients/$smoke_cid" -H "$KH" >/dev/null && say "keycloak client smoke removed (not a test site)"
  fi
  revoke "warehouse/$WH_ID" create "$SMOKE_ID"
  revoke "warehouse/$WH_ID" write "$SMOKE_ID"
fi
say "done"

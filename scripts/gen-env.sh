#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Create .env from .env.example, or add any keys that are missing from an existing .env.
# Secrets get fresh random values; existing values are never changed.
# POLDRIX_ENV_FILE: another file than .env (scripts/check.sh's throwaway one on a fresh clone).
set -euo pipefail
cd "$(dirname "$0")/.."
ENVF=${POLDRIX_ENV_FILE:-.env}
touch "$ENVF" && chmod 600 "$ENVF"

rnd() { openssl rand -hex "$1"; }
secret_for() {
  case "$1" in
    S3_ACCESS_KEY|LAKEKEEPER_S3_ACCESS_KEY|MLFLOW_S3_ACCESS_KEY|TRINO_S3_ACCESS_KEY|STUDIO_S3_ACCESS_KEY) echo "poldrix$(rnd 8)" ;;
    STS_SIGNING_KEY) openssl rand -base64 32 ;;
    OAUTH2_PROXY_COOKIE_SECRET) rnd 16 ;;          # 32 chars
    TRINO_SHARED_SECRET|LAKEKEEPER_ENCRYPTION_KEY|JUPYTERHUB_CRYPT_KEY|SUPERSET_SECRET_KEY) rnd 32 ;;
    POLDRIX_ADMIN_INITIAL_PASSWORD) rnd 9 ;;
    RISINGWAVE_SECRET_KEY) rnd 16 ;;              # 128-bit hex
    OPENMETADATA_FERNET_KEY|STUDIO_ENCRYPTION_KEY) openssl rand -base64 32 | tr '+/' '-_' ;;
    *) rnd 24 ;;
  esac
}

added=0
while IFS= read -r line; do
  [[ "$line" =~ ^([A-Z0-9_]+)=(.*)$ ]] || continue
  key=${BASH_REMATCH[1]} val=${BASH_REMATCH[2]}
  grep -q "^$key=" "$ENVF" && continue
  if [[ "$val" == "<secret>" ]]; then val=$(secret_for "$key"); fi
  echo "$key=$val" >> "$ENVF"; added=$((added+1))
done < .env.example
echo "added $added key(s) to $ENVF"
echo "NOTE: check DOMAIN, POLDRIX_ADMIN_USER, TLS_MODE and its credentials, and SMTP_* in .env before the first deploy"

#!/usr/bin/env bash
# Migrate, sync roles/permissions, register the Trino connection, then serve.
set -euo pipefail
superset db upgrade
superset init
python /app/pythonpath/poldrix_bootstrap.py
exec /usr/bin/run-server.sh

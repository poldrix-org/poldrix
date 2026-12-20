# /// script
# requires-python = ">=3.11"
# dependencies = ["requests"]
# ///
"""Governance (OpenMetadata): run a sync round, then check what arrived.

* login is Keycloak (custom OIDC, confidential client)
* lakehouse tables (scanned through Trino as the describe-only scanner): smoke.events
  from tests/smoke.py must be there
* the report, event-stream and pipeline services exist

    uv run tests/smoke.py && uv run tests/governance_check.py     # needs .env and the stack's host (scripts/lib/site.sh)
"""
import atexit
import subprocess
import sys
import time
from pathlib import Path

import requests

env = dict(l.split("=", 1) for l in (Path(__file__).resolve().parent.parent / ".env").read_text().splitlines()
           if "=" in l and not l.startswith("#"))
D = env["DOMAIN"]
# governance.<domain> is behind the admins-only SSO gate: talk to OpenMetadata directly, at its container's address
# (through an SSH tunnel when the stack is on another host)
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from poldrix_site import host_argv, site  # noqa: E402
HOST, ON_HOST = site().get("POLDRIX_HOST", ""), host_argv()
_ip = subprocess.run([*ON_HOST, "docker inspect -f '{{(index .NetworkSettings.Networks \"poldrix\").IPAddress}}' poldrix-openmetadata-server-1"],
                     capture_output=True, text=True, timeout=60).stdout.strip()
if HOST:
    _tunnel = subprocess.Popen(["ssh", "-N", "-o", "ExitOnForwardFailure=yes", "-L", f"18585:{_ip}:8585", HOST])
    atexit.register(_tunnel.terminate)
    OM = "http://127.0.0.1:18585/api/v1"
else:
    OM = f"http://{_ip}:8585/api/v1"
for _ in range(30):
    try:
        requests.get(f"{OM}/system/version", timeout=2)
        break
    except requests.RequestException:
        time.sleep(1)


def check(label, ok, detail=""):
    print(f"{'✓' if ok else '✗'} {label}" + (f"  [{detail}]" if detail and not ok else ""))
    if not ok:
        sys.exit(1)


auth = requests.get(f"{OM}/system/config/auth").json()
check(f"login via Keycloak ({auth.get('provider')}, {auth.get('clientType')})",
      auth.get("provider") == "custom-oidc" and "auth." + D in str(auth.get("authority", "")), str(auth)[:200])

print("running a sync round (this takes a minute or two)...")
p = subprocess.run([*ON_HOST,
                    "docker exec poldrix-metadata-sync-1 python -c 'import sync; sync.sync_round()'"],
                   capture_output=True, text=True, timeout=1800)
print("\n".join(l for l in p.stdout.splitlines() if ": status" in l or "FAILED" in l or "describe on" in l))

tok = requests.post(f"https://auth.{D}/realms/poldrix/protocol/openid-connect/token", data={
    "grant_type": "client_credentials", "client_id": "openmetadata-sync",
    "client_secret": env["OPENMETADATA_SYNC_SECRET"], "scope": "openid"}).json()["access_token"]
H = {"Authorization": f"Bearer {tok}"}

tables = requests.get(f"{OM}/tables", headers=H, params={"service": "lakehouses", "limit": 500}).json()
fqns = [t["fullyQualifiedName"] for t in tables.get("data", [])]
check(f"lakehouse tables in the catalog ({len(fqns)})", "lakehouses.lakehouse.smoke.events" in fqns,
      str(fqns)[:300])
cols = requests.get(f"{OM}/tables/name/lakehouses.lakehouse.smoke.events", headers=H,
                    params={"fields": "columns"}).json().get("columns", [])
check(f"columns: {[c['name'] for c in cols]}", {"id", "kind", "ts"} <= {c["name"] for c in cols})
for kind, name in (("dashboardServices", "reports"), ("messagingServices", "event-streams"),
                   ("pipelineServices", "pipelines")):
    r = requests.get(f"{OM}/services/{kind}/name/{name}", headers=H)
    check(f"{kind[:-8]} service '{name}' registered", r.status_code == 200, r.text[:200])
# the public host: only for platform admins (SSO gate), even with a realm token
r = requests.get(f"https://governance.{D}/api/v1/tables", headers=H, allow_redirects=False, timeout=30)
check(f"governance.{D} is behind the admins-only gate ({r.status_code})", r.status_code in (302, 401, 403), r.text[:200])
print("OK")

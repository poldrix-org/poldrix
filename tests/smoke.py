# /// script
# requires-python = ">=3.11"
# dependencies = ["pyiceberg[pyarrow,s3fs]>=0.10", "trino>=0.330", "requests"]
# ///
"""End-to-end smoke test, authenticated as the non-admin `smoke` service account.

1. Without a token, the catalog refuses requests.
2. With a Keycloak token: PyIceberg writes and reads an Iceberg table through Lakekeeper
   (S3 writes are remote-signed by Lakekeeper, so the client never holds S3 keys).
3. The same identity queries and inserts through Trino (JWT, permissions via the OPA bridge).
4. Admin-only management calls are refused for this identity.

    uv run tests/smoke.py        # reads DOMAIN, WAREHOUSE and SMOKE_CLIENT_SECRET from .env
"""
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import requests
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError

env = dict(os.environ)
dotenv = Path(__file__).resolve().parent.parent / ".env"
if dotenv.exists():
    for line in dotenv.read_text().splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            k, v = line.split("=", 1)
            env.setdefault(k.strip(), v.strip())

domain = env["DOMAIN"]
warehouse = env.get("WAREHOUSE", "lakehouse")
secret = env["SMOKE_CLIENT_SECRET"]
token_url = f"https://auth.{domain}/realms/poldrix/protocol/openid-connect/token"
catalog_url = f"https://catalog.{domain}/catalog"
mgmt_url = f"https://catalog.{domain}/management/v1"


def check(label, ok):
    print(f"{'✓' if ok else '✗'} {label}")
    if not ok:
        sys.exit(1)


# 1 ── unauthenticated access is refused
r = requests.get(f"{catalog_url}/v1/config", params={"warehouse": warehouse})
check(f"anonymous catalog request refused ({r.status_code})", r.status_code == 401)

# 2 ── token for the smoke service account
tok = requests.post(token_url, data={
    "grant_type": "client_credentials", "client_id": "smoke",
    "client_secret": secret, "scope": "openid"}).json()["access_token"]
check("got Keycloak token for service account 'smoke'", bool(tok))
auth = {"Authorization": f"Bearer {tok}"}

cat = load_catalog("poldrix", type="rest", uri=catalog_url, warehouse=warehouse, token=tok)
ns, name = "smoke", "events"
if (ns,) not in cat.list_namespaces():
    cat.create_namespace(ns)
try:
    cat.drop_table((ns, name), purge_requested=True)
except NoSuchTableError:
    pass
now = datetime.now(timezone.utc)
data = pa.table({
    "id": pa.array([1, 2, 3], pa.int64()),
    "kind": ["bronze", "silver", "gold"],
    "ts": pa.array([now] * 3, pa.timestamp("us", tz="UTC")),
})
tbl = cat.create_table((ns, name), schema=data.schema)
tbl.append(data)
check("pyiceberg wrote + read 3 rows (remote-signed S3)", tbl.scan().to_arrow().num_rows == 3)

# 3 ── Trino as the same identity
if env.get("SKIP_TRINO"):
    print("- trino skipped")
else:
    import trino
    conn = trino.dbapi.connect(host=f"trino.{domain}", port=443, http_scheme="https",
                               auth=trino.auth.JWTAuthentication(tok),
                               catalog=warehouse, schema=ns)
    cur = conn.cursor()
    cur.execute("SELECT current_user")
    check(f"trino authenticated as {cur.fetchone()[0]}", True)
    cur.execute(f"SELECT kind, count(*) FROM {name} GROUP BY kind ORDER BY kind")
    rows = cur.fetchall()
    check(f"trino read table: {rows}", len(rows) == 3)
    cur.execute(f"INSERT INTO {name} VALUES (4, 'platinum', current_timestamp)")
    cur.fetchall()
    tbl.refresh()
    check("trino insert visible to pyiceberg", tbl.scan().to_arrow().num_rows == 4)

# 4 ── vended credentials (STS): short-lived S3 keys scoped to one table
import pyarrow.fs as pafs

other_name = "other"
try:
    cat.drop_table((ns, other_name), purge_requested=True)
except NoSuchTableError:
    pass
other = cat.create_table((ns, other_name), schema=data.schema)
other.append(data.slice(0, 1))

vcat = load_catalog("vended", type="rest", uri=catalog_url, warehouse=warehouse, token=tok,
                    **{"header.X-Iceberg-Access-Delegation": "vended-credentials"})
vt = vcat.load_table((ns, name))
p = vt.io.properties
check("catalog vended temporary S3 credentials", bool(p.get("s3.session-token")))
check("table readable with vended credentials", vt.scan().to_arrow().num_rows == 4)

s3 = pafs.S3FileSystem(access_key=p["s3.access-key-id"], secret_key=p["s3.secret-access-key"],
                       session_token=p["s3.session-token"], endpoint_override=f"s3.{domain}",
                       scheme="https", region="us-east-1")
own = vt.metadata_location.removeprefix("s3://")
check("vended credentials read this table's metadata", len(s3.open_input_file(own).read()) > 0)
foreign = other.metadata_location.removeprefix("s3://")
try:
    s3.open_input_file(foreign).read()
    denied = False
except OSError:
    denied = True
check("vended credentials refused for another table", denied)

# 5 ── admin-only actions are refused for this identity
r = requests.post(f"{mgmt_url}/permissions/server/assignments", headers=auth,
                  json={"writes": [{"type": "admin", "user": "oidc~nobody"}]})
check(f"non-admin cannot grant server admin ({r.status_code})", r.status_code in (401, 403))

print("OK")

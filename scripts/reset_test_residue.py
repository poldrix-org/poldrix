#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Find (and with --yes remove) what test runs left behind, across every subsystem.

Test residue is anything belonging to a workspace named "E2E <hex>" or to a workspace
that no longer exists, plus the temporary test users. The persistent dev fixture
(workspace "E2E dev", users poldrix-dev / poldrix-dev2) is kept unless --include-dev.

    scripts/reset_test_residue.py            # report only
    scripts/reset_test_residue.py --yes      # remove
"""
import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

import urllib.request
import urllib.parse

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from poldrix_site import host_argv  # noqa: E402
ON_HOST = host_argv()
env = dict(l.split("=", 1) for l in (ROOT / ".env").read_text().splitlines()
           if "=" in l and not l.startswith("#"))
D = env["DOMAIN"]
NB = env.get("NOTEBOOKS_HOST") or f"notebooks.{D}"
TEST_WS = re.compile(r"^E2E (?!dev$)(.+ )?[0-9a-f]{6}$|^DBG ")      # (E2E <run>, E2E share <run>, E2E dlp2 <run>, …; never E2E dev)
DEV_WS = "E2E dev"
TEST_USERS = re.compile(r"^poldrix-tester\d*$")
DEV_USERS = {"poldrix-dev", "poldrix-dev2"}
STATIC_CATALOGS = {"lakehouse", "tpch", "tpcds", "jmx", "memory"}


def http(method, url, data=None, headers=None, form=None):
    body = urllib.parse.urlencode(form).encode() if form else (json.dumps(data).encode() if data is not None else None)
    h = {"Content-Type": "application/x-www-form-urlencoded" if form else "application/json", **(headers or {})}
    req = urllib.request.Request(url, data=body, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            raw = r.read()
            return r.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as e:
        return e.code, None


def token(client, secret):
    return http("POST", f"https://auth.{D}/realms/poldrix/protocol/openid-connect/token",
                form={"grant_type": "client_credentials", "client_id": client,
                      "client_secret": secret, "scope": "openid"})[1]["access_token"]


def kc_admin():
    return http("POST", f"https://auth.{D}/realms/master/protocol/openid-connect/token",
                form={"grant_type": "password", "client_id": "admin-cli", "username": "admin",
                      "password": env["KEYCLOAK_ADMIN_PASSWORD"]})[1]["access_token"]


def remote_py(container, code, args=()):
    p = subprocess.run([*ON_HOST, f"docker exec -i {container} python - " + " ".join(args)],
                       input=code, capture_output=True, text=True, timeout=1800)
    if p.returncode != 0:
        print(p.stderr[-2000:], file=sys.stderr)
    return p.stdout


def ssh(cmd):
    return subprocess.run([*ON_HOST, cmd], capture_output=True, text=True, timeout=600).stdout


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--yes", action="store_true", help="actually remove")
    ap.add_argument("--include-dev", action="store_true", help="also remove the dev fixture")
    a = ap.parse_args()
    test_ws = re.compile(TEST_WS.pattern + (f"|^{DEV_WS}$" if a.include_dev else ""))
    test_users = (lambda u: TEST_USERS.match(u) or (a.include_dev and u in DEV_USERS))

    ops = token("poldrix-ops", env["OPS_CLIENT_SECRET"])
    H = {"Authorization": f"Bearer {ops}"}
    M = f"https://catalog.{D}/management/v1"
    projects = http("GET", f"{M}/project-list", headers=H)[1]["projects"]
    doomed = [p for p in projects if test_ws.match(p["project-name"])]
    keep = [p["project-id"] for p in projects if p not in doomed]
    print(f"workspaces: {len(projects)} total, {len(doomed)} test residue: "
          f"{[p['project-name'] for p in doomed]}")

    # 1. Studio-side teardown for doomed + orphaned workspaces (runs inside the Studio container)
    studio_code = r'''
import asyncio, json, sys
from app import db, nbstore, pipelines as pl, realtime as rt, services as svc
from app.auth import User
keep = set(json.loads(sys.argv[1])); doomed = json.loads(sys.argv[2]); apply = sys.argv[3] == "1"
ops = User(sid="", sub="", username="poldrix-ops", name="", token=sys.argv[4])
known = set()
for t in ("lakehouses", "reports", "datasets", "pipelines", "identities", "realtime", "notebooks"):
    try: known |= {r["project_id"] for r in db.q(f"select project_id from {t}")}
    except Exception: pass
orphans = sorted((known - keep) | set(doomed))
print("studio: workspaces to tear down:", len(orphans))
async def go():
    for pid in orphans:
        if not apply: continue
        if pid in doomed:
            try: await svc.ensure_grants(ops, pid, "oidc~8c3e7a10-0c10-4c10-8c10-00000000b002", ["data_admin"])
            except Exception as e: print("  grant", pid, e)
            try: await svc.delete_workspace(ops, pid)
            except Exception as e: print("  delete_workspace", pid, e)
        for step in (rt.disable, pl.delete_workspace, nbstore.delete_workspace):
            try: await step(pid)
            except Exception as e: print(" ", step.__module__, pid, repr(e)[:120])
        for t in ("lakehouses", "reports", "datasets", "pipelines", "identities", "realtime", "notebooks"):
            try: db.x(f"delete from {t} where project_id=?", pid)
            except Exception: pass
    svc.write_opa_data()
    print("studio: catalogs kept:", sorted(svc.catalog_map()))
asyncio.run(go())
'''
    out = remote_py("poldrix-studio-1", studio_code,
                    [f"'{json.dumps(keep)}'", f"'{json.dumps([p['project-id'] for p in doomed])}'",
                     "1" if a.yes else "0", ops])
    print(out.strip())
    kept = set(json.loads(re.search(r"catalogs kept: (\[.*\])", out).group(1).replace("'", '"'))) \
        if "catalogs kept" in out else None

    # 2. Trino catalog files with no lakehouse behind them
    files = [f[:-len(".properties")] for f in ssh("docker exec poldrix-trino-1 ls /etc/trino/catalog").split()
             if f.endswith(".properties")]
    stale = [c for c in files if c not in STATIC_CATALOGS and (kept is None or c not in kept)]
    print(f"trino: stale catalogs: {stale}")
    if a.yes and stale and kept is not None:
        ssh("docker exec poldrix-trino-1 sh -c 'cd /etc/trino/catalog && "
            + " && ".join(f"rm -f -- {c}.properties" for c in stale) + "' && docker restart poldrix-trino-1")

    # 3. Superset objects named like test objects and not linked to a kept workspace
    sup = r'''
import re, sys
from superset.app import create_app
app = create_app()
with app.app_context():
    from superset import db
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice
    apply = sys.argv[1] == "1"
    pat = re.compile(r"^(Sales|Orders) [0-9a-f]{6}$")
    objs = ([s for s in db.session.query(Slice).all() if pat.match(s.slice_name or "")]
          + [d for d in db.session.query(Dashboard).all() if pat.match(d.dashboard_title or "")]
          + [t for t in db.session.query(SqlaTable).all() if re.match(r"^e2e_[0-9a-f]{6}\.", t.table_name or "")])
    print("poldrix: superset test objects:", len(objs))
    if apply:
        for o in objs: db.session.delete(o)
        db.session.commit()
'''
    print(remote_py("poldrix-superset-1", sup, ["1" if a.yes else "0"]).strip().splitlines()[-1:])

    # 4. Keycloak: workspace identities without a workspace, test users
    A = {"Authorization": f"Bearer {kc_admin()}"}
    KC = f"https://auth.{D}/admin/realms/poldrix"
    live = {p["project-id"] for p in projects if p not in doomed}
    clients = http("GET", f"{KC}/clients?max=1000", headers=A)[1]
    dead_ids = [c for c in clients if c["clientId"].startswith("ws-") and c["clientId"][3:] not in live]
    users = [u for u in http("GET", f"{KC}/users?max=1000", headers=A)[1] if test_users(u["username"])]
    print(f"keycloak: orphan identities {[c['clientId'] for c in dead_ids]}, test users {[u['username'] for u in users]}")
    if a.yes:
        for c in dead_ids:
            http("DELETE", f"{KC}/clients/{c['id']}", headers=A)
        for u in users:
            http("DELETE", f"{KC}/users/{u['id']}", headers=A)

    # 5. JupyterHub test users and their volumes
    HH = {"Authorization": f"token {env['POLDRIX_TEST_HUB_TOKEN']}"}
    hub = f"https://{NB}/hub/api"
    hub_users = [u["name"] for u in (http("GET", f"{hub}/users", headers=HH)[1] or []) if test_users(u["name"])]
    vols = [v for v in ssh("docker volume ls -q --filter name=poldrix-nb-").split()
            if any(v == "poldrix-nb-" + n.replace("-", "-2d") for n in hub_users)
            or re.match(r"^poldrix-nb-poldrix-2dtester\d*$", v)]
    print(f"hub: test users {hub_users}, volumes {vols}")
    if a.yes:
        for n in hub_users:
            http("DELETE", f"{hub}/users/{n}/server", headers=HH)
        import time
        time.sleep(5)
        for n in hub_users:
            http("DELETE", f"{hub}/users/{n}", headers=HH)
        for v in vols:
            ssh(f"docker volume rm {v} >/dev/null 2>&1 || true")

    # 6. Kafka users / RisingWave databases with no Studio record (left by crashes)
    rw_code = r'''
import asyncio, sys
from app import db, realtime as rt
apply = sys.argv[1] == "1"
known = {r["tag"] for r in db.q("select tag from realtime")}
async def go():
    dbs = [n for (n,) in (await rt._root("dev", ["SELECT name FROM rw_catalog.rw_databases"], True))[1]]
    users = [n for (n,) in (await rt._root("dev", ["SELECT name FROM rw_catalog.rw_users"], True))[1]]
    kusers = await rt.kafka_logins()
    odb = [d for d in dbs if d.startswith("ws_") and d[3:] not in known]
    ousr = [u for u in users if u.startswith("ws_") and u[3:15] not in known]
    oku = [u for u in kusers if u.startswith("ws-") and u[3:] not in known]
    print("realtime: orphan databases", odb, "users", ousr, "kafka users", oku)
    if apply:
        for d in odb: await rt._root("dev", [f"DROP DATABASE IF EXISTS {d} CASCADE"])
        for u in ousr: await rt._root("dev", [f"DROP USER IF EXISTS {u}"])
        for u in oku: await rt.drop_kafka_login(u)
asyncio.run(go())
'''
    print(remote_py("poldrix-studio-1", rw_code, ["1" if a.yes else "0"]).strip())

    # 7. filer folders of workspaces that no longer exist
    filer = r'''
import httpx, sys
apply = sys.argv[1] == "1"; live = set(sys.argv[2].split(","))
for root in ("/studio/workspaces", "/studio/runs"):
    r = httpx.get(f"http://seaweed-filer:8888{root}/", headers={"Accept": "application/json"}, params={"limit": 10000})
    if r.status_code != 200: continue
    dead = [e["FullPath"] for e in r.json().get("Entries") or [] if e["FullPath"].rsplit("/", 1)[1] not in live]
    print("filer:", root, "orphan folders", len(dead))
    if apply:
        for d in dead: httpx.delete(f"http://seaweed-filer:8888{d}", params={"recursive": "true"})
'''
    print(remote_py("poldrix-studio-1", filer, ["1" if a.yes else "0", ",".join(live)]).strip())
    print("done" if a.yes else "(report only: rerun with --yes to remove)")


if __name__ == "__main__":
    main()

"""A small platform behind the table, report and incident pages, for test_table_pages.py and its neighbours: the workspace Sales
(the person is in it) and Finance (they aren't), with a bronze, a silver and a gold table, a pipeline, checks and people."""
import json
import os
import time

import pytest

from app import db
from app.auth import User

SALES, FINANCE = "00000000-0000-0000-0000-00000000000a", "00000000-0000-0000-0000-00000000000b"
PEOPLE = [("ann", "Ann Bell"), ("bob", "Bob Lind"), ("cleo", "Cleo Diaz"), ("dan", "Dan Vos")]
COLUMNS = {"fact_sales": [("sale_id", "bigint"), ("day", "date"), ("amount", "decimal(12,2)"), ("margin_pct", "double")]}


class Web:
    """The client, and what a test may change: roles {sub: role} of Sales, when each table changed, whether Superset answers."""
    def __init__(self, client):
        self.c, self.roles = client, {"ann": "admin", "bob": "contributor", "cleo": "viewer"}
        self.changed: dict[str, float] = {}
        self.counts: dict[str, tuple] = {}                    # what a table's current state says: total records, deleted by position, by value
        self.me = User(sid="s", sub="bob", username="bob", name="Bob Lind", token="t")

    def as_(self, sub):
        self.me = User(sid="s", sub=sub, username=sub, name=dict(PEOPLE)[sub], token="t")
        return self

    def get(self, url, **k):
        r = self.c.get(url, **k)
        if os.environ.get("PAGES_OUT") and "text/html" in r.headers.get("content-type", ""):        # (to look at them)
            import re
            from urllib.parse import unquote
            name = re.sub(r"[^a-z0-9]+", "-", unquote(url).lower().replace(SALES, "sales")).strip("-")[:160]
            with open(os.path.join(os.environ["PAGES_OUT"], f"{name}-{self.me.sub}.html"), "w") as f:
                f.write(r.text)
        return r

    def post(self, url, data=None, **k):
        return self.c.post(url, data=data, headers={"origin": _origin(), **k.pop("headers", {})}, **k)


def _origin():
    from app import config
    return config.PUBLIC_URL


@pytest.fixture
def web(fresh_db, monkeypatch):
    from fastapi.testclient import TestClient
    from app import aiconfig, datagov, dataroles, governance, groups, mailer, main, nbstore, people, reports, services as svc, shownames
    from app.auth import current_user
    w = Web(TestClient(main.app, base_url="https://testserver"))
    names = {SALES: "Sales", FINANCE: "Finance"}

    async def mine(user, *a, **k):
        return [{"project-id": SALES, "project-name": "Sales"}] if user.sub in w.roles else []

    async def role_of(user, pid):
        return w.roles.get(user.sub) if pid == SALES else None

    async def allowed(user, pid):
        role = w.roles.get(user.sub) if pid == SALES else None
        return {"admin": {"create_warehouse", "read_grants"}, "contributor": {"create_warehouse"}}.get(role, set())

    async def workspace_names(pid=None):
        return names if pid is None else {pid: names[pid]}

    async def roles(ops, pid):
        return {f"oidc~{s}": r for s, r in w.roles.items()} if pid == SALES else {}

    async def govroles(pid):
        return dict(w.roles) if pid == SALES else {}

    async def everyone(*a, **k):
        return [{"sub": s, "username": s, "name": n, "email": f"{s}@example.org", "enabled": True} for s, n in PEOPLE]

    async def members(ops, pid):
        return [{"id": f"oidc~{s}", "sub": s, "name": n, "email": f"{s}@example.org", "type": "human", "role": w.roles[s]} for s, n in PEOPLE if s in w.roles]

    async def describe(user, catalog, schema, table):
        return [{"name": n, "type": t} for n, t in COLUMNS.get(table, COLUMNS["fact_sales"])]

    async def explore(user, catalog):
        return [{"schema": s, "tables": [{"name": t, "kind": "table"}]} for s, t in (("bronze_erp", "sales"), ("silver", "sales"), ("gold", "fact_sales"))]

    async def run_sql(user, sql, *a, **k):
        if "$snapshots" in sql:
            name = sql.split("FROM ")[1].replace('"', "").split("$snapshots")[0].strip()
            return ["at"], [[w.changed.get(name), *(w.counts.get(name, ()) if "$refs" in sql else ())]]
        return ["sale_id", "day", "amount", "margin_pct"], [[1, "2026-12-26", "10.00", 0.4]]

    async def lk(user, method, path, project=None, **k):
        return {"/project-list": {"projects": [{"project-id": p, "project-name": n} for p, n in names.items()]}, "/warehouse": {"warehouses": []}}.get(path, {})

    async def none(*a, **k):
        return None

    async def nobody(*a, **k):
        return []
    monkeypatch.setattr(svc, "lk", lk)
    monkeypatch.setattr(User, "kind", property(lambda u: "creator"), raising=False)
    for mod in (svc, nbstore):
        monkeypatch.setattr(mod, "workspaces", mine)
    for name, f in (("my_workspaces", mine), ("allowed", allowed), ("roles", roles), ("members", members), ("describe", describe), ("explore", explore), ("run_sql", run_sql),
                    ("_ops", none), ("write_opa_data", lambda: None)):
        monkeypatch.setattr(svc, name, f)
    monkeypatch.setattr(svc, "in_workspace", lambda user, pid: role_of(user, pid))
    monkeypatch.setattr(dataroles, "role_of", role_of)
    monkeypatch.setattr(datagov, "workspace_names", workspace_names)
    monkeypatch.setattr("app.web.governance._all_workspaces", workspace_names)
    monkeypatch.setattr(datagov, "_roles", govroles)
    monkeypatch.setattr(datagov, "directory", everyone)
    monkeypatch.setattr(people, "people", everyone)
    monkeypatch.setattr(shownames, "_people", (0.0, {}))      # (not the names another test's people left)
    monkeypatch.setattr(governance, "_om", none)
    monkeypatch.setattr(groups, "listing", lambda *a, **k: [])
    monkeypatch.setattr(mailer, "enabled", lambda: False)
    monkeypatch.setattr(aiconfig, "allowed", lambda u: False)
    monkeypatch.setattr(reports, "sync_person", none)

    async def signed_in(request=None):
        return w.me
    main.app.dependency_overrides[current_user] = lambda: w.me
    monkeypatch.setattr(main.auth, "current_user", signed_in)
    for cat, pid in (("sales", SALES), ("finance", FINANCE)):
        db.x("insert or replace into lakehouses values (?,?,?,?,?,?)", cat, pid, "wh", cat, "x", 0)
    yield w
    main.app.dependency_overrides.clear()


def lake_view(name, deps, sql, at=None):
    c, s, t = name.split(".")
    db.x("insert into lake_views (catalog, schema_name, name, deps, select_sql, refreshed_at, status, dialect, constraints, dropped) values (?,?,?,?,?,?,'success','trino','[]','{}')",
         c, s, t, json.dumps([d.split(".") for d in deps]), sql, at)


def pipeline(name, steps, schedules=(), pid=SALES):
    return db.x("insert into pipelines (project_id, name, steps, settings, created_by, created_at) values (?,?,?,?,'bob',1)", pid, name, json.dumps(steps), json.dumps({"schedules": list(schedules)}))


def run(rid, pipeline_id, status="SUCCESS", ended=None, moved=None, pid=SALES):
    at = ended or time.time() - 360
    db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, started, ended, moved) values (?,?,?,?,'{}',?,?,?,?)", rid, pipeline_id, pid, status, at - 60, at - 50, at, json.dumps(moved) if moved else None)


def table_checks(name, *checks, pid=SALES):
    """Checks of a table with their last result: (kind, columns, params, ok, severity, {result fields}). Returns (table id, [check ids])."""
    c, s, t = name.split(".")
    tid = db.x("insert into quality_tables (project_id, catalog, schema_name, table_name, schedule, checked) values (?,?,?,?,'',?)", pid, c, s, t, time.time() - 60)
    ids = []
    for kind, cols, params, ok, severity, more in checks:
        cid = db.x("insert into quality_checks (table_id, kind, columns, params, severity) values (?,?,?,?,?)", tid, kind, json.dumps(cols), json.dumps(params), severity)
        r = {"ok": ok, "text": "x", "at": time.time() - 60, "run": "r", "broken": 0, **more}
        db.x(f"insert into quality_results (table_id, check_id, {','.join(r)}) values (?,?{',?' * len(r)})", tid, cid, *r.values())
        ids.append(cid)
    return tid, ids

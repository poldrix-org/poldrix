"""A lakehouse's definition in Git and deployments: schemas, tables, views, shortcuts, quality checks, descriptions and
which tables have row and column security, made where they're missing; what differs is reported, never applied to data."""
import asyncio
import json
import re
import subprocess

import pytest

from app import (agents, alerts, connections, datagov, db, definitions as df, deployments as dp, folders, gitcmd as gc, gitsync as g, items, lakefiles,
                 localgit, marks, nbstore, pipelines as pl, quality, realtime as rt, recycle, reportdefs, scorecards, semantic, services as svc, shortcuts, subs,
                 tablesecurity, triggers, udf, variables)
from app.auth import User

U = User(sid="", sub="sub-1", username="ann@example.com", name="Ann", token="")
run = asyncio.run
TOKEN = "glpat-" + "b" * 30
OWNERS = {"dev_lh": "dev", "prod_lh": "prod", "gold": "goldws"}


class Lake:
    """Trino over the lakehouses, as far as definitions need it."""
    def __init__(self):
        self.schemas, self.objs, self.ran = set(), {}, []

    def table(self, cat, sch, name, ddl, kind="table"):
        self.schemas.add((cat, sch))
        self.objs[(cat, sch, name)] = (kind, ddl.strip() + "\n")

    def explore(self, cat):
        return [{"schema": s, "tables": sorted(({"name": n, "kind": k} for (c, s2, n), (k, _) in self.objs.items() if c == cat and s2 == s), key=lambda t: t["name"])}
                for (c, s) in sorted(self.schemas) if c == cat]

    async def sql(self, user, q, catalog=None, schema=None, limit=500, _healed=False):
        self.ran.append(q)
        name = r'"?(\w+)"?\."?(\w+)"?\."?(\w+)"?'
        if m := re.match(rf"(?is)SHOW CREATE (?:VIEW|TABLE) {name}", q):
            return ["Create"], [[self.objs[(m[1], m[2], m[3])][1]]]
        if m := re.match(r'(?is)CREATE SCHEMA IF NOT EXISTS "(\w+)"\."(\w+)"', q):
            self.schemas.add((m[1], m[2]))
            return [], []
        if m := re.match(rf"(?is)CREATE (TABLE IF NOT EXISTS|OR REPLACE VIEW|VIEW) {name}", q):
            kind = "table" if m[1].upper().startswith("TABLE") else "view"
            ddl = re.sub(r"(?is)^CREATE (TABLE IF NOT EXISTS|OR REPLACE VIEW|VIEW)", "CREATE TABLE" if kind == "table" else "CREATE VIEW", q.strip())
            self.table(m[2], m[3], m[4], ddl, kind)
            return [], []
        if m := re.match(rf"(?is)DESCRIBE {name}", q):
            return [], [[c, t, "", ""] for c, t in df.ddl_columns(self.objs[(m[1], m[2], m[3])][1]).items()]
        if q.startswith(("COMMENT ON", "EXPLAIN")):
            return [], []
        raise AssertionError(q)


ORDERS = """CREATE TABLE {lh}.sales.orders (
   id bigint NOT NULL,
   amount decimal(18,2),
   day date
)
WITH (
   format = 'PARQUET',
   partitioning = ARRAY['month(day)']
)"""


@pytest.fixture
def world(monkeypatch, tmp_path):
    db.init()
    for m in (g, localgit, shortcuts, quality, datagov, tablesecurity, pl, rt, dp, items, variables, semantic, agents, scorecards, udf, folders, marks, recycle,
              connections, triggers, alerts, subs):
        m.init()
    for t in ("git_links", "git_held", "git_allowed", "shortcuts", "quality_tables", "quality_checks", "asset_info", "column_info", "table_security",
              "deployments", "deployment_runs"):
        db.x(f"delete from {t}")
    lake, rules = Lake(), []
    lake.table("gold", "core", "customers", "CREATE TABLE gold.core.customers (\n   id bigint\n)")
    lake.table("dev_lh", "sales", "orders", ORDERS.format(lh="dev_lh"))
    lake.table("dev_lh", "sales", "big", "CREATE VIEW dev_lh.sales.big SECURITY INVOKER AS\nSELECT * FROM dev_lh.sales.orders WHERE amount > 100", "view")
    lake.schemas |= {("dev_lh", "dbo"), ("dev_lh", "landing"), ("prod_lh", "dbo")}
    lake.table("dev_lh", "sales", "customers", "CREATE VIEW dev_lh.sales.customers SECURITY INVOKER AS\nSELECT * FROM gold.core.customers", "view")
    shortcuts._record("dev_lh", "table", "sales.customers", {"table": "gold.core.customers"}, "ann")
    shortcuts._record("dev_lh", "files", "raw", {"lakehouse": "gold", "path": "landing"}, "ann")

    async def lakehouses(user, pid):
        return [{"sql_endpoint": c} for c, p in OWNERS.items() if p == pid]

    async def explore(user, cat):
        return lake.explore(cat)

    async def access(user, pid):
        return True, True

    async def nothing(*a, **k):
        return None

    async def none_listed(*a, **k):
        return []

    async def no_reports(pid):
        return {}, []

    async def grants(user, pid):
        return {"read_grants"}

    async def sinks():
        return set()

    async def save_rules(user, pid, cat, sch, tbl, d):
        rules.append((pid, cat, sch, tbl, d))
        db.x("insert or replace into table_security (project_id, catalog, schema_name, table_name, definition, types, changed_by, changed) values (?,?,?,?,?,?,?,?)",
             pid, cat, sch, tbl, json.dumps(d), "{}", user.username, 0)
        return tablesecurity.get(pid, cat, sch, tbl)

    async def checked(user, pid, query):
        return query
    monkeypatch.setattr(svc, "lakehouses", lakehouses)
    monkeypatch.setattr(svc, "explore", explore)
    monkeypatch.setattr(svc, "run_sql", lake.sql)
    monkeypatch.setattr(svc, "allowed", grants)
    monkeypatch.setattr(shortcuts, "run_sql", lake.sql)
    monkeypatch.setattr(shortcuts, "add_spark_dialect", nothing)
    monkeypatch.setattr(shortcuts, "_check_free", nothing)
    monkeypatch.setattr(lakefiles, "project_of", OWNERS.get)
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(nbstore, "list_files", none_listed)
    monkeypatch.setattr(reportdefs, "export", no_reports)
    monkeypatch.setattr(rt, "info", lambda pid: None)
    monkeypatch.setattr(rt, "sink_tables", sinks)
    monkeypatch.setattr(tablesecurity, "save", save_rules)
    monkeypatch.setattr(quality, "_checked", checked)
    monkeypatch.setattr(gc, "ROOT", str(tmp_path / "studio"))
    monkeypatch.setattr(gc, "PROTOCOLS", {"https", "file"})
    run(quality.save(U, "dev", "dev_lh", "sales", "orders", [{"kind": "not_null", "columns": ["id"]}, {"kind": "range", "columns": ["amount"], "min": "0"},
                                                             {"kind": "sql", "sql": "SELECT * FROM dev_lh.sales.orders o WHERE o.day > current_date"}]))
    ref = datagov.table_ref("dev_lh", "sales", "orders")
    datagov.save_info("dev", ref, "ann", description="One row per order.")
    datagov.save_column("dev", ref, "amount", "What the customer pays, in dollars.", None, "ann")
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types, changed_by, changed) values (?,?,?,?,?,?,?,?)",
         "dev", "dev_lh", "sales", "orders", json.dumps({"rows": [{"people": ["*"], "filter": "amount < 1000"}], "columns": []}), "{}", "ann", 0)
    yield lake, rules
    for t in ("git_links", "shortcuts", "quality_tables", "quality_checks", "asset_info", "column_info", "table_security", "deployments", "deployment_runs"):
        db.x(f"delete from {t}")


def test_a_lakehouse_as_files(world):
    files, notes = run(df.export(U, "dev"))
    d = json.loads(files["lakehouses/dev_lh.json"])
    assert d["schemas"] == ["dbo", "landing", "sales"] and d["table_shortcuts"] == {"sales.customers": "gold.core.customers"}
    assert d["files_shortcuts"] == {"raw": {"lakehouse": "gold", "path": "landing"}} and d["security"] == ["sales.orders"]
    assert [c["kind"] for c in d["quality"]["sales.orders"]["checks"]] == ["not_null", "range", "sql"]
    assert d["descriptions"] == {"sales.orders": {"description": "One row per order.", "columns": {"amount": "What the customer pays, in dollars."}}}
    assert "amount < 1000" not in files["lakehouses/dev_lh.json"].decode()            # (the rules only admins see)
    assert "tables/dev_lh.sales.orders.sql" in files and "tables/dev_lh.sales.customers.sql" not in files       # (a shortcut is the lakehouse's)
    out = df.renamed(files, {"dev_lh": "prod_lh"})
    assert "lakehouses/prod_lh.json" in out and b"FROM prod_lh.sales.orders o" in out["lakehouses/prod_lh.json"]
    assert json.loads(out["lakehouses/prod_lh.json"])["files_shortcuts"]["raw"]["lakehouse"] == "gold"      # (another workspace's: as it is)


class Hub:
    def __init__(self, root):
        self.dir = str(root / "repo.git")
        self.url = f"file://{self.dir}"
        subprocess.run(["git", "init", "-q", "--bare", "--initial-branch=main", self.dir], check=True, timeout=60)

    def files(self):
        names = subprocess.run(["git", "--git-dir", self.dir, "ls-tree", "-r", "-z", "--name-only", "main"], capture_output=True, check=True,
                               timeout=60).stdout.decode().split("\0")
        return {n: subprocess.run(["git", "--git-dir", self.dir, "cat-file", "blob", f"main:{n}"], capture_output=True, check=True,
                                  timeout=60).stdout for n in names if n}

    def put(self, path, data):
        old = subprocess.run(["git", "--git-dir", self.dir, "rev-parse", "-q", "--verify", "main"], capture_output=True, text=True,
                             timeout=60).stdout.strip()
        run(gc.commit(self.dir, "refs/heads/main", old or None, "by hand", ("Hub", "h@x"), {path: data}, []))


def test_git_commit_and_update_round_trip(world, tmp_path):
    lake, rules = world
    hub = Hub(tmp_path)
    run(g.set_link(U, "dev", hub.url, "main", "", TOKEN, {"dev_lh": "sales"}))
    paths = [r["path"] for r in run(g.status(U, "dev"))["rows"]]
    assert {"lakehouses/sales.json", "tables/sales.sales.orders.sql", "tables/sales.sales.big.sql"} <= set(paths)        # (named as in the repository)
    run(g.commit(U, "dev", paths, "the lakehouse"))
    there = hub.files()
    assert "lakehouses/sales.json" in there and b"CREATE TABLE sales.sales.orders" in there["tables/sales.sales.orders.sql"]

    g.unlink("dev")                                       # (one workspace per folder of a branch: prod takes it over)
    run(g.set_link(U, "prod", hub.url, "main", "", TOKEN, {"prod_lh": "sales"}))
    rows = {r["path"]: r["state"] for r in run(g.status(U, "prod"))["rows"]}
    assert rows["lakehouses/sales.json"] in ("conflict", "update") and rows["tables/sales.sales.orders.sql"] == "update"
    log = {x["path"]: x for x in run(g.update(U, "prod", "Prod", list(rows)))}
    assert log["tables/prod_lh.sales.orders.sql"]["ok"] and "made (empty" in log["tables/prod_lh.sales.orders.sql"]["message"]
    assert lake.objs[("prod_lh", "sales", "orders")][1] == ORDERS.format(lh="prod_lh") + "\n"
    assert ("prod_lh", "landing") in lake.schemas and shortcuts.get("prod_lh", "table", "sales.customers")["source"] == {"table": "gold.core.customers"}
    assert shortcuts.get("prod_lh", "files", "raw")["source"] == {"lakehouse": "gold", "path": "landing"}
    q = quality.find("prod", "prod_lh", "sales", "orders")
    assert [c["params"].get("sql", "") for c in q["checks"]][2] == "SELECT * FROM prod_lh.sales.orders o WHERE o.day > current_date"
    assert datagov.info("prod", datagov.table_ref("prod_lh", "sales", "orders"))["description"] == "One row per order."
    # a new table that has rules there, which the files don't hold: closed to viewers here until an admin sets them
    lh = log["lakehouses/prod_lh.json"]
    assert not lh["ok"] and "closed to viewers" in lh["message"] and rules[-1][1:] == ("prod_lh", "sales", "orders", df.CLOSED)
    # what prod has now is what the repository has: the same files
    mine = df.renamed(run(df.export(U, "prod"))[0], {"prod_lh": "sales"})
    assert {p: d for p, d in mine.items() if p != "workspace.json"} == {p: d for p, d in there.items() if p not in ("workspace.json", "README.md")}
    # once more: nothing is made twice, nothing is dropped
    again = {x["path"]: x for x in run(df.apply(U, "prod", "Prod", df.renamed({p: d for p, d in there.items() if df.split(p)[0]}, {"sales": "prod_lh"})))}
    assert all(x["ok"] and ("the same" in x["message"] or "there already" in x["message"]) for x in again.values()), again
    assert not any(s.startswith(("DROP", "DELETE", "INSERT", "ALTER")) for s in lake.ran)


def test_a_changed_column_is_reported_not_applied(world):
    lake, _ = world
    lake.table("prod_lh", "sales", "orders", ORDERS.format(lh="prod_lh").replace("decimal(18,2)", "double").replace("   day date\n", "   day date,\n   note varchar\n"))
    before = dict(lake.objs)
    log = run(df.apply(U, "prod", "Prod", {"tables/prod_lh.sales.orders.sql": ("-- table\n" + ORDERS.format(lh="prod_lh") + "\n").encode()}))
    assert not log[0]["ok"] and "column amount: double here, decimal(18,2) in the file" in log[0]["message"] and "note (varchar) isn't in the file" in log[0]["message"]
    assert lake.objs == before
    lake.table("prod_lh", "sales", "orders", ORDERS.format(lh="prod_lh").replace("bigint NOT NULL,", "bigint NOT NULL COMMENT 'the id',"))
    assert run(df.apply(U, "prod", "Prod", {"tables/prod_lh.sales.orders.sql": ("-- table\n" + ORDERS.format(lh="prod_lh") + "\n").encode()}))[0]["message"] == "there already, the same"


def test_a_view_from_files_runs_as_its_reader(world):
    lake, _ = world
    f = {"tables/prod_lh.sales.big.sql": b"-- view\nCREATE VIEW prod_lh.sales.big SECURITY DEFINER AS\nSELECT * FROM gold.core.customers\n"}
    assert "runs as its reader" in run(df.apply(U, "prod", "Prod", f))[0]["message"]
    assert "SECURITY INVOKER" in lake.objs[("prod_lh", "sales", "big")][1] and "DEFINER" not in lake.objs[("prod_lh", "sales", "big")][1]
    assert run(df.apply(U, "prod", "Prod", f))[0]["message"] == "there already, the same"
    f2 = {"tables/prod_lh.sales.big.sql": b"-- view\nCREATE VIEW prod_lh.sales.big SECURITY INVOKER AS\nSELECT id FROM gold.core.customers\n"}
    assert run(df.apply(U, "prod", "Prod", f2))[0]["message"].startswith("replaced")


def test_a_deployment_copies_rules_for_admins_of_both(world, monkeypatch):
    lake, rules = world

    async def workspaces(u):
        return [{"project-id": "dev", "project-name": "Dev"}, {"project-id": "prod", "project-name": "Prod"}]
    monkeypatch.setattr(svc, "workspaces", workspaces)
    did = run(dp.save(U, None, "Sales", [{"pid": "dev"}, {"pid": "prod"}]))
    run(dp.set_mapping(U, did, 0, {"dev_lh": "prod_lh"}))
    c = {r["path"]: r["change"] for r in run(dp.compare(U, did, 0))["rows"]}
    assert c["lakehouses/prod_lh.json"] == "changed" and c["tables/prod_lh.sales.orders.sql"] == "added"
    log = {x["path"]: x for x in run(dp.deploy(U, did, 0, [p for p, ch in c.items() if ch != "same"]))}
    assert log["lakehouses/prod_lh.json"]["ok"], log
    assert rules[-1] == ("prod", "prod_lh", "sales", "orders", {"rows": [{"people": ["*"], "filter": "amount < 1000"}], "columns": []})
    assert all(r["change"] == "same" for r in run(dp.compare(U, did, 0))["rows"])


def test_without_admin_rules_are_neither_copied_nor_invented(world, monkeypatch):
    lake, rules = world

    async def contributor(user, pid):
        return set()
    monkeypatch.setattr(svc, "allowed", contributor)
    files = df.renamed(run(df.export(U, "dev"))[0], {"dev_lh": "prod_lh"})
    log = {x["path"]: x for x in run(df.apply(U, "prod", "Prod", {p: d for p, d in files.items() if p.startswith(("tables/", "lakehouses/"))},
                                             rules_from={"prod_lh": ("dev", "dev_lh")}))}
    assert not rules and "an admin should set its rules" in log["lakehouses/prod_lh.json"]["message"]

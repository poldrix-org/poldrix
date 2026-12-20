"""Retiring forwarding names (docs/sharing.md): a hand-over's old names go once nothing uses them, with the share back
when the old workspace doesn't read the moved table itself; put back as they were."""
import asyncio
import json
import time

import pytest

from app import db, forwarding as fw, handover, lakeviews, openlineage, productviews, shortcuts, sharing
from app.services import ApiError

SRC, DST = "dit", "sales"


class U:
    username, sub, name = "admin", "s-admin", "Admin"


@pytest.fixture
def w(monkeypatch):
    db.init()
    for m in (shortcuts, sharing, handover, fw, lakeviews, productviews, openlineage):
        m.init()
    for t in ("handovers", "forwarding_retired", "shortcuts", "table_shares", "lake_views", "view_defs", "lineage_writes"):
        db.x(f"delete from {t}")
    db.x("delete from trino_queries")
    db.x("delete from identities where project_id in (?,?)", SRC, DST)
    db.x("delete from lakehouses where catalog in ('gold', 'sales_lh')")
    db.x("insert into lakehouses (catalog, project_id) values ('gold', ?)", SRC)
    db.x("insert into lakehouses (catalog, project_id) values ('sales_lh', ?)", DST)
    at = time.time() - 3600
    db.x("insert into handovers (at, by, source_pid, target_pid, source_lh, target_lh, tables, items, log) values (?,?,?,?,?,?,?,?,?)",
         at, "admin", SRC, DST, "gold", "sales_lh", json.dumps(["sales.rhythm", "sales.gaps", "sales.gone"]), "[]", "[]")
    for t in ("rhythm", "gaps"):
        db.x("insert into shortcuts values (?,?,?,?,?,?)", "gold", "table", f"sales.{t}", json.dumps({"table": f"sales_lh.sales.{t}"}), "x", at)
        db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, policy) values (?,?,?,?,?,?,?,?)",
             DST, "sales_lh", "sales", t, SRC, "hand-over (admin)", at, "exempt")
    calls = []

    async def ok(*a, **k):
        calls.append(a)

    async def workspaces(user):
        return [{"project-id": SRC, "project-name": "Data & IT"}, {"project-id": DST, "project-name": "Sales"}]

    async def export(user, pid, items_only=False):
        return ({"queries/q.sql": b"select * from sales.gaps"} if pid == SRC else {"notebooks/n.ipynb": b"spark.table('x')"}), {}

    async def delete(user, pid, ref):
        calls.append(("delete", pid, ref))
        db.x("delete from shortcuts where catalog=? and path=?", ref.split(":")[1], ref.split(":", 3)[3])

    async def create_table(user, cat, s, t, src):
        calls.append(("create", cat, s, t, src))
        db.x("insert into shortcuts values (?,?,?,?,?,?)", cat, "table", f"{s}.{t}", json.dumps({"table": src}), "x", 1)

    async def ops():
        return object()

    async def share(src_pid, cat, s, t, to_pid, who, o):
        if db.q("select 1 from table_shares where catalog=? and schema_name=? and table_name=? and to_pid=?", cat, s, t, to_pid):
            return                                                     # (as handover._share: one there already stays)
        db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, policy) values (?,?,?,?,?,?,?,?)",
             src_pid, cat, s, t, to_pid, "x", 1, "exempt")
    from app import definitions, items, products, services as svc
    monkeypatch.setattr(handover, "_admin", ok)
    monkeypatch.setattr(svc, "require", ok)
    monkeypatch.setattr(svc, "workspaces", workspaces)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(definitions, "export", export)
    monkeypatch.setattr(items, "delete", delete)
    monkeypatch.setattr(shortcuts, "create_table", create_table)
    monkeypatch.setattr(sharing, "sync_table", ok)
    monkeypatch.setattr(handover, "_share", share)
    monkeypatch.setattr(products, "all_products", lambda: [])
    monkeypatch.setattr(fw, "_apps", lambda pid: {})

    async def no_objects(cat, schema, user=None):
        return None

    async def fresh():
        return None
    monkeypatch.setattr(fw, "_objects", no_objects)
    monkeypatch.setattr(fw, "_views_fresh", fresh)
    monkeypatch.setattr(fw, "_dataflows", lambda pid: [])

    async def no_purge(*a):
        return None
    monkeypatch.setattr(fw, "_purge_retired", no_purge)
    import app.audit as audit
    monkeypatch.setattr(audit, "record", lambda *a, **k: None)
    return calls


def test_names_are_the_hand_overs_shortcuts_still_there(w):
    assert [(n["old"], n["moved_to"], n["reads"]) for n in fw.names("gold")] == [
        ("gold.sales.rhythm", "sales_lh.sales.rhythm", "sales_lh.sales.rhythm"), ("gold.sales.gaps", "sales_lh.sales.gaps", "sales_lh.sales.gaps")]


def test_what_uses_a_name(w):
    p = asyncio.run(fw.plan(U, "gold"))
    by = {x["name"]: x for x in p["names"]}
    assert by["gold.sales.gaps"]["used_by"] == ["Data & IT: queries/q.sql names it"]          # (schema.table in its own workspace)
    assert by["gold.sales.rhythm"]["retire"] and p["to_retire"] == ["gold.sales.rhythm"] and by["gold.sales.rhythm"]["share_back"]["id"]
    now = time.time()
    q = "insert into trino_queries (at, sub, projects, catalog, type, sql, tables) values (?,?,?,?,?,?,?)"
    db.x(q, now, "dit-id", ",dit,", "gold", "SELECT", "select * from sales.rhythm r join x.y.z on 1=1", "sales_lh.sales.rhythm, x.y.z")
    db.x(q, now - 7200, "ann", ",dit,", "", "SELECT", "select 1 from gold.sales.rhythm", "gold.sales.rhythm")        # (before the hand-over)
    db.x(q, now, "dit-id", ",dit,", "", "DATA_DEFINITION", 'CREATE OR REPLACE VIEW "gold"."sales"."rhythm" SECURITY INVOKER AS SELECT * FROM x', "")
    db.x(q, now, "bob", ",sales,", "", "SELECT", "select 1 from sales.rhythm", "sales_lh.sales.rhythm")             # (another lakehouse's sales.rhythm)
    db.x("insert into identities (project_id, sa_user_id) values (?,?)", SRC, "dit-id")
    db.x("insert into lake_views (catalog, schema_name, name, deps) values (?,?,?,?)", "exec_lh", "e", "kpi", json.dumps([["gold", "sales", "rhythm"]]))
    db.x("insert into shortcuts values (?,?,?,?,?,?)", "fin_lh", "table", "s.r", json.dumps({"table": "gold.sales.rhythm"}), "x", 1)
    u = {x["name"]: x for x in asyncio.run(fw.plan(U, "gold"))["names"]}["gold.sales.rhythm"]["used_by"]
    assert u[0].startswith("queried by Data & IT's identity (its pipelines, notebooks, lake views): 1 since the hand-over")
    assert "lake view exec_lh.e.kpi reads it" in u and "table shortcut fin_lh.s.r reads it" in u and len(u) == 3
    db.x("delete from identities where sa_user_id='dit-id'")


def test_retire_takes_the_share_back_unless_the_old_workspace_reads_the_moved_table(w, monkeypatch):
    db.x("insert into lake_views (catalog, schema_name, name, deps) values (?,?,?,?)", "gold", "x", "uses", json.dumps([["sales_lh", "sales", "gaps"]]))
    db.x("delete from shortcuts where path='sales.gaps'")
    db.x("insert into shortcuts values (?,?,?,?,?,?)", "gold", "table", "sales.gaps", json.dumps({"table": "sales_lh.sales.gaps"}), "x", 1)

    async def export(user, pid, items_only=False):
        return {}, {}
    from app import definitions
    monkeypatch.setattr(definitions, "export", export)
    p = asyncio.run(fw.plan(U, "gold"))
    gaps = {x["name"]: x for x in p["names"]}["gold.sales.gaps"]
    assert gaps["retire"] and gaps["share_back"]["kept"] == ["lake view gold.x.uses reads it"]
    with pytest.raises(ApiError, match="changed"):
        asyncio.run(fw.retire(U, "gold", "nope"))
    r = asyncio.run(fw.retire(U, "gold", p["plan_id"]))
    assert r["retired"] == ["gold.sales.rhythm", "gold.sales.gaps"]
    assert not shortcuts.get("gold", "table", "sales.rhythm") and not shortcuts.get("gold", "table", "sales.gaps")
    assert [s["table_name"] for s in db.q("select table_name from table_shares where to_pid=?", SRC)] == ["gaps"]      # (still read)
    assert any("the share back stays (lake view gold.x.uses reads it)" in x for x in r["log"])
    assert sorted((x["name"], x["shared_back"]) for x in fw.retired("gold")) == [("gold.sales.gaps", False), ("gold.sales.rhythm", True)]
    b = asyncio.run(fw.put_back(U, "gold", ["gold.sales.rhythm"]))
    assert b["log"] == ["gold.sales.rhythm reads sales_lh.sales.rhythm again; shared back again"]
    assert shortcuts.get("gold", "table", "sales.rhythm") and db.q("select by from table_shares where table_name='rhythm' and to_pid=?", SRC)[0]["by"] == "hand-over (admin)"
    with pytest.raises(ApiError, match="isn't a retired"):
        asyncio.run(fw.put_back(U, "gold", ["gold.sales.rhythm"]))


def test_since_and_product_reads(w):
    now = time.time()
    db.x("insert into trino_queries (at, sub, projects, catalog, type, sql, tables) values (?,?,?,?,?,?,?)", now - 60, "ann", ",dit,", "",
         "SELECT", "select 1 from gold.sales.rhythm", "sales_lh.sales.rhythm")
    assert "gold.sales.rhythm" in asyncio.run(fw.plan(U, "gold"))["in_use"]
    assert "gold.sales.rhythm" in asyncio.run(fw.plan(U, "gold", since=now - 30))["to_retire"]      # (that query was before)
    db.x("update shortcuts set source=? where path='sales.gaps'", json.dumps({"table": "gold.product_sales.gaps__v1_0"}))
    db.x("delete from table_shares where table_name='gaps'")
    p = asyncio.run(fw.plan(U, "gold"))
    assert p["product_reads"] == ["gold.sales.gaps"] and "gold.sales.gaps" not in p["in_use"] and p["product_reads_note"]


def test_repoint_rewrites_full_and_own_short_names(w, monkeypatch):
    from app import definitions, nbstore
    files = {SRC: {"queries/q.sql": b"select * from sales.gaps g join gold.sales.rhythm r on 1=1", "notebooks/n.ipynb": b"x"},
             DST: {"agents/a.json": b'{"tables": ["gold.sales.gaps", "sales.gaps"]}'}}

    async def export(user, pid, items_only=False):
        return dict(files[pid]), {}
    applied = {}

    async def apply(user, pid, name, changed, schedules=True):
        applied[pid] = changed
        return [{"path": p, "ok": True, "message": ""} for p in changed]

    async def access(user, pid):
        return True, True
    monkeypatch.setattr(definitions, "export", export)
    monkeypatch.setattr(definitions, "apply", apply)
    monkeypatch.setattr(nbstore, "access", access)
    from app import apps
    saved = []

    async def save(user, pid, aid, name, code):
        saved.append(("code", pid, aid, code))

    async def save_draft(user, pid, aid, code):
        saved.append(("draft", pid, aid, code))
    monkeypatch.setattr(apps, "save", save)
    monkeypatch.setattr(apps, "save_draft", save_draft)
    monkeypatch.setattr(fw, "_apps", lambda pid: {"apps/Data health": {"id": 7, "name": "Data health", "code": "sql('select * from gold.sales.gaps')",
                                                                        "draft": "sql('select 1 from gold.sales.gaps') # wip"}} if pid == DST else {})
    with pytest.raises(ApiError, match="isn't a forwarding name"):
        asyncio.run(fw.repoint(U, "gold", ["sales.nope"]))
    dry = asyncio.run(fw.repoint(U, "gold", ["sales.gaps", "gold.sales.rhythm"]))
    assert not applied and not saved and [(x["workspace"], x["item"]) for x in dry["items"]] == [
        ("Data & IT", "queries/q.sql"), ("Sales", "agents/a.json"), ("Sales", "apps/Data health")]
    asyncio.run(fw.repoint(U, "gold", ["sales.gaps", "gold.sales.rhythm"], apply=True))
    assert applied[SRC]["queries/q.sql"] == b"select * from sales_lh.sales.gaps g join sales_lh.sales.rhythm r on 1=1"
    assert applied[DST]["agents/a.json"] == b'{"tables": ["sales_lh.sales.gaps", "sales.gaps"]}'    # (short names elsewhere are theirs)
    assert saved == [("code", DST, 7, "sql('select * from sales_lh.sales.gaps')"), ("draft", DST, 7, "sql('select 1 from sales_lh.sales.gaps') # wip")]
    monkeypatch.setattr(fw, "_apps", lambda pid: {"apps/Data health": {"id": 8, "name": "Data health", "code": "sql('select * from gold.sales.gaps')",
                                                                        "draft": ""}} if pid == SRC else {})
    saved.clear()
    r = asyncio.run(fw.repoint(U, "gold", ["sales.gaps"], apply=True))           # (Data & IT's app: sales_lh isn't its lakehouse)
    assert not saved and r["kept"][0]["item"] == "apps/Data health" and "shortcut" in r["kept"][0]["why"]


def test_apps_use_names(w, monkeypatch):
    monkeypatch.setattr(fw, "_apps", lambda pid: {"apps/Data health": {"id": 1, "name": "Data health", "code": "q('select 1 from gold.sales.rhythm')",
                                                                        "draft": ""}} if pid == DST else {})
    u = {x["name"]: x for x in asyncio.run(fw.plan(U, "gold"))["names"]}["gold.sales.rhythm"]["used_by"]
    assert u == ["Sales: apps/Data health names it"]


def test_review_fixes_bare_names_unreadable_items_and_put_back(w, monkeypatch):
    """Names without a schema (dbo) count; a workspace whose items can't be read blocks; put_back leaves a share made since
    as it was made; a retire that fails on a name records nothing for it."""
    from app import definitions
    db.x("insert into handovers (at, by, source_pid, target_pid, source_lh, target_lh, tables, items, log) values (?,?,?,?,?,?,?,?,?)",
         time.time() - 60, "admin", SRC, DST, "gold", "sales_lh", json.dumps(["dbo.orders"]), "[]", "[]")
    db.x("insert into shortcuts values (?,?,?,?,?,?)", "gold", "table", "dbo.orders", json.dumps({"table": "sales_lh.dbo.orders"}), "x", 1)

    async def export(user, pid, items_only=False):
        if pid == DST:
            raise ApiError("nope")
        return {"notebooks/n.ipynb": b'df = spark.table("orders")', "queries/q.sql": b"select * from dbo.ordersx"}, {}
    monkeypatch.setattr(definitions, "export", export)
    by = {x["name"]: x for x in asyncio.run(fw.plan(U, "gold"))["names"]}
    assert "Data & IT: notebooks/n.ipynb names it" in by["gold.dbo.orders"]["used_by"]
    assert any("Sales's items couldn't be read" in u for u in by["gold.sales.rhythm"]["used_by"]) and not by["gold.sales.rhythm"]["retire"]

    async def export2(user, pid, items_only=False):
        return {}, {}
    monkeypatch.setattr(definitions, "export", export2)
    p = asyncio.run(fw.plan(U, "gold"))
    from app import items

    async def boom(user, pid, ref):
        if "rhythm" in ref:
            raise ApiError("can't")
        db.x("delete from shortcuts where catalog=? and path=?", ref.split(":")[1], ref.split(":", 3)[3])
    monkeypatch.setattr(items, "delete", boom)
    with pytest.raises(ApiError, match="can't"):
        asyncio.run(fw.retire(U, "gold", p["plan_id"]))
    assert not [x for x in fw.retired("gold") if x["name"] == "gold.sales.rhythm"]                      # (nothing changed for it)
    assert db.q("select 1 from table_shares where table_name='rhythm' and to_pid=?", SRC)
    monkeypatch.setattr(items, "delete", _deleted)
    p = asyncio.run(fw.plan(U, "gold"))
    r = asyncio.run(fw.retire(U, "gold", p["plan_id"], only=["gold.sales.rhythm"]))
    assert r["retired"] == ["gold.sales.rhythm"], (r, [x for x in p["names"] if x["name"] == "gold.sales.rhythm"])
    db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, policy, reason) values (?,?,?,?,?,?,?,?,?)",
         DST, "sales_lh", "sales", "rhythm", SRC, "ann", 1, "policy", "reporting")          # (shared again properly since)
    asyncio.run(fw.put_back(U, "gold", ["gold.sales.rhythm"]))
    assert [r["by"] for r in db.q("select by from table_shares where table_name='rhythm' and to_pid=?", SRC)] == ["ann"]


async def _deleted(user, pid, ref):
    db.x("delete from shortcuts where catalog=? and path=?", ref.split(":")[1], ref.split(":", 3)[3])


def test_names_after_a_lakehouse_built_in_code():
    app = 'LH = "shop_executive"\nq(f"SELECT * FROM {LH}.executive.kpi_daily")\nq(f"SELECT * FROM {LH}.executive.kpi_daily_x")'
    assert fw._named("executive", "kpi_daily").search(app) and not fw._named("executive", "kpi").search(app)
    assert not fw._named("executive", "kpi_daily").search("SELECT * FROM shop_other.executive.kpi_daily")    # (another lakehouse's)
    out = fw._sub_short(app, "shop_executive", "executive", "kpi_daily", ("shop_executive", "gold_executive", "kpi_daily"))
    assert out == app.replace('{LH}.executive.kpi_daily")', '{LH}.gold_executive.kpi_daily")')            # (its own lakehouse name kept)
    assert fw._sub_short("f'{LH}.finance.budget'", "shop_executive", "finance", "budget",                  # (a shortcut switched to a product)
                         ("shop_executive", "product_shop_finance", "budget__v1_1")) == "f'{LH}.product_shop_finance.budget__v1_1'"
    assert fw._sub_short(app, "shop_executive", "executive", "kpi_daily", ("other_lh", "gold", "kpi_daily")) == app   # (moved away: by hand)


def test_an_app_naming_a_table_after_its_lakehouse_in_code_uses_it(w, monkeypatch):
    monkeypatch.setattr(fw, "_apps", lambda pid: {"apps/Cockpit": {"id": 1, "name": "Cockpit", "code": 'LH = "gold"\nq(f"select * from {LH}.sales.rhythm")',
                                                                    "draft": ""}} if pid == SRC else {})
    u = {x["name"]: x for x in asyncio.run(fw.plan(U, "gold"))["names"]}["gold.sales.rhythm"]["used_by"]
    assert "Data & IT: apps/Cockpit names it" in u                                       # (so it isn't retired under the app)


def test_what_still_names_a_shortcut_before_its_removed(w, monkeypatch):
    monkeypatch.setattr(fw, "_apps", lambda pid: {"apps/Cockpit": {"id": 1, "name": "Cockpit", "code": 'LH = "gold"\nq(f"select * from {LH}.sales.rhythm")',
                                                                    "draft": ""}} if pid == SRC else {})
    assert asyncio.run(fw.items_naming(U, "gold", "sales", "rhythm")) == ["Data & IT: apps/Cockpit names it"]
    assert asyncio.run(fw.items_naming(U, "gold", "sales", "gaps")) == ["Data & IT: queries/q.sql names it"]
    assert asyncio.run(fw.items_naming(U, "gold", "sales", "gone")) == []


def test_repoint_short_names_only_where_the_old_lakehouse_is_meant(w, monkeypatch):
    from app import definitions, nbstore
    db.x("insert into lakehouses (catalog, project_id) values ('silver', ?)", SRC)
    files = {SRC: {"notebooks/a.ipynb": b'lakehouse("gold"); select * from sales.gaps', "notebooks/b.ipynb": b'lakehouse("silver"); insert into sales.gaps'},
             DST: {}}

    async def export(user, pid, items_only=False):
        return dict(files[pid]), {}
    applied = {}

    async def apply(user, pid, name, changed, schedules=True):
        applied[pid] = changed
        return [{"path": p, "ok": True, "message": ""} for p in changed]

    async def access(user, pid):
        return True, True
    monkeypatch.setattr(definitions, "export", export)
    monkeypatch.setattr(definitions, "apply", apply)
    monkeypatch.setattr(nbstore, "access", access)
    try:
        r = asyncio.run(fw.repoint(U, "gold", ["sales.gaps"], apply=True))
    finally:
        db.x("delete from lakehouses where catalog='silver'")
    assert applied[SRC] == {"notebooks/a.ipynb": b'lakehouse("gold"); select * from sales_lh.sales.gaps'}
    assert [k["item"] for k in r["kept"]] == ["notebooks/b.ipynb"] and "by hand" in r["kept"][0]["why"]


def test_finding_uses_reads_items_only(monkeypatch):
    """The plan searches items for names: it asks for them without the tables' DDL (a query per table, in every workspace:
    the planner timed out over MCP on an installation with ten workspaces)."""
    from app import definitions
    asked = []

    async def export(user, pid, items_only=False):
        asked.append(items_only)
        return {"notebooks/a.ipynb": b"x", "tables/lh.s.t.sql": b"-- table"}, []

    async def workspaces(user):
        return [{"project-id": "p1", "project-name": "One"}]
    monkeypatch.setattr(definitions, "export", export)
    monkeypatch.setattr(fw.svc, "workspaces", workspaces)
    monkeypatch.setattr(fw, "_apps", lambda pid: {})
    out = asyncio.run(fw._files(object()))
    assert asked == [True] and out == {"p1": {"notebooks/a.ipynb": "x"}}


def test_items_only_export_skips_the_tables(monkeypatch):
    from app import definitions as df, reportdefs

    async def nothing(*a, **k):
        return {}, []

    async def no_tables(*a, **k):
        raise AssertionError("tables were read")
    async def no_files(pid):
        return []
    monkeypatch.setattr(reportdefs, "export", nothing)
    monkeypatch.setattr(df, "tables_out", no_tables)
    monkeypatch.setattr(df.nbstore, "list_files", no_files)
    files, _ = asyncio.run(df.export(object(), "p-none", items_only=True))
    assert not any(p.startswith(("tables/", "lakehouses/")) for p in files) and "workspace.json" not in files


def test_another_workspaces_identity_doesnt_keep_the_share_back(w):
    """A query touching the source workspace's lakehouse (projects lists it) run by another workspace's identity, e.g. its lake
    views refreshing through a product view, isn't the source reading the moved table: otherwise the target's own refreshes
    would keep every share back for good. The source's own identity, or a person, still keeps it."""
    db.x("delete from identities where project_id in (?,?)", SRC, DST)
    db.x("insert into identities (project_id, sa_user_id) values (?,?)", DST, "sa-sales")
    db.x("insert into identities (project_id, sa_user_id) values (?,?)", SRC, "sa-dit")
    n = next(x for x in fw.names("gold") if x["table"] == "gaps")

    def query(sub):
        db.x("insert into trino_queries (at, sub, catalog, projects, sql) values (?,?,?,?,?)", time.time(), sub, "sales_lh",
             f",{SRC},{DST},", "SELECT * FROM sales_lh.sales.gaps")
    query("sa-sales")
    assert fw._source_reads(n, 0, {}, {}) == []
    query("sa-dit")
    assert fw._source_reads(n, 0, {}, {}) == ["queried 1 times in " + SRC + " since the hand-over"]


def test_switched_shortcuts_are_names_too(w):
    """A shortcut switched to the workspace's own subscription (plan_switch_to_product) is an old name like a hand-over's;
    a hand-over's name switched since moves to the view (what the workspace may read now), not the moved table."""
    db.x("insert into shortcuts values (?,?,?,?,?,?)", "gold", "table", "finance.budget", json.dumps({"table": "gold.product_fin.budget__v1_0"}), "x", 5)
    db.x("insert into shortcuts values (?,?,?,?,?,?)", "gold", "table", "ext.other", json.dumps({"table": "elsewhere.s.t"}), "x", 5)
    db.x("insert into shortcuts values (?,?,?,?,?,?)", "gold", "table", "product_fin.x", json.dumps({"table": "gold.product_fin.y"}), "x", 5)
    db.x("update shortcuts set source=? where path='sales.gaps'", json.dumps({"table": "gold.product_sales.gaps__v1_0"}))
    by = {n["old"]: n for n in fw.names("gold")}
    assert set(by) == {"gold.sales.rhythm", "gold.sales.gaps", "gold.finance.budget"}
    assert by["gold.finance.budget"]["switched"] and by["gold.finance.budget"]["moved_to"] == "gold.product_fin.budget__v1_0"
    assert by["gold.sales.gaps"]["moved_to"] == "gold.product_sales.gaps__v1_0" and by["gold.sales.gaps"]["handover"]
    assert {n["old"] for n in fw.names("gold", switched=False)} == {"gold.sales.rhythm", "gold.sales.gaps"}
    p = asyncio.run(fw.plan(U, "gold"))
    assert "gold.finance.budget" in p["to_retire"]
    asyncio.run(fw.retire(U, "gold", p["plan_id"], ["gold.finance.budget"]))
    assert not shortcuts.get("gold", "table", "finance.budget")


def test_dataflows_name_tables_and_are_repointed(w, monkeypatch):
    from app import dataflows, definitions, nbstore
    flow = {"id": 22, "name": "Supplier directory", "pipeline_id": None, "spec": {
        "source": {"kind": "table", "lakehouse": "gold", "table": "sales.gaps"},
        "steps": [{"op": "join", "lakehouse": "gold", "table": "sales.rhythm", "on": [["a", "a"]]}, {"op": "filter", "where": "x"}],
        "destination": {"lakehouse": "gold", "table": "sales.directory", "mode": "overwrite"}}}
    monkeypatch.setattr(fw, "_dataflows", lambda pid: [flow] if pid == SRC else [])
    u = {x["name"]: x for x in asyncio.run(fw.plan(U, "gold"))["names"]}
    assert "Data & IT: dataflows/Supplier directory names it" in u["gold.sales.rhythm"]["used_by"]

    async def export(user, pid, items_only=False):
        return {}, {}

    async def access(user, pid):
        return True, True
    saved = []

    async def save(user, pid, name, spec, schedule="", df_id=None):
        saved.append((pid, name, spec, df_id))
        return df_id
    monkeypatch.setattr(definitions, "export", export)
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(dataflows, "save", save)
    dry = asyncio.run(fw.repoint(U, "gold", ["sales.gaps", "sales.rhythm"]))
    assert [x["item"] for x in dry["items"]] == ["dataflows/Supplier directory"] and not saved
    asyncio.run(fw.repoint(U, "gold", ["sales.gaps", "sales.rhythm"], apply=True))
    spec = saved[0][2]
    assert (spec["source"]["lakehouse"], spec["source"]["table"]) == ("sales_lh", "sales.gaps")
    assert (spec["steps"][0]["lakehouse"], spec["steps"][0]["table"]) == ("sales_lh", "sales.rhythm")
    assert spec["destination"]["table"] == "sales.directory" and saved[0][3] == 22
    assert flow["spec"]["source"]["lakehouse"] == "gold"                       # (the dataflow as it was: a copy changed)
    flow["spec"]["destination"]["table"] = "sales.gaps"                        # (writes a moved table: in another workspace now)
    r = asyncio.run(fw.repoint(U, "gold", ["sales.gaps"]))
    assert any("writes gold.sales.gaps" in k["why"] for k in r["kept"])


def test_spark_doesnt_get_a_products_view(w, monkeypatch):
    from app import definitions, nbstore
    db.x("update shortcuts set source=? where path='sales.gaps'", json.dumps({"table": "gold.product_sales.gaps__v1_0"}))
    nb = json.dumps({"metadata": {"kernelspec": {"name": "poldrix-pyspark"}}, "cells": [
        {"cell_type": "code", "source": "df = spark.table('sales.gaps')"}]}).encode()
    q = b"select * from sales.gaps"

    async def export(user, pid, items_only=False):
        return ({"notebooks/forecast.ipynb": nb, "queries/q.sql": q} if pid == SRC else {}), {}

    async def access(user, pid):
        return True, True
    monkeypatch.setattr(definitions, "export", export)
    monkeypatch.setattr(nbstore, "access", access)
    r = asyncio.run(fw.repoint(U, "gold", ["sales.gaps"]))
    assert [x["item"] for x in r["items"]] == ["queries/q.sql"]
    assert r["kept"][0]["item"] == "notebooks/forecast.ipynb" and "Spark" in r["kept"][0]["why"]


def test_a_schema_moved_whole_follows_in_code():
    nb = 'spark.sql("CREATE SCHEMA IF NOT EXISTS shop_planning.planning")\nsave(f"shop_planning.planning.{name}")\nx = f"{lh}.planning.{t}"'
    out = fw.rewrite_schema(nb, "shop_planning", "planning", "gold_planning", short_ok=True)
    assert out == ('spark.sql("CREATE SCHEMA IF NOT EXISTS shop_planning.gold_planning")\nsave(f"shop_planning.gold_planning.{name}")\n'
                   'x = f"{lh}.gold_planning.{t}"')
    assert fw.rewrite_schema("CREATE SCHEMA IF NOT EXISTS planning", "shop_planning", "planning", "gold_planning", short_ok=False) == \
        "CREATE SCHEMA IF NOT EXISTS planning"                                  # (whose planning? not said)
    assert fw.rewrite_schema('CREATE SCHEMA IF NOT EXISTS \\"planning\\"', "shop_planning", "planning", "gold_planning", short_ok=True) == \
        'CREATE SCHEMA IF NOT EXISTS \\"gold_planning\\"'                   # (quoted, inside a notebook's JSON)
    assert fw.rewrite_schema("select * from shop_planning.planning_old.x", "shop_planning", "planning", "g", True) == "select * from shop_planning.planning_old.x"
    assert fw.builds_names(nb, "shop_planning", "planning", False) and not fw.builds_names("planning.{x}", "shop_planning", "planning", False)
    app = 'LH = "shop_stock"\nq(f\'SELECT max(committed_at) FROM {LH}.raw."stock_levels$snapshots"\')\nq(f"SELECT * FROM {LH}.raw.suppliers")'
    assert fw.rewrite_schema(app, "shop_stock", "raw", "bronze_shop", short_ok=True) == app.replace("{LH}.raw.", "{LH}.bronze_shop.")   # (any name)
    assert fw.rewrite_schema('x = "shop_stock.raw.t"', "shop_stock", "raw", "bronze_shop", short_ok=False) == 'x = "shop_stock.bronze_shop.t"'
    assert not fw.builds_names(app, "shop_stock", "raw", True)                    # (literal names aren't names built in code)


def test_emptied_schemas_and_dropping_them(w, monkeypatch):
    objects = {"sales": {"rhythm", "gaps"}}

    async def objs(cat, schema, user=None):
        return objects.get(schema, set())
    monkeypatch.setattr(fw, "_objects", objs)
    ns = [{"schema": "sales", "table": "rhythm", "moved_to": "gold.gold_sales.rhythm"}, {"schema": "sales", "table": "gaps", "moved_to": "gold.gold_sales.gaps"},
          {"schema": "erp", "table": "a", "moved_to": "gold.bronze_erp.a"}, {"schema": "erp", "table": "b", "moved_to": "gold.silver_x.b"},
          {"schema": "fin", "table": "c", "moved_to": "gold.product_fin.c"}]
    assert asyncio.run(fw.emptied("gold", ns)) == {"sales": "gold_sales"}
    objects["sales"].add("kpi")                                                # (something else still lives there)
    assert asyncio.run(fw.emptied("gold", ns)) == {}
    ran = []

    async def run_sql(user, sql, *a, **k):
        ran.append(sql)
        return [], []
    monkeypatch.setattr(fw.svc, "run_sql", run_sql)
    objects.clear()
    log = []
    asyncio.run(fw._drop_empty(U, "gold", {"sales", "dbo"}, log))
    assert ran == ['DROP SCHEMA "gold"."sales"'] and log == ["gold.sales was empty: dropped"]


def test_retired_names_dont_wait_in_the_recycle_bin(monkeypatch):
    """A retired name is a view holding no data: it's purged at once (it would only keep its schema from being dropped)."""
    from app import dropped
    now = time.time()
    bin_ = [{"id": "v1", "schema": "sales", "name": "gaps", "kind": "view", "at": now}, {"id": "t1", "schema": "sales", "name": "gaps", "kind": "table", "at": now},
            {"id": "v0", "schema": "sales", "name": "rhythm", "kind": "view", "at": now - 3600}, {"id": "v2", "schema": "sales", "name": "kpi", "kind": "view", "at": now}]
    purged = []

    async def list_for(user, pid, catalog="", strict=False):
        return bin_

    async def purge_many(user, pid, catalog, ids):
        purged.append(ids)
        return set()

    async def ops():
        return object()
    monkeypatch.setattr(dropped, "list_for", list_for)
    monkeypatch.setattr(dropped, "purge_many", purge_many)
    monkeypatch.setattr(fw.svc, "_ops", ops)
    monkeypatch.setattr(fw.lakefiles, "project_of", lambda c: "p")
    asyncio.run(fw._purge_retired(U, "gold", ["gold.sales.gaps", "gold.sales.rhythm"], now - 1))
    assert purged == [{"v1"}]                    # (not a dropped table of that name, an earlier drop, or another view)


def test_a_subscriptions_share_isnt_put_back_once_it_reads_the_producers_views(w):
    """A forwarding name retired with its share back, the share then made for a data product subscription: by the time it's
    put back, the subscription reads the product's views (which run as the producing workspace) and needs nothing
    underneath, so the share it had doesn't come back with the name (productsubs.sweep_shares)."""
    from app import productsubs
    productsubs.init()
    db.x("delete from product_shares")
    p = asyncio.run(fw.plan(U, "gold"))
    asyncio.run(fw.retire(U, "gold", p["plan_id"]))
    r = db.q("select * from forwarding_retired where table_name='rhythm'")[0]
    sh = json.loads(r["share"])
    db.x("update forwarding_retired set share=? where id=?", json.dumps({**sh, "by": productsubs.BY}), r["id"])
    db.x("delete from table_shares where table_name='rhythm' and to_pid=?", SRC)
    db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, policy) values (?,?,?,?,?,?,?,?)",
         DST, "sales_lh", "sales", "other", SRC, productsubs.BY, 1, "exempt")             # (an old subscription's, still needed)
    db.x("insert into product_shares values (?,?,?,?,?)", 7, "sales_lh", "sales", "other", SRC)
    b = asyncio.run(fw.put_back(U, "gold", ["gold.sales.rhythm"]))
    assert shortcuts.get("gold", "table", "sales.rhythm")                                     # (the name is back)
    assert not db.q("select 1 from table_shares where table_name='rhythm' and to_pid=?", SRC)   # (the subscription's share isn't)
    assert db.q("select 1 from table_shares where table_name='other' and to_pid=?", SRC)       # (one a subscription needs stays)
    assert "not put back" in b["log"][-1]

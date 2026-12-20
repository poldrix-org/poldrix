"""Moving tables to their layer's schema (schemamove.py): the parts that don't need the engine."""
import json

from app import db, dataroles, schemamove as sm


def test_copy_steps_land_at_the_new_place():
    text = json.dumps([{"kind": "copy", "connection": "shop_erp", "target": "erp.customers"},
                       {"kind": "copy", "target": "erp.orders_archive"}, {"kind": "sql", "table": "sales.kpi"}])
    out = json.loads(sm.retarget(text, {("erp", "customers"): "bronze_erp", ("sales", "kpi"): "gold_sales"}))
    assert [s.get("target") or s.get("table") for s in out] == ["bronze_erp.customers", "erp.orders_archive", "gold_sales.kpi"]


def test_data_access_roles_follow():
    db.init()
    dataroles.init()
    db.x("delete from data_roles")
    db.x("insert into data_roles (project_id, catalog, name, tables, folders, members) values ('p', 'lh', 'Readers', ?, '[]', '[]')",
         json.dumps(["erp", "sales.orders", "sales.kpi", "other.x"]))
    assert sm._rekey_roles("lh", {("erp", "a"): "bronze_erp", ("erp", "b"): "bronze_erp", ("sales", "orders"): "silver_sales"})
    assert json.loads(db.q("select tables from data_roles")[0]["tables"]) == ["bronze_erp", "silver_sales.orders", "sales.kpi", "other.x"]
    assert not sm._rekey_roles("lh", {("x", "y"): "gold_x"})


def test_a_bundles_lake_views_come_after_what_they_read():
    from app.definitions import tables_in_order
    entries = [("tables/lh.gold.kpi.sql", "lh.gold.kpi", b"CREATE MATERIALIZED VIEW lh.gold.kpi AS SELECT * FROM silver.orders"),
               ("tables/lh.silver.orders.sql", "lh.silver.orders", b"CREATE MATERIALIZED VIEW x AS SELECT * FROM lh.bronze.orders"),
               ("tables/lh.bronze.orders.sql", "lh.bronze.orders", b"CREATE TABLE lh.bronze.orders (id int)"),
               ("tables/lh.bronze.orders_archive.sql", "lh.bronze.orders_archive", b"CREATE TABLE lh.bronze.orders_archive (id int)")]
    order = [e[1] for e in tables_in_order(entries)]
    assert order.index("lh.bronze.orders") < order.index("lh.silver.orders") < order.index("lh.gold.kpi")
    assert len(order) == 4


def test_a_deployment_leaves_forwarding_names_behind(monkeypatch):
    from app import datagov, definitions, forwarding, quality, shortcuts, tablesecurity
    db.init()
    monkeypatch.setattr(quality, "list_for", lambda pid, cat: [])
    monkeypatch.setattr(datagov, "all_info", lambda pid: {})
    monkeypatch.setattr(tablesecurity, "list_for", lambda pid: [])
    monkeypatch.setattr(db, "q", lambda *a: [])
    cuts = [{"path": "erp.orders", "source": {"table": "lh.bronze_erp.orders"}}, {"path": "gold.ext", "source": {"table": "other.gold.ext"}}]
    monkeypatch.setattr(shortcuts, "list_for", lambda cat, kind: cuts if kind == "table" else [])
    monkeypatch.setattr(forwarding, "names", lambda cat, switched=True: [{"schema": "erp", "table": "orders"}])
    d = definitions.lakehouse_definition("p", "lh", [{"schema": "erp", "tables": [{"name": "orders", "kind": "table"}]},
                                                     {"schema": "bronze_erp", "tables": [{"name": "orders", "kind": "table"}]},
                                                     {"schema": "gold", "tables": [{"name": "ext", "kind": "table"}]},
                                                     {"schema": "empty", "tables": []}])
    assert d["table_shortcuts"] == {"gold.ext": "other.gold.ext"}
    assert d["schemas"] == ["bronze_erp", "empty", "gold"]


def test_a_mirror_follows_its_schema_moved_whole():
    inner = json.dumps([{"kind": "mirror", "lakehouse": "lh", "target": "budget"}])
    text = json.dumps({"steps": [{"kind": "mirror", "lakehouse": "lh", "target": "budget", "mode": "cdc"},
                                 {"kind": "mirror", "lakehouse": "other", "target": "budget"},
                                 {"kind": "foreach", "inner": inner}, {"kind": "copy", "target": "budget.plan"}]})
    out = json.loads(sm.retarget(text, {("budget", "plan"): "silver_budget"}, "lh", {"budget": "silver_budget"}))
    s = out["steps"]
    assert [s[0]["target"], s[1]["target"], json.loads(s[2]["inner"])[0]["target"], s[3]["target"]] == [
        "silver_budget", "budget", "silver_budget", "silver_budget.plan"]
    assert sm.retarget(text, {}, "lh", {}) == text


def test_the_lakehouses_views_reading_moved_tables(monkeypatch):
    from app import productviews, shortcuts
    db.init()
    productviews.init()
    shortcuts.init()
    db.x("delete from view_defs")
    db.x("delete from shortcuts")
    for sch, v, sql in (("clean", "items", "SELECT * FROM raw.stock_items"), ("clean", "full", 'SELECT * FROM "lh"."raw"."orders"'),
                        ("clean", "other", "SELECT * FROM other.raw.stock_items"), ("raw", "stock_items", "SELECT 1"),
                        ("product_x", "v", "SELECT * FROM raw.stock_items"), ("clean", "fine", "SELECT * FROM bronze_shop.orders")):
        db.x("insert into view_defs (catalog, schema_name, view_name, sql) values (?,?,?,?)", "lh", sch, v, sql)
    keys = {("lh", "raw", "stock_items"): ("lh", "bronze_shop", "stock_items"), ("lh", "raw", "orders"): ("lh", "bronze_shop", "orders")}
    assert sm._views_reading("lh", keys) == [("clean", "full"), ("clean", "items")]


def test_a_copy_job_lands_in_the_schema_its_tables_moved_to(monkeypatch):
    import asyncio
    from app import alerts, connections as cn, copyjobs as cj, mailer, pipelines as pl, subs, triggers, variables
    db.init(); cn.init(); pl.init(); variables.init(); triggers.init(); mailer.init(); alerts.init(); subs.init()
    monkeypatch.setattr(cn, "check_host", lambda host, port=0: None)
    db.x("delete from connections where project_id='p'")
    db.x("delete from pipelines where project_id='p'")
    asyncio.run(cn.save("p", "postgres", "crm", "h", 5432, "d", "u", "pw", type("U", (), {"username": "ann"})(), test=False))
    job = cj.clean("p", {"connection": "crm", "lakehouse": "lh", "schema": "erp",
                         "tables": [{"source": "public.orders"}, {"source": "public.customers"}]})
    settings = {"copy_job": job, "parallel": 2, "parameters": [], "notify": {}, "schedules": [], "triggers": []}
    ids = [db.x("insert into pipelines (project_id, name, steps, schedule, created_by, created_at, settings) values "
                "('p', ?, ?, null, 'ann', ?, ?)", name, json.dumps(cj.steps_of(job, "postgres")), db.now(), json.dumps(settings))
           for name in ("whole", "split")]
    before = sm.copy_jobs_in("p", "lh")
    assert set(before) == set(ids)
    moves = {ids[0]: {("erp", "orders"): "bronze_erp", ("erp", "customers"): "bronze_erp"},
             ids[1]: {("erp", "orders"): "bronze_erp", ("erp", "customers"): "silver_crm"}}
    for i, moved in moves.items():                     # what the move does: rewrites the steps' targets, and saves them
        p = pl.get("p", i)
        pl.update("p", i, p["name"], json.loads(sm.retarget(json.dumps(p["steps"]), moved)), "")
        assert not cj.is_copy_job(pl.get("p", i))      # (steps that aren't the job's: a plain pipeline)
    log = sm.keep_copy_jobs("p", {ids[0]: before[ids[0]]}, moves[ids[0]]) + sm.keep_copy_jobs("p", {ids[1]: before[ids[1]]}, moves[ids[1]])
    p = pl.get("p", ids[0])
    assert p["settings"]["copy_job"] == {**job, "schema": "bronze_erp"} and cj.matches("p", p["settings"]["copy_job"], p["steps"])
    assert [s["target"] for s in p["steps"]] == ["bronze_erp.orders", "bronze_erp.customers"]
    assert not cj.is_copy_job(pl.get("p", ids[1]))
    assert log == ["whole: its copy job lands in bronze_erp", "split: a plain pipeline now (its copy job's tables went to different schemas)"]

"""Copy jobs (copyjobs.py): the job as saved, the steps made from it, suggestions per table, each table's last result, the pages."""
import asyncio
import json
import re

import pytest

from app import connections as cn, copyjobs as cj, db, pipelines as pl
from app.services import ApiError

run = asyncio.run


@pytest.fixture
def conn(monkeypatch):
    from app import variables
    from app import alerts, mailer, streamjobs, subs, triggers
    db.init(); cn.init(); pl.init(); variables.init(); triggers.init(); mailer.init(); alerts.init(); subs.init(); streamjobs.init()
    monkeypatch.setattr(cn, "check_host", lambda host, port=0: None)
    db.x("delete from connections where project_id='p'")
    run(cn.save("p", "postgres", "crm", "h", 5432, "d", "u", "pw", type("U", (), {"username": "ann"})(), test=False))
    run(cn.save("p", "secret", "key", "api.example.com", 443, "", "", "tok", type("U", (), {"username": "ann"})(), test=False))
    return "crm"


def job(**t):
    return {"connection": "crm", "lakehouse": "sales", "schema": "copy", "tables": [{"source": "public.orders", **t}]}


def test_the_job_is_checked(conn):
    j = cj.clean("p", job(mode="upsert", watermark="updated_at", keys="id, region", deleted="mark"))
    assert j["tables"] == [{"source": "public.orders", "target": "orders", "mode": "upsert", "watermark": "updated_at",
                            "keys": "id,region", "deleted": "mark"}]
    j = cj.clean("p", job(mode="overwrite", watermark="x", keys="id", deleted="delete"))
    assert j["tables"][0] == {"source": "public.orders", "target": "orders", "mode": "overwrite", "watermark": "", "keys": "", "deleted": ""}
    for bad, says in [(job(mode="append"), "grows"), (job(mode="upsert"), "key columns"), (job(mode="sideways"), "everything"),
                      (job(source="orders"), "schema.table"), (job(source="public.or;ders"), "schema.table"),
                      (job(target="Bad-Name"), "lowercase"), (job(watermark="a b", mode="append"), "watermark"),
                      ({**job(), "schema": "1x"}, "Schema"), ({**job(), "tables": []}, "at least one"),
                      ({**job(), "connection": "key"}, "reads a database"), ({**job(), "connection": "nope"}, "no connection"),
                      ({**job(), "tables": [{"source": "a.orders"}, {"source": "b.orders"}]}, "Two tables")]:
        with pytest.raises(ApiError, match=says):
            cj.clean("p", bad)


def test_steps_run_side_by_side(conn):
    j = cj.clean("p", {**job(), "tables": [{"source": "public.orders", "mode": "append", "watermark": "created_at"},
                                         {"source": "sales.Customers", "mode": "upsert", "keys": "id"}]})
    steps = cj.steps_of(j, "postgres")
    assert [s["name"] for s in steps] == ["t_orders", "t_customers"]
    assert steps[0]["sql"] == 'SELECT * FROM "public"."orders"' and steps[0]["target"] == "copy.orders" and steps[0]["watermark"] == "created_at"
    assert steps[1]["keys"] == "id" and "watermark" not in steps[1] and all(s["after"] == "[]" for s in steps)
    assert cj.steps_of(j, "mysql")[1]["sql"] == "SELECT * FROM `sales`.`Customers`"
    assert cj.steps_of(j, "mssql")[1]["sql"] == "SELECT * FROM [sales].[Customers]"
    assert [x for x in pl.layout(steps)] == [[1, 2]]                  # (one column: both start at once)


def test_saved_as_a_pipeline_and_kept_on_its_own_saves(conn, monkeypatch):
    j = cj.clean("p", job(mode="append", watermark="created_at"))
    pid = pl.create("p", "CRM tables", cj.steps_of(j, "postgres"), "", type("U", (), {"username": "ann"})(), {"copy_job": j, "parallel": 3})
    p = pl.get("p", pid)
    assert cj.is_copy_job(p) and p["settings"]["copy_job"] == j and p["settings"]["parallel"] == 3
    pl.update("p", pid, "CRM tables", p["steps"], "", None)                       # (a rename, a schedule: the job stays)
    assert cj.is_copy_job(pl.get("p", pid))
    pl.update("p", pid, "CRM tables", p["steps"] + [{"kind": "wait", "value": "1", "name": "w"}], "", None)
    assert not cj.is_copy_job(pl.get("p", pid))                                   # steps changed elsewhere: a plain pipeline
    pl.delete("p", pid)
    # settings handed in with other steps (MCP update_pipeline, a deployment): the job doesn't stick to them
    other = [{"kind": "wait", "value": "1", "name": "w"}]
    pid = pl.create("p", "Other", other, "", type("U", (), {"username": "ann"})(), {"copy_job": j})
    assert not cj.is_copy_job(pl.get("p", pid))
    pl.update("p", pid, "Other", other, "", {"copy_job": {"tables": [{}]}})
    assert not cj.is_copy_job(pl.get("p", pid))                                   # (nor a made-up one)
    pl.delete("p", pid)


def test_a_renamed_connection_moves_the_job_along(conn):
    from app import items
    j = cj.clean("p", job(mode="append", watermark="id"))
    pid = pl.create("p", "Moves", cj.steps_of(j, "postgres"), "", type("U", (), {"username": "ann"})(), {"copy_job": j})
    db.x("update connections set name='crm2' where project_id='p' and name='crm'")
    items._repoint("p", "connection", "crm", "crm2")
    p = pl.get("p", pid)
    assert p["settings"]["copy_job"]["connection"] == "crm2" and p["steps"][0]["connection"] == "crm2"
    assert cj.matches("p", p["settings"]["copy_job"], p["steps"])
    pl.delete("p", pid)
    db.x("update connections set name='crm' where project_id='p' and name='crm2'")


def test_suggestions_per_table():
    t = lambda cols, keys: {"columns": cols, "keys": keys, "watermark_cols": [n for n, ty in cols if ty in ("integer", "timestamp")]}  # noqa: E731
    assert cj.guess(t([("id", "integer"), ("updated_at", "timestamp")], ["id"])) == {"mode": "upsert", "watermark": "updated_at", "keys": "id"}
    assert cj.guess(t([("id", "integer"), ("created_at", "timestamp")], []))["mode"] == "append"
    assert cj.guess(t([("id", "integer"), ("name", "text")], ["id"])) == {"mode": "append", "watermark": "id", "keys": ""}
    assert cj.guess(t([("code", "text")], ["code"]))["mode"] == "overwrite"
    assert cj.target_name("Order Lines") == "order_lines" and cj.target_name("2024") == "t_2024"
    assert len(cj.target_name("x" * 90)) == 60
    assert cj.guess(t([("id", "integer"), ("created_at", "text")], [])) ["mode"] == "overwrite"     # a text created_at: nothing to go by
    assert "interval" not in cj.WATERMARK_TYPES["postgres"] and "timestamp" not in cj.WATERMARK_TYPES["mssql"]


def test_each_tables_last_result(conn):
    j = cj.clean("p", {**job(), "tables": [{"source": "public.orders"}, {"source": "public.lines"}, {"source": "public.new_one"}]})
    steps = list(reversed(cj.steps_of(j, "postgres")[:2]))           # the run had lines, orders (another order than now), not new_one
    states = [{"state": "failed", "error": "relation does not exist", "lines": []},
              {"state": "success", "error": None, "lines": [{"message": "step 2/2 (copy): 1200 rows -> sales.copy.orders (overwrite)"}]}]
    out = {t["source"]: t for t in cj.table_states(j, steps, states)}
    assert out["public.orders"]["rows"] == 1200 and out["public.orders"]["state"] == "success"
    assert out["public.lines"]["state"] == "failed" and out["public.lines"]["error"] == "relation does not exist"
    assert out["public.new_one"]["state"] is None                                  # added since the last run
    assert all(t["state"] is None for t in cj.table_states(j, steps, None))


def _req(path):
    from starlette.requests import Request
    return Request({"type": "http", "path": path, "query_string": b"", "headers": [], "scheme": "https", "server": ("poldrix", 443), "method": "GET"})


def test_the_pages_render(conn):
    from app.main import tpl
    tabs = [{"schema": "public", "table": "orders", "source": "public.orders", "view": False, "usable": True, "keys": ["id"],
             "columns": [("id", "integer"), ("updated_at", "timestamp")], "watermark_cols": ["id", "updated_at"],
             "guess": {"mode": "upsert", "watermark": "updated_at", "keys": "id"}},
            {"schema": "public", "table": "odd name", "source": "public.odd name", "view": True, "usable": False, "keys": [], "columns": [],
             "watermark_cols": [], "guess": {"mode": "overwrite", "watermark": "", "keys": ""}}]
    h = tpl.get_template("_copyjob_tables.html").render(request=_req("/x"), tables=tabs, have={}, modes=cj.MODES, connection="crm",
                                                        deleted_opts=cj.DELETED, target_name=cj.target_name, missing=["public.gone"],
                                                        more=True, total=900, max_tables=0)
    assert 'value="public.orders"' in h and "updated_at" in h and "public.gone" in h and "can't use" in h
    assert 'name="t.public.orders.keys" value="id"' in h and "900 tables" in h and "At most 0 tables" in h
    assert 'name="t.public.orders.columns" value=""' in h and "<summary>Everything</summary>" in h and 'placeholder="id,updated_at"' in h
    have = {"public.orders": {"source": "public.orders", "target": "orders", "mode": "overwrite", "columns": "id", "where": "id > 0"}}
    h = tpl.get_template("_copyjob_tables.html").render(request=_req("/x"), tables=tabs, have=have, modes=cj.MODES, connection="crm",
                                                        deleted_opts=cj.DELETED, target_name=cj.target_name, missing=[], more=False, total=2, max_tables=9)
    assert 'name="t.public.orders.columns" value="id"' in h and 'value="id &gt; 0"' in h and "Some columns, filtered" in h
    j = cj.clean("p", job(mode="upsert", keys="id"))
    h = tpl.get_template("copyjob_edit.html").render(request=_req("/w/p/copyjobs/new"), user=None, nav_workspaces=[], ws={"project-id": "p", "project-name": "W"},
                                                     p=None, job=j, connections=[{"name": "crm", "kind": "postgres"}], endpoints=["sales"], error="",
                                                     modes=cj.MODES, deleted_opts=cj.DELETED, identity=None, schedule="0 * * * *", parallel=2, max_parallel=4)
    assert "Create copy job" in h and 'name="t.public.orders.mode" value="upsert"' in h


def test_some_columns_a_filter_or_a_query_of_its_own(conn):
    j = cj.clean("p", job(mode="upsert", watermark="updated_at", keys="id", columns="id, name,updated_at", where="region = 'EU'"))
    t = j["tables"][0]
    assert t["columns"] == "id,name,updated_at" and t["where"] == "region = 'EU'" and "sql" not in t
    assert cj.steps_of(j, "mssql")[0]["sql"] == "SELECT [id], [name], [updated_at] FROM [public].[orders] WHERE region = 'EU'"
    assert cj.steps_of(j, "postgres")[0]["sql"] == """SELECT "id", "name", "updated_at" FROM "public"."orders" WHERE region = 'EU'"""
    j = cj.clean("p", job(columns=["id", "name"]))                                  # (a list too)
    assert cj.steps_of(j, "mysql")[0]["sql"] == "SELECT `id`, `name` FROM `public`.`orders`"
    j = cj.clean("p", job(sql="SELECT id, upper(name) AS name FROM public.orders WHERE (a = 1);"))
    assert cj.steps_of(j, "postgres")[0]["sql"] == "SELECT id, upper(name) AS name FROM public.orders WHERE (a = 1)"
    old = cj.clean("p", job())                                                      # jobs saved before: unchanged
    assert set(old["tables"][0]) == {"source", "target", "mode", "watermark", "keys", "deleted"}
    for bad, says in [(job(columns="id, a b"), "column's name"), (job(columns="id,ID"), "named twice"),
                      (job(mode="append", watermark="created_at", columns="id"), "must include created_at"),
                      (job(mode="upsert", keys="id", columns="name"), "must include id"),
                      (job(sql="SELECT 1", where="a = 1"), "either a query"), (job(sql="WITH x AS (SELECT 1) SELECT * FROM x"), "no WITH"),
                      (job(sql="SELECT 1; DROP TABLE x"), "one statement"), (job(sql="DELETE FROM x"), "SELECT"),
                      (job(where="a = 1) OR (1 = 1"), "brackets"), (job(where="1 = 1 ORDER BY id"), "condition"),
                      (job(where="a = 1; DELETE FROM t"), "one statement")]:
        with pytest.raises(ApiError, match=says):
            cj.clean("p", bad)
    assert cj.clean("p", job(where="note = 'a;b (' OR x > 0"))["tables"][0]["where"]      # (quoted text is text)
    p = pl.create("p", "Cols", cj.steps_of(cj.clean("p", job(columns="id")), "postgres"), "", type("U", (), {"username": "ann"})(),
                  {"copy_job": cj.clean("p", job(columns="id"))})
    assert cj.is_copy_job(pl.get("p", p))
    pl.delete("p", p)


# ── names and checks of a new job ───────────────────────────────────────────────────────────────────────────────────
def test_a_new_job_is_named_by_the_platforms_rules(conn):
    from app import bestpractice as bp
    first = cj.named("p", "CRM (EU) 2")
    assert first == {"name": "pl_bronze_crm_eu_2", "schema": "bronze_crm_eu_2"}
    assert bp.name_ok("pipeline", first["name"]) and bp.schema_ok(first["schema"]) and cj.TGT.match(cj.named("p", "x" * 200)["schema"])
    i = pl.create("p", "pl_bronze_crm_eu_2", [{"kind": "wait", "value": "1", "name": "w"}], "", type("U", (), {"username": "ann"})(), {})
    assert cj.named("p", "CRM (EU) 2") == {"name": "pl_bronze_crm_eu_2_2", "schema": "bronze_crm_eu_2"}
    pl.delete("p", i)


def test_checked_tables_get_a_step_that_only_warns(conn):
    raw = {**job(), "tables": [{"source": "public.orders"}, {"source": "public.lines"}], "checks": {"orders": "id", "gone": "x"}}
    j = cj.clean("p", raw)
    assert j["checks"] == {"orders": "id"} and "checks" not in cj.clean("p", {**raw, "checks": {}})
    steps = cj.steps_of(j, "postgres")
    assert [(s["kind"], s["name"]) for s in steps] == [("copy", "t_orders"), ("copy", "t_lines"), ("quality", "c_orders")]
    assert steps[2]["mode"] == "warn" and steps[2]["target"] == "copy.orders" and json.loads(steps[2]["after"]) == [{"step": "t_orders", "on": "success"}]
    i = pl.create("p", "Checked", steps, "", type("U", (), {"username": "ann"})(), {"copy_job": j})
    p = pl.get("p", i)
    assert cj.is_copy_job(p)                                                       # (kept: its steps are what the job makes)
    from app import schemamove
    moved = json.loads(schemamove.retarget(json.dumps(p["steps"]), {("copy", "orders"): "bronze_crm", ("copy", "lines"): "bronze_crm"}))
    assert cj.matches("p", {**j, "schema": "bronze_crm"}, moved)
    pl.delete("p", i)


def test_tables_that_were_there_are_left_as_they_are(conn):
    j = cj.clean("p", {**job(), "tables": [{"source": "public.orders"}, {"source": "public.lines"}, {"source": "public.new", "mode": "upsert", "keys": "a,b"}]})
    assert cj.to_check(j, None, {"orders"}, {"public.lines": "id"}) == {"lines": "id", "new": "a,b"}
    made = {**j, "checks": {"lines": "id"}}
    assert cj.to_check(j, made, {"orders", "lines", "new"}, {}) == {"lines": "id"}              # saved again: the same ones
    assert set(cj.to_check(j, j, {"orders", "lines", "new"}, {})) == {"orders", "lines", "new"}   # ticked on a job that had none
    assert cj.to_check(j, {**j, "schema": "other"}, {"orders", "lines", "new"}, {}) == {}


def test_the_first_checks_are_made_once_and_never_beside_others(conn, monkeypatch):
    from app import quality, services as svc
    saved, has = [], {}

    async def describe(user, *names):
        return [{"name": "Id", "type": "bigint"}, {"name": "note", "type": "varchar"}]

    async def save(user, pid, catalog, schema, table, checks, **k):
        saved.append((table, [quality.clean(c) for c in checks]))
    monkeypatch.setattr(svc, "describe", describe)
    monkeypatch.setattr(quality, "save", save)
    monkeypatch.setattr(quality, "find", lambda pid, c, s, t: has.get(t))
    j = cj.clean("p", {**job(), "tables": [{"source": "public.orders", "mode": "append", "watermark": "id"}, {"source": "public.lines"}, {"source": "public.had"}],
                       "checks": {"orders": "id", "lines": "id,line", "had": ""}})
    i = pl.create("p", "Made", cj.steps_of(j, "postgres"), "", type("U", (), {"username": "ann"})(), {"copy_job": j})
    has["had"] = {"checks": [1]}
    for t in ("orders", "orders", "lines", "had", "stranger"):
        assert run(cj.make_checks(None, "p", "sales", f"copy.{t}")) == ""
    assert [t for t, _ in saved] == ["orders", "lines"]
    assert [(c["kind"], c["columns"], c["severity"]) for c in saved[0][1]] == [("volume", [], "warn"), ("not_null", ["Id"], "warn"), ("unique", ["Id"], "warn")]
    assert saved[0][1][0]["params"]["what"] == "added" and [c["kind"] for c in saved[1][1]] == ["volume"]     # (a key that wasn't copied: not checked)

    async def broken(*a, **k):
        raise ApiError("engine away")
    db.x("delete from copy_checks")
    monkeypatch.setattr(svc, "describe", broken)
    assert "couldn't be made: engine away" in run(cj.make_checks(None, "p", "sales", "copy.orders"))        # (said, not raised; tried again next time)
    assert not db.q("select 1 from copy_checks")
    pl.delete("p", i)


def test_a_table_that_is_there_isnt_replaced_by_the_filled_in_schema(conn, monkeypatch):
    from fastapi.testclient import TestClient
    from app import main
    from app.auth import User, current_user
    from app.web import sparkjobs as ws

    async def writer(user, pid):
        return {"project-id": "p", "project-name": "P"}

    async def endpoints(user, pid):
        return ["sales"]

    async def there(user, lakehouse, schema):
        return {"orders"} if schema == "bronze_crm" else set()
    monkeypatch.setattr(ws, "_writer", writer)
    monkeypatch.setattr(ws, "_endpoints", endpoints)
    monkeypatch.setattr(ws, "_file_new", lambda *a: None)
    monkeypatch.setattr(pl, "identity", lambda pid: {"x": 1})
    monkeypatch.setattr(cj, "there", there)
    main.app.dependency_overrides[current_user] = lambda: User(sid="", sub="a", username="ann", name="Ann", token="")
    try:
        c = TestClient(main.app)
        assert 'value="pl_bronze_crm"' in (page := c.get("/w/p/copyjobs/new").text) and 'value="bronze_crm"' in page and re.search(r'name="checks" value="1" checked', page)
        form = {"name": "pl_bronze_crm", "connection": "crm", "lakehouse": "sales", "schema": "bronze_crm", "checks": "1", "schedule": "", "table": ["public.orders", "public.lines"],
                "t.public.orders.target": "orders", "t.public.lines.target": "lines", "t.public.lines.pk": "id"}
        page = c.post("/w/p/copyjobs", data=form).text
        assert "bronze_crm has orders already" in page and 'name="into_existing"' in page and not pl.same_name("p", "pl_bronze_crm", None)
        r = c.post("/w/p/copyjobs", data={**form, "into_existing": "1"}, follow_redirects=False)
        assert r.status_code == 303
        made = pl.same_name("p", "pl_bronze_crm", None)
        assert made["settings"]["copy_job"]["checks"] == {"lines": "id"} and [s["name"] for s in made["steps"]] == ["t_orders", "t_lines", "c_lines"]
        pl.delete("p", made["id"])
    finally:
        main.app.dependency_overrides.clear()

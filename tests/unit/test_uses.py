"""What depends on something before it's changed: a pipeline's starters, tables and readers, what a save breaks (pipelineuses.py), and what
uses a library, functions, an environment or a model (usedby.py). Things in workspaces the person isn't in are only counted."""
import asyncio
import json

import pytest

from app import db, nbstore, objstore, pipelines as pl, pipelineuses as pu, qualityaffected, usedby
from app.auth import User

U = User(sid="", sub="s1", username="noor", name="Noor", token="")
run = asyncio.run


def pipeline(name, steps, pid="w1", **settings):
    return db.x("insert into pipelines (project_id, name, steps, settings, created_by, created_at) values (?,?,?,?,'x',1)", pid, name, json.dumps(steps), json.dumps(settings))


COPY = {"kind": "copy", "name": "land", "connection": "erp", "lakehouse": "sales", "sql": 'SELECT "id", total AS amount, region FROM [dbo].[Orders] WHERE day = {{ day }}', "target": "bronze_erp.orders"}
SQL = {"kind": "sql", "name": "sum", "lakehouse": "sales", "sql": "-- totals\nINSERT INTO gold.totals SELECT 1;\nCREATE OR REPLACE TABLE sales.gold.days AS SELECT day, count(*) AS n FROM x GROUP BY 1; DELETE FROM gold.old; INSERT INTO gold.{{ name }} SELECT 1"}


@pytest.fixture
def shop(fresh_db, monkeypatch):
    for lh, pid in (("sales", "w1"), ("far", "w2")):
        db.x("insert into lakehouses (catalog, project_id) values (?,?)", lh, pid)

    async def none(user, names):
        return []
    monkeypatch.setattr(qualityaffected, "_reports", none)
    p = pipeline("pl_load", [COPY, SQL], parameters=[{"name": "day", "default": "x"}, {"name": "spare", "default": ""}])
    return p


def test_what_steps_write_is_read_from_their_own_text():
    got = pu.writes([COPY, SQL, {"kind": "foreach", "name": "f", "inner": json.dumps([{**COPY, "target": "bronze_erp.lines", "sql": "SELECT * FROM x"}])}])
    assert got == {("sales", "bronze_erp", "orders"): {"id", "amount", "region"}, ("sales", "gold", "totals"): None, ("sales", "gold", "days"): {"day", "n"}, ("sales", "bronze_erp", "lines"): None}
    assert pu.writes([{"kind": "sql", "connection": "crm", "sql": "insert into a.b select 1"}]) == {}          # (an outside database: no lakehouse table)


def test_what_it_writes_is_also_its_views_and_what_its_notebooks_wrote_elsewhere(shop):
    from app import lakeviews, openlineage
    with db.conn() as c:
        c.executescript(lakeviews.SCHEMA)
        c.executescript(openlineage.SCHEMA)
    for v in ("a", "b"):
        db.x("insert into lake_views (catalog, schema_name, name, deps) values ('sales','gold',?,'[]')", v)
    wrote = "insert into lineage_writes (out_catalog, out_schema, out_table, src_kind, src, via_kind, via, last_seen) values (?,'silver',?,'none','',?,?,1)"
    db.x(wrote, "sales", "orders", "pipeline", "99:nb_silver.ipynb")                # (the same notebook, in another pipeline)
    db.x(wrote, "sales", "lines", "notebook", "x/nb_silver.ipynb")                  # (by hand)
    db.x(wrote, "sales", "other", "notebook", "nb_other.ipynb")
    db.x(wrote, "far", "orders", "notebook", "nb_silver.ipynb")                     # (another workspace's)
    p = pipeline("pl_silver", [{"kind": "notebook", "name": "n", "notebook": "nb_silver.ipynb"}, {"kind": "refresh", "name": "r", "lakehouse": "sales", "target": ""}])
    assert [x["name"] for x in run(pu.of(U, "w1", pl.get("w1", p), {"w1"}))["writes"]] == ["gold.a", "gold.b", "silver.lines", "silver.orders"]
    one = pipeline("pl_one", [{"kind": "refresh", "name": "r", "lakehouse": "sales", "target": "gold.b"}])
    assert [x["name"] for x in run(pu.of(U, "w1", pl.get("w1", one), {"w1"}))["writes"]] == ["gold.b"]


def rule(name, pipe, params, pid="w1", **action):
    d = {"kind": "event", "conditions": [], "actions": [{"kind": "pipeline", "pipeline": pipe, "parameters": params, **action}]}
    return db.x("insert into stream_rules (project_id, stream, name, definition) values (?,'s',?,?)", pid, name, json.dumps(d))


def test_starters_say_what_they_pass_and_others_workspaces_are_counted(shop):
    r = rule("Breach", shop, {"day": "{{ row.day }}"})
    db.x("insert into stream_rule_events (rule_id, key, ident, at) values (?,'k','i',5)", r)
    rule("Elsewhere", shop, {"day": "1"}, pid="w2", workspace="w1")
    rule("Same id, not this one", shop, {"day": "1"}, pid="w2")
    pipeline("pl_parent", [{"kind": "pipeline", "name": "go", "target": str(shop), "parameters": json.dumps({"spare": 1})}])
    got = {x["name"]: x for x in pu.starters("w1", pl.get("w1", shop))}
    assert set(got) == {"Breach", "Elsewhere", "pl_parent"} and got["Breach"]["passes"] == {"day"} and got["Breach"]["at"] == 5
    u = run(pu.of(U, "w1", pl.get("w1", shop), {"w1"}))
    assert [x["name"] for x in u["starts"]] == ["pl_parent", "Breach"] and u["starts_hidden"] == 1


def test_a_save_says_what_it_breaks_and_only_that(shop):
    old = pl.get("w1", shop)
    rule("Breach", shop, {"day": "1"})
    rule("Elsewhere", shop, {"day": "1"}, pid="w2", workspace="w1")
    model = {"tables": [{"name": "o", "table": "sales.bronze_erp.orders"}], "measures": [{"name": "Total", "table": "o", "expression": "sum(amount)"}]}
    db.x("insert into semantic_models (project_id, name, definition) values ('w1','Sales model',?)", json.dumps(model))
    db.x("insert into agents (project_id, name, tables) values ('w2','Secret agent',?)", json.dumps(["sales.gold.totals"]))
    keep = {"parameters": old["settings"]["parameters"]}

    async def mine(user):
        return {"w1"}
    check = lambda steps, settings=keep: run(pu.breaks(U, "w1", old, steps, settings, mine))           # noqa: E731
    assert check(old["steps"]) == [] and check(old["steps"], {"parameters": [{"name": "day"}]}) == []       # (nobody passes spare)
    [said] = check(old["steps"], {"parameters": [{"name": "days"}]})
    assert "Parameter day" in said and "Breach (streaming alert) and 1 in workspaces you can't open" in said and "Elsewhere" not in said
    assert check([{**COPY, "sql": "SELECT id, total AS amount FROM Orders"}, SQL]) == []                    # region: nothing uses it
    [said] = check([{**COPY, "sql": "SELECT id, region FROM Orders"}, SQL])
    assert "Column amount of bronze_erp.orders" in said and "Sales model (semantic model)" in said
    said = check([])
    assert len(said) == 2 and "Sales model" in said[0] and "sales.gold.totals" in said[1] and "read by 1 in workspaces you can't open" in said[1] and "Secret" not in str(said)
    pipeline("pl_also", [{**COPY}])
    assert len(check([])) == 1                                                                              # another pipeline keeps filling orders


def test_the_editor_asks_before_it_saves(shop, monkeypatch):
    from fastapi.testclient import TestClient
    from app import main, mailer
    from app.auth import current_user
    from app.web import pipelines as wp

    async def ok(*a, **k):
        return {"project-id": "w1", "project-name": "Sales"}

    async def mine(user):
        return {"w1"}
    for n, f in (("_writer", ok), ("_workspace", ok), ("_member_of", mine)):
        monkeypatch.setattr(wp, n, f)
    monkeypatch.setattr(mailer, "check_pipeline", ok)
    monkeypatch.setattr(pl, "check_files", ok)
    saved = []
    monkeypatch.setattr(pl, "update", lambda *a, **k: saved.append(a))
    monkeypatch.setattr(wp.pipelinegrants, "renew", ok)
    monkeypatch.setattr(wp.triggers, "baseline", ok)
    rule("Breach <b>", shop, {"day": "1"})
    main.app.dependency_overrides[current_user] = lambda: U
    try:
        c = TestClient(main.app)
        body = {"name": "pl_load", "steps": [COPY, SQL], "settings": {"parameters": []}}
        r = c.post(f"/w/w1/pipelines/save?id={shop}", json=body)
        assert r.status_code == 409 and "Breach" in r.json()["breaks"][0] and not saved
        assert c.post(f"/w/w1/pipelines/save?id={shop}", json={**body, "breaks_ok": True}).status_code == 200 and len(saved) == 1
        page = c.get(f"/w/w1/pipelines/{shop}/uses").text
        assert "Breach &lt;b&gt;" in page and "passes 1 value" in page and "bronze_erp" in page.replace("<wbr>", "")
    finally:
        main.app.dependency_overrides.clear()


# ── what uses an item ───────────────────────────────────────────────────────────────────────────────────────────────
def test_what_a_notebook_refers_to():
    r = usedby.refs('''lib = notebookutils.variableLibrary.getLibrary("settings")
other = getLibrary('settings', workspace="Ops")
x = lib.max_c + 1; y = lib.getVariable("host"); mylib.nope
z = getLibrary("alone")
v = notebookutils.variableLibrary.getLibrary("settings").direct
get("$(/**/settings/by_ref)"); w = getLibrary("settings").getVariable("called")
notebookutils.udf.getFunctions("pricing").discount(1); poldrix.environment("Sales", name="churn"); poldrix.environment()''')
    assert r["library"] == {("", "settings", v) for v in ("max_c", "host", "direct", "by_ref", "called")} | {("Ops", "settings", ""), ("", "alone", "")}
    assert r["function"] == {("", "pricing")} and r["environment"] == {("Sales", "churn"), ("", "")}


@pytest.fixture
def books(shop, monkeypatch):
    from app import datagov
    cells = lambda *src: json.dumps({"cells": [{"cell_type": "code", "source": [s]} for s in src] + [{"cell_type": "markdown", "source": "getLibrary('settings').text"}]}).encode()  # noqa: E731
    files = {("w1", "nb_a.ipynb"): cells("s = getLibrary('settings')", "s.max_c"), ("w1", "nb_env.ipynb"): cells("poldrix.environment(name='churn')"), ("w1", "bad.ipynb"): b"{",
             ("w2", "nb_far.ipynb"): cells("getLibrary('settings', 'Sales').max_c"), ("w2", "nb_own.ipynb"): cells("getLibrary('settings').max_c")}
    reads = []

    async def listing(pid):
        return [{"name": n, "last_modified": "1"} for p, n in files if p == pid]

    async def read(pid, name):
        reads.append(name)
        return files[(pid, name)], ""

    async def folders(prefix, bucket=None):
        return ["w1", "w2"], []

    async def names(pid=None):
        return {"w1": "Sales", "w2": "Ops"}
    monkeypatch.setattr(nbstore, "list_files", listing)
    monkeypatch.setattr(nbstore, "read", read)
    monkeypatch.setattr(objstore, "list_dir", folders)
    monkeypatch.setattr(datagov, "workspace_names", names)
    usedby._notebooks.clear()
    yield reads
    usedby._notebooks.clear()


def test_a_librarys_values_say_who_reads_them(books):
    pipeline("pl_check", [{"kind": "sql", "name": "q", "lakehouse": "sales", "sql": "SELECT {{ library.settings.max_c }}, {{ library.settings2.host }}"}])
    u = run(usedby.of("library", "w1", "settings", {"w1"}))
    assert set(u["by"]) == {"max_c"} and [x["name"] for x in u["by"]["max_c"]["items"]] == ["pl_check", "nb_a"] and u["by"]["max_c"]["hidden"] == 1 and u["whole"]
    assert usedby.words(u["by"]["max_c"]) == "Used by 1 pipeline, 1 notebook and 1 in workspaces you can't open"
    n = len(books)
    assert "nb_far" in str(run(usedby.of("library", "w1", "settings", {"w1", "w2"}))) and len(books) == n        # (read once per version)


def test_environments_and_functions_and_models(books):
    pipeline("pl_train", [{"kind": "notebook", "name": "t", "notebook": "nb_env.ipynb"}, {"kind": "script", "name": "s", "notebook": "x.py"}])
    pipeline("pl_named", [{"kind": "script", "name": "s", "environment": "churn"}, {"kind": "function", "name": "f", "target": "pricing.discount"}, {"kind": "semantic", "name": "m", "target": "7"}])
    names = lambda u, part="": [x["name"] for x in u["by"].get(part, {"items": []})["items"]]       # noqa: E731
    u = run(usedby.of("environment", "w1", "", {"w1"}))
    assert names(u) == ["pl_train"] and names(u, "churn") == ["pl_named", "pl_train", "nb_env"]
    assert names(run(usedby.of("function", "w1", "pricing", {"w1"}))) == ["pl_named"]
    db.x("insert into semantic_models (id, project_id, name, definition, published) values (7,'w1','M','{}',?)", json.dumps(["sales.gold.m_orders"]))
    db.x("insert into agents (project_id, name, tables, model_id) values ('w2','Far','[]',7)")
    u = run(usedby.of("semantic", "w1", "7", {"w1"}))
    assert names(u) == ["pl_named"] and u["by"][""]["hidden"] == 1
    assert run(usedby.of("function", "w1", "none", {"w1"}))["by"] == {}


def test_every_items_page_can_ask(books, monkeypatch):
    from fastapi.testclient import TestClient
    from app import environments, main
    from app.auth import current_user
    from app.web import functions as wf, governance as wg

    async def ws(user, pid):
        return {"project-id": "w1", "project-name": "Sales"}

    async def mine(user):
        return {"w1"}

    async def envs(pid):
        return [{"name": "churn"}]
    monkeypatch.setattr(wf, "_workspace", ws)
    monkeypatch.setattr(wg, "_member_of", mine)
    monkeypatch.setattr(environments, "listing", envs)
    lib = db.x("insert into variable_libraries (project_id, name, definition) values ('w1','settings',?)", json.dumps({"sets": [], "variables": [{"name": "max_c", "type": "number", "value": 1, "values": {}}, {"name": "idle", "type": "number", "value": 1, "values": {}}]}))
    fn = db.x("insert into udfs (project_id, name, source) values ('w1','pricing','')")
    sm = db.x("insert into semantic_models (project_id, name, definition, published) values ('w1','M','{}','[]')")
    main.app.dependency_overrides[current_user] = lambda: U
    try:
        c = TestClient(main.app)
        page = c.get(f"/w/w1/used-by/library?ref={lib}").text
        assert "Used by 1 notebook and 1 in workspaces you can" in page and 'data-used="idle"' in page and "Not used" in page and "nb_far" not in page
        assert "nb_env" in c.get("/w/w1/used-by/environment").text.replace("<wbr>", "")
        assert "Not used" in c.get(f"/w/w1/used-by/function?ref={fn}").text and "Not used" in c.get(f"/w/w1/used-by/semantic?ref={sm}").text
    finally:
        main.app.dependency_overrides.clear()


def test_a_notebook_with_thousands_of_libraries_is_read_in_a_moment():
    import time
    from app import usedby
    t = time.perf_counter()
    got = usedby.refs("\n".join(f"a{i}=poldrix.getLibrary('x{i}')\nprint(a{i}.region)" for i in range(8000)))["library"]
    assert ("", "x7999", "region") in got and len(got) == 8000 and time.perf_counter() - t < 3

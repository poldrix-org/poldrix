"""A workspace's shortcuts as one Shortcuts item and page (a department's workspace can have dozens): the list shows one item, the page
groups them by source with whether each still works (ok / stale / not shared / not readable / source gone / broken), Heal and
Remove work from it, and search still finds a shortcut by its table's name."""
import asyncio
import re

import pytest

from app import datagov, db, nbstore, services as svc, sharing, shortcuts as sc
from app.auth import User
from app.services import ApiError

USER = User(sid="s", sub="u-sc", username="alice", name="Alice", token="tok")
S, G = "0a000000-0000-0000-0000-00000000000a", "0b000000-0000-0000-0000-00000000000b"     # Sales (the shortcuts), Gold (their sources)
run = asyncio.run

VIEW = lambda *cols: {"metadata": {"current-version-id": 2, "versions": [{"version-id": 2, "schema-id": 1}],          # noqa: E731
                                   "schemas": [{"schema-id": 1, "fields": [{"name": c} for c in cols]}]}}
TABLE = lambda *cols: {"metadata": {"current-schema-id": 3, "schemas": [{"schema-id": 0, "fields": [{"name": "old"}]},  # noqa: E731
                                                                        {"schema-id": 3, "fields": [{"name": c} for c in cols]}]}}
CATALOG = {     # what Lakekeeper answers this person: path -> (status, body)
    "/whS/namespaces/dbo/views/dim_customer": (200, VIEW("id", "name")), "/whG/namespaces/dbo/tables/dim_customer": (200, TABLE("id", "name")),
    "/whS/namespaces/dbo/views/fact_sale": (200, VIEW("id", "qty")), "/whG/namespaces/dbo/tables/fact_sale": (200, TABLE("id", "qty", "price")),
    "/whS/namespaces/dbo/views/secret": (200, VIEW("id")), "/whG/namespaces/dbo/tables/secret": (403, None),
    "/whS/namespaces/dbo/views/broken": (404, None),
    "/whS/namespaces/dbo/views/dropped": (200, VIEW("id")), "/whG/namespaces/dbo/tables/dropped": (404, None), "/whG/namespaces/dbo/views/dropped": (404, None),
}


@pytest.fixture
def ws(monkeypatch):
    sc.init()
    sharing.init()
    db.x("delete from shortcuts")
    db.x("delete from table_shares")
    db.x("delete from lakehouses where project_id in (?, ?)", S, G)
    for cat, pid, wh in (("shop_sales", S, "whS"), ("shop_x", S, "whX"), ("gold", G, "whG")):
        db.x("insert or replace into lakehouses (catalog, project_id, warehouse_id, warehouse_name) values (?,?,?,?)", cat, pid, wh, cat)
    for path, src in (("dbo.dim_customer", "gold.dbo.dim_customer"), ("dbo.fact_sale", "gold.dbo.fact_sale"), ("dbo.secret", "gold.dbo.secret"),
                      ("dbo.broken", "gold.dbo.dim_city"), ("dbo.dropped", "gold.dbo.dropped")):
        sc._record("shop_sales", "table", path, {"table": src}, "steward")
    sc._record("shop_x", "table", "dbo.old", {"table": "gonelh.dbo.old"}, "steward")
    sc._record("shop_x", "files", "landing", {"lakehouse": "gold", "path": "raw"}, "steward")
    for t in ("dim_customer", "fact_sale", "dropped"):
        db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, table_id) values (?,?,?,?,?,?,?,?)",
             G, "gold", "dbo", t, S, "x", 0, "tid")
    sc.forget_health()
    asked = []

    async def get(h, user, path, params=None):
        asked.append(path)
        return CATALOG.get(path, (404, None))

    async def names(pid=None):
        return {S: "Sales", G: "Gold"}

    async def access(user, pid):
        return True, True

    async def lakehouses(user, pid):
        return [{"name": c, "id": w, "sql_endpoint": c} for c, w in (("shop_sales", "whS"), ("shop_x", "whX"))] if pid == S else []
    monkeypatch.setattr(sc, "_get", get)
    monkeypatch.setattr(datagov, "workspace_names", names)
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(svc, "lakehouses", lakehouses)
    yield asked
    db.x("delete from shortcuts")
    db.x("delete from table_shares")
    sc.forget_health()


def test_status_of_each_shortcut(ws):
    got = run(sc.check(USER, S, sc.of_lakehouses(["shop_sales", "shop_x"])))
    state = {k: v["state"] for k, v in got.items()}
    assert state == {"shop_sales:table:dbo.dim_customer": "ok", "shop_sales:table:dbo.fact_sale": "stale", "shop_sales:table:dbo.secret": "unshared",
                     "shop_sales:table:dbo.broken": "missing", "shop_sales:table:dbo.dropped": "gone", "shop_x:table:dbo.old": "gone",
                     "shop_x:files:landing": "ok"}
    assert "price" in got["shop_sales:table:dbo.fact_sale"]["note"]              # what changed
    n = len(ws)
    run(sc.check(USER, S, sc.of_lakehouses(["shop_sales", "shop_x"])))
    assert len(ws) == n                                                          # kept: not asked again
    sc.forget_health(S, "shop_sales:table:dbo.fact_sale")                         # (healed): only that one again
    run(sc.check(USER, S, sc.of_lakehouses(["shop_sales", "shop_x"])))
    assert ws[n:] == ["/whS/namespaces/dbo/views/fact_sale", "/whG/namespaces/dbo/tables/fact_sale"]
    run(sc.check(USER, S, sc.of_lakehouses(["shop_sales"]), fresh=True))
    assert len(ws) > n + 2


def test_a_check_that_hangs_is_unknown_not_a_slow_page(ws, monkeypatch):
    async def slow(h, user, path, params=None):
        await asyncio.sleep(5)
    monkeypatch.setattr(sc, "_get", slow)
    monkeypatch.setattr(sc, "CHECK_TIMEOUT", 0.05)
    got = run(sc.check(USER, S, sc.of_lakehouses(["shop_sales"])))
    assert {v["state"] for v in got.values()} == {"unknown"}


def _items():
    from app import items
    return run(items.workspace_items(USER, S))


@pytest.fixture
def app(ws, monkeypatch):
    from fastapi.testclient import TestClient
    from app import main
    from app.auth import current_user

    async def wss(user):
        return [{"project-id": S, "project-name": "Sales"}, {"project-id": G, "project-name": "Gold"}]

    async def files(pid):
        return []

    async def member(user, pid):
        return True
    monkeypatch.setattr(svc, "is_member", member)
    monkeypatch.setattr(svc, "workspaces", wss)
    monkeypatch.setattr(main.nbstore, "list_files", files)
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)
    main.app.dependency_overrides[current_user] = lambda: USER
    try:
        with TestClient(main.app) as c:
            yield c
    finally:
        main.app.dependency_overrides.clear()


def test_the_list_shows_one_shortcuts_item(app):
    from app import items
    its = _items()
    one = [i for i in items.listed(its) if i["type"] in ("shortcut", "shortcuts")]
    assert one == [{**one[0]}] and one[0]["type"] == "shortcuts" and one[0]["name"] == "Shortcuts" and one[0]["url"] == f"/w/{S}/shortcuts"
    assert one[0]["detail"] == "7 into shop_sales, shop_x" and one[0]["count"] == 7
    each = [i for i in its if i["type"] == "shortcut"]
    assert len(each) == 7 and all(i["hidden"] for i in each)                     # still items (search, folders), not list rows
    html = app.get(f"/w/{S}").text
    assert f'href="/w/{S}/shortcuts"' in html and "7 into shop_sales, shop_x" in html
    assert "dim_customer" not in html                                           # no row per shortcut
    assert 'data-types="lakehouse sqldb shortcut connection mirror copyjob dataflow shortcuts"' in html   # the Data filter has it


def test_the_page_groups_by_source_and_shows_status(app):
    html = app.get(f"/w/{S}/shortcuts").text
    assert "Gold › <b>gold</b>" in html and "(gone) › <b>gonelh</b>" in html
    assert re.search(r"Gold › <b>gold</b></span>\s*<span class=\"badge\" data-count>6</span>", html)
    assert "shop_sales › dbo.dim_customer" in html and "shop_x/Files/landing" in html and "Gold › gold › dbo.dim_customer" in html
    assert f'href="/w/{S}/lh/shop_sales?schema=dbo&amp;table=dim_customer"' in html               # opens where the old row went
    got = app.get(f"/w/{S}/shortcuts/status").json()
    assert got["shop_sales:table:dbo.secret"]["state"] == "unshared" and got["shop_sales:table:dbo.secret"]["label"] == "Not shared"
    html = app.get(f"/w/{S}/shortcuts").text                                    # checked: shown at once
    assert 'data-state="stale"' in html and ">Stale<" in html


def test_remove_one_or_several_from_the_page(app, monkeypatch):
    dropped = []

    async def drop(user, catalog, schema, table, view=False):
        assert view
        dropped.append(f"{catalog}.{schema}.{table}")
        if table == "broken":
            raise ApiError(f"View '{catalog}.{schema}.{table}' does not exist")
        sc.forget(catalog, "table", f"{schema}.{table}")
    monkeypatch.setattr(svc, "drop_table", drop)
    r = app.post(f"/w/{S}/shortcuts/remove", data={"ref": ["shortcut:shop_sales:table:dbo.secret", "shortcut:shop_sales:table:dbo.broken",
                                                           "shortcut:shop_x:files:landing"]}, follow_redirects=False)
    assert r.status_code == 303 and r.headers["location"] == f"/w/{S}/shortcuts" and "Removed 3 shortcuts" in r.headers["set-cookie"].replace("%20", " ")
    assert dropped == ["shop_sales.dbo.secret", "shop_sales.dbo.broken"]
    left = {sc.key_of(s) for s in sc.of_lakehouses(["shop_sales", "shop_x"])}
    assert "shop_sales:table:dbo.broken" not in left and "shop_x:files:landing" not in left and "shop_sales:table:dbo.dim_customer" in left
    r = app.post(f"/w/{S}/shortcuts/remove", data={"ref": "shortcut:gold:table:dbo.x"}, follow_redirects=False)       # not this workspace's
    assert "not removed" in r.headers["set-cookie"].replace("%20", " ")


def test_the_last_shortcut_of_a_schema_takes_the_schema_along(app, monkeypatch):
    from app import forwarding as fw
    sc._record("shop_sales", "table", "planning.stock_health", {"table": "gold.dbo.stock_health"}, "steward")
    sc._record("shop_sales", "table", "reporting.budget", {"table": "gold.dbo.budget"}, "steward")
    left = {"planning": set(), "reporting": {"kpi"}}                         # (something else still lives in reporting)
    ran = []

    async def drop(user, catalog, schema, table, view=False):
        sc.forget(catalog, "table", f"{schema}.{table}")

    async def objects(catalog, schema, user=None):
        return left.get(schema, {"x"})

    async def run_sql(user, sql, *a, **k):
        ran.append(sql)
        return [], []
    purged = []

    async def purge(catalog, schema):
        purged.append(f"{catalog}.{schema}")
        return 1
    monkeypatch.setattr(svc, "drop_table", drop)
    monkeypatch.setattr(fw, "_objects", objects)
    monkeypatch.setattr(fw.svc, "run_sql", run_sql)
    monkeypatch.setattr(fw, "purge_dropped_views", purge)
    r = app.post(f"/w/{S}/shortcuts/remove", data={"ref": ["shortcut:shop_sales:table:planning.stock_health", "shortcut:shop_sales:table:reporting.budget",
                                                           "shortcut:shop_sales:table:dbo.secret"]}, follow_redirects=False)
    assert r.status_code == 303 and "Removed 3 shortcuts" in r.headers["set-cookie"].replace("%20", " ")
    assert ran == ['DROP SCHEMA "shop_sales"."planning"']                     # (not reporting, nor the default dbo)
    assert purged == ["shop_sales.planning"]                                     # (the recycle bin's views there first: they'd keep it)


def test_viewers_cant_remove_or_heal(app, monkeypatch):
    async def viewer(user, pid):
        return True, False
    monkeypatch.setattr(nbstore, "access", viewer)
    from app import main

    async def me(request):
        return USER
    monkeypatch.setattr(main.auth, "current_user", me)                         # (the error page asks for the person itself)
    html = app.get(f"/w/{S}/shortcuts").text
    assert 'id="sc-remove"' not in html and "shortcuts/heal" not in html and 'name="ref"' not in html
    r = app.post(f"/w/{S}/shortcuts/remove", data={"ref": "shortcut:shop_sales:table:dbo.secret"}, follow_redirects=False)
    assert r.status_code == 403 and "viewer" in r.text
    assert sc.get("shop_sales", "table", "dbo.secret")


def test_heal_makes_a_stale_shortcut_again(app, monkeypatch):
    from app import pipelines as pl
    made = []

    async def sql(user, q, *a, **k):
        made.append(q)
        return [], []

    async def spark(user, catalog, schema, name, parts):
        made.append(("spark", parts))
    monkeypatch.setattr(pl, "identity", lambda pid: None)                       # no workspace identity: as the person
    monkeypatch.setattr(sc, "run_sql", sql)
    monkeypatch.setattr(sc, "add_spark_dialect", spark)

    async def allow(user, catalog, schema, name):
        made.append(("allow", name))
    monkeypatch.setattr(sc, "_allow_replace", allow)
    r = app.post(f"/w/{S}/shortcuts/heal", data={"ref": "shortcut:shop_sales:table:dbo.fact_sale"}, follow_redirects=False)
    assert r.status_code == 303 and "again" in r.headers["set-cookie"]
    assert made[0] == ("allow", "fact_sale")                                  # (so Trino may replace it: test_shortcut_remake.py)
    assert made[1].startswith('CREATE OR REPLACE VIEW "shop_sales"."dbo"."fact_sale"') and made[2] == ("spark", ["gold", "dbo", "fact_sale"])
    r = app.post(f"/w/{S}/shortcuts/heal", data={"ref": "shortcut:shop_x:files:landing"}, follow_redirects=False)
    assert "No such table shortcut" in r.headers["set-cookie"].replace("%20", " ")


def test_search_still_finds_a_shortcut_by_its_table(app, monkeypatch):
    from app import finder, items, overview

    async def mine(user):
        return [{"pid": S, "name": "Sales", "write": True}]

    async def catalog(user):
        return []
    monkeypatch.setattr(overview, "mine", mine)
    monkeypatch.setattr(items, "catalog", catalog)
    finder._index.clear()
    hits = run(finder.search(USER, "dim_customer", again=True))
    assert any(h["type"] == "shortcut" and h["url"] == f"/w/{S}/lh/shop_sales?schema=dbo&table=dim_customer" for h in hits), hits
    assert any(h["type"] == "shortcuts" for h in run(finder.search(USER, "shortcuts")))
    finder._index.clear()

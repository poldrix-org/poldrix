"""Workspace apps: read-only SQL only, an address per app, one-time tickets, capabilities that mean nothing once ended."""
import asyncio
import time

import pytest

from app import apps, config, db
from app.auth import User
from app.services import ApiError

U = User(sid="s1", sub="u1", username="ann", name="Ann", token="t")


@pytest.fixture
def ws(monkeypatch):
    db.init(); apps.init()
    db.x("delete from apps"); db.x("delete from app_sessions"); db.x("delete from app_caps")

    async def role(user, pid):
        return "viewer" if user.sub == "v" else "contributor"
    monkeypatch.setattr(apps, "_role", role)
    return "01a2aaaa-bbbb-7ccc-8ddd-0123456789ab"


def test_only_reading():
    for ok in ("SELECT 1", " with x as (select 1) select * from x", "VALUES 1", "SELECT 1;", "-- a note\nSELECT 1", "(SELECT 1)", "/* x */ SELECT 'explain analyze'"):
        assert apps.read_only(ok)
    for bad in ("DELETE FROM t", "INSERT INTO t VALUES (1)", "EXPLAIN ANALYZE DELETE FROM t", "EXPLAIN/**/ANALYZE INSERT INTO t VALUES 1",
                "EXPLAIN -- x\nANALYZE DELETE FROM t", "SELECT 1; DROP TABLE t", "CALL x()", "EXEC q", "", "SHOW CATALOGS", "DESCRIBE lh.s.t",
                "SELECT * FROM TABLE(system.query(query => 'x'))", "/* SELECT */ DELETE FROM t"):
        with pytest.raises(ApiError):
            apps.read_only(bad)


def test_an_address_per_app(ws, monkeypatch):
    monkeypatch.setattr(config, "DOMAIN", "poldrix.example.com")
    aid = asyncio.run(apps.save(U, ws, None, "Sales", "import streamlit as st\nst.write(1)\n"))
    h = apps.host_of(ws, aid)
    assert h == f"app-{aid}-456789ab.poldrix.example.com"
    assert apps.app_of_host(h)["id"] == aid and apps.app_of_host(h.upper())["id"] == aid
    for bad in (f"app-{aid}-00000000.poldrix.example.com", f"app-{aid}-456789ab.evil.com", "poldrix.example.com", f"app-{aid}-456789ab.poldrix.example.com.evil.com"):
        assert apps.app_of_host(bad) is None, bad


def test_code_and_names_checked(ws):
    with pytest.raises(ApiError, match="line 1"):
        asyncio.run(apps.save(U, ws, None, "Bad", "def (:\n"))
    with pytest.raises(ApiError, match="name"):
        asyncio.run(apps.save(U, ws, None, "../x", "x = 1\n"))
    with pytest.raises(ApiError, match="Contributors"):
        asyncio.run(apps.save(User(sid="", sub="v", username="v", name="", token=""), ws, None, "A", "x = 1\n"))


def test_tickets_once_and_capabilities(ws, monkeypatch):
    monkeypatch.setattr(config, "DOMAIN", "poldrix.example.com")
    aid = asyncio.run(apps.save(U, ws, None, "Sales", "x = 1\n"))
    url = asyncio.run(apps.ticket(U, ws, aid))
    t = url.split("t=")[1]
    x = {**apps.get(ws, aid), "_draft": False}

    async def viewer(sid, pid):
        return U
    monkeypatch.setattr(apps, "_viewer", viewer)
    sent = []

    async def send(m):
        sent.append(m)
    scope = {"type": "http", "path": "/_poldrix/enter", "query_string": f"t={t}".encode(), "headers": []}
    asyncio.run(apps.serve(scope, None, send, x))
    assert sent[0]["status"] == 303 and any(k == b"set-cookie" and b"__Host-poldrix_app=" in v and b"HttpOnly" in v for k, v in sent[0]["headers"])
    sent.clear()
    asyncio.run(apps.serve(scope, None, send, x))                      # (used once: not again)
    assert sent[0]["status"] == 403
    import secrets
    cap = secrets.token_urlsafe(8)                                     # (what a WebSocket connection gets: apps._ws)
    sid = db.q("select sid from app_sessions")[0]["sid"]
    db.x("insert into app_caps (cap, sid, project_id, app_id, expires) values (?,?,?,?,?)", cap, sid, ws, aid, time.time() + 60)
    assert asyncio.run(apps.answer({"cap": "made-up", "sql": "SELECT 1"}))["error"].startswith("This viewing session has ended")
    assert asyncio.run(apps.answer({"cap": cap, "who": True})) == {"username": "ann", "name": "Ann"}
    assert "read" in asyncio.run(apps.answer({"cap": cap, "sql": "DELETE FROM t"}))["error"]
    db.x("delete from app_caps where cap=?", cap)                     # (the connection closed)
    assert "ended" in asyncio.run(apps.answer({"cap": cap, "who": True}))["error"]


def test_no_session_no_app(ws, monkeypatch):
    aid = asyncio.run(apps.save(U, ws, None, "Sales", "x = 1\n"))
    sent = []

    async def send(m):
        sent.append(m)
    asyncio.run(apps.serve({"type": "http", "path": "/", "headers": [(b"cookie", b"__Host-poldrix_app=nope")]}, None, send, {**apps.get(ws, aid), "_draft": False}))
    assert sent[0]["status"] == 401 and any(k == b"content-security-policy" and b"connect-src 'self'" in v for k, v in sent[0]["headers"])


def test_numbers_and_dates_keep_their_kind():
    import datetime as dt
    import decimal
    import json
    kinds, rows = apps.typed([[decimal.Decimal("12.50"), dt.date(2025, 1, 2), "x", None, dt.datetime(2025, 1, 2, 3, 4, 5)],
                              [decimal.Decimal("1.25"), None, "y", 3, None]], 5)
    assert kinds == ["number", "date", "", "", "timestamp"]
    assert rows[0][:3] == [12.5, "2025-01-02", "x"] and isinstance(rows[1][0], float)
    json.dumps(rows)                                                  # (all of it goes as JSON)


def test_draft_then_publish_then_restore(ws):
    db.x("delete from app_versions")
    aid = asyncio.run(apps.create(U, ws, "Builder"))
    x = apps.get(ws, aid)
    assert x["code"] == "" and x["draft"] == apps.EXAMPLE                # (nothing published yet: a starting draft)
    asyncio.run(apps.save_draft(U, ws, aid, "import streamlit as st\nst.write(1)\n"))
    assert apps.get(ws, aid)["code"] == ""                             # (a draft is the builders' alone)
    asyncio.run(apps.publish(U, ws, aid))
    asyncio.run(apps.save_draft(U, ws, aid, "import streamlit as st\nst.write(2)\n"))
    asyncio.run(apps.publish(U, ws, aid))
    vs = apps.versions(ws, aid)
    assert len(vs) == 2 and apps.get(ws, aid)["code"].endswith("st.write(2)\n")
    assert asyncio.run(apps.restore(U, ws, aid, vs[-1]["id"])).endswith("st.write(1)\n")
    assert apps.get(ws, aid)["draft"].endswith("st.write(1)\n") and apps.get(ws, aid)["code"].endswith("st.write(2)\n")
    asyncio.run(apps.save_draft(U, ws, aid, "def (:"))
    with pytest.raises(ApiError, match="line 1"):                     # (only what compiles is published)
        asyncio.run(apps.publish(U, ws, aid))
    viewer = User(sid="", sub="v", username="v", name="", token="")
    with pytest.raises(ApiError):
        asyncio.run(apps.save_draft(viewer, ws, aid, "x = 1\n"))


def test_summary_in_words():
    assert apps.summary({"shown": {"chart": 2, "metric": 3, "multiselect": 1, "dataframe": 1}}) == "2 charts, 3 numbers, 1 table, 1 filter"
    assert apps.summary({"shown": {}}) == "nothing visible"


def test_the_apps_code_in_an_answer():
    from app import appai
    assert appai.code_of("Here:\n```python\nimport streamlit as st\n```\n") == "import streamlit as st\n"
    assert appai.code_of("no code") == ""
    assert "Exception: KeyError" in appai.failure({"exceptions": [{"message": "KeyError: 'x'", "trace": 'File "app.py", line 3'}]})
    assert appai.failure({"exceptions": [], "shown": {}}) == "The app ran but showed nothing."


def test_drafts_have_an_address_of_their_own(ws, monkeypatch):
    monkeypatch.setattr(config, "DOMAIN", "poldrix.example.com")
    aid = asyncio.run(apps.save(U, ws, None, "Sales", "x = 1\n"))
    d = apps.host_of(ws, aid, draft=True)
    assert d == f"app-{aid}-456789ab-d.poldrix.example.com"
    assert apps.app_of_host(d)["_draft"] is True and apps.app_of_host(apps.host_of(ws, aid))["_draft"] is False
    url = asyncio.run(apps.ticket(U, ws, aid))                       # (a ticket for the app...)
    t = url.split("t=")[1]
    sent = []

    async def send(m):
        sent.append(m)
    asyncio.run(apps.serve({"type": "http", "path": "/_poldrix/enter", "query_string": f"t={t}".encode(), "headers": []}, None, send, apps.app_of_host(d)))
    assert sent[0]["status"] == 403                                  # (...doesn't open its draft)


def test_publishing_over_mcp_keeps_a_builders_draft(ws):
    aid = asyncio.run(apps.save(U, ws, None, "Sales", "x = 1\n"))
    asyncio.run(apps.save_draft(U, ws, aid, "x = 2  # work in progress\n"))
    asyncio.run(apps.save(U, ws, aid, "Sales", "x = 3\n"))
    x = apps.get(ws, aid)
    assert x["code"] == "x = 3\n" and x["draft"] == "x = 2  # work in progress\n"


def test_only_builders_try_out_apps(ws):
    with pytest.raises(ApiError, match="Contributors"):
        asyncio.run(apps.test(User(sid="", sub="v", username="v", name="", token=""), ws, "x = 1\n"))


def test_the_ai_looks_only_at_this_workspace(ws, monkeypatch):
    import json
    from app import appai, udf
    monkeypatch.setattr(udf, "lakehouses", lambda pid: ["mine_1"])
    assert "Only this workspace" in json.loads(asyncio.run(appai.call_tool(U, ws, "describe_table", {"lakehouse": "theirs", "table": "t"})))["error"]
    assert "unknown tool" in json.loads(asyncio.run(appai.call_tool(U, ws, "search_catalog", {"query": ""})))["error"]
    assert "unknown tool" in json.loads(asyncio.run(appai.call_tool(U, ws, "read_file", {"lakehouse": "mine_1", "path": "x"})))["error"]
    assert appai._q('lh.s.we"ird') == '"lh"."s"."we""ird"'


def test_an_app_reads_shared_tables_through_its_shortcuts(monkeypatch):
    """A shortcut in this workspace's lakehouse to a table shared with it is readable (as in SQL, agents and models); a
    shortcut to a table that isn't shared is not."""
    import json
    from app import services as svc, sharing, udf
    monkeypatch.setattr(udf, "lakehouses", lambda pid: ["dept_lh"])
    plan = {"inputTableColumnInfos": [{"table": {"catalog": "gold_lh", "schemaTable": {"schema": "finance", "table": "ar_ageing"}}}]}

    async def run_sql(user, sql, catalog=None, *a, **k):
        return ["Query Plan"], [[json.dumps(plan)]]

    monkeypatch.setattr(svc, "run_sql", run_sql)
    monkeypatch.setattr(sharing, "shared_with", lambda pid: [{"catalog": "gold_lh", "schema_name": "finance", "table_name": "ar_ageing"}])
    q = "SELECT * FROM dept_lh.finance.ar_ageing"
    assert asyncio.run(apps.checked(None, "p1", q)) == q
    monkeypatch.setattr(sharing, "shared_with", lambda pid: [])
    with pytest.raises(ApiError, match="gold_lh"):
        asyncio.run(apps.checked(None, "p1", q))


def test_an_app_reads_definer_product_subscriptions_only(monkeypatch):
    """An app reading its own workspace's subscribed SECURITY DEFINER data product view succeeds, while direct naming
    of the producer lakehouse, unsubscribed producer tables, and ended subscriptions are refused."""
    import json
    from app import db, productdefiner, products, productsubs, productviews, services as svc, sharing, udf

    products.init()
    productsubs.init()
    productviews.init()
    productdefiner.init()
    monkeypatch.setattr(udf, "lakehouses", lambda pid: ["wwi_gold"])
    monkeypatch.setattr(sharing, "shared_with", lambda pid: [])

    with db.conn() as c:
        c.execute(
            "insert or replace into lakehouses (catalog, project_id, warehouse_id) values ('wwi_sales', 'sales_pid', 'wh-sales')"
        )
        c.execute(
            "insert or replace into products (id, slug, name, project_id, catalog, status) values (33, 'wwi_sales_orders', 'WWI Sales & orders', 'sales_pid', 'wwi_sales', 'published')"
        )
        c.execute(
            "insert or replace into product_versions (product_id, version, major, minor, patch, tables) values (33, '1.3.0', 1, 3, 0, ?)",
            (json.dumps([{"schema": "gold_core", "table": "fact_sales", "view": "fact_sales__v1_3"}]),),
        )
        c.execute(
            "insert or replace into product_subs (id, product_id, to_pid, lakehouse, major, minor, status, runs_as) values (47, 33, 'p1', 'wwi_gold', 1, 3, 'active', 'definer')"
        )

    plan = {"v": {"inputTableColumnInfos": [{"table": {"catalog": "wwi_sales", "schemaTable": {"schema": "gold_core", "table": "fact_sales"}}}]}}

    async def run_sql(user, sql, catalog=None, *a, **k):
        return ["Query Plan"], [[json.dumps(plan["v"])]]

    monkeypatch.setattr(svc, "run_sql", run_sql)

    q = "SELECT count(*) FROM wwi_gold.product_wwi_sales_orders.fact_sales__v1_3"
    assert asyncio.run(apps.checked(None, "p1", q)) == q

    with pytest.raises(ApiError, match="wwi_sales"):
        asyncio.run(apps.checked(None, "p1", "SELECT count(*) FROM wwi_sales.gold_core.fact_sales"))

    plan["v"] = {"inputTableColumnInfos": [{"table": {"catalog": "wwi_sales", "schemaTable": {"schema": "gold_core", "table": "secret_table"}}}]}
    with pytest.raises(ApiError, match="wwi_sales"):
        asyncio.run(apps.checked(None, "p1", q))

    plan["v"] = {"inputTableColumnInfos": [{"table": {"catalog": "wwi_sales", "schemaTable": {"schema": "gold_core", "table": "fact_sales"}}}]}
    with db.conn() as c:
        c.execute("update product_subs set status='ended' where id=47")
    with pytest.raises(ApiError, match="wwi_sales"):
        asyncio.run(apps.checked(None, "p1", q))

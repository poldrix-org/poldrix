"""The OData feed (odata.py): $filter and the other options become safe Trino SQL, the documents are valid, pages hold
every row once, and the downloads switch, the private data policy, the audit log and sign-in apply."""
import base64
import datetime as dt
import decimal
import json
import re
import uuid
import xml.etree.ElementTree as ET

import pytest

from app import odata as od
from app.auth import User
from app.services import ApiError

A = User(sid="", sub="a", username="ann", name="Ann", token="t")
COLS = [("id", "bigint"), ("name", "varchar"), ("amount", "decimal(12,2)"), ("day", "date"), ("at", "timestamp(6)"),
        ("at_tz", "timestamp(3) with time zone"), ("ok", "boolean"), ("key", "uuid"), ("tags", "array(varchar)"), ("odd col$", "double")]
PROPS = od.props_of(COLS)
BY = {p.name: p for p in PROPS}


def f(text: str) -> str:
    return od.Filter(text, BY).parse()


def test_names_are_odata_identifiers_and_unique():
    assert [p.name for p in PROPS][-1] == "odd_col_"
    taken = {od.KEY}
    assert [od.ident(n, taken) for n in ("_row", "1st", "a-b", "a_b", "Ünïcode", "")] == ["_row_2", "_1st", "a_b", "a_b_2", "Ünïcode", "_"]


def test_types():
    assert od.edm("decimal(12,2)") == ("Edm.Decimal", {"Precision": "12", "Scale": "2"})
    assert od.edm("timestamp(6)") == ("Edm.DateTimeOffset", {"Precision": "6"})
    assert od.edm("timestamp(3) with time zone")[0] == "Edm.DateTimeOffset"
    assert od.edm("varchar(20)")[0] == od.edm("map(varchar, bigint)")[0] == od.edm("json")[0] == "Edm.String"
    assert [od.edm(t)[0] for t in ("bigint", "integer", "boolean", "date", "uuid", "double", "time(3)")] == [
        "Edm.Int64", "Edm.Int32", "Edm.Boolean", "Edm.Date", "Edm.Guid", "Edm.Double", "Edm.TimeOfDay"]
    assert not od.orderable(BY["tags"]) and od.orderable(BY["amount"])


def test_filters_become_trino():
    assert f("id eq 5") == '("id" = 5)'
    assert f("name eq 'O''Brien'") == """("name" = 'O''Brien')"""
    assert f("name ne 'x'") == """("name" IS DISTINCT FROM 'x')"""          # (OData: null ne 'x' is true)
    assert f("name eq null") == '("name" IS NULL)' and f("null ne name") == '("name" IS NOT NULL)'
    assert f("id eq amount") == '("id" IS NOT DISTINCT FROM "amount")'
    assert f("amount ge 10.5 and (id lt 3 or not ok)") == """(("amount" >= DECIMAL '10.5') AND (("id" < 3) OR (NOT "ok")))"""
    assert f("day ge 2026-01-01") == """("day" >= DATE '2026-01-01')"""
    assert f("at lt 2026-01-01T01:00:00+01:00") == """("at" < TIMESTAMP '2026-01-01 00:00:00.000000')"""
    assert f("at_tz lt 2026-01-01T00:00:00Z") == """("at_tz" < from_iso8601_timestamp('2026-01-01T00:00:00+00:00'))"""
    assert f("at ge 2026-03-01") == """("at" >= DATE '2026-03-01')"""
    assert f(f"key eq {uuid.UUID(int=1)}") == f"""("key" = UUID '{uuid.UUID(int=1)}')"""
    assert f("contains(tolower(name), 'ab')") == """(strpos(lower("name"), 'ab') > 0)"""
    assert f("startswith(name,'a') and endswith(name, 'z')").startswith("""(starts_with("name", 'a') AND (length("name") >= length('z')""")
    assert f("year(day) eq 2026 and month(at) le 6") == """((year("day") = 2026) AND (month("at") <= 6))"""
    assert f("name in ('a', 'b', null)") == """("name" IN ('a', 'b'))"""
    assert f("id in (" + ",".join(map(str, range(3000))) + ")").endswith(" 2998, 2999))")       # (all of them)
    assert f("amount mul 2 gt id add 1") == """(("amount" * 2) > ("id" + 1))"""
    assert f("odd_col_ gt 1e3") == """("odd col$" > DOUBLE '1e3')"""
    assert f("length(name) eq 3") == """(length("name") = 3)"""


def test_filters_cant_inject_or_reach_other_columns():
    for bad, status in (("name eq 'x' or 1=1", 400), ("name eq 'x'; drop table t", 400), ('"name" eq 1', 400), ("secret eq 1", 400),
                        ("name eq x", 400), ("id", 400), ("id eq", 400), ("name eq 'a' --", 400), ("current_user() eq 'a'", 501),
                        ("tags/any(t: t eq 'a')", 501), ("ok has 1", 501), ("cast(id, Edm.String) eq '1'", 501),
                        ("name eq 1", 400), ("day lt 'yesterday'", 400), ("contains(id, 'a')", 400)):
        with pytest.raises(od.Problem) as e:
            f(bad)
        assert e.value.status == status, (bad, e.value.message)
    # a string can't end early: whatever is inside the quotes stays a literal
    assert f("name eq 'a'' OR ''1''=''1'") == """("name" = 'a'' OR ''1''=''1')"""


def test_options():
    o = od.options({"$select": "name,amount", "$filter": "id gt 1", "$orderby": "amount desc,name", "$top": "10", "$skip": "5", "$count": "true"}, PROPS)
    assert [p.column for p in o.select] == ["name", "amount"] and o.where == '("id" > 1)'
    assert [(p.column, d) for p, d in o.order] == [("amount", True), ("name", False)] and (o.top, o.skip, o.count) == (10, 5, True)
    sql = od.select_sql('"lh"."s"."t"', o, PROPS, True, 5, 11)
    assert sql.startswith('SELECT "name", "amount" FROM "lh"."s"."t" WHERE ("id" > 1) ORDER BY "amount" DESC, "name" ASC, "id", "day"')
    assert '"tags"' not in sql.split("ORDER BY")[1] and sql.endswith("OFFSET 5 LIMIT 11")
    assert od.select_sql("t", od.options({}, PROPS), PROPS, False, 0, 3) == "SELECT " + ", ".join(f'"{c}"' for c, _ in COLS) + " FROM t LIMIT 3"
    for bad, status in (({"$expand": "x"}, 501), ({"$apply": "groupby((name))"}, 501), ({"$search": "x"}, 501), ({"$select": "nope"}, 400),
                        ({"$orderby": "tags"}, 400), ({"$orderby": "length(name)"}, 501), ({"$top": "-1"}, 400), ({"$count": "yes"}, 400),
                        ({"$format": "atom"}, 406)):
        with pytest.raises(od.Problem) as e:
            od.options(bad, PROPS)
        assert e.value.status == status, bad
    assert od.options({"custom": "x", "$select": "_row,*"}, PROPS).select == PROPS      # (custom options are allowed; _row is always there)


def test_metadata_is_valid_csdl_with_a_key():
    doc = od.csdl({"orders": PROPS}, {"orders": 'Sales orders & "returns". Owner: Ann.'})
    root = ET.fromstring(doc)
    ns = {"e": "http://docs.oasis-open.org/odata/ns/edm", "x": "http://docs.oasis-open.org/odata/ns/edmx"}
    t = root.find(".//e:EntityType[@Name='orders_type']", ns)
    assert t.find("e:Key/e:PropertyRef", ns).get("Name") == "_row"
    got = {p.get("Name"): (p.get("Type"), p.get("Precision"), p.get("Scale")) for p in t.findall("e:Property", ns)}
    assert got["_row"][0] == "Edm.Int64" and got["amount"] == ("Edm.Decimal", "12", "2") and got["odd_col_"][0] == "Edm.Double"
    s = root.find(".//e:EntitySet[@Name='orders']", ns)
    assert s.get("EntityType") == "Poldrix.orders_type" and s.find("e:Annotation", ns).get("String").startswith('Sales orders & "returns"')


def test_values_as_odata_json():
    rows = [[1, "a\"é", decimal.Decimal("12.50"), dt.date(2026, 1, 2), dt.datetime(2026, 1, 2, 3, 4, 5, 6),
             dt.datetime(2026, 1, 2, tzinfo=dt.timezone(dt.timedelta(hours=1))), True, uuid.UUID(int=7), ["x", 1], float("nan")],
            [None, None, decimal.Decimal("1E+3"), None, None, None, False, None, None, float("-inf")]]
    got = json.loads("[" + od.rows_json([p.name for p in PROPS], rows, 11) + "]")
    assert got[0]["_row"] == 11 and got[1]["_row"] == 12
    assert got[0]["name"] == 'a"é' and got[0]["amount"] == 12.5 and got[0]["day"] == "2026-01-02"
    assert got[0]["at"] == "2026-01-02T03:04:05.000006Z" and got[0]["at_tz"] == "2026-01-02T00:00:00+01:00"
    assert got[0]["key"] == str(uuid.UUID(int=7)) and json.loads(got[0]["tags"]) == ["x", 1] and got[0]["odd_col_"] == "NaN"
    assert got[1]["amount"] == 1000 and got[1]["odd_col_"] == "-INF" and got[1]["id"] is None
    assert od.value_json(decimal.Decimal("0.000001")) == "0.000001" and od.value_json(b"\xff\x00") == '"/wA="'


# ── entity sets: pages, rules ─────────────────────────────────────────────
DATA = [[i, f"n{i % 7}"] for i in range(1, 24)]


@pytest.fixture
def table(monkeypatch):
    from app import audit, dlp, tenant
    seen = {"sql": [], "audit": []}

    async def run_sql(user, sql, catalog=None, schema=None, limit=500):
        seen["sql"].append(sql)
        if sql.startswith("SELECT count(*)"):
            return ["_col0"], [[len(DATA)]]
        rows = sorted(DATA, key=lambda r: (r[0], r[1])) if "ORDER BY" in sql else list(reversed(DATA))
        off = int(m[1]) if (m := re.search(r"OFFSET (\d+)", sql)) else 0
        lim = int(re.search(r"LIMIT (\d+)$", sql)[1])
        return ["id", "name"], rows[off:off + lim][:limit]
    monkeypatch.setattr(od.svc, "run_sql", run_sql)
    monkeypatch.setattr(dlp, "check_download", lambda *a, **k: "")
    monkeypatch.setattr(tenant, "on", lambda key: True)
    monkeypatch.setattr(audit, "record", lambda *a, **k: seen["audit"].append((a, k)))
    monkeypatch.setattr(od, "PAGE", 10)
    props = od.props_of([("id", "bigint"), ("name", "varchar")])
    feed = od.Feed("https://p/odata/lakehouses/lh/s/", "w1", "lh", {"t": od.EntitySet(props, '"lh"."s"."t"', "lh.s.t")}, "s")
    return feed, seen


def page(feed, params):
    import asyncio
    r = asyncio.run(od.entity_set(A, feed, "t", params))
    return json.loads(r.body)


def test_pages_hold_every_row_once_in_one_order(table):
    feed, seen = table
    got, params, link = [], {"$filter": "id gt 0"}, None
    for _ in range(10):
        body = page(feed, params)
        got += body["value"]
        link = body.get("@odata.nextLink")
        if not link:
            break
        assert link.startswith("https://p/odata/lakehouses/lh/s/t?") and "%24filter" not in link and "$filter=id%20gt%200" in link
        params = {**params, "$skiptoken": re.search(r"\$skiptoken=(\d+)", link)[1]}
    assert [r["id"] for r in got] == list(range(1, 24)) and [r["_row"] for r in got] == list(range(1, 24))
    assert "ORDER BY" not in seen["sql"][0] and "ORDER BY" in seen["sql"][1]     # (more than a page: read again in order)
    assert all(a[3] == "Read through the OData feed" and a[5] == "lh.s.t" for a, _ in seen["audit"]) and len(seen["audit"]) == 3


def test_one_page_needs_no_order_and_top_skip_count(table):
    feed, seen = table
    body = page(feed, {"$top": "5"})
    assert len(body["value"]) == 5 and "@odata.nextLink" not in body and "ORDER BY" not in " ".join(seen["sql"])
    body = page(feed, {"$top": "15", "$skip": "4", "$count": "true"})
    assert [r["id"] for r in body["value"]] == list(range(5, 15)) and body["@odata.count"] == 23 and "@odata.nextLink" in body
    body = page(feed, {"$top": "15", "$skip": "4", "$skiptoken": "10"})
    assert [r["id"] for r in body["value"]] == list(range(15, 20)) and "@odata.nextLink" not in body
    assert page(feed, {"$top": "0"})["value"] == []


def test_a_models_answer_comes_in_its_fields_order_even_on_one_page(table):
    # (a question's months or regions in no order made a jumbled chart, and an order that changed each refresh)
    feed, seen = table
    feed.sets["t"].ordered = True
    body = page(feed, {"$top": "5"})
    assert [r["id"] for r in body["value"]] == [1, 2, 3, 4, 5] and 'ORDER BY "id", "name"' in seen["sql"][0]


def test_a_whole_answer_in_one_page_is_sorted_here_not_in_trino(table, monkeypatch):
    feed, seen = table
    monkeypatch.setattr(od, "PAGE", 50)
    body = page(feed, {})
    assert [r["id"] for r in body["value"]] == list(range(1, 24)) and "ORDER BY" not in " ".join(seen["sql"])
    rows = [[2, None], [1, "b"], [1, None], [1, "a"]]
    o = od.Options(feed.sets["t"].props, "", [], None, 0, False, 0)
    od.sort_page(rows, o, feed.sets["t"].props)
    assert rows == [[1, "a"], [1, "b"], [1, None], [2, None]]


def test_the_feed_stops_at_its_most_rows(table, monkeypatch):
    feed, _ = table
    monkeypatch.setattr(od, "MAX_ROWS", 15)
    body = page(feed, {})
    assert len(body["value"]) == 10 and body["@odata.nextLink"]
    assert len(page(feed, {"$skiptoken": "10"})["value"]) == 5
    with pytest.raises(od.Problem) as e:
        page(feed, {"$skiptoken": "15"})
    assert e.value.status == 400 and "stops at 15 rows" in e.value.message


def test_downloads_switch_and_private_data_policy(table, monkeypatch):
    from app import dlp, tenant
    feed, seen = table
    monkeypatch.setattr(tenant, "on", lambda key: key != "downloads")
    with pytest.raises(od.Problem) as e:
        page(feed, {})
    assert e.value.status == 403 and "download" in e.value.message
    import asyncio
    r = asyncio.run(od.entity_set(A, feed, "t", {}, count_only=True))        # (a count isn't data leaving)
    assert r.body == b"23"
    monkeypatch.setattr(tenant, "on", lambda key: True)

    def block(pid, sql, catalog, schema="dbo", unknown=False, sub=None):
        raise ApiError("The private data policy doesn't let this result be downloaded: email")
    monkeypatch.setattr(dlp, "check_download", block)
    with pytest.raises(od.Problem) as e:
        page(feed, {})
    assert e.value.status == 403 and seen["audit"][-1][1]["ok"] is False
    with pytest.raises(od.Problem) as e:                                     # (a count's filter tells about a column: checked too)
        asyncio.run(od.entity_set(A, feed, "t", {"$filter": "startswith(name,'a')"}, count_only=True))
    assert e.value.status == 403 and seen["audit"][-1][1]["ok"] is False
    monkeypatch.setattr(dlp, "check_download", lambda *a, **k: "This result holds private columns that aren't masked (email).")
    body = page(feed, {})
    assert body["@Poldrix.warning"].startswith("This result holds") and seen["audit"][-1][0][3] == "Downloaded unmasked private data"


def test_private_data_is_checked_on_what_is_selected(table, monkeypatch):
    from app import dlp
    feed, _ = table
    asked = []
    monkeypatch.setattr(dlp, "check_download", lambda pid, sql, *a, **k: asked.append(sql) or "")
    page(feed, {"$select": "id"})
    assert asked[-1].startswith('SELECT "id" FROM "lh"."s"."t"')                  # (columns named: only those count)
    feed.sets["t"].dlp_sql = "SELECT sum(x) FROM lh.gold.f"
    page(feed, {})
    assert asked[-1] == "SELECT sum(x) FROM lh.gold.f"                            # (a model's question: what it reads)


# ── the routes: sign-in, documents ───────────────────────────────────────
@pytest.fixture
def client(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from app import audit, platformalerts, tokens

    async def user_for(tok):
        if tok != tokens.PREFIX + "abcdefghij_" + "s" * 24:
            raise tokens.Invalid("unknown or revoked token")
        return A

    async def table_feed(user, lakehouse, schema):
        if lakehouse != "lh":
            raise od.Problem(404, "no lakehouse 'x' that you can see")
        props = od.props_of([("id", "bigint")])
        return od.Feed(f"https://p/odata/lakehouses/{lakehouse}/{schema}/", "w1", lakehouse, {"t": od.EntitySet(props, "t", "lh.s.t")}, schema)
    monkeypatch.setattr(tokens, "user_for", user_for)
    monkeypatch.setattr(audit, "seen", lambda u: None)
    monkeypatch.setattr(platformalerts, "seen", lambda u: None)
    monkeypatch.setattr(od, "table_feed", table_feed)
    od._cache.clear()
    app = FastAPI()
    app.include_router(od.router)
    return TestClient(app)


def basic(secret: str) -> dict:
    return {"Authorization": "Basic " + base64.b64encode(f"anyone:{secret}".encode()).decode()}


def test_sign_in_with_a_personal_access_token(client):
    from app import tokens
    good = basic(tokens.PREFIX + "abcdefghij_" + "s" * 24)
    r = client.get("/odata/lakehouses/lh/s/")
    assert r.status_code == 401 and r.headers["www-authenticate"].startswith("Basic ") and r.json()["error"]["code"] == "Unauthorized"
    assert client.get("/odata/lakehouses/lh/s/", headers=basic("my-password")).status_code == 401
    assert client.get("/odata/lakehouses/lh/s/", headers=basic(tokens.PREFIX + "abcdefghij_" + "x" * 24)).status_code == 401
    r = client.get("/odata/lakehouses/lh/s/", headers=good)
    assert r.status_code == 200 and r.headers["odata-version"] == "4.0"
    assert r.json() == {"@odata.context": "https://p/odata/lakehouses/lh/s/$metadata", "value": [{"name": "t", "kind": "EntitySet", "url": "t"}]}
    r = client.get("/odata/lakehouses/lh/s/$metadata", headers=good)
    assert r.status_code == 200 and r.headers["content-type"].startswith("application/xml") and ET.fromstring(r.text) is not None
    assert client.get("/odata/lakehouses/x/s/", headers=good).status_code == 404
    assert client.get("/odata/lakehouses/lh/s/nope", headers=good).status_code == 404
    assert client.get("/odata/lakehouses/lh/s/t(1)", headers=good).status_code == 501
    assert client.get("/odata/lakehouses/lh/s/t/x/y", headers=good).status_code == 501
    assert client.get("/odata/elsewhere/x", headers=good).status_code == 404
    assert "lakehouses" in client.get("/odata").json()["feeds"]["a lakehouse schema's tables and views"]


def test_model_paths(monkeypatch):
    import asyncio
    calls = []

    async def model_feed(user, pid, model, measures=None, by=None):
        calls.append((pid, model, measures, by))
        return od.Feed("r/", pid, "lh", {})
    monkeypatch.setattr(od, "model_feed", model_feed)
    od._cache.clear()
    for path, want, rest in ((["models", "w", "sales"], ("w", "sales", None, None), []),
                             (["models", "w", "sales", "$metadata"], ("w", "sales", None, None), ["$metadata"]),
                             (["models", "w", "sales", "by_region", "$count"], ("w", "sales", None, None), ["by_region", "$count"]),
                             (["models", "w", "sales", "measures", "Revenue,revenue@ytd", "result"], ("w", "sales", ["revenue", "revenue@ytd"], []), ["result"]),
                             (["models", "w", "sales", "measures", "revenue", "by", "region,dates.year", "$metadata"],
                              ("w", "sales", ["revenue"], ["region", "dates.year"]), ["$metadata"])):
        calls.clear()
        od._cache.clear()
        _, got = asyncio.run(od.feed_for(A, path))
        assert calls == [want] and got == rest, path


def test_excel_feed_tool_gives_the_address(monkeypatch):
    import asyncio
    from app import mcp_server as m, semantic, services as svc

    async def lh(name, write=False):
        return "w1"

    async def explore(user, catalog):
        return [{"schema": "gold_core", "tables": [{"name": "orders", "kind": "table"}]}]

    async def ws(ref):
        return {"project-id": "0000aaaa-0000-0000-0000-000000000001", "project-name": "Sales"}
    x = {"id": 3, "name": "sm_sales", "types": {}, "definition": {"tables": [{"name": "s", "table": "lh.g.s"}], "measures": [{"name": "revenue", "table": "s", "expression": "sum(a)"}],
                                                     "dimensions": [], "relationships": [], "views": [{"name": "by_region", "measures": ["revenue"], "by": ["s.region"]}]}}
    monkeypatch.setattr(m, "_lh", lh)
    monkeypatch.setattr(svc, "explore", explore)
    monkeypatch.setattr(m, "_ws", ws)
    monkeypatch.setattr(m, "_model", lambda pid, model, shared=False: x)
    tok = m._user.set(A)
    try:
        r = asyncio.run(m.excel_feed(lakehouse="sales", schema="gold_core"))
        assert r["url"].endswith("/odata/lakehouses/sales/gold_core/") and r["tables"] == ["orders"] and "personal access token" in r["sign_in"]
        with pytest.raises(m.ToolError):
            asyncio.run(m.excel_feed(lakehouse="sales", schema="silver_x"))
        r = asyncio.run(m.excel_feed(workspace="Sales", model="sm_sales"))
        assert r["url"].endswith("/odata/models/0000aaaa-0000-0000-0000-000000000001/sm_sales/") and r["views"] == ["by_region"]
        r = asyncio.run(m.excel_feed(workspace="Sales", model="sm_sales", measures=["Revenue"], by=["s.region"]))
        assert r["url"].endswith("/sm_sales/measures/revenue/by/s.region/") and r["entity_set"] == "result"
        assert r["workbook"].endswith("/odata-workbook/models/0000aaaa-0000-0000-0000-000000000001/sm_sales/measures/revenue/by/s.region/")
        with pytest.raises(m.ToolError, match="no measure margin"):
            asyncio.run(m.excel_feed(workspace="Sales", model="sm_sales", measures=["margin"]))
        with pytest.raises(m.ToolError):
            asyncio.run(m.excel_feed())
    finally:
        m._user.reset(tok)


def test_use_in_excel_pane(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from app import dlp, tenant
    from app.auth import current_user
    from app.web import lakehouse as web

    async def workspace(user, pid):
        return {"project-id": pid, "project-name": "Sales"}

    async def tree(user, catalog):
        return [{"schema": "bronze_erp", "tables": [{"name": "raw", "kind": "table"}]}, {"schema": "empty", "tables": []},
                {"schema": "gold_core", "tables": [{"name": "customers", "kind": "table"}, {"name": "orders", "kind": "view"}]}], set(), []
    monkeypatch.setattr(web, "_workspace", workspace)
    monkeypatch.setattr(web, "_lh_tree", tree)
    monkeypatch.setattr(dlp, "unmasked", lambda c, s, t, product=False, sub=None: {"email": "email"} if t == "customers" else {})
    monkeypatch.setattr(dlp, "for_table", lambda pid, c, s, t: "block")
    monkeypatch.setattr(tenant, "on", lambda key: False)
    app = FastAPI()
    app.include_router(web.router)
    app.dependency_overrides[current_user] = lambda: A
    c = TestClient(app)
    t = c.get("/w/w1/lh/sales/excel").text
    assert "/odata/lakehouses/sales/gold_core/" in t and "<option selected>gold_core</option>" in t and "<option>empty</option>" not in t
    assert "<code>customers</code>: email" in t and "blocks" in t and "downloads are turned off" in t and 'href="/tokens"' in t
    t = c.get("/w/w1/lh/sales/excel", params={"schema": "bronze_erp"}).text
    assert "/odata/lakehouses/sales/bronze_erp/" in t and "blocks" not in t


def test_model_page_excel_box():
    from app.web import semantic as web
    x = {"id": 3, "name": "sm sales", "definition": {"tables": [{"name": "s", "table": "lh.g.s"}], "measures": [{"name": "revenue"}],
                                                       "dimensions": [{"name": "month", "table": "s"}], "views": [{"name": "by_month"}], "hidden": ["s.secret_key"],
                                                       "time": {"date": "s.day"}}}
    e = web._excel("w1", x, {"s": {"region": "varchar", "secret_key": "bigint", "day": "date"}})
    assert e["base"].endswith("/odata/models/w1/sm%20sales/") and e["views"] == ["by_month"] and e["measures"] == ["revenue"]
    assert [f for f, _ in e["fields"]] == ["month", "s.region", "s.day"] and ("ytd", "Year to date") in e["times"]


def _parts(body: bytes) -> dict:
    import io
    import zipfile
    with zipfile.ZipFile(io.BytesIO(body)) as z:
        return {n: z.read(n) for n in z.namelist()}


def test_workbook_holds_the_queries_and_ties_each_to_a_sheet(tmp_path):
    import openpyxl
    from app import workbook as wb
    qs = [wb.odata_query("orders", "https://p/odata/lakehouses/lh/gold/", "orders", ["id", "region", 'say "hi" & <b>']),
          wb.odata_query("A1", "https://p/odata/lakehouses/lh/gold/", "A1", ["x"]), wb.odata_query("orders", "https://p/x/", "orders", [])]
    body = wb.build(qs, "lh.gold")
    p = _parts(body)
    for n, b in p.items():                                                   # (every XML part is well-formed)
        if n.endswith((".xml", ".rels")):
            ET.fromstring(b.decode("utf-16") if n == "customXml/item1.xml" else b)
    assert p["customXml/item1.xml"][:2] == b"\xff\xfe"
    carrier = ET.fromstring(p["customXml/item1.xml"].decode("utf-16"))
    assert carrier.tag == "{http://schemas.microsoft.com/DataMashup}DataMashup"
    m = wb.read_mashup(base64.b64decode(carrier.text))
    assert m["version"] == 0 and m["bindings"] == b"\x00" and m["rest"] == b""
    assert set(m["files"]) == {"[Content_Types].xml", "Config/Package.xml", "Formulas/Section1.m"}
    pkg = ET.fromstring(m["files"]["Config/Package.xml"])
    assert (pkg.findtext("Version"), pkg.findtext("MinVersion")) == ("2.147.503.0", "2.21.0.0")      # (older: Excel's "compatibility error")
    code = m["files"]["Formulas/Section1.m"].decode()
    assert code.startswith("section Section1;\r\n") and code.count("shared #") == 3 and '#"q_A1"' in code and '#"orders_2"' in code
    assert 'OData.Feed("https://p/odata/lakehouses/lh/gold/", null, [Implementation="2.0"])' in code and 'Source{[Name="A1",Signature="table"]}[Data]' in code
    meta = ET.fromstring(m["metadata"].decode("utf-8-sig"))
    paths = [e.text for e in meta.iter("ItemPath")]
    assert paths == [None, "Section1/orders", "Section1/orders/Source", "Section1/q_A1", "Section1/q_A1/Source", "Section1/orders_2", "Section1/orders_2/Source"]
    targets = [e.get("Value") for e in meta.iter("Entry") if e.get("Type") == "FillTarget"]
    assert targets == ["sorders", "sq_A1", "sorders_2"]
    conns = ET.fromstring(p["xl/connections.xml"])
    c = conns[1]
    assert c.get("name") == "Query - q_A1" and c.get("refreshOnLoad") == "1" and c[0].get("command") == "SELECT * FROM [q_A1]"
    assert "Location=q_A1;" in c[0].get("connection")
    f = tmp_path / "w.xlsx"
    f.write_bytes(body)
    book = openpyxl.load_workbook(f)
    assert book.sheetnames == ["orders", "q_A1", "orders_2"]
    t = book["orders"].tables["orders"]
    assert t.ref == "A1:C2" and t.tableType == "queryTable" and [c.name for c in t.tableColumns] == ["id", "region", 'say "hi" & <b>']
    assert [c.value for c in book["orders"][1]] == ["id", "region", 'say "hi" & <b>'] and book["orders_2"]["A1"].value == "Column1"
    assert wb.query_names(["r1c1", "C", "ab12", "abcd12", "9x", "a.b", "a" * 40]) == ["q_r1c1", "q_C", "q_ab12", "abcd12", "q_9x", "a_b", "a" * 28]
    with pytest.raises(ValueError):
        wb.build([])


def test_workbook_dates_come_as_dates(tmp_path):
    """A query's dates, times and timestamps are numbers to Excel: their columns carry a number format (the column's style
    for the rows Excel adds, and the table column's data format), or Excel shows serial numbers."""
    import openpyxl
    from app import workbook as wb
    q = wb.odata_query("orders", "https://p/f/", "orders", ["id", "day", "at", "t", "note"],
                       ["Edm.Int64", "Edm.Date", "Edm.DateTimeOffset", "Edm.TimeOfDay", "Edm.String"])
    body = wb.build([q, wb.odata_query("plain", "https://p/f/", "plain", ["x"], ["Edm.String"])])
    p = _parts(body)
    for n, b in p.items():
        if n.endswith((".xml", ".rels")) and n != "customXml/item1.xml":
            ET.fromstring(b)
    f = tmp_path / "w.xlsx"
    f.write_bytes(body)
    sh = openpyxl.load_workbook(f)["orders"]
    styles = openpyxl.load_workbook(f)._cell_styles
    fmt = {c: sh.column_dimensions[c].number_format for c in "ABCDE"}
    assert fmt == {"A": "General", "B": "yyyy-mm-dd", "C": "yyyy-mm-dd hh:mm:ss", "D": "hh:mm:ss", "E": "General"}, fmt
    assert len(styles) == 4
    t = ET.fromstring(p["xl/tables/table1.xml"])
    ns = {"m": wb.MAIN}
    dx = [c.get("dataDxfId") for c in t.iterfind("m:tableColumns/m:tableColumn", ns)]
    dxfs = [d.find("m:numFmt", ns).get("formatCode") for d in ET.fromstring(p["xl/styles.xml"]).iterfind("m:dxfs/m:dxf", ns)]
    assert [dxfs[int(i)] if i else "" for i in dx] == ["", "yyyy-mm-dd", "yyyy-mm-dd hh:mm:ss", "hh:mm:ss", ""]
    assert "<cols>" not in p["xl/worksheets/sheet2.xml"].decode() and "dataDxfId" not in p["xl/tables/table2.xml"].decode()
    assert 'applyNumberFormats="0"' in p["xl/queryTables/queryTable1.xml"].decode()      # (Excel keeps ours, doesn't put General back)


def test_open_in_excel_route(client, monkeypatch):
    from app import auth, tokens
    good = basic(tokens.PREFIX + "abcdefghij_" + "s" * 24)
    assert client.get("/odata-workbook/lakehouses/lh/s/").status_code == 401

    async def signed_in(request):
        if request.cookies.get("sid") != "ok":
            raise auth.LoginRequired()
        return A
    monkeypatch.setattr(auth, "current_user", signed_in)
    r = client.get("/odata-workbook/lakehouses/lh/s/", cookies={"sid": "ok"})
    assert r.status_code == 200 and r.headers["content-type"].startswith("application/vnd.openxmlformats-officedocument.spreadsheetml")
    assert r.headers["content-disposition"] == 'attachment; filename="lh.s.t.xlsx"'
    assert "t" in _parts(r.content)["xl/workbook.xml"].decode()
    r = client.get("/odata-workbook/lakehouses/lh/s/", params={"sets": "t"}, headers=good)
    assert r.status_code == 200
    r = client.get("/odata-workbook/lakehouses/lh/s/", params={"sets": "t,nope"}, headers=good)
    assert r.status_code == 404 and "nope" in r.text and "it has t" in r.text
    assert client.get("/odata-workbook/lakehouses/x/s/", headers=good).status_code == 404
    assert client.get("/odata-workbook/lakehouses/lh/s/t", headers=good).status_code == 404


def test_a_models_formats_are_said_in_the_measures_vocabulary():
    assert od.annotations("$,.0f") == '<Annotation Term="Measures.ISOCurrency" String="USD"/><Annotation Term="Measures.Scale" Int="0"/>'
    assert od.annotations(".1%") == '<Annotation Term="Measures.Unit" String="%"/><Annotation Term="Measures.Scale" Int="1"/>'
    assert od.annotations(",d") == '<Annotation Term="Measures.Scale" Int="0"/>' and od.annotations("+.1%").startswith('<Annotation Term="Measures.Unit"')
    assert od.annotations(".3s") == od.annotations("SMART_NUMBER") == od.annotations("") == od.annotations("USD") == ""   # (report-only formats)
    props = od.props_of([("revenue", "decimal(38,2)"), ("margin", "double"), ("region", "varchar"), ("month", "date")])
    for p, f in zip(props, ["$,.0f", ".1%", "$,.0f", "$,.0f"]):
        p.fmt = f
    root = ET.fromstring(od.csdl({"result": props}))
    ns = {"e": "http://docs.oasis-open.org/odata/ns/edm", "x": "http://docs.oasis-open.org/odata/ns/edmx"}
    assert "Org.OData.Measures.V1" in [i.get("Namespace") for i in root.findall(".//x:Include", ns)]
    terms = {p.get("Name"): {a.get("Term"): a.get("String") or a.get("Int") for a in p.findall("e:Annotation", ns)}
             for p in root.findall(".//e:Property", ns)}
    assert terms["revenue"] == {"Measures.ISOCurrency": "USD", "Measures.Scale": "0"} and terms["margin"] == {"Measures.Unit": "%", "Measures.Scale": "1"}
    assert terms["region"] == terms["month"] == {}                                   # (only numbers say a format)


def test_workbook_measures_come_in_their_models_format(tmp_path):
    """Open in Excel on a model: each measure column has its model's format, as Excel says it."""
    import openpyxl
    from app import workbook as wb
    assert [wb.number_format(f) for f in ["$,.0f", "$,.2f", ".1%", "+.1%", ",d", ",.1f", ".3s", "", "EUR"]] == [
        '[$$-409]#,##0', '[$$-409]#,##0.00', "0.0%", "0.0%", "#,##0", "#,##0.0", "", "", ""]
    q = wb.odata_query("result", "https://p/f/", "result", ["region", "month", "revenue", "margin", "rows"],
                       ["Edm.String", "Edm.Date", "Edm.Decimal", "Edm.Double", "Edm.Int64"], ["", "", "$,.0f", ".1%", ""])
    f = tmp_path / "m.xlsx"
    f.write_bytes(wb.build([q]))
    sh = openpyxl.load_workbook(f)["result"]
    assert {c: sh.column_dimensions[c].number_format for c in "ABCDE"} == {
        "A": "General", "B": "yyyy-mm-dd", "C": '[$$-409]#,##0', "D": "0.0%", "E": "General"}


def test_a_columns_display_name_is_its_label_and_open_in_excel_heads_it_so():
    """Common.Label in $metadata (its vocabulary referred to only when a column has one); the workbook's query renames to it."""
    from app import workbook as wb
    props = od.props_of([("total_open", "decimal(38,2)"), ("customer_name", "varchar")])
    assert "com.sap.vocabularies.Common.v1" not in od.csdl({"t": props})
    props[0].fmt, props[0].label, props[1].label = "$,.0f", "Total open", 'Customer "name"'
    root = ET.fromstring(od.csdl({"t": props}))
    ns = {"e": "http://docs.oasis-open.org/odata/ns/edm", "x": "http://docs.oasis-open.org/odata/ns/edmx"}
    assert "com.sap.vocabularies.Common.v1" in [i.get("Namespace") for i in root.findall(".//x:Include", ns)]
    terms = {p.get("Name"): {a.get("Term"): a.get("String") or a.get("Int") for a in p.findall("e:Annotation", ns)} for p in root.findall(".//e:Property", ns)}
    assert terms["total_open"] == {"Measures.ISOCurrency": "USD", "Measures.Scale": "0", "Common.Label": "Total open"}
    assert terms["customer_name"] == {"Common.Label": 'Customer "name"'}
    q = wb.odata_query("t", "https://p/f/", "t", ["id", "total_open"], ["Edm.Int64", "Edm.Decimal"], ["", "$,.0f"], ["", 'Total "open"'])
    assert 'Named = Table.RenameColumns(Rows, {{"total_open", "Total ""open"""}}, MissingField.Ignore)' in q.m and q.m.endswith("in\n    Named")
    assert q.columns == ["id", 'Total "open"'] and q.formats == ["", "[$$-409]#,##0"]
    plain = wb.odata_query("t", "https://p/f/", "t", ["id", "total_open"], ["Edm.Int64", "Edm.Decimal"], ["", ""], None)
    assert "RenameColumns" not in plain.m and plain.columns == ["id", "total_open"]

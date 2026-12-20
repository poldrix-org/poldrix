"""The Poldrix add-in for Excel (addin.py): its manifest names this Poldrix, Office may frame its panel, sign-in hands a
token to the panel once, and its own calls take the add-in's token."""
import base64
import json
import time
import xml.etree.ElementTree as ET

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import addin, auth, config, crypto, db, tokens
from app.auth import User

def _recent():
    """A token that says the person signed in just now (a new token needs a sign-in within a day: auth.TOKEN_SIGN_IN_AGE)."""
    import base64
    body = base64.urlsafe_b64encode(json.dumps({"sub": "ann-sub", "auth_time": time.time()}).encode()).decode().rstrip("=")
    return f"x.{body}.y"


A = User(sid="", sub="ann-sub", username="ann", name="Ann", token=_recent())
NS = {"o": "http://schemas.microsoft.com/office/appforoffice/1.1", "v": "http://schemas.microsoft.com/office/taskpaneappversionoverrides",
      "bt": "http://schemas.microsoft.com/office/officeappbasictypes/1.0"}
GOOD = tokens.PREFIX + "abcdefghij_" + "s" * 24


@pytest.fixture
def client(monkeypatch):
    from app import audit, platformalerts

    async def user_for(tok):
        if tok != GOOD:
            raise tokens.Invalid("unknown or revoked token")
        return A

    async def session(request):
        if request.cookies.get("sid") != "ok":
            raise auth.LoginRequired()
        return A
    monkeypatch.setattr(tokens, "user_for", user_for)
    monkeypatch.setattr(audit, "seen", lambda u: None)
    monkeypatch.setattr(platformalerts, "seen", lambda u: None)
    app = FastAPI()
    app.include_router(addin.router)
    app.dependency_overrides[auth.current_user] = lambda: A
    return TestClient(app, follow_redirects=False)


def test_the_manifest_names_this_poldrix_and_is_the_same_each_time():
    m = addin.manifest()
    root = ET.fromstring(m)
    assert root.tag == "{%s}OfficeApp" % NS["o"]
    order = [c.tag.split("}")[1] for c in root]
    assert order == ["Id", "Version", "ProviderName", "DefaultLocale", "DisplayName", "Description", "IconUrl", "HighResolutionIconUrl",
                     "SupportUrl", "AppDomains", "Hosts", "Requirements", "DefaultSettings", "Permissions", "VersionOverrides"]
    assert root.find("o:Id", NS).text == addin._id()
    assert ET.fromstring(addin.manifest()).find("o:Id", NS).text == root.find("o:Id", NS).text
    assert root.find("o:DefaultSettings/o:SourceLocation", NS).get("DefaultValue") == f"{config.PUBLIC_URL}/excel-addin/taskpane.html"
    urls = {u.get("id"): u.get("DefaultValue") for u in root.iter("{%s}Url" % NS["bt"])}
    assert urls["Functions.Metadata.Url"] == f"{config.PUBLIC_URL}/excel-addin/functions.json"
    assert urls["Functions.Script.Url"] == f"{config.PUBLIC_URL}/static/excel-addin/addin.js"
    strings = {s.get("id"): s.get("DefaultValue") for s in root.iter("{%s}String" % NS["bt"])}
    assert strings["Functions.Namespace"] == "POLDRIX"
    runtime = root.find(".//v:Runtimes/v:Runtime", NS)
    assert runtime.get("lifetime") == "long" and runtime.get("resid") == "Taskpane.Url"
    ids = {i.get("id") for i in root.iter("{%s}Image" % NS["bt"]) if i.get("id")} | set(urls) | set(strings) | {
        s.get("id") for s in root.iter("{%s}String" % NS["bt"])}
    used = {e.get("resid") for e in root.iter() if e.get("resid")}
    assert used <= ids, used - ids                                     # (every resid is a resource)
    domains = [d.text for d in root.iter("{%s}AppDomain" % NS["o"])]
    assert config.PUBLIC_URL in domains and addin._origin(config.REALM) in domains


def test_the_functions_and_the_panel(client):
    r = client.get("/excel-addin/functions.json", headers={"Origin": "https://excel.officeapps.live.com"})
    f = r.json()["functions"][0]
    assert r.json()["allowCustomDataForDataTypeAny"] is True                 # (MEASURE answers a number in its measure's format)
    assert f["id"] == "MEASURE" and [p["name"] for p in f["parameters"]] == ["model", "measure", "filters"] and f["parameters"][2]["repeating"]
    # (Excel on the web reads it from its own pages: without this the add-in never started there, Office.onReady waited)
    assert r.headers["access-control-allow-origin"] == "*" and "helpUrl" not in f
    r = client.get("/excel-addin/taskpane.html")
    csp = r.headers["content-security-policy"]
    assert r.status_code == 200 and csp.startswith("frame-ancestors 'self' ") and "https://*.officeapps.live.com" in csp
    assert addin.OFFICE_JS in r.text and "/static/excel-addin/addin.js?v=" in r.text
    r = client.get("/excel-addin/manifest.xml", params={"download": 1})
    assert r.headers["content-disposition"].endswith('"poldrix-excel-addin.xml"') and ET.fromstring(r.text) is not None


def test_sign_in_makes_a_token_for_the_add_in_and_hands_it_over_once(client, monkeypatch):
    r = client.post("/excel-addin/connect")
    assert r.status_code == 303 and r.headers["location"].startswith(config.REALM + "/auth?")
    state, days, label, then = r.cookies.get(auth.PAT_COOKIE).strip('"').split("|")
    assert days == "90" and base64.urlsafe_b64decode(label).decode() == "Excel add-in" and then == "excel-addin"
    seen = {}

    async def made(request, st, d, lab, th=""):
        seen.update(days=d, label=lab, then=th)
        return auth.RedirectResponse(auth.TOKEN_THEN.get(th, "/tokens") + "?created=x")
    monkeypatch.setattr(auth, "_token_callback", made)
    from starlette.requests import Request
    req = Request({"type": "http", "method": "GET", "path": "/callback", "query_string": f"state={state}&code=c".encode(),
                   "headers": [(b"cookie", f"{auth.PAT_COOKIE}={state}|{days}|{label}|{then}".encode())]})
    import asyncio
    out = asyncio.run(auth.callback(req))
    assert seen["then"] == "excel-addin" and out.headers["location"] == "/excel-addin/connected?created=x"
    req = Request({"type": "http", "method": "GET", "path": "/callback", "query_string": f"state={state}&code=c".encode(),
                   "headers": [(b"cookie", f"{auth.PAT_COOKIE}={state}|{days}|{label}".encode())]})
    assert asyncio.run(auth.callback(req)).headers["location"] == "/tokens?created=x"      # (the tokens page's own, as before)
    db.init(); tokens.init()
    db.x("delete from tokens where id='xladdin001'")
    db.x("insert into tokens values (?,?,?,?,?,?,?,?,?,?,?)", "xladdin001", "h", A.sub, "ann", "Ann", "Excel add-in", crypto.seal("r"), time.time(), None,
         time.time() + 86400, crypto.seal(GOOD))
    try:
        r = client.get("/excel-addin/connected", params={"created": "xladdin001"})
        assert r.headers["cache-control"] == "no-store" and "messageParent" in r.text and addin.OFFICE_JS in r.text
        assert json.loads(r.text.split('id="xl-token">')[1].split("</script>")[0])["token"] == GOOD
        r = client.get("/excel-addin/connected", params={"created": "xladdin001"})
        assert GOOD not in r.text and "already handed over" in r.text
    finally:
        db.x("delete from tokens where id='xladdin001'")


def test_the_catalog_and_a_model_take_the_add_ins_token(client, monkeypatch):
    from app import mcp_server as M, semantic, services as svc
    from app.web import semantic as web
    assert client.get("/excel-addin/api/catalog").status_code == 401
    assert client.get("/excel-addin/api/catalog", headers={"Authorization": "Bearer nope"}).status_code == 401

    async def search(q=""):
        assert M.me() is A
        return {"tables": [{"workspace": "Sales", "lakehouse": "sales", "schema": "gold_core", "name": "order lines", "kind": "table"}], "count": 1}

    async def mine(user):
        return [{"project-id": "0000aaaa-0000-0000-0000-000000000001", "project-name": "Sales"}]
    models = [{"id": 3, "name": "sm_sales", "definition": {"tables": [], "measures": [{"name": "revenue"}], "views": [{"name": "by_region"}], "description": "Sales"}},
              {"id": 4, "name": "sm_stock", "definition": {"tables": [], "measures": [{"name": "units"}]}}]
    monkeypatch.setattr(M, "search_catalog", search)
    monkeypatch.setattr(svc, "my_workspaces", mine)
    monkeypatch.setattr(semantic, "list_for", lambda pid, shared=False: models)
    monkeypatch.setattr(addin, "_products", lambda q, mine: ([], {}))
    h = {"Authorization": "Bearer " + GOOD}
    r = client.get("/excel-addin/api/catalog", params={"q": "revenue"}, headers=h).json()
    t = r["tables"][0]
    assert t["feed"] == f"{config.PUBLIC_URL}/odata/lakehouses/sales/gold_core/" and t["set"] == "order_lines"
    assert [m["name"] for m in r["models"]] == ["sm_sales"] and r["models"][0]["views"] == ["by_region"] and r["user"]["name"] == "Ann"

    async def access(user, pid):
        return (pid == "0000aaaa-0000-0000-0000-000000000001", True)

    async def columns(user, d):
        return {"s": {"region": "varchar"}}
    from app import nbstore
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(semantic, "columns", columns)
    monkeypatch.setattr(web, "_excel", lambda pid, x, cols: {"base": "https://p/odata/models/w/sm_sales/", "views": ["by_region"], "measures": ["revenue"],
                                                             "fields": [("s.region", "s")], "times": [("ytd", "Year to date")]})
    r = client.get("/excel-addin/api/model", params={"workspace": "0000aaaa-0000-0000-0000-000000000001", "id": 3}, headers=h).json()
    assert r == {"name": "sm_sales", "feed": "https://p/odata/models/w/sm_sales/", "views": ["by_region"], "measures": ["revenue"], "fields": ["s.region"], "times": ["ytd"]}
    assert client.get("/excel-addin/api/model", params={"workspace": "0000aaaa-0000-0000-0000-000000000002", "id": 3}, headers=h).status_code == 404
    assert client.get("/excel-addin/api/model", params={"workspace": "0000aaaa-0000-0000-0000-000000000001", "id": 9}, headers=h).status_code == 404


def test_the_catalog_lists_data_products_first_with_their_badges_and_a_subscribers_views_and_model(client, monkeypatch):
    from app import mcp_server as M, products as pr, productsubs as ps, productwarranty as pw, semantic, services as svc
    W = "0000aaaa-0000-0000-0000-000000000001"

    async def search(q=""):
        return {"tables": [], "count": 0}

    async def mine(user):
        return [{"project-id": W, "project-name": "Finance"}]
    v = {"version": "1.1.0", "description": "Receivables and cash", "tables": [{"table": "ar_ageing"}], "model": {"name": "financial_position"}}
    found = [{"id": 7, "name": "Financial position", "slug": "financial_position", "owner_name": "Grace", "version": v, "domain": {"name": "Finance"}},
             {"id": 8, "name": "Stock", "slug": "stock", "owner_name": "", "version": {**v, "model": None}, "domain": None}]
    monkeypatch.setattr(M, "search_catalog", search)
    monkeypatch.setattr(svc, "my_workspaces", mine)
    monkeypatch.setattr(pr, "search", lambda q: found)
    monkeypatch.setattr(pr, "cert", lambda p: {"state": "certified", "who": "Elena", "until": "2027-06-30", "expired": False} if p["id"] == 7
                        else {"state": "", "who": "", "until": "", "expired": False})
    monkeypatch.setattr(pw, "shown", lambda p: {"state": "kept", "label": "Warranty kept"})
    monkeypatch.setattr(ps, "of_workspaces", lambda pids, statuses: [{"id": 5, "product_id": 7, "to_pid": W, "lakehouse": "finance", "major": 1, "minor": 1}])
    monkeypatch.setattr(ps, "version_of", lambda p, a, b: v)
    monkeypatch.setattr(addin, "_model_copy", lambda sid: {"id": 11, "name": "financial_position_v1_1"} if sid == 5 else None)
    monkeypatch.setattr(semantic, "list_for", lambda pid, shared=False: [{"id": 11, "name": "financial_position_v1_1", "product_sub_id": 5, "definition": {"measures": []}}])
    r = client.get("/excel-addin/api/catalog", headers={"Authorization": "Bearer " + GOOD}).json()
    a, b = r["products"]
    assert (a["name"], b["name"]) == ("Financial position", "Stock")             # (the one a workspace subscribes to first)
    assert a["certified"] == {"state": "certified", "by": "Elena", "until": "2027-06-30"} and a["warranty"] == "Warranty kept" and a["owner"] == "Grace"
    assert a["subscription"] == {"workspace": "Finance", "version": "1.1"} and a["model"]["name"] == "financial_position_v1_1"
    view = a["views"][0]
    assert view["name"] == "ar_ageing__v1_1" and view["schema"] == "product_financial_position" and view["lakehouse"] == "finance"
    assert view["feed"] == f"{config.PUBLIC_URL}/odata/lakehouses/finance/product_financial_position/" and view["set"] == "ar_ageing__v1_1"
    assert b["certified"] is None and "subscription" not in b and b["tables"] == ["ar_ageing"] and b["studio"].endswith("/products/8")
    assert r["models"][0]["product"] == "Financial position"


def test_sign_out_revokes_the_add_ins_token(client, monkeypatch):
    gone = []

    async def revoke(tid, sub):
        gone.append((tid, sub))
    monkeypatch.setattr(tokens, "revoke", revoke)
    r = client.post("/excel-addin/api/signout", headers={"Authorization": "Bearer " + GOOD})
    assert r.json() == {"signed_out": True} and gone == [("abcdefghij", A.sub)]


def _addin_js(expr: str):
    """Evaluate `expr` against the add-in's script (window.poldrixAddin as `A`) in node, with what a browser gives it."""
    import shutil
    import subprocess
    from pathlib import Path
    node = shutil.which("node")
    if not node:
        pytest.skip("no node here (scripts/check.sh has it)")
    script = (Path(addin.__file__).parent / "static" / "excel-addin" / "addin.js").read_text()
    prog = ("const vm = require('vm'); const ctx = {window: {}, location: {origin: 'https://studio.test'}, "
            "localStorage: {getItem: () => null}, console}; vm.createContext(ctx); "
            f"vm.runInContext({json.dumps(script)}, ctx); ctx.A = ctx.window.poldrixAddin; "
            f"process.stdout.write(JSON.stringify(vm.runInContext({json.dumps(expr)}, ctx)));")
    r = subprocess.run([node, "-e", prog], capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout)


def test_a_refreshed_table_that_grew_checks_the_cells_below_and_beside_it():
    """Refresh writes only where the table was, or into cells that are empty: these are the blocks it must find empty."""
    assert _addin_js("A.grownInto(11, 3, 21, 3)") == [[11, 0, 10, 3]]                    # (10 more rows: the 10 under it)
    assert _addin_js("A.grownInto(11, 3, 11, 5)") == [[0, 3, 11, 2]]                     # (2 more columns: beside it)
    assert _addin_js("A.grownInto(11, 3, 21, 5)") == [[11, 0, 10, 5], [0, 3, 11, 2]]
    assert _addin_js("A.grownInto(11, 3, 6, 2)") == []                                   # (smaller: only its own cells)


def test_the_measure_formula_doubles_quotes():
    assert _addin_js('A.measureFormula(\'Sales "EU"/Revenue\', "total", "")') == '=POLDRIX.MEASURE("Sales ""EU""/Revenue", "total")'
    assert _addin_js('A.measureFormula("Sales/Revenue", "total@py", "region")') == '=POLDRIX.MEASURE("Sales/Revenue", "total@py", "region=…")'

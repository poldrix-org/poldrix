"""The Poldrix add-in for Excel (Office.js; docs/excel.md, "The Poldrix add-in for Excel").

Studio serves all of it, so it needs nothing hosted elsewhere and follows the installation's address:

    /excel-addin                        Studio's page: what it is, the manifest to install
    /excel-addin/manifest.xml           the add-in's manifest (Excel on the web, Windows, Mac; Microsoft 365 admin center)
    /excel-addin/taskpane.html          the side panel, which also runs POLDRIX.MEASURE (a shared runtime)
    /excel-addin/functions.json         the custom functions' metadata
    /excel-addin/connect, /connected    sign-in, in Office's dialog: a personal access token labelled "Excel add-in", made
                                        through Keycloak as on the tokens page and handed to the panel (revoke it there)
    /excel-addin/api/catalog?q=         data products, tables and semantic models the person can see, with their feeds (token)
    /excel-addin/api/model              one model's measures and fields (token)
    /excel-addin/api/signout            revokes the add-in's token (token)

The panel reads rows through the OData feed (odata.py: downloads switch, private data policy, audit log), table details
through the REST tools (get_table_governance, explain_access), and POLDRIX.MEASURE through query_semantic_model.
"""
import json
import re
import urllib.parse
import uuid
from xml.sax.saxutils import escape

from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response

from . import config
from .auth import User, current_user

router = APIRouter()
LABEL = "Excel add-in"
DAYS = 90
# Excel on the web shows the panel in a frame of its own pages: these may frame it (Microsoft's list for add-ins).
OFFICE_FRAMERS = ("https://*.officeapps.live.com https://*.office.com https://*.office365.com https://*.microsoft365.com "
                  "https://*.cloud.microsoft https://*.sharepoint.com https://*.officeppe.com https://*.live.com")
OFFICE_JS = "https://appsforoffice.microsoft.com/lib/1/hosted/office.js"


def _id() -> str:
    """The add-in's id: one per installation (from its address), the same every time the manifest is made."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, config.PUBLIC_URL + "/excel-addin"))


def _origin(url: str) -> str:
    p = urllib.parse.urlsplit(url)
    return f"{p.scheme}://{p.netloc}"


def manifest() -> str:
    base = config.PUBLIC_URL
    sso = _origin(config.REALM)
    domains = "".join(f"<AppDomain>{escape(d)}</AppDomain>" for d in dict.fromkeys([base, sso]))
    icon = lambda n: f"{base}/static/excel-addin/icon-{n}.png"           # noqa: E731
    icons = "".join(f'<bt:Image size="{n}" resid="Icon.{n}"/>' for n in (16, 32, 80))
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<OfficeApp xmlns="http://schemas.microsoft.com/office/appforoffice/1.1" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
           xmlns:bt="http://schemas.microsoft.com/office/officeappbasictypes/1.0" xmlns:ov="http://schemas.microsoft.com/office/taskpaneappversionoverrides"
           xsi:type="TaskPaneApp">
  <Id>{_id()}</Id>
  <Version>1.0.0.0</Version>
  <ProviderName>Poldrix</ProviderName>
  <DefaultLocale>en-US</DefaultLocale>
  <DisplayName DefaultValue="Poldrix"/>
  <Description DefaultValue="Your Poldrix tables and semantic models in Excel, as you: insert them as ranges that refresh, and POLDRIX.MEASURE formulas."/>
  <IconUrl DefaultValue="{icon(32)}"/>
  <HighResolutionIconUrl DefaultValue="{icon(64)}"/>
  <SupportUrl DefaultValue="{base}/excel-addin"/>
  <AppDomains>{domains}</AppDomains>
  <Hosts><Host Name="Workbook"/></Hosts>
  <Requirements><Sets DefaultMinVersion="1.1"><Set Name="SharedRuntime" MinVersion="1.1"/></Sets></Requirements>
  <DefaultSettings><SourceLocation DefaultValue="{base}/excel-addin/taskpane.html"/></DefaultSettings>
  <Permissions>ReadWriteDocument</Permissions>
  <VersionOverrides xmlns="http://schemas.microsoft.com/office/taskpaneappversionoverrides" xsi:type="VersionOverridesV1_0">
    <Hosts>
      <Host xsi:type="Workbook">
        <Runtimes>
          <Runtime resid="Taskpane.Url" lifetime="long"/>
        </Runtimes>
        <AllFormFactors>
          <ExtensionPoint xsi:type="CustomFunctions">
            <Script><SourceLocation resid="Functions.Script.Url"/></Script>
            <Page><SourceLocation resid="Taskpane.Url"/></Page>
            <Metadata><SourceLocation resid="Functions.Metadata.Url"/></Metadata>
            <Namespace resid="Functions.Namespace"/>
          </ExtensionPoint>
        </AllFormFactors>
        <DesktopFormFactor>
          <GetStarted>
            <Title resid="GetStarted.Title"/>
            <Description resid="GetStarted.Description"/>
            <LearnMoreUrl resid="Help.Url"/>
          </GetStarted>
          <FunctionFile resid="Taskpane.Url"/>
          <ExtensionPoint xsi:type="PrimaryCommandSurface">
            <OfficeTab id="TabData">
              <Group id="Poldrix.Group">
                <Label resid="Group.Label"/>
                <Icon>{icons}</Icon>
                <Control xsi:type="Button" id="Poldrix.Open">
                  <Label resid="Button.Label"/>
                  <Supertip><Title resid="Button.Label"/><Description resid="Button.Tooltip"/></Supertip>
                  <Icon>{icons}</Icon>
                  <Action xsi:type="ShowTaskpane"><TaskpaneId>Poldrix.Panel</TaskpaneId><SourceLocation resid="Taskpane.Url"/></Action>
                </Control>
              </Group>
            </OfficeTab>
          </ExtensionPoint>
        </DesktopFormFactor>
      </Host>
    </Hosts>
    <Resources>
      <bt:Images>{"".join(f'<bt:Image id="Icon.{n}" DefaultValue="{icon(n)}"/>' for n in (16, 32, 80))}</bt:Images>
      <bt:Urls>
        <bt:Url id="Taskpane.Url" DefaultValue="{base}/excel-addin/taskpane.html"/>
        <bt:Url id="Functions.Script.Url" DefaultValue="{base}/static/excel-addin/addin.js"/>
        <bt:Url id="Functions.Metadata.Url" DefaultValue="{base}/excel-addin/functions.json"/>
        <bt:Url id="Help.Url" DefaultValue="{base}/excel-addin"/>
      </bt:Urls>
      <bt:ShortStrings>
        <bt:String id="Functions.Namespace" DefaultValue="POLDRIX"/>
        <bt:String id="GetStarted.Title" DefaultValue="Poldrix is ready"/>
        <bt:String id="Group.Label" DefaultValue="Poldrix"/>
        <bt:String id="Button.Label" DefaultValue="Poldrix"/>
      </bt:ShortStrings>
      <bt:LongStrings>
        <bt:String id="GetStarted.Description" DefaultValue="Data › Poldrix opens the panel: sign in, find a table or a model, insert it."/>
        <bt:String id="Button.Tooltip" DefaultValue="Find Poldrix tables and semantic models and insert them as ranges that refresh."/>
      </bt:LongStrings>
    </Resources>
  </VersionOverrides>
</OfficeApp>
"""


FUNCTIONS = {"allowCustomDataForDataTypeAny": True, "functions": [{          # (data types: MEASURE answers a number in its measure's format)
    "id": "MEASURE", "name": "MEASURE",
    "description": "A measure of a Poldrix semantic model, worked out by Poldrix as you, filtered: POLDRIX.MEASURE(\"Sales/sm_sales\", \"revenue\", \"customers.region=West\")",
    "result": {"type": "any", "dimensionality": "scalar"},
    "parameters": [
        {"name": "model", "description": "The model: \"<workspace>/<model>\", or its name alone when it's the only one by that name you can see", "type": "string", "dimensionality": "scalar"},
        {"name": "measure", "description": "The measure's name (revenue@ytd for year to date, when the model has a time)", "type": "string", "dimensionality": "scalar"},
        {"name": "filters", "description": "Filters like customers.region=West, month>=2026-01-01, region<>North", "type": "any", "dimensionality": "scalar",
         "optional": True, "repeating": True},
    ],
}]}


def _framed(body: str, media_type: str = "text/html; charset=utf-8") -> Response:
    """A page Office may frame (Excel on the web), never cached (it carries the add-in's version)."""
    return Response(body, media_type=media_type, headers={
        "Content-Security-Policy": f"frame-ancestors 'self' {OFFICE_FRAMERS}", "Cache-Control": "no-cache"})


@router.get("/excel-addin/manifest.xml")
async def manifest_xml(download: int = 0):
    return Response(manifest(), media_type="application/xml",
                    headers={"Content-Disposition": 'attachment; filename="poldrix-excel-addin.xml"'} if download else {})


@router.get("/excel-addin/functions.json")
async def functions_json():
    # Excel on the web reads it from its own pages (a cross-origin fetch): without this header the browser hides it, Excel
    # retries for ever and the add-in never starts (Office.onReady waits on its functions). It's the same for everyone.
    r = _framed(json.dumps(FUNCTIONS), "application/json")
    r.headers["Access-Control-Allow-Origin"] = "*"
    return r


@router.get("/excel-addin/taskpane.html")
async def taskpane(request: Request):
    from .web.common import tpl
    t = tpl.get_template("excel_addin_panel.html")
    return _framed(t.render(request=request, office_js=OFFICE_JS, studio=config.PUBLIC_URL))


@router.get("/excel-addin", response_class=HTMLResponse)
async def addin_page(request: Request, user: User = Depends(current_user)):
    from .web.common import page
    return await page(request, "excel_addin.html", user, manifest=f"{config.PUBLIC_URL}/excel-addin/manifest.xml", label=LABEL, days=DAYS)


@router.get("/excel-addin/connect", response_class=HTMLResponse)
async def connect_page(request: Request, error: str = "", user: User = Depends(current_user)):
    from .web.common import tpl
    return tpl.TemplateResponse(request, "excel_addin_connect.html", {"user": user, "label": LABEL, "days": DAYS, "error": error,
                                                                     "office_js": OFFICE_JS, "token": None})


@router.post("/excel-addin/connect")
async def connect(request: Request, user: User = Depends(current_user)):
    from . import auth
    auth.require_recent_auth(user, auth.TOKEN_SIGN_IN_AGE)      # (a token for Excel: a sign-in within a day, like any)
    return auth.token_redirect(request, LABEL, DAYS, then="excel-addin", sid=user.sid)


@router.get("/excel-addin/connected", response_class=HTMLResponse)
async def connected(request: Request, created: str = "", error: str = "", user: User = Depends(current_user)):
    """The new token, once, to the panel (Office.context.ui.messageParent): this page is the dialog's last."""
    from . import tokens
    from .web.common import tpl
    token = tokens.reveal_once(created, user.sub) if created else None
    r = tpl.TemplateResponse(request, "excel_addin_connect.html", {
        "user": user, "label": LABEL, "days": DAYS, "office_js": OFFICE_JS, "token": token,
        "error": error or ("" if token else "The token was already handed over, or not made: try again.")})
    r.headers["Cache-Control"] = "no-store"
    return r


# ── the panel's own calls (the add-in's token) ─────────────────────────
async def _person(request: Request):
    from . import odata
    try:
        return await odata.person(request)
    except odata.Problem as p:
        raise _Refused(p.status, p.message) from None


class _Refused(Exception):
    def __init__(self, status: int, message: str):
        self.status, self.message = status, message


def _json(fn):
    async def run(request: Request, **kw):
        try:
            return JSONResponse(await fn(request, **kw), headers={"Cache-Control": "no-store"})
        except _Refused as e:
            return JSONResponse({"error": e.message}, status_code=e.status)
    run.__name__ = fn.__name__
    return run


def _feed_of(lakehouse: str, schema: str, name: str) -> dict:
    from . import odata
    return {"feed": f"{config.PUBLIC_URL}/odata/lakehouses/{lakehouse}/{schema}/", "set": odata.ident(name, set())}


def _model_copy(sub_id: int) -> dict | None:
    """A subscription's copy of its product's model in the subscribing workspace: {"id", "name"}."""
    from . import db
    r = db.q("select id, name from semantic_models where product_sub_id=?", sub_id)
    return {"id": r[0]["id"], "name": r[0]["name"]} if r else None


def _products(q: str, mine: dict) -> tuple[list[dict], dict]:
    """Published data products matching q, as the add-in shows them: domain, owner, certification, warranty, version; and,
    where one of the person's workspaces subscribes, its views (to insert) and its copy of the product's model (to ask).
    Also {subscription id: product name}, to mark the models that are a product's."""
    from . import products as pr, productsubs as ps, productwarranty as pw
    subs = {}
    for s in ps.of_workspaces(mine, ("active",)):
        subs.setdefault(s["product_id"], s)
    out, of_sub = [], {}
    for p in pr.search(q):
        v = p["version"]
        c = pr.cert(p)
        o = {"id": p["id"], "name": p["name"], "domain": (p["domain"] or {}).get("name"), "owner": p["owner_name"],
             "version": v["version"], "description": (v["description"] or "")[:400],
             "certified": ({"state": "certification ran out" if c["expired"] else "certified", "by": c["who"], "until": c["until"]}
                           if c["state"] == "certified" else {"state": c["state"]} if c["state"] else None),
             "warranty": pw.shown(p)["label"], "warranty_state": pw.shown(p)["state"], "tables": [t["table"] for t in v["tables"]],
             "has_model": bool(v.get("model")), "studio": f"{config.PUBLIC_URL}/products/{p['id']}"}
        s = subs.get(p["id"])
        if s:
            sv = ps.version_of(p, s["major"], s["minor"])
            schema = pr.view_schema(p)
            o["subscription"] = {"workspace": mine.get(s["to_pid"], ""), "version": f"{s['major']}.{s['minor']}"}
            o["views"] = [{"name": pr.view_name(t["table"], s["major"], s["minor"]), "table": t["table"], "lakehouse": s["lakehouse"],
                           "schema": schema, "workspace": mine.get(s["to_pid"], ""), "owner": p["owner_name"],
                           "endorsement": (o["certified"] or {}).get("state"),
                           **_feed_of(s["lakehouse"], schema, pr.view_name(t["table"], s["major"], s["minor"]))} for t in sv["tables"]]
            if m := _model_copy(s["id"]):
                o["model"] = {"workspace": mine.get(s["to_pid"], ""), "pid": s["to_pid"], **m}
            of_sub[s["id"]] = p["name"]
        out.append(o)
    out.sort(key=lambda o: (not o.get("subscription"), not (o["certified"] or {}).get("state") == "certified", o["name"].lower()))
    return out, of_sub


@router.get("/excel-addin/api/catalog")
async def catalog(request: Request, q: str = ""):
    async def go(request):
        from . import mcp_server as M, semantic, services as svc
        user = await _person(request)
        with M.acting_as(user):
            tables = (await M.search_catalog(q[:200]))["tables"][:200]
        for t in tables:
            t.update(_feed_of(t["lakehouse"], t["schema"], t["name"]))
        words = q.lower().split()
        mine = await svc.my_workspaces(user)
        prods, of_sub = _products(q[:200], {w["project-id"]: w["project-name"] for w in mine})
        models = []
        for w in mine:
            for x in semantic.list_for(w["project-id"], shared=True):
                d = x["definition"]
                text = f"{w['project-name']} {x['name']} {d.get('description') or ''} " + " ".join(m["name"] for m in d.get("measures") or [])
                if all(k in text.lower() for k in words):
                    models.append({"workspace": w["project-name"], "pid": w["project-id"], "id": x["id"], "name": x["name"],
                                   "description": (d.get("description") or "")[:300], "measures": [m["name"] for m in d.get("measures") or []],
                                   "views": [v["name"] for v in d.get("views") or []],
                                   **({"product": of_sub[x["product_sub_id"]]} if x.get("product_sub_id") in of_sub else {})})
        return {"products": prods[:100], "tables": tables, "models": models[:100], "user": {"name": user.name, "username": user.username}}
    return await _json(go)(request)


@router.get("/excel-addin/api/model")
async def model(request: Request, workspace: str, id: int):
    async def go(request):
        from . import nbstore, semantic
        from .web.semantic import _excel
        user = await _person(request)
        if not re.fullmatch(r"[0-9a-f-]{36}", workspace) or not (await nbstore.access(user, workspace))[0]:
            raise _Refused(404, "no workspace with that id that you can see")
        x = next((m for m in semantic.list_for(workspace, shared=True) if m["id"] == id), None)
        if not x:
            raise _Refused(404, "no such semantic model there")
        cols = await semantic.columns(user, x["definition"])
        e = _excel(workspace, x, cols)
        return {"name": x["name"], "feed": e["base"], "views": e["views"], "measures": e["measures"],
                "fields": [f for f, _ in e["fields"]], "times": [k for k, _ in e["times"]]}
    return await _json(go)(request)


@router.post("/excel-addin/api/signout")
async def signout(request: Request):
    async def go(request):
        from . import tokens
        user = await _person(request)
        auth = request.headers.get("authorization", "")
        m = tokens.TOKEN_RE.match(auth.split(" ", 1)[-1].strip()) if auth.lower().startswith("bearer ") else None
        if m:
            await tokens.revoke(m[1], user.sub)
        return {"signed_out": bool(m)}
    return await _json(go)(request)

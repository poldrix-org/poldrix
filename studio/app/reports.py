"""Superset, called *as the signed-in person* (their Studio token as a bearer token;
Superset signs them in as the same account a browser login would use). Superset and
Trino/OPA decide what they may see; Studio only remembers which dashboards and
datasets belong to which workspace."""
import json
import re
import secrets
import time

import httpx

from . import background, config, db
from .auth import User
from .services import ApiError

SUPERSET = config.SUPERSET_URL
DATABASE_NAME = "Lakehouses"


class OAuth2Needed(Exception):
    """Superset needs this person to authorize the Lakehouses database once."""

    def __init__(self, url):
        self.url = url


async def authorize_url(user: User, dash_id: int) -> str | None:
    """Where this person authorizes Superset first (once), when a report's chart can't run as them yet; None: it can.
    A subscription renders the report as its subscriber, so ask before it's saved, not at its first run."""
    def find(x):                                           # (Superset may answer 200 with the error in the chart's result)
        if isinstance(x, dict):
            if x.get("error_type") == "OAUTH2_REDIRECT":
                return (x.get("extra") or {}).get("url") or ""
            return next((u for u in map(find, x.values()) if u is not None), None)
        if isinstance(x, list):
            return next((u for u in map(find, x) if u is not None), None)
        return None
    try:
        async with Superset(user) as sc:
            got = await sc.call("GET", f"/api/v1/dashboard/{dash_id}/charts")
            ds = next((str((c.get("form_data") or {}).get("datasource") or "") for c in (got or {}).get("result", [])
                       if "__" in str((c.get("form_data") or {}).get("datasource") or "")), "")
            if ds:                                          # (one row of a count on the first chart's dataset, as them)
                d_id, d_type = ds.split("__", 1)
                body = {"datasource": {"id": int(d_id), "type": d_type}, "force": False, "result_format": "json", "result_type": "full",
                        "queries": [{"columns": [], "metrics": ["count"], "row_limit": 1}]}
                if sc._csrf is None:
                    t = await sc.h.get("/api/v1/security/csrf_token/")
                    sc._csrf = t.json()["result"]
                r = await sc.h.post("/api/v1/chart/data", json=body, headers={"X-CSRFToken": sc._csrf})
                try:
                    url = find(r.json())
                except ValueError:
                    url = None
                if url is not None:
                    return url or f"{SUPERSET}/"
    except OAuth2Needed as e:
        return e.url
    except (ApiError, ValueError, KeyError, httpx.HTTPError):   # (a chart that fails, or Superset answering oddly, is the
        pass                                                  #  report's own matter: its run says so; not a 500 here)
    return None


def monthly_tooltip(params: dict) -> dict:
    """A monthly chart's tooltip names the month: Superset's smart dates show only the year for a January ("2020", not
    "Jan 2020"). A tooltip format given in the params wins."""
    if params.get("time_grain_sqla") == "P1M" and not params.get("tooltip_time_format"):
        return {**params, "tooltip_time_format": "%b %Y"}
    return params


class Superset:
    def __init__(self, user: User):
        self.user = user
        self.h = httpx.AsyncClient(base_url=SUPERSET, timeout=60, headers={
            "Authorization": f"Bearer {user.token}", "Referer": f"{SUPERSET}/"})
        self._csrf = None

    async def __aenter__(self):
        await sync_person(self.user)          # their workspace roles, before acting as them
        return self

    async def __aexit__(self, *exc):
        await self.h.aclose()

    # Superset runs the person's queries with the token Studio sends (superset_config.py: no authorization of the
    # Lakehouses database in a browser first), so it has to last for the query: renewed when it's about to run out.
    async def _fresh(self):
        from .services import keep_fresh
        await keep_fresh(self.user)
        self.h.headers["Authorization"] = f"Bearer {self.user.token}"

    async def _renewed(self) -> bool:
        from . import auth
        try:
            tok = await auth.renewed(self.user)
        except Exception:                                      # noqa: BLE001 — (then the refusal stands)
            return False
        if tok:
            self.h.headers["Authorization"] = f"Bearer {tok}"
        return bool(tok)

    async def call(self, method, path, _again=False, **kw):
        await self._fresh()
        headers = {}
        if method != "GET":
            if self._csrf is None:                    # CSRF token bound to this session
                r = await self.h.get("/api/v1/security/csrf_token/")
                r.raise_for_status()
                self._csrf = r.json()["result"]
            headers["X-CSRFToken"] = self._csrf
        r = await self.h.request(method, path, headers=headers, **kw)
        if r.status_code >= 400:
            try:
                j = r.json()
            except Exception:
                j = {}
            for e in j.get("errors") or []:
                if e.get("error_type") == "OAUTH2_REDIRECT":
                    if not _again and await self._renewed():     # (Trino refused the token: it ran out)
                        return await self.call(method, path, _again=True, **kw)
                    raise OAuth2Needed(e["extra"]["url"])
            if r.status_code == 404:
                return None
            msg = j.get("message") or (j.get("errors") or [{}])[0].get("message") or r.text[:200]
            raise ApiError(f"Superset {method} {path}: {r.status_code} {msg}")
        return r.json() if r.content else None

    async def database_id(self) -> int:
        q = "(filters:!((col:database_name,opr:eq,value:'%s')))" % DATABASE_NAME
        res = (await self.call("GET", "/api/v1/database/", params={"q": q}))["result"]
        if not res:
            raise ApiError("Superset has no 'Lakehouses' database (is the reports service up?)")
        return res[0]["id"]

    async def dashboard(self, dash_id: int):
        r = await self.call("GET", f"/api/v1/dashboard/{dash_id}")
        return r["result"] if r else None

    async def set_refresh(self, dash_id: int, seconds: int):
        """Auto-refresh (Fabric real-time dashboards refresh themselves); 0 = off."""
        import json
        d = await self.dashboard(dash_id)
        if d is None:
            from .services import ApiError
            raise ApiError("Superset doesn't show you this report (it may be gone).")
        meta = json.loads(d.get("json_metadata") or "{}")
        meta["refresh_frequency"] = int(seconds)
        await self.call("PUT", f"/api/v1/dashboard/{dash_id}", json={"json_metadata": json.dumps(meta)})

    async def place_charts(self, dash_id: int):
        """Charts added through the API aren't in the dashboard's layout, and Superset then gives
        each one a row of its own. Put every unplaced chart next to the last one, three to a row
        (width 4 of 12), the way Power BI fills a page; drop layout entries of deleted charts."""
        import json
        d = await self.dashboard(dash_id)
        got = await self.charts(dash_id)
        charts = {c["id"]: c["name"] for c in got}
        pos = layout_with(json.loads(d.get("position_json") or "{}"), charts, d.get("dashboard_title") or "",
                          {c["id"] for c in got if is_kpi(c.get("viz_type"))})
        if pos is not None:
            await self.call("PUT", f"/api/v1/dashboard/{dash_id}", json={"position_json": json.dumps(pos)})

    async def move_chart(self, dash_id: int, chart_id: int, row: int, position: int) -> dict:
        """A chart moved to another row of the report's grid (moved())."""
        import json
        await self.place_charts(dash_id)
        d = await self.dashboard(dash_id)
        pos = moved(json.loads(d.get("position_json") or "{}"), chart_id, row, position)
        await self.call("PUT", f"/api/v1/dashboard/{dash_id}", json={"position_json": json.dumps(pos)})
        return pos

    async def resize_chart(self, dash_id: int, chart_id: int, width: int, height: int) -> dict:
        """A chart's size on the report's grid (width 1-12 columns, height in grid units); charts
        that no longer fit its row move to a row of their own just below."""
        import json
        await self.place_charts(dash_id)
        d = await self.dashboard(dash_id)
        pos = resized(json.loads(d.get("position_json") or "{}"), chart_id, width, height)
        await self.call("PUT", f"/api/v1/dashboard/{dash_id}", json={"position_json": json.dumps(pos)})
        return pos

    async def my_dashboards(self) -> list[dict]:
        q = "(order_column:changed_on_delta_humanized,order_direction:desc,page_size:100)"
        return (await self.call("GET", "/api/v1/dashboard/", params={"q": q}))["result"]

    async def create_dashboard(self, title: str) -> int:
        r = await self.call("POST", "/api/v1/dashboard/",
                            json={"dashboard_title": title, "published": True})
        return r["id"]

    async def create_chart(self, name: str, viz_type: str, dataset_id: int, dash_id: int, params: dict) -> int:
        import json
        if is_kpi(viz_type):                     # (the chart's title says what it is: Superset 6's metric name line again makes it scroll)
            params = {"show_metric_name": False, **params}
        params = monthly_tooltip(params)
        r = await self.call("POST", "/api/v1/chart/", json={
            "slice_name": name, "viz_type": viz_type, "datasource_id": dataset_id,
            "datasource_type": "table", "dashboards": [dash_id],
            "params": json.dumps({"viz_type": viz_type, **params}),
            "query_context": json.dumps(query_context(dataset_id, viz_type, params))})
        return r["id"]

    async def charts(self, dash_id: int) -> list[dict]:
        r = await self.call("GET", f"/api/v1/dashboard/{dash_id}/charts")
        return [{"id": c["id"], "name": c.get("slice_name"), "viz_type": (c.get("form_data") or {}).get("viz_type")}
                for c in (r or {}).get("result", [])]

    async def datasets(self, dash_id: int) -> dict[int, str]:
        """{dataset id: lakehouse.schema.table} of the lakehouse tables a dashboard's charts read."""
        r = await self.call("GET", f"/api/v1/dashboard/{dash_id}/datasets")
        return {d.get("id"): d["table_name"] for d in (r or {}).get("result", []) if str(d.get("table_name", "")).count(".") == 2}

    async def forms(self, dash_id: int) -> list[dict]:
        """A dashboard's charts with what each asks (Superset's form_data: its dataset, metrics, columns, filters)."""
        r = await self.call("GET", f"/api/v1/dashboard/{dash_id}/charts")
        return [{"id": c["id"], "name": c.get("slice_name"), "form": c.get("form_data") or {}} for c in (r or {}).get("result", [])]

    async def chart_data(self, chart_id: int) -> dict:
        """Run a chart's query (checks it works) and return a small sample."""
        r = await self.call("GET", f"/api/v1/chart/{chart_id}/data/", params={"format": "json", "type": "full"})
        res = (r or {}).get("result") or [{}]
        return {"rows": res[0].get("rowcount"), "sample": (res[0].get("data") or [])[:5],
                "error": res[0].get("error"), "query": res[0].get("query")}

    async def delete(self, kind: str, obj_id: int):
        await self.call("DELETE", f"/api/v1/{kind}/{obj_id}")

    async def ensure_dataset(self, catalog: str, schema: str, table: str, need=()) -> int:
        """A *virtual* dataset per lakehouse table: Superset allows only one physical dataset
        per (database, schema, table) regardless of catalog, so two lakehouses with the same
        `bronze.orders` would collide. Named "<lakehouse>.<schema>.<table>"."""
        live = catalog.partition(":")            # (LIVE:<workspace id>)
        dbid = await live_database(live[2]) if live[0] == LIVE else await self.database_id()
        name = f"eventhouse.{table}" if live[0] == LIVE else f"{catalog}.{schema}.{table}"
        q = "(filters:!((col:table_name,opr:eq,value:'%s')),page_size:100)" % name.replace("'", "!'")

        async def find():
            return next((d["id"] for d in (await self.call("GET", "/api/v1/dataset/", params={"q": q}))["result"] if d["database"]["id"] == dbid), None)
        if (have := await find()) is not None:
            await self._columns(have, dbid, catalog, need)
            return have
        where = (schema, table) if live[0] == LIVE else (catalog, schema, table)
        ident = ".".join('"' + p.replace('"', '""') + '"' for p in where)
        try:
            r = await self.call("POST", "/api/v1/dataset/", json={
                "database": dbid, **({} if live[0] == LIVE else {"catalog": catalog}), "schema": schema, "table_name": name,
                "sql": f"SELECT * FROM {ident}"})
            return r["id"]
        except ApiError:               # made, but its columns couldn't be read (this person hasn't authorized Superset yet)
            if (have := await find()) is None:
                raise
            await self._columns(have, dbid, catalog)
            return have

    async def _columns(self, dataset_id: int, dbid: int, catalog: str, need=()):
        """A dataset made by a person who hadn't authorized Superset yet has no columns: ask for that
        (OAuth2Needed, which making a dataset doesn't raise itself), then read them. The same when the table has got columns since (`need`)."""
        d = await self.call("GET", f"/api/v1/dataset/{dataset_id}")
        have = {c.get("column_name") for c in (d or {"result": {}})["result"].get("columns") or []}
        if not d or (have and set(need) <= have):
            return
        if catalog.partition(":")[0] != LIVE:
            await self.call("POST", "/api/v1/sqllab/execute/", json={"database_id": dbid, "sql": "SELECT 1", "catalog": catalog, "runAsync": False,
                                                                     "client_id": secrets.token_hex(5)})
        try:
            await self.call("PUT", f"/api/v1/dataset/{dataset_id}/refresh")
        except ApiError:
            pass                       # somebody else's dataset: the chart's own query tells


def _order_by(o) -> list | None:
    """One of a raw table's order_by_cols ('["col", true]': true is ascending) as a query's orderby entry."""
    try:
        col, asc = json.loads(o) if isinstance(o, str) else o
    except (ValueError, TypeError):
        return None
    return [col, bool(asc)] if isinstance(col, (str, dict)) else None


def query_context(dataset_id: int, viz_type: str, params: dict) -> dict:
    """The query a chart runs, as Superset's frontend would build it for the common chart types
    (the UI rebuilds it from the params when it renders; the API and alerts use this one)."""
    raw = params.get("query_mode") == "raw"
    cols: list = []
    if params.get("x_axis"):
        x = {"columnType": "BASE_AXIS", "sqlExpression": params["x_axis"], "label": params["x_axis"],
             "expressionType": "SQL"}
        if params.get("time_grain_sqla"):
            x["timeGrain"] = params["time_grain_sqla"]
        cols.append(x)
    if raw:                         # (a raw table's rows as they are, as Superset's table chart asks: no groupby and no metrics,
        cols += list(params.get("all_columns", []))   #  not even []: that groups by every column, and a sort on another fails)
    else:
        cols += list(params.get("groupby", []))
    spatial = params.get("spatial") or {}
    for k in ("latCol", "lonCol", "geohashCol", "lonlatCol"):      # deck.gl maps
        if spatial.get(k):
            cols.append(spatial[k])
    for k in ("series", "column", "entity"):
        if isinstance(params.get(k), str):
            cols.append(params[k])
    metrics = [] if raw else (params.get("metrics") or ([params["metric"]] if params.get("metric") else []))
    where = " AND ".join(f"({f['sqlExpression']})" for f in params.get("adhoc_filters", [])
                         if f.get("expressionType") == "SQL" and f.get("clause", "WHERE") == "WHERE")
    q = {"columns": cols, "metrics": metrics, "filters": [], "extras": {"where": where, "having": ""},
         "row_limit": int(params.get("row_limit") or 10000), "orderby": []}
    if raw:
        del q["metrics"]
    if metrics and (params.get("order_desc") or not params.get("x_axis")):
        q["orderby"] = [[metrics[0], False]]
    if raw and params.get("order_by_cols"):                       # (a raw table's sort: ['["col", ascending]', ...], as Superset keeps it)
        q["orderby"] = [x for x in (_order_by(o) for o in params["order_by_cols"]) if x]
    return {"datasource": {"id": dataset_id, "type": "table"}, "force": False, "queries": [q],
            "form_data": {"viz_type": viz_type, "datasource": f"{dataset_id}__table", **params},
            "result_format": "json", "result_type": "full"}


SUBQUERY_HINT = ("a chart's filter, metric or column can't contain a subquery (Superset refuses them): put the condition "
                 "in a view and chart that, e.g. a *_latest view (CREATE VIEW ..._latest AS SELECT * FROM t WHERE day = "
                 "(SELECT max(day) FROM t))")
NOT_AGGREGATE_HINT = ("every column the chart shows or sorts by must be grouped or aggregated: for a table of rows as they "
                      "are use query_mode \"raw\" with all_columns and order_by_cols; for an aggregate table add the column "
                      "to groupby or sort by a metric; or sort in a view and chart that")


def _sql_parts(x):
    """The custom SQL a chart's params hold (adhoc filters, SQL metrics, SQL columns), wherever they sit."""
    if isinstance(x, dict):
        if isinstance(x.get("sqlExpression"), str):
            yield x["sqlExpression"]
        for v in x.values():
            yield from _sql_parts(v)
    elif isinstance(x, list):
        for v in x:
            yield from _sql_parts(v)


def subquery_in(params: dict) -> str | None:
    """The first custom SQL of a chart with a subquery in it: Superset refuses those when the chart runs."""
    for e in _sql_parts(params):
        bare = re.sub(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|--[^\n]*", " ", e)     # (not in strings, quoted names or comments)
        if re.search(r"\bselect\b", bare, re.I):
            return e
    return None


def chart_error(err: str) -> str:
    """A chart query's failure, readable: Trino's message without the driver's wrapping, and what to do for the
    known cases."""
    from .services import explain
    m = re.search(r'message="(.*?)(?:", query_id|"\)|$)', err)
    msg = explain(m[1] if m else re.sub(r"^Superset GET /api/v1/chart/\d+/data/: \d+ ", "", err))
    if "cannot contain sub-quer" in err:
        return f"{msg} ({SUBQUERY_HINT})"
    if "EXPRESSION_NOT_AGGREGATE" in err or "must be an aggregate expression or appear in GROUP BY" in err:
        return f"{msg} ({NOT_AGGREGATE_HINT})"
    return msg


# ── workspace associations ──
async def tables_of(user: User, dash_id: int) -> list[str]:
    """The lakehouse tables a dashboard's charts read (its datasets are named <lakehouse>.<schema>.<table>)."""
    from . import nativereports as nr
    if nr.is_native(dash_id):
        return nr.tables_of(dash_id)
    try:
        async with Superset(user) as sc:
            return sorted(set((await sc.datasets(dash_id)).values()))
    except Exception:                                    # noqa: BLE001 — Superset away: no list
        return []


def linked(pid) -> list[dict]:
    return db.q("select * from reports where project_id=? order by title", pid)


def link(pid, dash_id, title, user: User):
    """A dashboard belongs to one workspace: linking it elsewhere would move its access (the
    Superset sync gives it that workspace's role)."""
    from .services import ApiError
    import json
    binned = any(x["dashboard_id"] == dash_id for r in db.q("select payload from recycle where kind='report'") for x in json.loads(r["payload"])["rows"]["reports"])
    if binned:
        raise ApiError("That report is in a recycle bin: restore it there.")
    if db.q("select 1 from reports where dashboard_id=? and project_id!=?", dash_id, pid):
        raise ApiError("That report belongs to another workspace; make a copy there instead.")
    db.x("insert or ignore into reports (project_id, dashboard_id, title, created_by, created_at) "
         "values (?,?,?,?,?)", pid, dash_id, title, user.username, db.now())
    _soon(sync_workspaces([pid]))


def unlink(pid, dash_id):
    db.x("delete from reports where project_id=? and dashboard_id=?", pid, dash_id)
    from . import itemshares
    itemshares.forget_item("report", dash_id)            # (its shares end with it)
    _soon(sync_workspaces([pid]))


def remember_dataset(pid, dataset_id, catalog, schema, table):
    from . import lakefiles                  # (a dataset is one lakehouse table's: it's that workspace's, whoever charts it)
    if catalog == LIVE or lakefiles.project_of(catalog) == pid:
        db.x("insert or ignore into datasets values (?,?,?,?,?)", pid, dataset_id, catalog, schema, table)


async def purge(dashboards: list[int], datasets: list[int]):
    """Delete dashboards (with the charts that are on no other) and datasets (with theirs) for good."""
    from . import nativereports as nr
    native_ids = [d for d in dashboards if nr.is_native(d)]
    superset_ids = [d for d in dashboards if d not in native_ids]
    if native_ids:
        nr.delete_reports(native_ids)
    if (superset_ids or datasets) and not await _sync({"purge": {"dashboards": superset_ids, "datasets": datasets}}):
        raise ApiError("The reports service didn't answer; try again later.")


async def delete_workspace_reports(pid):
    """Workspace deletion: its dashboards, the charts on them or on its datasets, and the
    datasets Studio created for it go too (Superset doesn't cascade these itself)."""
    await purge([r["dashboard_id"] for r in linked(pid)],
                [d["dataset_id"] for d in db.q("select dataset_id from datasets where project_id=? and dataset_id not in "
                                              "(select dataset_id from datasets where project_id != ?)", pid, pid)])
    db.x("delete from reports where project_id=?", pid)
    db.x("delete from datasets where project_id=?", pid)


def go(path: str) -> str:
    """A Superset URL that signs the browser in (SSO) first when needed (see superset_config)."""
    from urllib.parse import quote
    return f"{config.SUPERSET_URL}/poldrix/go?next={quote(path, safe='')}"


# ── Superset roles, kept in step with workspaces ─────────────────────────
# Superset has one role per workspace (poldrix_ws_<id>: its lakehouses + its dashboards); Studio
# knows who belongs where and tells Superset (superset_config.poldrix_internal_sync).
SYNC_URL = "http://superset:8088/poldrix/internal/sync"
_synced: dict[str, float] = {}


def _soon(coro):
    try:
        background.start(coro)
    except RuntimeError:          # no loop (tests, scripts)
        coro.close()


def _pending_table():
    db.x("create table if not exists superset_pending (sub text primary key, what text, at real)")


async def sign_out(sub: str, disabled: bool = False) -> bool:
    """Someone Studio signed out everywhere: Superset takes their workspace roles and Admin away at once (a new sign-in
    gives back what they have then), and a disabled account can't use its Superset session or sign in. When Superset
    doesn't answer, it's kept and sent again every 10 minutes until it does (retry_pending)."""
    return await _tell(sub, "disable" if disabled else "sign_out")


async def enabled_again(sub: str) -> bool:
    return await _tell(sub, "enable")


async def _tell(sub: str, what: str) -> bool:
    payload = {"enable": [sub]} if what == "enable" else {"sign_out": [{"sub": sub, "disable": what == "disable"}]}
    ok = await _sync(payload) if config.SUPERSET_SYNC_SECRET else True
    _pending_table()
    if ok:
        db.x("delete from superset_pending where sub=?", sub)
    else:                                           # (the latest word for that person is the one that counts)
        db.x("insert or replace into superset_pending values (?,?,?)", sub, what, time.time())
    return ok


async def retry_pending() -> int:
    """Sign-outs, disables and enables Superset didn't take yet, sent again; the number that went through."""
    _pending_table()
    n = 0
    for r in db.q("select sub, what from superset_pending"):
        n += await _tell(r["sub"], r["what"])
    return n


async def _sync(payload: dict) -> bool:
    return await _sync_answer(payload) is not None


async def _sync_answer(payload: dict) -> dict | None:
    if not config.SUPERSET_SYNC_SECRET:
        return None
    try:
        async with httpx.AsyncClient(timeout=30) as h:
            r = await h.post(SYNC_URL, json=payload,
                             headers={"Authorization": f"Bearer {config.SUPERSET_SYNC_SECRET}"})
        if r.status_code >= 400:
            print(f"studio: Superset role sync: {r.status_code} {r.text[:200]}", flush=True)
        return r.json() if r.status_code < 400 else None
    except (httpx.HTTPError, ValueError) as e:
        print(f"studio: Superset role sync failed: {e!r}", flush=True)
        return None


# Live reports: charts straight on a workspace's eventhouse, as its read-only user (not through a
# lakehouse), so they're seconds behind at most. In table lists its relations are "~eventhouse.public.x".
LIVE = "~eventhouse"


async def live_database(pid: str) -> int:
    """The Superset database of this workspace's eventhouse (made on first use)."""
    from urllib.parse import quote
    from . import realtime as rt
    from .services import ApiError
    r = rt.info(pid)
    if r is None:
        raise ApiError("Real-time isn't enabled in this workspace.")
    uri = f"postgresql+psycopg2://{r['ro_user']}:{quote(r['ro_password'], safe='')}@{rt.RW['host']}:{rt.RW['port']}/{r['database']}"
    out = await _sync_answer({"realtime": {pid: uri}})
    if not out or not (out.get("realtime") or {}).get(pid):
        raise ApiError("The reports service didn't answer; try again later.")
    return out["realtime"][pid]


async def set_metrics(dataset_id: int, metrics: list[dict]):
    """A semantic model's measures, as a dataset's saved metrics (as Studio: whoever made the dataset)."""
    out = await _sync_answer({"metrics": {str(dataset_id): metrics}})
    if not out or str(dataset_id) not in (out.get("metrics") or {}):
        raise ApiError("the reports service didn't take them")


async def forget_live(pid: str):
    await _sync({"realtime": {pid: None}})


def _workspace_entry(pid) -> dict:
    from . import itemshares
    return {"catalogs": [r["catalog"] for r in db.q("select catalog from lakehouses where project_id=?", pid)],
            "dashboards": [r["dashboard_id"] for r in linked(pid)],
            "shared": itemshares.dashboard_roles(pid)}                     # {dashboard: [workspaces it's shared with]}


async def sync_workspaces(pids=None) -> bool:
    if pids is None:
        pids = {r["project_id"] for r in db.q("select project_id from lakehouses union select project_id from reports")}
    return await _sync({"workspaces": {pid: _workspace_entry(pid) for pid in pids}})


# Who gets a workspace's Superset role (its lakehouses' catalogs, its dashboards and the ones shared with it, its eventhouse
# in SQL Lab): its people with a role of viewer or higher (= dataroles.READS_ALL), and its own identity. Not its readers, who
# see items but read only what data access roles give them (the eventhouse is read as the workspace: dataroles.no_eventhouse),
# and not someone Lakekeeper lists it for only because a table, a shortcut's source or a data product of it is shared with
# them. sync_person, membership_changed and reconcile_roles all ask this, so they agree.
SUPERSET_ROLES = ("admin", "member", "contributor", "viewer")


def _identity_of(pid: str) -> set[str]:
    return {r["sa_user_id"] for r in db.q("select sa_user_id from identities where project_id=? and sa_user_id != ''", pid)}


async def _gets_role(sub: str, pid: str) -> bool:
    """Does this person get the workspace's Superset role? (Its roles as the platform, cached 30 s: dataroles.workspace_roles.)"""
    from . import dataroles
    if sub in _identity_of(pid):
        return True
    return (await dataroles.workspace_roles(pid)).get(f"oidc~{sub}", "") in SUPERSET_ROLES


async def superset_workspaces(sub: str, pids: list[str]) -> tuple[list[str], list[str]]:
    """Of these workspaces (the ones Lakekeeper lists for the person), those whose Superset role they get, and those whose
    roles couldn't be read (kept as Studio last knew them: given if they had it, not given if they didn't)."""
    import asyncio
    got = await asyncio.gather(*(_gets_role(sub, p) for p in pids), return_exceptions=True)
    before = set(remembered(sub))
    unknown = [p for p, g in zip(pids, got) if isinstance(g, BaseException)]
    return [p for p, g in zip(pids, got) if g is True or (isinstance(g, BaseException) and p in before)], unknown


async def sync_person(user: User, force=False):
    """This person's workspace roles in Superset = the Studio workspaces they hold a role of viewer or higher in
    (SUPERSET_ROLES; at most every 30 s)."""
    import time
    if not config.SUPERSET_SYNC_SECRET or (not force and _synced.get(user.sub, 0) > time.time()):
        return
    from .services import workspaces
    try:
        listed = [w["project-id"] for w in await workspaces(user)]
    except Exception as e:                 # never block a report action on the sync
        print(f"studio: workspaces for the Superset sync: {e!r}", flush=True)
        return
    before = remembered(user.sub)
    wss, unknown = await superset_workspaces(user.sub, listed)
    remember(user.sub, wss)
    from . import nbstore
    edits = []
    for p in wss:
        if p in unknown:
            continue
        try:
            if (await nbstore.access(user, p))[1]:
                edits.append(p)
        except Exception:                  # noqa: BLE001 — unknown: left as it is
            unknown.append(p)
    # (owners only of a workspace's own reports, not of ones shared with it; workspaces whose role they had and no longer
    #  get are sent too, with their dashboards, so Superset takes them out of those reports' owners: a contributor who
    #  became a reader elsewhere than in Studio)
    owned = {p: [r["dashboard_id"] for r in linked(p)] for p in dict.fromkeys([*wss, *before])}
    owned = {p: d for p, d in owned.items() if p in wss or d}
    if await _sync({"users": [{"sub": user.sub, "workspaces": wss, "edits": edits, "unknown": unknown, "dashboards": owned}]}):
        _synced[user.sub] = time.time() + 30


def remember(sub: str, pids: list[str]):
    """What Superset reads at a person's sign-in (they may not have a Superset account yet): the workspaces whose role they
    get (superset_workspaces)."""
    with db.conn() as c:
        c.execute("delete from superset_roles where sub=?", (sub,))
        c.executemany("insert or ignore into superset_roles values (?,?)", [(sub, p) for p in pids])


def remembered(sub: str) -> list[str]:
    return [r["project_id"] for r in db.q("select project_id from superset_roles where sub=?", sub)]


async def membership_changed(member_id: str, pid: str, member: bool):
    """Someone joined a workspace, changed role there (member=True) or left it (member=False): what follows who's in it."""
    from . import tablesecurity
    from .services import forget_access
    forget_access()
    await tablesecurity.members_changed(pid)
    try:
        from . import sharing
        await sharing.members_changed(pid)                    # (what's shared with the workspace follows its people)
    except Exception as e:                                    # noqa: BLE001 — the 10-minute round puts it right
        print(f"studio: shared tables of {pid}: {e!r}", flush=True)
    try:
        from . import productviews
        await productviews.members_changed(pid)               # (and the data products' views granted to it)
    except Exception as e:                                    # noqa: BLE001 — the 10-minute round puts it right
        print(f"studio: granted views of {pid}: {e!r}", flush=True)
    try:
        from . import sqldb
        await sqldb.members_changed(pid)                      # (SQL databases' logins follow the workspace)
    except Exception as e:                                    # noqa: BLE001
        print(f"studio: SQL database logins of {pid}: {e!r}", flush=True)
    try:
        from . import dataroles
        await dataroles.members_changed(pid)                  # (and what its readers may read)
    except Exception as e:                                    # noqa: BLE001
        print(f"studio: data access roles of {pid}: {e!r}", flush=True)
    sub = member_id.removeprefix("oidc~")
    _synced.pop(sub, None)
    if member:                                                # (a role: viewer and up get the Superset role, readers don't)
        try:
            member = await _gets_role(sub, pid)
        except Exception as e:                                # noqa: BLE001 — their next report action or sign-in sync puts it right
            print(f"studio: {sub}'s role in {pid} for Superset: {e!r}", flush=True)
            return
    if member:
        db.x("insert or ignore into superset_roles values (?,?)", sub, pid)
        await _sync({"grant": [{"sub": sub, "workspace": pid}]})
    else:                                                     # (and no longer an owner of its reports: Superset lets owners in)
        db.x("delete from superset_roles where sub=? and project_id=?", sub, pid)
        await _sync({"revoke": [{"sub": sub, "workspace": pid, "dashboards": [r["dashboard_id"] for r in linked(pid)]}]})


async def reconcile_roles() -> int:
    """Superset workspace roles of people who no longer get them are revoked: no longer members (a membership removed
    outside Studio, e.g. in Lakekeeper's own UI, would otherwise keep its dashboards visible until that person next acts
    through Studio), or readers now (SUPERSET_ROLES, as sync_person decides). Returns how many were revoked."""
    from .services import ApiError, _ops, lk, roles_of
    ops = await _ops()
    revoked = 0
    for pid in [r["project_id"] for r in db.q("select distinct project_id from superset_roles")]:
        try:
            a = (await lk(ops, "GET", "/permissions/project/assignments", pid))["assignments"]
        except ApiError as e:
            if " 404 " not in str(e):
                continue                    # can't tell: leave it (next round)
            a = []                          # the workspace is gone
        if any("user" not in x for x in a):
            continue                        # role/group assignments: membership isn't a list of people here
        keep = {uid.removeprefix("oidc~") for uid, role in roles_of(pid, a).items() if role in SUPERSET_ROLES}
        keep |= _identity_of(pid)
        for r in db.q("select sub from superset_roles where project_id=?", pid):
            if r["sub"] not in keep:
                await membership_changed(r["sub"], pid, False)
                revoked += 1
    return revoked


async def sync_at_startup():
    import asyncio
    for _ in range(20):             # Superset may still be starting
        if await sync_workspaces():
            print("studio: Superset workspace roles synced", flush=True)
            return
        await asyncio.sleep(15)


GRID_COLUMNS, CHART_WIDTH, CHART_HEIGHT = 12, 4, 50
KPI_HEIGHT = 25                 # a big number: a short tile (at 50 its number outgrew the card and it scrolled)


def is_kpi(viz_type) -> bool:
    return str(viz_type or "").startswith("big_number")


def layout_with(pos: dict, charts: dict[int, str], title: str, kpis: set[int] | frozenset = frozenset()) -> dict | None:
    """Superset position_json with every chart in `charts` placed ({id: name}); None if unchanged. Big numbers (`kpis`) go
    as short tiles into a row of them at the top, the others after the last chart, three to a row."""
    import secrets
    pos = dict(pos or {})
    changed = False
    if "GRID_ID" not in pos:
        pos.setdefault("DASHBOARD_VERSION_KEY", "v2")
        pos["ROOT_ID"] = {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]}
        pos["GRID_ID"] = {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]}
        pos.setdefault("HEADER_ID", {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": title}})
        changed = True
    placed = {v["meta"]["chartId"]: k for k, v in pos.items()
              if isinstance(v, dict) and v.get("type") == "CHART" and "chartId" in (v.get("meta") or {})}
    gone = {key for cid, key in placed.items() if cid not in charts}      # charts deleted since: out of the layout
    if gone:
        for v in pos.values():
            if isinstance(v, dict) and any(c in gone for c in v.get("children") or []):
                v["children"] = [c for c in v["children"] if c not in gone]
        for key in gone:
            del pos[key]
        changed = True
    for key in [k for k in pos["GRID_ID"]["children"] if pos.get(k, {}).get("type") == "ROW" and not pos[k]["children"]]:
        pos["GRID_ID"]["children"].remove(key)   # rows left empty
        del pos[key]
        changed = True
    for cid in sorted(set(charts) - set(placed)):
        if cid in kpis:                          # (rows of KPI tiles at the top: into the first with room, else a new one after them)
            grid, at, first = pos["GRID_ID"]["children"], 0, None
            while at < len(grid) and pos.get(grid[at], {}).get("type") == "ROW" and pos[grid[at]]["children"] \
                    and all(_kpi_node(pos, c, kpis) for c in pos[grid[at]]["children"]):
                r = pos[grid[at]]
                if sum((pos[c].get("meta") or {}).get("width", CHART_WIDTH) for c in r["children"]) + CHART_WIDTH <= GRID_COLUMNS:
                    first = r
                    break
                at += 1
            if first is None:
                rid = "ROW-" + secrets.token_urlsafe(9)
                first = pos[rid] = {"type": "ROW", "id": rid, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                                    "meta": {"background": "BACKGROUND_TRANSPARENT"}}
                grid.insert(at, rid)
            key = f"CHART-poldrix-{cid}"
            pos[key] = {"type": "CHART", "id": key, "children": [], "parents": ["ROOT_ID", "GRID_ID", first["id"]],
                        "meta": {"chartId": cid, "width": CHART_WIDTH, "height": KPI_HEIGHT, "sliceName": charts[cid] or ""}}
            first["children"].append(key)
            changed = True
            continue
        rows = [k for k in pos["GRID_ID"]["children"] if pos.get(k, {}).get("type") == "ROW"]
        last = pos[rows[-1]] if rows and rows[-1] == pos["GRID_ID"]["children"][-1] else None
        used = sum((pos.get(c, {}).get("meta") or {}).get("width", CHART_WIDTH) for c in last["children"]) if last else GRID_COLUMNS
        if used + CHART_WIDTH > GRID_COLUMNS:
            rid = "ROW-" + secrets.token_urlsafe(9)
            pos[rid] = {"type": "ROW", "id": rid, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                        "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            pos["GRID_ID"]["children"].append(rid)
            last = pos[rid]
        key = f"CHART-poldrix-{cid}"
        pos[key] = {"type": "CHART", "id": key, "children": [], "parents": ["ROOT_ID", "GRID_ID", last["id"]],
                    "meta": {"chartId": cid, "width": CHART_WIDTH, "height": CHART_HEIGHT, "sliceName": charts[cid] or ""}}
        last["children"].append(key)
        changed = True
    return pos if changed else None



def resized(pos: dict, chart_id: int, width: int, height: int = 0) -> dict:
    """position_json with chart `chart_id` at `width` columns (and `height`, 0 = unchanged); the
    charts after it that no longer fit in its row go to a new row right below."""
    pos = json_copy(pos)
    key = next((k for k, v in pos.items() if isinstance(v, dict) and v.get("type") == "CHART"
                and (v.get("meta") or {}).get("chartId") == chart_id), None)
    if key is None:
        raise ValueError("that chart isn't in the report's layout")
    meta = pos[key]["meta"]
    meta["width"] = max(1, min(int(width), GRID_COLUMNS))
    if height:
        meta["height"] = max(8, min(int(height), 200))
    row = next((v for v in pos.values() if isinstance(v, dict) and v.get("type") == "ROW" and key in v.get("children", [])), None)
    if row is None:
        return pos
    _reflow(pos, row)
    return pos


def _chart_key(pos: dict, chart_id: int) -> str | None:
    return next((k for k, v in pos.items() if isinstance(v, dict) and v.get("type") == "CHART"
                 and (v.get("meta") or {}).get("chartId") == chart_id), None)


def moved(pos: dict, chart_id: int, row: int, position: int = 0) -> dict:
    """position_json with chart `chart_id` moved into row `row` (1 = the top row of charts; one more than there are: a new row
    at the bottom), before the chart at `position` there (1-based; 0 = at the end). Charts that no longer fit in that row go to a
    new row right below it; a row left empty goes."""
    pos = json_copy(pos)
    key = _chart_key(pos, chart_id)
    if key is None:
        raise ValueError("that chart isn't in the report's layout")
    grid = pos["GRID_ID"]["children"]
    rows = [k for k in grid if pos.get(k, {}).get("type") == "ROW"]
    if not 1 <= int(row) <= len(rows) + 1:
        raise ValueError(f"row: 1 to {len(rows) + 1} (the report has {len(rows)} rows of charts)")
    for k in rows:                                   # (out of where it is)
        if key in pos[k]["children"]:
            pos[k]["children"].remove(key)
    if int(row) == len(rows) + 1:
        rid = "ROW-" + secrets_token()
        pos[rid] = {"type": "ROW", "id": rid, "children": [], "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        grid.append(rid)
        target = pos[rid]
    else:
        target = pos[rows[int(row) - 1]]
    at = int(position or 0)
    kids = target["children"]
    kids.insert(at - 1 if 1 <= at <= len(kids) else len(kids), key)
    pos[key]["parents"] = (target.get("parents") or ["ROOT_ID", "GRID_ID"]) + [target["id"]]
    for k in [k for k in grid if pos.get(k, {}).get("type") == "ROW" and not pos[k]["children"]]:
        grid.remove(k)                               # (a row left empty)
        del pos[k]
    _reflow(pos, target)
    return pos


def secrets_token() -> str:
    import secrets
    return secrets.token_urlsafe(9)


def _reflow(pos: dict, row: dict):
    """Charts of a row that no longer fit in its 12 columns go, in order, to a new row right below it."""
    keep, used, spill = [], 0, []
    for c in row["children"]:
        w = (pos.get(c, {}).get("meta") or {}).get("width", CHART_WIDTH)
        if not spill and used + w <= GRID_COLUMNS:
            keep.append(c)
            used += w
        else:
            spill.append(c)
    if spill:
        row["children"] = keep
        rid = "ROW-" + secrets_token()
        parents = row.get("parents") or ["ROOT_ID", "GRID_ID"]
        pos[rid] = {"type": "ROW", "id": rid, "children": spill, "parents": parents,
                    "meta": dict(row.get("meta") or {"background": "BACKGROUND_TRANSPARENT"})}
        for c in spill:
            pos[c]["parents"] = parents + [rid]
        holder = pos[parents[-1]]
        holder["children"].insert(holder["children"].index(row["id"]) + 1, rid)


def json_copy(v):
    import json
    return json.loads(json.dumps(v or {}))


def _kpi_node(pos: dict, key: str, kpis) -> bool:
    return (pos.get(key, {}).get("meta") or {}).get("chartId") in kpis

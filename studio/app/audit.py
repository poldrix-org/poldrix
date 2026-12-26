"""Audit log: who did what, when. Every change made through Studio's pages, its API (JupyterLab saves,
pipelines' own calls excepted) and MCP tools, downloads of data, and sign-ins; kept KEEP_DAYS.

A middleware notes the request after it was answered: the person, the action (its route), the
workspace, and the few form fields in FIELDS (names and roles; never contents, queries or secrets).
SQL itself is in query insights (insights.py). Platform admins see everything, workspace admins
their own workspace."""
import asyncio
import contextvars
import csv
import datetime as dt
import io
import json
import logging
import re
import time
import urllib.parse

from . import db

log = logging.getLogger("studio.audit")
KEEP_DAYS = 90
MAX_ROWS = 500_000
COALESCE = 300                          # the same person repeating the same action on the same thing
SCHEMA = """
create table if not exists audit (id integer primary key autoincrement, at real, sub text, who text, via text, action text,
  project_id text, target text, ok integer, detail text, n integer default 1);
create table if not exists audit_signins (key text primary key, at real);
create index if not exists ix_audit_at on audit(at);
create index if not exists ix_audit_project on audit(project_id, at);
"""
FIELDS = ("name", "to", "ref", "role", "member", "member_id", "user_id", "email", "kind", "schema", "table", "mode", "state", "tags", "path", "new_name",
          "target", "keep_days", "enabled", "workspaces", "label", "schedule", "format", "status", "catalog", "lakehouse",
          "workspace", "report", "pipeline", "connection", "repo", "branch", "folder", "message", "id", "confirm_name", "stream", "topic", "group", "person",
          "tls_unverified")

# route (without /w/{pid}) -> what it's called; anything not here is named after its route
NAMES = {
    "POST /workspaces": "Created a workspace", "POST /rename": "Renamed the workspace", "POST /delete": "Deleted the workspace",
    "POST /workspaces/{pid}/restore": "Restored the workspace", "POST /workspaces/{pid}/purge": "Deleted the workspace for good",
    "POST /members": "Added a member", "POST /members/role": "Changed a member's role", "POST /members/remove": "Removed a member",
    "POST /lakehouses": "Created a lakehouse", "POST /lh/{catalog}/delete": "Deleted a lakehouse", "POST /lakehouses/{wid}/delete": "Deleted a lakehouse",
    "POST /lh/{catalog}/drop": "Dropped a table", "POST /lh/{catalog}/new-table": "Created a table",
    "POST /lh/{catalog}/table/history/restore": "Restored a table", "POST /lh/{catalog}/table/history/copy": "Copied a table's earlier state",
    "POST /lh/{catalog}/maintenance": "Changed maintenance", "POST /lh/{catalog}/maintenance/run": "Ran maintenance",
    "POST /domain": "Chose the workspace's domain",
    "POST /governance/t/{pid}/{catalog}/{schema}/{table}/about": "Described a table", "POST /governance/t/{pid}/{catalog}/{schema}/{table}/people": "Named a table's owner and steward",
    "POST /governance/several/{pid}/{catalog}/{schema}/draft": "Drafted descriptions with AI", "POST /governance/t/{pid}/{catalog}/{schema}/{table}/certify": "Endorsed or certified a table", "POST /governance/t/{pid}/{catalog}/{schema}/{table}/columns": "Described a table's columns",
    "POST /governance/t/{pid}/{catalog}/{schema}/{table}/ask": "Asked for a table to be certified", "POST /governance/t/{pid}/{catalog}/{schema}/{table}/domain": "Chose a table's domain", "POST /governance/t/{pid}/{catalog}/{schema}/{table}/answer": "Answered a request to certify a table",
    "POST /governance/t/{pid}/{catalog}/{schema}/{table}/withdraw": "Took back a request to certify a table",
    "POST /governance/domains": "Made a domain", "POST /governance/domains/{did}": "Changed a domain", "POST /governance/domains/{did}/people": "Named a domain's owner or steward",
    "POST /governance/domains/{did}/workspaces/{pid}": "Moved the workspace into or out of a domain", "POST /governance/domains/{did}/delete": "Deleted a domain",
    "POST /governance/glossary": "Saved a glossary term", "POST /governance/glossary/{tid}/delete": "Deleted a glossary term", "POST /lh/{catalog}/files/upload": "Uploaded files",
    "POST /lh/{catalog}/files/delete": "Deleted files", "POST /lh/{catalog}/files/load": "Loaded a file into a table",
    "POST /lh/{catalog}/table/security": "Changed row and column security", "POST /lh/{catalog}/table/quality/add": "Added quality checks", "POST /lh/{catalog}/table/quality/remove": "Removed a quality check", "POST /lh/{catalog}/table/quality/repair": "Repaired a quality check", "POST /quality/incidents/{iid}/tell": "Told the owners of what an incident affects", "POST /lh/{catalog}/table/quality/settings": "Changed quality checks",
    "POST /lh/{catalog}/table/quality/run": "Ran quality checks", "POST /lh/{catalog}/files-sql/save": "Saved a query over Files as a table", "GET /lh/{catalog}/files/download": "Downloaded a file", "POST /sql-download": "Downloaded query results",
    "POST /items/delete": "Deleted an item", "POST /shortcuts/remove": "Removed shortcuts", "POST /shortcuts/heal": "Made a stale shortcut again", "POST /items/rename": "Renamed an item", "POST /items/mark": "Endorsed or tagged",
    "POST /items/move": "Moved an item", "POST /approvals/{aid}": "Answered an approval of a pipeline run", "POST /lh/{catalog}/table/share": "Shared a table with another workspace, renewed a share, or stopped", "POST /recycle/tables/{tid}/restore": "Restored a dropped table", "POST /recycle/tables/{tid}/purge": "Deleted a dropped table for good", "POST /lh/{catalog}/bin/empty": "Deleted dropped tables for good", "POST /lh/{catalog}/bin/{tid}/{what}": "Restored a dropped table, or deleted it for good", "POST /recycle/{rid}/restore": "Restored an item", "POST /recycle/{rid}/purge": "Deleted an item for good",
    "POST /pipelines/save": "Saved a pipeline", "POST /pipelines": "Saved a pipeline", "POST /pipelines/{pipeline_id}/run": "Ran a pipeline",
    "POST /pipelines/{pipeline_id}/schedules/{n}/switch": "Switched a pipeline's schedule on or off",
    "POST /pipelines/{pipeline_id}/delete": "Deleted a pipeline", "POST /pipelines/{pipeline_id}/runs/{run_id}/cancel": "Canceled a run",
    "POST /pipelines/{pipeline_id}/runs/{run_id}/resume": "Continued a failed run", "POST /connections": "Saved a connection",
    "POST /connections/{name}/delete": "Deleted a connection", "POST /alerts": "Created an alert", "POST /alerts/{pipeline_id:int}": "Changed an alert",
    "POST /queries": "Created a query", "POST /queries/{qid}": "Saved a query", "POST /queries/{qid}/delete": "Deleted a query",
    "POST /reports": "Created a report", "POST /report/{dash_id}/subscriptions": "Saved a report subscription",
    "POST /report/{dash_id}/subscriptions/{pipeline_id}/delete": "Deleted a report subscription",
    "POST /eventstreams/{short}/keys": "Created an event key", "POST /eventstreams/{short}/keys/{kid}/revoke": "Revoked an event key",
    "POST /eventstreams/{short}/kafkakeys": "Created a Kafka key", "POST /eventstreams/{short}/kafkakeys/{kid}/revoke": "Revoked a Kafka key",
    "POST /kafkakeys/{kid}/{what}": "Kept or revoked a Kafka key (its maker left)", "POST /realtime/retire": "Retired the shared Kafka password",
    "POST /eventkeys/{kid}/{what}": "Kept or revoked an event key (its maker left)",
    "POST /realtime/topics": "Created an eventstream", "POST /environment": "Changed the environment", "POST /import": "Imported a bundle",
    "GET /export": "Exported the workspace", "POST /notebooks": "Created a notebook", "POST /nb/{name}/run": "Ran a notebook", "POST /nb/{name}/schedule": "Scheduled a notebook",
    "POST /nb/{name}/versions/{vid}/restore": "Restored a notebook version", "POST /folders": "Created a folder",
    "PUT /api/v1/workspaces/{pid}/files/{name}": "Saved a file", "DELETE /api/v1/workspaces/{pid}/files/{name}": "Deleted a file",
    "POST /api/v1/workspaces/{pid}/files/{name}/rename": "Renamed a file",
    "POST /git/link": "Linked a Git repository", "POST /git/unlink": "Unlinked the Git repository", "POST /git/commit": "Committed to Git", "POST /git/update": "Updated from Git",
    "POST /deployments": "Created a deployment pipeline", "POST /deployments/{did}": "Changed a deployment pipeline", "POST /deployments/{did}/mapping": "Mapped lakehouses",
    "POST /deployments/{did}/deploy": "Deployed items", "POST /deployments/{did}/delete": "Deleted a deployment pipeline", "POST /models": "Created a semantic model", "POST /models/{mid}": "Changed a semantic model", "POST /models/{mid}/publish": "Published a semantic model",
    "POST /history/version": "Saved a version", "POST /history/keep": "Kept a text in the history", "POST /lh/{catalog}/anomalies/query": "Created a query", "POST /history/{sha}/branch": "Branched out to a new workspace", "POST /history/{sha}/restore": "Restored items from the history", "POST /storage/count": "Counted storage", "POST /realtime/retention": "Changed an eventhouse table's retention", "POST /realtime/derive": "Made an eventstream from the eventhouse", "POST /sql-report": "Put a query in a report",
    "POST /ml/models/{name}/score": "Made a scoring notebook", "POST /lh/{catalog}/automl": "Made a notebook that trains a model", "POST /lh/{catalog}/table/private": "Looked for private data", "POST /rules": "Created a streaming alert", "POST /rules/{rid:int}": "Changed a streaming alert", "POST /rules/{rid}/switch": "Switched a streaming alert", "POST /scorecards": "Created a scorecard", "POST /scorecards/{sid}": "Changed a scorecard", "POST /scorecards/{sid}/refresh": "Measured a scorecard", "POST /scorecards/{sid}/checkin": "Checked in on a goal",
    "POST /functions": "Created user data functions", "POST /functions/{uid}": "Changed user data functions", "POST /functions/{uid}/call": "Called a user data function", "POST /functions/{uid}/try": "Tried a user data function",
    "POST /api/v1/lakehouses/{catalog}/quality/run": "Ran quality checks", "POST /api/v1/workspaces/{pid}/functions/{name}/{function}": "Called a user data function", "POST /libraries": "Created a variable library", "POST /libraries/{lid}": "Changed a variable library", "POST /agents": "Created a data agent", "POST /agents/{aid}": "Changed a data agent", "POST /tokens": "Created an access token", "POST /tokens/{tid}/revoke": "Revoked an access token",
    "POST /settings/events": "Switched the workspace's events", "POST /settings/monitoring": "Changed the workspace's monitoring", "POST /admin/gateway": "Allowed a private server (gateway)", "POST /admin/gateway/remove": "Removed a private server from the gateway",
    "POST /admin/invite": "Invited a person", "POST /admin/people/{sub}/kind": "Changed a person's kind", "POST /admin/people/{sub}/quota": "Changed a person's quota",
    "POST /admin/people/{sub}/enabled": "Enabled or disabled a person", "POST /admin/groups": "Made a group", "POST /admin/groups/{gid}/rename": "Renamed a group",
    "POST /admin/groups/{gid}/delete": "Deleted a group", "POST /admin/groups/{gid}/members": "Put a person in a group", "POST /admin/groups/{gid}/members/remove": "Took a person out of a group",
    "POST /monitor/cancel": "Canceled a run", "POST /monitor/rerun": "Ran a pipeline again",
    "POST /monitor/queries/stop": "Stopped a query", "POST /monitor/kernels/stop": "Stopped a kernel",
}
READS = ("GET /w/{pid}/lh/{catalog}/files/download", "GET /w/{pid}/export")     # data leaving the platform
# changes nothing, or is somebody's own comfort, or is the platform talking to itself
SKIP = re.compile(r"/(complete|inline-ai|anomalies/alert|find/star|workspaces/\{pid\}/pin|git-(?:upload|receive)-pack|settings/history/(?:search|remove|wipe)|modeling/\{what\}|recent/gone|report/\{dash_id\}/alert|sql|files-sql|sql-ai|ask|explain|ai|close|code|panel|check|step|theme|table/preview|discover|test|notify-test|produce|realtime/sql|"
                  r"queries/\{qid\}/run|sql-history/clear)$|^\S+ /(tours|monitor/explain|mlflow|mcp)|^\S+ /api/v1/(openlineage|ai|events|pipelines|internal|lakehouses|trino)|^\S+ /api/(rest|cli)/|/lake-views/sql$|/governance/several/.*/people$")        # (the last: an entry per table, web/governance.py)


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


# ── writing ───────────────────────────────────────────────────────────────
_note: contextvars.ContextVar = contextvars.ContextVar("audit", default=None)


def failed(message: str):
    """The request being handled is refused (a page that redirects with an error)."""
    n = _note.get()
    if n is not None:
        n["error"] = message


_renames: contextvars.ContextVar = contextvars.ContextVar("audit_renames", default=None)


_noted: contextvars.ContextVar = contextvars.ContextVar("audit_noted", default=None)


def renaming():
    """What's renamed (or noted) from here on, by this request or tool, is noted with what it did."""
    _noted.set({})
    return _renames.set([])


def noted(key: str, text: str):
    """Something a change did that the request's fields don't say ("schedule 1 switched off"), noted with its entry."""
    n = _noted.get()
    if n is not None and text:
        n[key] = f"{n[key]}; {text}" if n.get(key) else text


def renamed(old: str, new: str):
    """Something got another name (called by whatever changes it)."""
    r = _renames.get()
    if r is not None and old != new and (old, new) not in r:
        r.append((old, new))


def with_renames(f: dict) -> dict:
    """An entry's details with the old and the new name, in place of the fields that only say one of them."""
    f = {**f, **(_noted.get() or {})}
    r = _renames.get()
    if not r:
        return f
    f = {k: v for k, v in f.items() if k not in ("name", "new_name", "to")}
    if len(r) == 1:
        return {**f, "old_name": r[0][0], "new_name": r[0][1]}
    return {**f, "renamed": "; ".join(f"{a} → {b}" for a, b in r)}


LOOKING = ("Downloaded ", "Exported ", "Cloned ", "Ran ", "Called ", "Tried ", "Asked ")          # (nothing of the items changes: nobody becomes an author by it)


def _touched(pid: str, who: str, sub: str, ok: bool):
    """(a change in a workspace: its history is kept, localgit.py)"""
    if ok:
        from . import finder
        finder.changed()
    if pid and ok:
        from . import localgit
        localgit.touched(pid, who, sub)


def record(who: str, sub: str, via: str, action: str, pid: str = "", target: str = "", ok: bool = True, detail: dict | None = None,
           at: float | None = None):
    """Never raises: what people do must not depend on the log."""
    try:
        _touched(pid, who, sub, ok and not action.startswith(LOOKING))
        d = json.dumps({k: str(v)[:200] for k, v in (detail or {}).items()}, ensure_ascii=False)
        now = at or time.time()
        with db.conn() as c:
            last = c.execute("select id from audit where sub=? and who=? and action=? and via=? and project_id=? and target=? and ok=? and detail=? and at>? "
                             "order by id desc limit 1", (sub, who, action, via, pid, target, int(ok), d, now - COALESCE)).fetchone()
            if last:
                c.execute("update audit set n=n+1, at=? where id=?", (now, last[0]))
                rec = last[0]
            else:
                rec = c.execute("insert into audit (at, sub, who, via, action, project_id, target, ok, detail) values (?,?,?,?,?,?,?,?,?)",
                                (now, sub, who, via, action, pid, target[:300], int(ok), d)).lastrowid
        from . import observatory                         # (Status → Observatory: the platform's events, live)
        if not _TOOL_CALL.get():
            observatory.audited(who, sub, via, action, pid, target[:300], ok, detail, rec)
        if pid:                                           # (the workspace's eventstream, when it sends its events: wsevents.py; repeats too)
            from . import wsevents
            wsevents.audited(who, via, action, pid, target[:300], ok, detail or {})
    except Exception as e:                                # noqa: BLE001
        log.warning("audit: %s", e)


def name_of(method: str, route: str) -> str:
    short = f"{method} {route.removeprefix('/w/{pid}') or '/'}"
    return NAMES.get(f"{method} {route}") or NAMES.get(short) or short


def fields(ctype: str, body: bytes) -> dict:
    try:
        if ctype.startswith("application/x-www-form-urlencoded"):
            d = {k: v[0] for k, v in urllib.parse.parse_qs(body.decode()).items()}
        elif ctype.startswith("application/json"):
            d = json.loads(body)
        else:
            return {}
    except (ValueError, UnicodeDecodeError):
        return {}
    return {k: d[k] for k in FIELDS if isinstance(d, dict) and isinstance(d.get(k), (str, int, float)) and d[k] != ""}


def seen(user):
    """The person this request was found to be from, by the check that let them in (a session, a verified token)."""
    n = _note.get()
    if n is not None:
        n["who"], n["sub"] = user.username, user.sub


class Middleware:
    MAX = 64 * 1024

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or (scope["method"] in ("GET", "HEAD", "OPTIONS") and "/download" not in scope["path"]
                                       and not scope["path"].endswith("/export")):
            return await self.app(scope, receive, send)
        headers = dict(scope["headers"])
        ctype = headers.get(b"content-type", b"").decode("latin-1").lower()
        keep = ctype.startswith(("application/x-www-form-urlencoded", "application/json")) and "/files/" not in scope["path"]
        body, status, note = bytearray(), [0], {}

        async def tee():
            m = await receive()
            if keep and m["type"] == "http.request" and len(body) <= self.MAX:
                body.extend(m.get("body", b""))
            return m

        async def seen(m):
            if m["type"] == "http.response.start":
                status[0] = m["status"]
            await send(m)
        tok, tok2 = _note.set(note), renaming()
        try:
            await self.app(scope, tee, seen)
        finally:
            _note.reset(tok)
            try:
                self.log(scope, status[0], ctype, bytes(body[:self.MAX + 1]), note)
            except Exception as e:                        # noqa: BLE001
                log.warning("audit: %s", e)
            _renames.reset(tok2)

    def log(self, scope, status, ctype, body, note):
        route = getattr(scope.get("route"), "path", "")
        # (an included router's routes may lack the prefix they're mounted under)
        if scope["path"].startswith("/api/v1/") and not route.startswith("/api/v1"):
            route = "/api/v1" + route
        key = f"{scope['method']} {route}"
        if not route or not note.get("sub") or status in (0, 401, 404, 405, 422) or SKIP.search(key) or (scope["method"] == "GET" and key not in READS):
            return
        p = dict(scope.get("path_params") or {})
        pid = str(p.pop("pid", "") or "")
        f = fields(ctype, body) if len(body) <= self.MAX else {}
        if scope["method"] == "GET":
            q = urllib.parse.parse_qs(scope.get("query_string", b"").decode("latin-1"))
            f = {k: q[k][0] for k in FIELDS if k in q}
        if note.get("error"):
            f["error"] = note["error"]
        target = " / ".join(str(v) for v in p.values())
        via = "api" if scope["path"].startswith("/api/") else "studio"
        record(note["who"], note["sub"], via, name_of(scope["method"], route), pid, target, status < 400 and not note.get("error"), with_renames(f) if status < 400 and not note.get("error") else f)


VIA: contextvars.ContextVar = contextvars.ContextVar("audit_via", default="mcp")      # rest.py: "api"


_TOOL_CALL = contextvars.ContextVar("audit_tool_call", default=False)

def tool(user, name: str, read_only: bool, args: dict, error: str = ""):
    """An MCP tool call that may change something."""
    if read_only or (name == "query_files" and not args.get("save_table")) or name in ("run_sql", "eventhouse_sql", "ask_data_agent"):
        return
    pid, ws, lh = "", str(args.get("workspace") or ""), str(args.get("lakehouse") or "")
    if re.fullmatch(r"[0-9a-f-]{36}", ws):
        pid = ws
    elif lh:
        r = db.q("select project_id from lakehouses where catalog=?", lh)
        pid = r[0]["project_id"] if r else ""
    pid = _resolved.get() or pid
    f = {k: args[k] for k in FIELDS if isinstance(args.get(k), (str, int, float)) and args[k] != ""}
    if error:
        f["error"] = error
    t = _TOOL_CALL.set(True)                      # (the Observatory has this call already, from the tool wrapper)
    try:
        record(user.username, user.sub, VIA.get(), name.replace("_", " ").capitalize(), pid, "", not error, f if error else with_renames(f))
    finally:
        _TOOL_CALL.reset(t)


_resolved: contextvars.ContextVar = contextvars.ContextVar("audit_workspace", default="")


def workspace(pid: str):
    """The workspace an MCP tool call turned out to be about."""
    _resolved.set(pid)


# ── refused sign-ins (Keycloak) ───────────────────────────────────────────
SIGNIN = {"LOGIN_ERROR": "Sign-in refused", "RESET_PASSWORD_ERROR": "Password reset refused", "UPDATE_CREDENTIAL": "Changed a password or second factor",
          "USER_DISABLED_BY_TEMPORARY_LOCKOUT": "Locked out for a while (too many tries)", "USER_DISABLED_BY_PERMANENT_LOCKOUT": "Locked out (too many tries)"}
WHY = {"invalid_user_credentials": "wrong password or code", "user_not_found": "no such person", "user_disabled": "disabled",
       "user_temporarily_disabled": "locked out for a while", "invalid_otp": "wrong code"}       # other errors: an expired page, a lost cookie …
MAX_EVENTS = 200


_credentials: set[str] = set()                        # who changed how they sign in, just now


def signins(events: list[dict], now: float | None = None) -> int:
    """Note Keycloak's events that weren't noted yet. The name is what was typed: only shown when it
    looks like one (people type passwords there by mistake)."""
    now, n = now or time.time(), 0
    for e in sorted(events, key=lambda e: e.get("time") or 0)[-MAX_EVENTS:]:
        at, kind, err, d = (e.get("time") or 0) / 1000, str(e.get("type") or ""), str(e.get("error") or ""), e.get("details") or {}
        if kind not in SIGNIN or (kind == "LOGIN_ERROR" and err not in WHY) or at < now - 8 * 86400:
            continue
        key = str(e.get("id") or f"{e.get('time')}:{kind}:{e.get('userId')}:{e.get('ipAddress')}:{d.get('username')}")
        if db.q("select 1 from audit_signins where key=?", key):
            continue
        db.x("insert into audit_signins values (?,?)", key, at)
        if kind == "UPDATE_CREDENTIAL" and e.get("userId"):
            _credentials.add(str(e["userId"]))
        typed = str(d.get("username") or "")
        who = typed if (e.get("userId") or re.fullmatch(r"[\w.+-]{1,64}@[\w.-]{1,190}", typed)) else "someone"
        record(who or "someone", str(e.get("userId") or ""), "keycloak", SIGNIN[kind], "", str(e.get("clientId") or ""), kind == "UPDATE_CREDENTIAL",
               {"from": e.get("ipAddress") or "", **({"error": WHY.get(err, err.replace("_", " "))} if err else {})}, at=at)
        n += 1
    db.x("delete from audit_signins where at < ?", now - 9 * 86400)
    return n


async def look_signins():
    from . import people
    r = await people._kc("GET", "/events", params={"max": MAX_EVENTS})
    if r.status_code == 200:
        signins(r.json())
        while _credentials:
            from . import people
            sub = _credentials.pop()
            try:
                await people.passkey_first(sub)
            except Exception as ex:                       # noqa: BLE001 — the next deploy does it
                log.info("passkey order: %s", ex)
    else:
        log.info("sign-in events: %s", r.status_code)     # (an installation whose poldrix-init is older)


# ── reading ───────────────────────────────────────────────────────────────
PAGE = 200


def _where(pid, who, q, since, until, via, only_failed):
    w, a = ["1=1"], []
    if pid is not None:
        w.append("project_id=?"); a.append(pid)
    if who:
        w.append("who like ? escape '\\'"); a.append("%" + _like(who) + "%")
    if q:
        w.append("(action like ? escape '\\' or target like ? escape '\\' or detail like ? escape '\\')"); a += ["%" + _like(q) + "%"] * 3
    if via:
        w.append("via=?"); a.append(via)
    if only_failed:
        w.append("ok=0")
    if since:
        w.append("at>=?"); a.append(since)
    if until:
        w.append("at<?"); a.append(until)
    return " and ".join(w), a


def _like(s: str) -> str:
    return s.strip().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def day(s: str, end: bool = False) -> float | None:
    """A date, in the platform's time zone (PIPELINES_TIMEZONE), as a timestamp; `end`: the end of that day."""
    from zoneinfo import ZoneInfo
    from .schedules import TZ
    try:
        d = dt.date.fromisoformat(s)
    except (ValueError, TypeError):
        return None
    return dt.datetime.combine(d + dt.timedelta(days=1 if end else 0), dt.time(), ZoneInfo(TZ)).timestamp()


def entries(pid: str | None = None, who="", q="", since="", until="", via="", failed=False, page: int = 0, limit: int = PAGE, tests: bool = True) -> list[dict]:
    w, a = _where(pid, who, q, day(since), day(until, True), via, failed)
    if not tests:
        from . import testtraces
        w += f" and {testtraces.NOT_PEOPLE} and project_id not in (select pid from test_workspaces)"
    return [{**r, "detail": json.loads(r["detail"] or "{}")} for r in
            db.q(f"select * from audit where {w} order by at desc, id desc limit ? offset ?", *a, limit, page * PAGE)]


def to_csv(rows: list[dict], names: dict[str, str]) -> bytes:
    from .results import safe_cell
    f = io.StringIO()
    out = csv.writer(f)
    out.writerow(["time (UTC)", "person", "via", "action", "workspace", "workspace id", "target", "succeeded", "times", "details"])
    for r in rows:
        out.writerow([safe_cell(x) for x in (
            dt.datetime.fromtimestamp(r["at"], dt.timezone.utc).isoformat(timespec="seconds"), r["who"], r["via"], r["action"],
            names.get(r["project_id"], ""), r["project_id"], r["target"], "yes" if r["ok"] else "no", r["n"], json.dumps(r["detail"], ensure_ascii=False))])
    return f.getvalue().encode("utf-8-sig")


def prune(now: float | None = None):
    db.x("delete from audit where at < ?", (now or time.time()) - KEEP_DAYS * 86400)
    db.x("delete from audit where id <= (select max(id) from audit) - ?", MAX_ROWS)


async def loop():
    n = 0
    while True:
        try:
            if n % 180 == 0:
                prune()
            n += 1
            await look_signins()
        except Exception as e:                            # noqa: BLE001
            log.warning("audit: %s", e)
        await asyncio.sleep(120)

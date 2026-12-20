"""Apps that start a pipeline: a decision taken on an app (put these customers on hold, release this stock) goes on as a
run of a named pipeline of the app's workspace.

Apps read and never write; this doesn't change that. A workspace admin allows one app to start one pipeline, and says who
may press the button: contributors and up (the default, who could start it on its page anyway) or everyone who may open the
app. The app calls poldrix_app.start_pipeline("<pipeline>", {"<parameter>": "<value>"}); Studio checks the allowance, the
viewer's role and the values (names the pipeline has, as text, nothing else) and starts the run as the workspace's identity,
as a schedule does, with the viewer's name on it (trigger "app", by "<viewer> in <app>"), tags poldrix/from-app and
poldrix/app-viewer, and the audit log says so. A write back (to the ERP, a table) stays the pipeline's business, so an Approval
step in it keeps a person's check. Studio's headless try of an app (test_app) never starts anything.

The same for a user data function: a workspace admin allows one app to call one function (allow_app_function), and says
who may press the button. poldrix_app.call_function("<functions item>", "<function>", {args}) runs it as the viewer (as
run_function does) and gives back its result; a function that writes back (to a database connection the workspace lets
functions use) is how an app's decision lands in the source system in one step. Audited; a try-out calls nothing.
"""
import time

from . import db
from .services import ApiError, Forbidden

SCHEMA = """
create table if not exists app_actions (app_id integer, project_id text, pipeline_id integer, who text not null default 'contributor',
  by text, at real, primary key (app_id, pipeline_id));
create table if not exists app_action_starts (run_id text primary key, app_id integer, project_id text, pipeline_id integer,
  sub text, username text, at real);
create table if not exists app_functions (app_id integer, project_id text, udf_id integer, function text, who text not null default 'contributor',
  by text, at real, primary key (app_id, udf_id, function));
create table if not exists app_function_calls (app_id integer, sub text, at real);
"""
WHO = ("contributor", "viewer")            # who may press the button: contributors and up, or everyone who opens the app
ROLES = {"contributor": ("admin", "member", "contributor"), "viewer": ("admin", "member", "contributor", "viewer")}
PER_VIEWER = (10, 600)                     # at most 10 starts per viewer and app in 10 minutes
PER_VIEWER_CALLS = (60, 600)               # at most 60 function calls per viewer and app in 10 minutes
MAX_VALUES, MAX_VALUE = 30, 4000


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        c.execute("delete from app_action_starts where at < ?", (time.time() - 90 * 86400,))
        c.execute("delete from app_function_calls where at < ?", (time.time() - 86400,))


def _pipeline(pid: str, ref) -> dict:
    """A pipeline of this workspace by id or name (not an alert or a report subscription)."""
    from . import pipelines as pl
    ps = [p for p in pl.list_for(pid) if str(p["id"]) == str(ref).strip() or p["name"].lower() == str(ref).strip().lower()]
    if len(ps) != 1:
        raise ApiError(f"No pipeline {ref!r} in this workspace." if not ps else f"Two pipelines are called {ref!r}: use its id.")
    p = pl.get(pid, ps[0]["id"])
    if any(s["kind"] in ("alert", "report") for s in p["steps"]):
        raise ApiError("That's an alert or a report subscription, not a pipeline.")
    return p


def allowed(app_id: int) -> list[dict]:
    """What an app may start, with each pipeline's name and parameters."""
    from . import pipelines as pl
    out = []
    for a in db.q("select * from app_actions where app_id=? order by at", app_id):
        try:
            p = pl.get(a["project_id"], a["pipeline_id"])
        except ApiError:
            continue
        out.append({**a, "pipeline": p["name"], "parameters": [x["name"] for x in (p.get("settings") or {}).get("parameters", [])]})
    return out


async def allow(user, pid: str, app_id: int, pipeline, who: str = "contributor") -> dict:
    """As a workspace admin: let an app start a pipeline of its workspace."""
    from . import apps, audit, services as svc
    await svc.require(user, pid, "read_grants", "let an app start a pipeline")
    if who not in WHO:
        raise ApiError("who: contributor (contributors and up) or viewer (everyone who may open the app).")
    app = apps.get(pid, app_id)
    p = _pipeline(pid, pipeline)
    db.x("insert into app_actions (app_id, project_id, pipeline_id, who, by, at) values (?,?,?,?,?,?) "
         "on conflict (app_id, pipeline_id) do update set who=excluded.who, by=excluded.by, at=excluded.at",
         app_id, pid, p["id"], who, user.username, time.time())
    audit.record(user.username, user.sub, "studio", "Let an app start a pipeline", pid=pid, target=app["name"],
                 detail={"pipeline": p["name"], "who": who})
    return {"app": app["name"], "pipeline": p["name"], "pipeline_id": p["id"], "who": who}


async def disallow(user, pid: str, app_id: int, pipeline) -> dict:
    from . import apps, audit, services as svc
    await svc.require(user, pid, "read_grants", "stop an app starting a pipeline")
    app = apps.get(pid, app_id)
    p = _pipeline(pid, pipeline)
    if not db.q("select 1 from app_actions where app_id=? and pipeline_id=?", app_id, p["id"]):
        raise ApiError(f"{app['name']} may not start {p['name']} (any more).")
    db.x("delete from app_actions where app_id=? and pipeline_id=?", app_id, p["id"])
    audit.record(user.username, user.sub, "studio", "Stopped an app starting a pipeline", pid=pid, target=app["name"], detail={"pipeline": p["name"]})
    return {"app": app["name"], "pipeline": p["name"], "removed": True}


def forget_app(app_id: int):
    db.x("delete from app_actions where app_id=?", app_id)
    db.x("delete from app_functions where app_id=?", app_id)


def forget_pipeline(pipeline_id: int):
    db.x("delete from app_actions where pipeline_id=?", pipeline_id)


def _values(values) -> dict:
    if values is None:
        return {}
    if not isinstance(values, dict) or len(values) > MAX_VALUES:
        raise ApiError(f"values: an object of parameter names and values (at most {MAX_VALUES}).")
    out = {}
    for k, v in values.items():
        v = "" if v is None else v if isinstance(v, str) else str(v)
        if len(v) > MAX_VALUE:
            raise ApiError(f"values: {k} is longer than {MAX_VALUE:,} characters.")
        out[str(k)] = v
    return out


async def start(user, role: str, pid: str, app_id: int, pipeline, values, test: bool = False) -> dict:
    """The viewer pressed the app's button: start the pipeline, when the app may and the viewer may."""
    from . import apps, audit, pipelines as pl
    from .config import PUBLIC_URL
    p = _pipeline(pid, pipeline)
    values = _values(values)
    pl.run_values(p.get("settings") or {}, values)          # (names it has only: refused otherwise)
    if test:                                                   # (Studio's headless try: nothing starts, whatever's allowed)
        return {"started": False, "test": True, "pipeline": p["name"],
                "note": "A try-out doesn't start pipelines. Once saved, a workspace admin allows the app to (allow_app_pipeline)."}
    a = db.q("select * from app_actions where app_id=? and pipeline_id=?", app_id, p["id"]) if app_id else []
    if not a:
        raise ApiError(f"This app may not start {p['name']}: a workspace admin allows it (allow_app_pipeline).")
    if role not in ROLES[a[0]["who"]]:
        raise Forbidden(f"Only contributors and up may start {p['name']} from this app.")
    n, window = PER_VIEWER
    if db.q("select count(*) n from app_action_starts where app_id=? and sub=? and at>?", app_id, user.sub, time.time() - window)[0]["n"] >= n:
        raise ApiError(f"At most {n} starts in {window // 60} minutes from this app: try again later.")
    app = apps.get(pid, app_id)
    who = user.name or user.username
    rid = await pl.launch(p, None, values or None, trigger="app", by=f"{who} in {app['name']}"[:200],
                          tags={"poldrix/from-app": str(app_id), "poldrix/app-viewer": user.username})
    db.x("insert or replace into app_action_starts values (?,?,?,?,?,?,?)", rid, app_id, pid, p["id"], user.sub, user.username, time.time())
    audit.record(user.username, user.sub, "app", "Started a pipeline from an app", pid, app["name"],
                 detail={"pipeline": p["name"], "run": rid, "values": {k: v[:200] for k, v in values.items()}})
    return {"started": True, "run_id": rid, "pipeline": p["name"], "url": f"{PUBLIC_URL}/w/{pid}/pipelines/{p['id']}/runs/{rid}"}


# ── apps that call a user data function ─────────────────────────────────────────────────────────────────────────────────
def _function(pid: str, item, function: str) -> tuple[dict, str]:
    from . import udf
    x = udf.find(pid, str(item).strip())
    names = [f["name"] for f in x["functions"]]
    if function not in names:
        raise ApiError(f"There's no function {str(function)[:100]} in {x['name']} (there are: {', '.join(names)}).")
    return x, function


def allowed_functions(app_id: int) -> list[dict]:
    """What functions an app may call, with their items' names."""
    from . import udf
    out = []
    for a in db.q("select * from app_functions where app_id=? order by at", app_id):
        try:
            x = udf.get(a["project_id"], a["udf_id"])
        except ApiError:
            continue
        out.append({**a, "functions": x["name"]})
    return out


async def allow_function(user, pid: str, app_id: int, item, function: str, who: str = "contributor") -> dict:
    """As a workspace admin: let an app call a user data function of its workspace."""
    from . import apps, audit, services as svc
    await svc.require(user, pid, "read_grants", "let an app call a function")
    if who not in WHO:
        raise ApiError("who: contributor (contributors and up) or viewer (everyone who may open the app).")
    app = apps.get(pid, app_id)
    x, fn = _function(pid, item, function)
    db.x("insert into app_functions (app_id, project_id, udf_id, function, who, by, at) values (?,?,?,?,?,?,?) "
         "on conflict (app_id, udf_id, function) do update set who=excluded.who, by=excluded.by, at=excluded.at",
         app_id, pid, x["id"], fn, who, user.username, time.time())
    audit.record(user.username, user.sub, "studio", "Let an app call a function", pid=pid, target=app["name"],
                 detail={"functions": x["name"], "function": fn, "who": who})
    return {"app": app["name"], "functions": x["name"], "function": fn, "who": who}


async def disallow_function(user, pid: str, app_id: int, item, function: str) -> dict:
    from . import apps, audit, services as svc
    await svc.require(user, pid, "read_grants", "stop an app calling a function")
    app = apps.get(pid, app_id)
    x, fn = _function(pid, item, function)
    if not db.q("select 1 from app_functions where app_id=? and udf_id=? and function=?", app_id, x["id"], fn):
        raise ApiError(f"{app['name']} may not call {x['name']}.{fn} (any more).")
    db.x("delete from app_functions where app_id=? and udf_id=? and function=?", app_id, x["id"], fn)
    audit.record(user.username, user.sub, "studio", "Stopped an app calling a function", pid=pid, target=app["name"],
                 detail={"functions": x["name"], "function": fn})
    return {"app": app["name"], "functions": x["name"], "function": fn, "removed": True}


async def call(user, role: str, pid: str, app_id: int, item, function: str, args, test: bool = False) -> dict:
    """The viewer pressed the app's button: call the function as them, when the app may and the viewer may."""
    from . import apps, audit, udf
    x, fn = _function(pid, item, function)
    if test:                                                   # (Studio's headless try: a function may write: nothing's called)
        return {"called": False, "test": True, "function": f"{x['name']}.{fn}",
                "note": "A try-out doesn't call functions. Once saved, a workspace admin allows the app to (allow_app_function)."}
    a = db.q("select * from app_functions where app_id=? and udf_id=? and function=?", app_id, x["id"], fn) if app_id else []
    if not a:
        raise ApiError(f"This app may not call {x['name']}.{fn}: a workspace admin allows it (allow_app_function).")
    if role not in ROLES[a[0]["who"]]:
        raise Forbidden(f"Only contributors and up may call {x['name']}.{fn} from this app.")
    n, window = PER_VIEWER_CALLS
    if db.q("select count(*) n from app_function_calls where app_id=? and sub=? and at>?", app_id, user.sub, time.time() - window)[0]["n"] >= n:
        raise ApiError(f"At most {n} calls in {window // 60} minutes from this app: try again later.")
    db.x("insert into app_function_calls values (?,?,?)", app_id, user.sub, time.time())
    app = apps.get(pid, app_id)
    out = await udf.run(user, pid, x, fn, args if args is not None else {}, via="app")
    audit.record(user.username, user.sub, "app", "Called a function from an app", pid, app["name"], ok="error" not in out,
                 detail={"function": f"{x['name']}.{fn}", "error": str(out.get("error") or "")[:200]})
    if "error" in out:
        raise ApiError(out["error"])
    return {"called": True, "result": out.get("result"), "function": f"{x['name']}.{fn}"}

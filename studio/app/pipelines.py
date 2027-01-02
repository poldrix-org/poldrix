"""Pipelines (Fabric "Data Factory"): each run is a container of its own (runs.py, launcher.py) that runs the steps as
the *workspace identity*.

* Workspace identity: a Keycloak service account per workspace (`ws-<project-id>`), with
  contributor rights (create + write) in that workspace only. Studio creates it through a
  Keycloak admin service account (`studio-kc`, manage-clients) and keeps its secret.
* A run never sees that secret. Studio mints a one-time code (valid 30 min) that goes into
  the run's config; the run container exchanges it here for a 2-hour access token.
* Outputs (executed notebooks) are accepted only from the run's own workspace identity.
"""
import hashlib
import hmac
import json
import logging
import re
import secrets
import time

import httpx
import jwt

from . import crypto, config, db, nbstore, objstore, wslimits
from .auth import User
from .services import ApiError, ensure_grants

log = logging.getLogger("studio.pipelines")

NONCE_TTL = 1800
RUNS = "_studio/runs"                 # in object storage (before: the filer's /studio/runs)

SCHEMA = """
create table if not exists identities (
  project_id text primary key, client_id text, client_uuid text, secret text, sa_user_id text,
  rat text);
create table if not exists pipelines (
  id integer primary key autoincrement, project_id text, name text, steps text,
  schedule text, created_by text, created_at real);
create table if not exists copy_seen (pipeline_id integer, step text, scope text, path text, stamp text, primary key (pipeline_id, step, scope, path));
create table if not exists run_records (run_id text primary key, record text, at real);
create table if not exists copy_checks (pipeline_id integer, target text, at real, primary key (pipeline_id, target));
create table if not exists table_loads (catalog text, schema_name text, name text, at real, run_id text, primary key (catalog, schema_name, name));
create table if not exists run_nonces (
  nonce text primary key, pipeline_id integer, created_at real, used_at real, run_id text,
  conn_key_hash text, steps text);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        cols = {r[1] for r in c.execute("pragma table_info(identities)")}
        if "rat" not in cols:      # registration access token (encrypted), see enable()
            c.execute("alter table identities add column rat text")
        have = {r[1] for r in c.execute("pragma table_info(run_nonces)")}
        if "conn_key_hash" not in have:
            c.execute("alter table run_nonces add column conn_key_hash text")
        if "steps" not in have:     # the steps a run code was issued for (see redeem)
            c.execute("alter table run_nonces add column steps text")
        if "params" not in have:    # the run's parameter values (templates are filled in by the run)
            c.execute("alter table run_nonces add column params text")
        if "resume" not in have:    # a rerun from the failed step: the run it continues and the steps it keeps
            c.execute("alter table run_nonces add column resume text")
        c.execute("delete from run_records where at < ?", (time.time() - 30 * 86400,))
        pcols = {r[1] for r in c.execute("pragma table_info(pipelines)")}
        if "settings" not in pcols:  # parameters (with defaults) and the run notification, JSON
            c.execute("alter table pipelines add column settings text")
        if "updated_by" not in pcols:  # who saved it last (approvals: whoever set it up can't approve its runs alone)
            c.execute("alter table pipelines add column updated_by text")
        c.execute("create table if not exists run_notified (run_id text primary key, status text, at real)")
        # (once: the "Run: <notebook>" pipelines run_notebook made before they were marked, by the rule they were told
        #  apart by then; from now on only the mark counts, so a pipeline someone named so on purpose shows)
        for r in c.execute("select id, name, steps, schedule, settings from pipelines where name like 'Run: %'").fetchall():
            s = json.loads(r[4] or "{}")
            st = json.loads(r[2] or "[]")
            if "notebook_run" not in s and len(st) == 1 and (st[0] or {}).get("kind") == "notebook" and not r[3]:
                c.execute("update pipelines set settings=? where id=?", (json.dumps({**s, "notebook_run": True}), r[0]))
    from . import pipelinegrants
    pipelinegrants.init()                  # (what other workspaces may start)
    from . import appactions
    appactions.init()                      # (what apps may start)
    from . import writeback
    writeback.init()                       # (what apps may write back)


# ── Keycloak admin (studio-kc service account) ──────────────────────────
_kc_cached: list = []                  # [(token, good until)]: one token for many admin calls, not a fetch per call


async def _kc_token() -> str:
    import time
    if _kc_cached and _kc_cached[0][1] > time.time():
        return _kc_cached[0][0]
    async with httpx.AsyncClient(timeout=30) as h:
        r = await h.post(f"{config.REALM}/token", data={
            "grant_type": "client_credentials", "client_id": "studio-kc",
            "client_secret": config.STUDIO_KC_SECRET})
    r.raise_for_status()
    j = r.json()
    _kc_cached[:] = [(j["access_token"], time.time() + max(0, int(j.get("expires_in") or 60) - 30))]   # (renewed 30 s early)
    return j["access_token"]


async def kc_request(method, url, **kw):
    """A Keycloak admin call with the cached token; refused (401: the token isn't good any more), once more with a new one."""
    for attempt in (1, 2):
        async with httpx.AsyncClient(timeout=30) as h:
            r = await h.request(method, url, headers={"Authorization": f"Bearer {await _kc_token()}"}, **kw)
        if r.status_code != 401 or attempt == 2:
            return r
        _kc_cached.clear()


async def _kc(method, path, **kw):
    r = await kc_request(method, f"{config.KC_ADMIN}{path}", **kw)
    if r.status_code >= 400:
        raise ApiError(f"Keycloak {method} {path}: {r.status_code} {r.text[:200]}")
    return r


def identity(pid):
    rows = db.q("select * from identities where project_id=?", pid)
    if not rows:
        return None
    r = rows[0]
    return {**r, "secret": crypto.unseal(r["secret"]), "rat": crypto.unseal(r["rat"]) if r.get("rat") else None}


# Workspace identities are registered through Keycloak's client registration endpoint (OIDC
# dynamic registration): studio-kc only holds `create-client`, and each registration returns a
# registration access token that can read / delete *that* client and no other. So Studio can't
# read or change the platform's own clients (studio, trino, jupyterhub, ...), whatever happens
# to it. The token is stored encrypted (rat) and replaced whenever Keycloak hands out a new one.
REGISTRATION = f"{config.ISSUER}/clients-registrations/default"
IDENTITY_SCOPES = ["poldrix-aud-lakekeeper", "poldrix-aud-trino", "profile", "roles", "basic"]


def _rat_headers(ident) -> dict:
    return {"Authorization": f"Bearer {ident['rat']}"}


async def _register(client_id: str, workspace_name: str) -> dict:
    async with httpx.AsyncClient(timeout=30) as h:
        r = await h.post(REGISTRATION, headers={"Authorization": f"Bearer {await _kc_token()}"}, json={
            "clientId": client_id, "name": f"Workspace identity: {workspace_name}",
            "publicClient": False, "standardFlowEnabled": False, "directAccessGrantsEnabled": False,
            "serviceAccountsEnabled": True, "defaultClientScopes": IDENTITY_SCOPES,
            "attributes": {"access.token.lifespan": "7200"}})
    if r.status_code == 409:
        raise ApiError(f"A Keycloak client {client_id} already exists but Studio has no record of it; "
                       "a platform admin has to delete it in Keycloak (realm poldrix → Clients) first.")
    if r.status_code >= 400:
        raise ApiError(f"Keycloak client registration: {r.status_code} {r.text[:200]}")
    return r.json()


async def enable(user: User, pid: str, workspace_name: str):
    """Create the workspace identity and make it a contributor (needs a workspace admin)."""
    ident = identity(pid)
    from .services import require
    await require(user, pid, "read_grants", "enable pipelines and real-time (the workspace identity)")
    created = ident is None
    if ident is None:
        client_id = f"ws-{pid}"
        reg = await _register(client_id, workspace_name)
        if not {"poldrix-aud-lakekeeper", "poldrix-aud-trino"} <= set(reg.get("defaultClientScopes") or []):
            raise ApiError("Keycloak didn't attach the poldrix-aud-* scopes (poldrix-init allows them for "
                           "client registration)")
        db.x("insert or replace into identities (project_id, client_id, client_uuid, secret, sa_user_id, rat) "
             "values (?,?,?,?,?,?)", pid, client_id, reg["id"], crypto.seal(reg["secret"]), "",
             crypto.seal(reg["registrationAccessToken"]))
        # the service account's user id is the `sub` of its tokens (Lakekeeper: oidc~<sub>)
        tok = await identity_token(pid)
        sub = jwt.decode(tok["access_token"], options={"verify_signature": False})["sub"]
        db.x("update identities set sa_user_id=? where project_id=?", sub, pid)
        from .services import write_opa_data
        write_opa_data()                                  # (its nightly maintenance may set how its queries write)
        ident = identity(pid)
    try:
        await ensure_grants(user, pid, f"oidc~{ident['sa_user_id']}", ["create", "write"])
    except ApiError:
        if created:          # don't leave an identity behind that has no access
            await delete_identity(pid)
        raise
    return ident


async def delete_identity(pid):
    ident = identity(pid)
    if ident:
        if ident.get("rat"):
            async with httpx.AsyncClient(timeout=30) as h:
                r = await h.delete(f"{REGISTRATION}/{ident['client_id']}", headers=_rat_headers(ident))
            if r.status_code not in (204, 404):
                print(f"studio: deleting Keycloak client {ident['client_id']} failed: {r.status_code}", flush=True)
        else:
            print(f"studio: no registration token for {ident['client_id']}; delete it in Keycloak", flush=True)
        db.x("delete from identities where project_id=?", pid)


async def adopt_identities() -> int:
    """Identities created before registration tokens (by the admin API): get one for each, while
    studio-kc still may manage clients. Once all have one, poldrix-init drops that role."""
    n = 0
    for row in db.q("select project_id, client_uuid from identities where rat is null or rat = ''"):
        try:
            r = await _kc("POST", f"/clients/{row['client_uuid']}/registration-access-token")
            db.x("update identities set rat=? where project_id=?",
                 crypto.seal(r.json()["registrationAccessToken"]), row["project_id"])
            n += 1
        except Exception as e:
            print(f"studio: no registration token for {row['project_id']}: {e}"[:300], flush=True)
    return n


PARALLEL, MAX_PARALLEL = 2, 4        # steps that don't depend on one another, at the same time
# A run due while one of the pipeline is still going (a schedule firing during a long load): "skip" (the default) doesn't
# start the unattended ones (schedules, other pipelines, alerts, other workspaces) and has the rest (a person's run, files
# or events arriving) wait their turn; "queue" has every one wait; "allow" runs them side by side (runs.blocked).
OVERLAP = ("skip", "queue", "allow")
SKIPPED_TRIGGERS = ("schedule", "pipeline", "alert", "workspace")


class RunSkipped(ApiError):
    """A run not started: one of its pipeline is still going and the pipeline skips (settings "overlap")."""


def overlap(settings: dict | None) -> str:
    v = (settings or {}).get("overlap")
    return v if v in OVERLAP else "skip"


def memory_top() -> float:
    """The most memory (GB, in halves) a pipeline's runs may ask for: the platform's ceiling, and no more than all batch runs
    together may use (runs.MEMORY_BUDGET: a run asking more could never start)."""
    from . import launcher, runs
    return min(launcher.MAX_MEMORY, runs.MEMORY_BUDGET or launcher.MAX_MEMORY) // 2**29 / 2


def memory_mb(settings: dict | None) -> int | None:
    """The memory a run of the pipeline asks for (settings "memory_gb"), or None: the platform's (launcher.MEMORY)."""
    v = (settings or {}).get("memory_gb")
    return int(float(v) * 1024) if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0 else None


# ── registry ────────────────────────────────────────────────────────────
def _settings(raw) -> dict:
    s = json.loads(raw) if raw else {}
    out = {"parameters": s.get("parameters") or [], "notify": s.get("notify") or {},
           "parallel": s.get("parallel") or PARALLEL, "schedules": s.get("schedules") or [], "triggers": s.get("triggers") or [],
           "overlap": overlap(s)}
    if memory_mb(s):
        out["memory_gb"] = s["memory_gb"]
    if s.get("notebook_run") is True:
        out["notebook_run"] = True                    # (run_notebook's own "Run: <notebook>": is_notebook_run)
    if isinstance(s.get("copy_job"), dict):
        out["copy_job"] = s["copy_job"]               # (copyjobs.py: the job its steps are made from)
    if s.get("spark_job") is True:
        out["spark_job"] = True                       # (a Spark job definition: one script step run with Spark)
    if isinstance(s.get("dataflow"), int):
        out["dataflow"] = s["dataflow"]               # (a dataflow's pipeline: dataflows.py)
    if isinstance(s.get("query"), dict):
        out["query"] = s["query"]                     # (a saved query's schedule: queryschedule.py)
    return out


def schedules_of(p: dict) -> list[dict]:
    """A pipeline's schedules [{cron, tz, start, end} + "on": false if switched off]; the `schedule` column is the first one's cron."""
    lst = (p.get("settings") or {}).get("schedules") or []
    return lst or ([{"cron": p["schedule"], "tz": "", "start": "", "end": ""}] if p.get("schedule") else [])


def _sync_schedules(settings: dict, schedule: str) -> str:
    """Bring settings' schedules and the single schedule (older pages, MCP) together; the column's value."""
    from . import schedules
    schedule = schedules.validate(schedule)
    lst = [schedules.entry(e) for e in settings.get("schedules") or []]
    if not schedule:
        lst = []
    elif not lst:
        lst = [schedules.entry({"cron": schedule})]
    elif lst[0]["cron"] != schedule:
        lst[0]["cron"] = schedule
    if len(lst) > 10:
        raise ApiError("At most 10 schedules.")
    settings["schedules"] = lst
    return lst[0]["cron"] if lst else ""


def switched(old: list[dict], new: list[dict]) -> list[str]:
    """The schedules a save switched on or off, in words ("schedule 1 (Every day at 06:00) switched off")."""
    from . import schedules
    out = []
    for k, (a, b) in enumerate(zip(old, new)):
        if schedules.is_on(a) != schedules.is_on(b):
            words = schedules.describe_entry({**b, "on": True})
            out.append(f"schedule {k + 1} ({words}) switched {'on' if schedules.is_on(b) else 'off'}")
    return out


def switch_schedule(pid: str, pipeline_id: int, n: int, on: bool) -> dict:
    """Switch a pipeline's n-th schedule (from 1) on or off; it keeps its time, zone and days. The entry as it is now."""
    p = get(pid, pipeline_id)
    lst = schedules_of(p)
    if not 1 <= n <= len(lst):
        raise ApiError("That pipeline has no such schedule.")
    e = {k: v for k, v in lst[n - 1].items() if k != "on"} | ({} if on else {"on": False})
    lst = [*lst[:n - 1], e, *lst[n:]]
    raw = json.loads(db.q("select settings from pipelines where project_id=? and id=?", pid, pipeline_id)[0]["settings"] or "{}")
    db.x("update pipelines set settings=? where project_id=? and id=?", json.dumps({**raw, "schedules": lst}), pid, pipeline_id)
    from . import audit
    for line in switched(schedules_of(p), lst):
        audit.noted("schedules", line)
    return e


def trigger_lines(p: dict) -> list[str]:
    """What starts a pipeline, one line each (Run now always does)."""
    from . import schedules, triggers
    names = {r["id"]: r["name"] for r in db.q("select id, name from pipelines where project_id=?", p["project_id"])} \
        if p.get("project_id") else {}
    return [schedules.describe_entry(e) for e in schedules_of(p)] + \
        [triggers.describe(t, names) for t in (p.get("settings") or {}).get("triggers") or []]


def list_for(pid):
    out = db.q("select * from pipelines where project_id=? order by name", pid)
    for p in out:
        p["steps"] = json.loads(p["steps"])
        p["settings"] = _settings(p.get("settings"))
    return out


def get(pid, pipeline_id):
    rows = db.q("select * from pipelines where project_id=? and id=?", pid, pipeline_id)
    if not rows:
        raise ApiError("Pipeline not found.")
    p = rows[0]
    p["steps"] = json.loads(p["steps"])
    p["settings"] = _settings(p.get("settings"))
    return p


# ── parameters and templates ({{ … }} in step fields, filled in by the run before each step) ───
# pipeline_templates.py (the same file as the run's poldrix_pipelines/templates.py) does the work.
from . import pipeline_templates as T, templatebox

BUILTINS = T.BUILTINS
STEP_INTS = {"retries": (0, 5, 0), "retry_wait": (0, 3600, 30), "timeout": (0, 1440, 0)}
WEB_METHODS = ("GET", "POST", "PUT", "PATCH", "DELETE")
KINDS = ("notebook", "sql", "script", "copy", "alert", "mirror", "web", "lookup", "set", "if", "fail", "wait", "foreach",
         "refresh", "email", "report", "pipeline", "until", "switch", "function", "quality", "delete", "eventhouse", "approval",
         "dataflow", "semantic", "ai")
IDEMPOTENT_KINDS = ("sql", "eventhouse", "lookup")   # steps whose statements may be marked "safe to run again"
LOOPS = ("foreach", "until")            # steps with inner steps
REST_PAGING = ("none", "page", "offset", "cursor", "link")


MIRROR_TABLE_RE = re.compile(r"^[A-Za-z_][\w$]{0,127}$")


def mirror_tables(raw) -> str:
    """A mirror's table list (a team mirrors only its slice of a source: docs/sharing.md): names of the source schema's
    tables, comma-separated or a list; "" = every table of the schema. Returned as the step keeps it: "a,b,c"."""
    if raw is None or raw == "":
        return ""
    if isinstance(raw, str) and raw.strip().startswith("["):
        try:
            raw = json.loads(raw)                         # (a list sent as JSON text)
        except ValueError:
            pass
    items = raw if isinstance(raw, (list, tuple)) else str(raw).replace("\n", ",").split(",")
    names, seen = [], set()
    for x in items:
        x = str(x).strip()
        if not x:
            continue
        if not MIRROR_TABLE_RE.match(x):
            raise ApiError(f"Mirror: {x[:80]!r} isn't a table name (letters, digits, _ and $; without the schema: that's the source schema).")
        if x.lower() not in seen:
            seen.add(x.lower())
            names.append(x)
    if len(names) > 500:
        raise ApiError("Mirror: at most 500 tables in the list (or none: every table of the schema).")
    return ",".join(names)


def _conn_kind(pid: str, name: str, shared: bool = False) -> str:
    from . import connections
    try:
        return (connections.get_usable if shared else connections.get)(pid, name)["kind"]
    except ApiError:
        return ""


def rest_options(raw) -> dict:
    """A REST copy's options (the step's parameters, JSON): records (where the list is in the answer, a.b.c, empty: the
    answer itself), paging (none, page, offset, cursor, link) with its parameter names, page size, max_pages, and an optional
    body for POST. Checked here; the run uses them (poldrix_pipelines/copysources.py)."""
    import json
    try:
        o = json.loads(raw) if isinstance(raw, str) and raw.strip() else (raw or {})
    except ValueError:
        raise ApiError("Copy from an API: the options are JSON.") from None
    if not isinstance(o, dict):
        raise ApiError("Copy from an API: the options are a JSON object.")
    unknown = set(o) - {"records", "paging", "page_param", "size_param", "size", "offset_param", "cursor_param", "cursor_from", "max_pages", "body", "start"}
    if unknown:
        raise ApiError(f"Copy from an API: unknown options {', '.join(sorted(unknown))}.")
    if o.get("paging", "none") not in REST_PAGING:
        raise ApiError("Copy from an API: paging is none, page, offset, cursor or link.")
    for k in ("records", "cursor_from"):
        if o.get(k) and not re.match(r"^[\w-]{1,64}(\.[\w-]{1,64}){0,7}$", str(o[k])):
            raise ApiError(f"Copy from an API: {k} is a path of field names like data.items.")
    for k in ("page_param", "size_param", "offset_param", "cursor_param"):
        if o.get(k) and not re.match(r"^[\w.\[\]-]{1,64}$", str(o[k])):
            raise ApiError(f"Copy from an API: {k} is a query parameter's name.")
    for k, lo, hi in (("size", 1, 10_000), ("max_pages", 1, 100_000), ("start", 0, 1_000_000)):
        if k in o and not (isinstance(o[k], int) and lo <= o[k] <= hi):
            raise ApiError(f"Copy from an API: {k} is a whole number from {lo} to {hi}.")
    if o.get("paging") == "cursor" and not (o.get("cursor_param") and o.get("cursor_from")):
        raise ApiError("Copy from an API: cursor paging needs cursor_param (sent) and cursor_from (where the next one is in the answer).")
    return o
SOURCE_RE = {"kafka": re.compile(r"^[A-Za-z0-9._-]{1,249}$"), "mqtt": re.compile(r"^[^\x00-\x1f]{1,512}$"),
             "amqp": re.compile(r"^[^\x00-\x1f]{1,255}$"), "kinesis": re.compile(r"^[A-Za-z0-9_.-]{1,128}$"),
             "pubsub": re.compile(r"^(projects/[a-z][a-z0-9-]{4,29}/subscriptions/)?[A-Za-z][\w.~+%-]{2,254}$")}
SOURCE_HELP = {"kafka": "Kafka: the topic (letters, digits, . _ -).", "mqtt": "MQTT: a topic filter, e.g. sensors/+/temperature or plant/#.",
               "amqp": "RabbitMQ: the queue's name.", "kinesis": "Kinesis: the stream's name.", "pubsub": "Pub/Sub: the subscription (a pull subscription)."}
MAX_DEPTH = 5                           # pipelines running pipelines
INNER_KINDS = ("notebook", "sql", "script", "copy", "web", "lookup", "set", "wait", "fail", "refresh", "email", "pipeline", "function", "quality", "delete", "eventhouse",
               "dataflow", "semantic")   # inside a For each
INNER_KEYS = ("kind", "name", "notebook", "lakehouse", "sql", "script", "source_url", "target", "mode", "connection",
              "parameters", "retries", "retry_wait", "timeout", "method", "headers", "body", "variable", "value", "keys", "to", "subject", "watermark", "deleted", "leading_zeros", "file_options", "idempotent", "environment")
CONDITIONS = ("success", "failure", "completion", "true", "false")


def inner_steps(s: dict) -> list[dict]:
    """A For each's or Until's inner steps (none for other kinds)."""
    raw = s.get("inner")
    if s.get("kind") not in LOOPS or not raw:
        return []
    try:
        lst = json.loads(raw) if isinstance(raw, str) else raw
    except ValueError:
        return []
    return [x for x in lst if isinstance(x, dict)] if isinstance(lst, list) else []


def all_steps(steps: list[dict]):
    """Every step, the ones inside a For each too."""
    for s in steps:
        yield s
        yield from inner_steps(s)


def map_steps(steps: list[dict], fn) -> list[dict]:
    """The steps with `fn` applied to each, the ones inside a For each too."""
    out = []
    for s in steps:
        n = fn(dict(s))
        if inner_steps(s):
            n["inner"] = json.dumps([fn(dict(x)) for x in inner_steps(s)])
        out.append(n)
    return out


def followers(steps: list[dict]) -> dict[str, list[tuple[str, str]]]:
    """{step name: [(the step that runs after it, when)]}"""
    out: dict[str, list[tuple[str, str]]] = {}
    for n, s in enumerate(steps, 1):
        for d in deps(s, n, steps):
            out.setdefault(d["step"], []).append((step_name(s, n), d["on"]))
    return out


def deps(s: dict, i: int, steps: list[dict]) -> list[dict]:
    """What step i (1-based) runs after: its `after` list [{"step": name, "on": condition}], or by
    default the step before it on success (the first step: at the start)."""
    raw = s.get("after")
    if raw in (None, ""):
        return [{"step": step_name(steps[i - 2], i - 1), "on": "success"}] if i > 1 else []
    lst = json.loads(raw) if isinstance(raw, str) else raw
    return [{"step": str(d.get("step", "")), "on": str(d.get("on", "success"))} for d in lst if isinstance(d, dict)]


def layout(steps: list[dict]) -> list[list[int]]:
    """Columns for the graph: a step sits one column right of the furthest step it runs after."""
    names = {step_name(s, i): i for i, s in enumerate(steps, start=1)}
    level = {}
    for i, s in enumerate(steps, start=1):
        level[i] = 1 + max((level.get(names.get(d["step"]), 0) for d in deps(s, i, steps)), default=0)
    cols = [[] for _ in range(max(level.values(), default=0))]
    for i in sorted(level):
        cols[level[i] - 1].append(i)
    return cols
NAME_RE = re.compile(r"^[A-Za-z_]\w{0,62}$")


def settings_clean(raw: dict | None) -> dict:
    """A pipeline's settings: parameters [{"name", "default"}] and notify {"url", "on"}."""
    raw = raw or {}
    params, seen = [], set()
    for prm in raw.get("parameters") or []:
        name = str((prm or {}).get("name", "")).strip()
        if not name:
            continue
        if not NAME_RE.match(name) or name in BUILTINS or name in T.RUNTIME:
            raise ApiError(f"Parameter name {name!r}: letters, digits and _ (and not one of "
                           f"{', '.join(BUILTINS + T.RUNTIME)}).")
        if name in seen:
            raise ApiError(f"Parameter {name} is there twice.")
        seen.add(name)
        params.append({"name": name, "default": str(prm.get("default", ""))[:2000]})
    n = raw.get("notify") or {}
    notify = {}
    if str(n.get("url", "")).strip():
        url = str(n["url"]).strip()
        if not re.match(r"^https?://[^\s]+$", url):
            raise ApiError("The notification webhook is an http(s) URL.")
        notify = {"url": url[:1000], "on": "always" if n.get("on") == "always" else "failure"}
    from . import mailer
    if to := mailer.addresses(n.get("emails")):
        notify = {**notify, "emails": to, "on": "always" if n.get("on") == "always" else "failure"}
    try:
        parallel = int(raw.get("parallel") or PARALLEL)
    except (TypeError, ValueError):
        parallel = 0
    if not 1 <= parallel <= MAX_PARALLEL:
        raise ApiError(f"Steps at the same time: 1 to {MAX_PARALLEL}.")
    if raw.get("overlap") not in (None, "", *OVERLAP):
        raise ApiError("When a run is still going (overlap): skip, queue or allow.")
    out = {"parameters": params, "notify": notify, "parallel": parallel, "overlap": overlap(raw)}
    if raw.get("memory_gb") not in (None, "", 0):
        from . import launcher
        try:
            gb = round(float(raw["memory_gb"]) * 2) / 2
        except (TypeError, ValueError):
            gb = 0
        top = memory_top()
        if not 1 <= gb <= top:
            raise ApiError(f"A run's memory: 1 to {top:g} GB, in steps of 0.5 (the platform's default is {launcher.MEMORY / 2**30:g} GB).")
        out["memory_gb"] = gb
    if isinstance(raw.get("copy_job"), dict):          # (checked by copyjobs.clean; steps saved any other way drop it)
        out["copy_job"] = raw["copy_job"]
    if raw.get("spark_job") is True:
        out["spark_job"] = True
    if raw.get("notebook_run") is True:                # (made by run_notebook; kept through saves)
        out["notebook_run"] = True
    if isinstance(raw.get("dataflow"), int):           # (a dataflow's pipeline: its steps come from dataflows.py)
        out["dataflow"] = raw["dataflow"]
    if isinstance(raw.get("query"), dict) and isinstance(raw["query"].get("id"), int):   # (a saved query's schedule: queryschedule.py)
        out["query"] = {k: raw["query"][k] for k in ("id", "mode", "table", "write") if k in raw["query"]}
    return out


def run_values(settings: dict, values: dict | None) -> dict:
    """This run's parameters: the values given, else the defaults; unknown names refused."""
    values = values or {}
    known = {p["name"] for p in settings.get("parameters", [])}
    extra = set(values) - known
    if extra:
        raise ApiError(f"Unknown parameter(s): {', '.join(sorted(extra))}.")
    return {p["name"]: str(values.get(p["name"], p["default"])) for p in settings.get("parameters", [])}


def step_name(s: dict, i: int) -> str:
    return s.get("name") or f"step{i}"


def check_templates(pid, steps, settings: dict, values: dict | None = None) -> list[dict]:
    """Check every template as the run will fill it in: known names only (parameters, built-ins,
    steps / vars / secret, and item / index inside a For each), steps.<name> of earlier steps,
    secret() in Web steps only and only for this workspace's secret connections. Returns the steps
    rendered with stand-ins for what exists only at run time (for the other checks)."""
    params = run_values(settings, values)
    allowed = set(params) | set(BUILTINS) | set(T.RUNTIME) - {"item", "index"}
    from . import variables
    ctx = {"library": variables.resolved(pid)}
    return _check_list(pid, steps, params, allowed, ctx, set(), "Step {}")


def _check_list(pid, steps, params, allowed, ctx, earlier, label_fmt) -> list[dict]:
    out = []
    for i, s in enumerate(steps, start=1):
        label = label_fmt.format(i)
        fields = {k: s[k] for k in T.TEMPLATED if T.has_template(s.get(k))}
        allowed_here, earlier_here = allowed, earlier
        if s.get("kind") == "until":                   # its condition is checked after each round: what the round gave
            allowed_here = allowed | {"index"}
            earlier_here = earlier | {x.get("name") for x in inner_steps(s)}
        for kind, key in (("if", "condition"), ("until", "condition"), ("switch", "condition"), ("foreach", "items")):     # expressions, with or without {{ }}
            if s.get("kind") == kind and s.get(key, "").strip():
                c = s[key].strip()
                fields[key] = c if c.startswith("{{") else "{{ " + c + " }}"
        if s.get("parameters") and s.get("kind") != "script":     # (a Spark job's are its arguments and settings, as they are)
            for k, v in (json.loads(s["parameters"]) if isinstance(s["parameters"], str) else s["parameters"]).items():
                if isinstance(v, str) and T.has_template(v):
                    fields[f"parameter {k}"] = v
        for k, text in fields.items():
            try:
                unknown = templatebox.names(text, pid=pid) - (allowed_here if k == "condition" else allowed)
                used = T.secrets_used(text)
            except T.TemplateProblem as e:
                raise ApiError(f"{label}, {k}: {e}")
            if unknown & {"item", "index"}:
                raise ApiError(f"{label}, {k}: item and index exist only inside a For each.")
            if unknown:
                raise ApiError(f"{label}, {k}: unknown name(s) {', '.join(sorted(unknown))} (parameters: "
                               f"{', '.join(sorted(params)) or 'none'}; built-ins: {', '.join(BUILTINS)}; "
                               "steps.<name>.…, vars.<name>, library.<library>.<name>, secret('<connection>')).")
            for ref in re.findall(r"steps\.([A-Za-z_]\w*)", text):
                if ref not in (earlier_here if k == "condition" else earlier):
                    raise ApiError(f"{label}, {k}: steps.{ref} isn't a step before this one "
                                   f"(earlier steps: {', '.join(sorted(earlier)) or 'none'}).")
            if used:
                if s["kind"] != "web" or k not in ("headers", "body", "source_url"):
                    raise ApiError(f"{label}: secret() can only be used in a Web step's URL, headers or body.")
                from . import connections
                for name in used:
                    c = connections.get(pid, name)
                    if c["kind"] != "secret":
                        raise ApiError(f"{label}: {name} isn't a secret connection.")
        try:
            r = templatebox.check_step(s, params, ctx["library"], label, pid)
        except T.TemplateProblem as e:
            raise ApiError(str(e))
        if s.get("kind") == "copy" and s.get("source_url", "").lstrip().startswith("{{"):
            r["source_url"] = "https://template.invalid/"     # the whole URL is a value: the run checks it
        if s.get("kind") in LOOPS:
            r["inner"] = json.dumps(_check_list(pid, inner_steps(s), params, allowed | ({"item", "index"} if s["kind"] == "foreach" else {"index"}), ctx,
                                                set(earlier), label + ", inner step {}"))
        out.append(r)
        earlier.add(step_name(s, i))
    return out


def _normalize(s: dict, label: str):
    """A step's typed fields as they're stored (texts)."""
    if s.get("kind") == "switch":
        s["cases"] = json.dumps(cases_of(s))
    if s.get("kind") in ("notebook", "pipeline", "function", "sql") and s.get("parameters"):
        s["parameters"] = parameters_json(s["parameters"])
    if s.get("kind") == "copy" and s.get("parameters"):
        s["parameters"] = json.dumps(rest_options(s["parameters"]))   # (a REST copy's options; checked again, stored as JSON)
    if s.get("kind") == "copy":
        for k in ("file_options", "headers"):
            if isinstance(s.get(k), dict):
                s[k] = json.dumps(s[k]) if s[k] else ""
    if s.get("kind") == "ai":
        from . import aitransform
        s["parameters"] = json.dumps(aitransform.options(s.get("parameters"), s.get("mode") or ""))
    if s.get("kind") == "script" and s.get("lakehouse"):
        s["parameters"] = spark_job_json(s.get("parameters"), label)
    elif s.get("kind") == "script":
        s.pop("parameters", None)                     # (only a Spark job's script step has arguments and settings)
    for k, (lo, hi, _) in STEP_INTS.items():
        if s.get(k) not in (None, ""):
            try:
                v = int(str(s[k]))
            except ValueError:
                raise ApiError(f"{label}, {k.replace('_', ' ')}: a whole number.")
            if not lo <= v <= hi:
                raise ApiError(f"{label}, {k.replace('_', ' ')}: {lo} to {hi}.")
            s[k] = str(v)
    if s.get("kind") == "copy":
        s["mode"] = s.get("mode") or "overwrite"
    if s.get("kind") == "mirror" and s.get("tables"):    # (only the tables named; stored as "a,b,c")
        s["tables"] = mirror_tables(s["tables"])
    if not s.get("tables") or s.get("kind") != "mirror":
        s.pop("tables", None)
    # "Safe to run again": the run may retry its INSERT / UPDATE / MERGE statements after a transient engine error
    # (poldrix_pipelines/transient.py); stored as "true" or not at all
    if str(s.get("idempotent", "")).strip().lower() in ("true", "1", "yes", "on") and s.get("kind") in IDEMPOTENT_KINDS:
        s["idempotent"] = "true"
    else:
        s.pop("idempotent", None)
    if s.get("kind") == "web" and s.get("method", "GET") not in WEB_METHODS:
        raise ApiError(f"{label}: method {', '.join(WEB_METHODS)}.")
    if s.get("name") and not NAME_RE.match(s["name"]):
        raise ApiError(f"{label} name: letters, digits and _ (used as steps.<name> in later steps).")


SPARK_CONF_RE = re.compile(r"^spark\.[A-Za-z0-9_.\-]{1,200}$")
# set by the platform (poldrix.Lakehouse.spark): the lakehouses' catalogs and Files credentials, Iceberg, lineage, the UI
SPARK_RESERVED = re.compile(r"^spark\.(sql\.catalog\.|sql\.extensions$|sql\.defaultCatalog$|hadoop\.fs\.s3a\.|openlineage\.|extraListeners$|redaction\.|ui\.|sql\.execution\.arrow\.)")


MAVEN_RE = re.compile(r"^[A-Za-z0-9_.\-]+:[A-Za-z0-9_.\-]+:[A-Za-z0-9_.\-+]+$")
MAX_DRIVER = 3 * 2**30


def spark_defaults(text: str) -> str:
    """An environment's Spark settings (spark-defaults.conf, "key value" lines): checked like a Spark job definition's, the
    driver at most 3 GB, packages as Maven coordinates. The text as saved ("" for none)."""
    out = []
    for n, line in enumerate((text or "").splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            out.append(line)
            continue
        k, _, v = (line.partition("=") if "=" in line.split(" ", 1)[0] else line.partition(" "))
        k, v = k.strip(), v.strip()
        if not SPARK_CONF_RE.match(k):
            raise ApiError(f"Spark settings, line {n}: a key that starts with spark. ({k[:60]!r} doesn't).")
        if SPARK_RESERVED.match(k):
            raise ApiError(f"Spark settings, line {n}: {k} is set by the platform (the lakehouses, their files, lineage); leave it out.")
        if not v or len(v) > 1000:
            raise ApiError(f"Spark settings, line {n}: {k} needs a value (of up to 1000 characters).")
        if k in ("spark.driver.memory", "spark.executor.memory"):
            m = re.fullmatch(r"(\d+)([mMgG])", v)
            if not m or int(m.group(1)) * (2**20 if m.group(2) in "mM" else 2**30) > MAX_DRIVER:
                raise ApiError(f"Spark settings, line {n}: {k} like 2g or 1536m, at most 3g (a notebook server's memory).")
        if k == "spark.jars.packages" and not all(MAVEN_RE.match(x.strip()) for x in v.split(",")):
            raise ApiError(f"Spark settings, line {n}: packages as Maven coordinates, group:artifact:version, comma-separated.")
        out.append(f"{k} {v}")
    if len([l for l in out if l and not l.startswith("#")]) > 100:
        raise ApiError("At most 100 Spark settings.")
    return "\n".join(out).strip() + ("\n" if any(out) else "")


STREAM_KEYS = ("mode", "eventstreams", "max_failures", "failure_window")
STREAM_DEFAULTS = {"max_failures": 5, "failure_window": 30}
STREAM_MAX_MEMORY = 2 * 2**30            # a streaming job's driver: at most 2 GB (it runs all the time, next to batch runs)
STREAM_MASTERS = ("local[1]", "local[2]")


def spark_job_json(raw, label: str = "Spark job") -> str:
    """A script step run with Spark (a Spark job definition): {"args": [text...], "conf": {"spark.x": "v"}}, and for a
    streaming job (always on: streamjobs.py) also "mode": "streaming", the eventstreams it reads, and when it gives up
    ("max_failures" failures within "failure_window" minutes)."""
    try:
        v = json.loads(raw) if isinstance(raw, str) and raw.strip() else (raw or {})
    except ValueError:
        raise ApiError(f"{label}: arguments and Spark settings as JSON.")
    if not isinstance(v, dict) or set(v) - {"args", "conf", *STREAM_KEYS}:
        raise ApiError(f"{label}: arguments (a list) and Spark settings (spark.… = value), nothing else.")
    args, conf = v.get("args") or [], v.get("conf") or {}
    if not isinstance(args, list) or len(args) > 100 or any(not isinstance(a, (str, int, float)) or len(str(a)) > 1000 for a in args):
        raise ApiError(f"{label}: at most 100 arguments, each a text of up to 1000 characters.")
    if not isinstance(conf, dict) or len(conf) > 100:
        raise ApiError(f"{label}: at most 100 Spark settings.")
    for k, val in conf.items():
        if not SPARK_CONF_RE.match(str(k)):
            raise ApiError(f"{label}: Spark settings start with spark. ({str(k)[:60]!r} doesn't).")
        if SPARK_RESERVED.match(str(k)):
            raise ApiError(f"{label}: {k} is set by the platform (the lakehouses, their files, lineage); leave it out.")
        if len(str(val)) > 1000:
            raise ApiError(f"{label}: the value of {k} is too long.")
    out = {"args": [str(a) for a in args], "conf": {str(k): str(x) for k, x in conf.items()}}
    mode = str(v.get("mode") or "batch")
    if mode not in ("batch", "streaming"):
        raise ApiError(f"{label}: mode is batch or streaming.")
    if mode == "streaming":
        out.update(_streaming_options(v, out["conf"], label))
    return json.dumps(out)


def _streaming_options(v: dict, conf: dict, label: str) -> dict:
    """A streaming job's own settings, checked: the eventstreams it reads (names), when it gives up, and its size."""
    streams = v.get("eventstreams") or []
    if isinstance(streams, str):
        streams = [x.strip() for x in streams.replace(",", "\n").splitlines() if x.strip()]
    if not isinstance(streams, list) or len(streams) > 10 or any(not isinstance(x, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_.\-]{0,99}", x) for x in streams):
        raise ApiError(f"{label}: at most 10 eventstreams, by name (lowercase letters, digits, _ . -).")
    out = {"mode": "streaming", "eventstreams": sorted(set(streams))}
    for k, lo, hi in (("max_failures", 1, 20), ("failure_window", 5, 1440)):
        try:
            n = int(v.get(k) if v.get(k) not in (None, "") else STREAM_DEFAULTS[k])
        except (TypeError, ValueError):
            n = -1
        if not lo <= n <= hi:
            raise ApiError(f"{label}: {'failures before it gives up' if k == 'max_failures' else 'minutes those failures count for'}: {lo} to {hi}.")
        out[k] = n
    mem = conf.get("spark.driver.memory")
    if mem is not None:
        m = re.fullmatch(r"(\d+)([mMgG])", mem)
        if not m or int(m.group(1)) * (2**20 if m.group(2) in "mM" else 2**30) > STREAM_MAX_MEMORY:
            raise ApiError(f"{label}: a streaming job's spark.driver.memory like 1g or 1536m, at most 2g (it runs all the time).")
    if conf.get("spark.master", STREAM_MASTERS[-1]) not in STREAM_MASTERS:
        raise ApiError(f"{label}: a streaming job's spark.master is local[1] or local[2] (two cores at most).")
    return out


def streaming_of(p: dict | None) -> dict | None:
    """A streaming Spark job definition's settings ({"eventstreams", "max_failures", "failure_window", "lakehouse",
    "script", ...}), or None for anything else."""
    if not p or not is_spark_job(p) or not p.get("steps"):
        return None
    st = p["steps"][0]
    try:
        job = json.loads(st.get("parameters") or "{}")
    except ValueError:
        return None
    if job.get("mode") != "streaming":
        return None
    return {**STREAM_DEFAULTS, **job, "lakehouse": st.get("lakehouse"), "script": st.get("script")}


def _inner_clean(s: dict, i: int, label: str) -> list[dict]:
    """A For each's inner steps: a short list run in order for every item."""
    raw = s.get("inner") or "[]"
    try:
        lst = json.loads(raw) if isinstance(raw, str) else raw
        assert isinstance(lst, list) and all(isinstance(x, dict) for x in lst)
    except (ValueError, AssertionError):
        raise ApiError(f"{label}: the inner steps as a list of steps.")
    if not lst:
        raise ApiError(f"{label}: add at least one step to run for each item.")
    if len(lst) > 20:
        raise ApiError(f"{label}: at most 20 inner steps.")
    out = []
    for k, x in enumerate(lst, start=1):
        if x.get("kind") not in INNER_KINDS:
            raise ApiError(f"{label}, inner step {k}: {x.get('kind')!r} can't be used inside a For each.")
        c = {key: (json.dumps(v) if isinstance(v, (dict, list)) else str(v).strip()) for key, v in x.items()
             if key in INNER_KEYS and v not in (None, "")}
        if c.get("sql"):
            c["sql"] = c["sql"].rstrip(";")
        _normalize(c, f"{label}, inner step {k}")
        c["name"] = c.get("name") or f"step{i}_{k}"
        out.append(c)
    return out


class StepError(ApiError):
    """A problem of one step: the editor selects it (step 0 is the pipeline itself: its name, trigger, notifications)."""

    def __init__(self, step: int, message: str):
        super().__init__(message)
        self.step = step


def _of_step(i: int, e: ApiError) -> StepError:
    text = str(e)
    return StepError(i, text if re.match(r"(Step|Two steps)\b", text) else f"Step {i}: {text}")


async def check_files(pid: str, steps: list[dict]):
    """The notebooks and scripts steps run are there (a name without .ipynb finds the notebook). A name made of
    {{ values }} is only known when it runs."""
    from . import nbstore
    need = [(i, top) for i, top in enumerate(steps, start=1) if top.get("kind") in ("notebook", "script") or inner_steps(top)]
    if not need:
        return
    try:
        have = {f["name"] for f in await nbstore.list_files(pid)}
    except Exception as e:                                    # noqa: BLE001 — the files can't be listed now: the run will tell
        print(f"studio: notebooks of {pid} not checked: {e!r}", flush=True)
        return
    for i, top in need:
        inner = inner_steps(top)
        for s in [top, *inner]:
            _check_file(i, s, have)
        if inner:                                             # (a loop's steps are saved as JSON text: what was completed goes back in)
            top["inner"] = json.dumps(inner) if isinstance(top.get("inner"), str) else inner


def _check_file(i: int, s: dict, have: set[str]):
    if s.get("kind") not in ("notebook", "script"):
        return
    env = s.get("environment")
    if env and f"env-{env}.txt" not in have:
        raise StepError(i, f"Step {i}: there's no environment called {env} in this workspace.")
    key = s["kind"]
    v = str(s.get(key) or "").strip()
    if not v or "{{" in v:
        return
    if key == "notebook" and not v.endswith(".ipynb") and v + ".ipynb" in have:
        s[key] = v + ".ipynb"
    elif v not in have:
        what = "notebook" if key == "notebook" else "script"
        raise StepError(i, f"Step {i}: there's no {what} called {v.removesuffix('.ipynb')} in this workspace"
                           f"{' (renamed or deleted?)' if what == 'notebook' else ''}.")


def same_name(pid: str, name: str, own_id: int | None) -> dict | None:
    """Another pipeline of this workspace with that name (two are allowed, but hard to tell apart)."""
    return next((p for p in list_for(pid) if p["name"].strip().lower() == name.strip().lower() and p["id"] != own_id), None)


MAX_STEPS = 1_000


def validate(pid, steps, schedule, settings: dict | None = None):
    """Check the steps as a run would get them: templates filled in with the parameters' defaults."""
    if len(steps) > MAX_STEPS:
        raise ApiError(f"A pipeline has at most {MAX_STEPS:,} steps (one can run another).")
    _resolve_items(pid, steps)
    names, kinds = set(), {}
    inner_names = []
    for i, s in enumerate(steps, start=1):
        try:
            _normalize(s, f"Step {i}")
        except ApiError as e:
            raise _of_step(i, e) from None
        if s.get("kind") in LOOPS:
            inner = _inner_clean(s, i, f"Step {i}")
            s["inner"] = json.dumps(inner)
            inner_names += [x["name"] for x in inner]
        n = step_name(s, i)
        if n in names:
            raise StepError(i, f"Two steps are called {n}.")
        if s.get("after") not in (None, ""):
            try:
                lst = json.loads(s["after"]) if isinstance(s["after"], str) else s["after"]
                assert isinstance(lst, list)
                lst = [{"step": d} if isinstance(d, str) else d for d in lst]     # (a bare name: after it succeeds)
                assert all(isinstance(d, dict) for d in lst)
            except (ValueError, AssertionError):
                raise ApiError(f"Step {i}: 'runs after' as a list of {{\"step\", \"on\"}}.")
            for d in lst:
                ref, on = str((d or {}).get("step", "")), str((d or {}).get("on", "success"))
                if ref not in names:
                    raise ApiError(f"Step {i} runs after {ref!r}, which isn't a step before it "
                                   "(steps run after earlier steps only).")
                src = next(x for k, x in enumerate(steps[:i - 1], start=1) if step_name(x, k) == ref)
                if src["kind"] == "switch" and (on == "default" or on.removeprefix("case:") in cases_of(src) and on.startswith("case:")):
                    continue
                if on not in CONDITIONS:
                    raise ApiError(f"Step {i}: run after {ref} on success, failure, completion (or true / false after an If).")
                if on in ("true", "false") and kinds.get(ref) != "if":
                    raise ApiError(f"Step {i}: 'on {on}' is for steps after an If step; {ref} isn't one.")
            s["after"] = json.dumps([{"step": str(d["step"]), "on": str(d.get("on", "success"))} for d in lst])
        names.add(n)
        kinds[n] = s["kind"]
    for n in inner_names:
        if n in names:
            raise ApiError(f"Two steps are called {n} (inner steps count too).")
        names.add(n)
    from . import procedures
    room = procedures.Room()
    procedures.together(steps)
    for i, s in enumerate(steps, start=1):                    # EXEC of a saved query (procedures.py): it's there, with the right values
        try:
            procedures.in_steps(pid, [s], room)
        except ApiError as e:
            raise _of_step(i, e) from None
    rendered = check_templates(pid, steps, settings or {"parameters": []})
    for i, s in enumerate(rendered, start=1):                 # each on its own first: its problem names it
        try:
            _validate_rendered(pid, [s], None)
        except StepError:
            raise
        except ApiError as e:
            raise _of_step(i, e) from None
    try:
        _validate_rendered(pid, rendered, schedule)           # then together (the schedule, what may not be combined)
    except StepError:
        raise
    except ApiError as e:
        raise StepError(0, str(e)) from None


def cases_of(s: dict) -> list[str]:
    """A Switch's cases."""
    raw = s.get("cases")
    try:
        lst = json.loads(raw) if isinstance(raw, str) and raw.strip().startswith("[") else (raw or "").split(",") if isinstance(raw, (str, type(None))) else raw
    except ValueError:
        return []
    return [str(x).strip() for x in lst if str(x).strip()] if isinstance(lst, list) else []


def calls(steps: list[dict]) -> set[int]:
    """The pipelines these steps run (a Dataflow step: the dataflow's own pipeline)."""
    out = {int(s["target"]) for s in all_steps(steps) if s.get("kind") == "pipeline" and str(s.get("target", "")).isdigit()}
    flows = sorted({int(s["target"]) for s in all_steps(steps) if s.get("kind") == "dataflow" and str(s.get("target", "")).isdigit()})
    if flows:
        try:
            out |= {r["pipeline_id"] for r in db.q(f"select pipeline_id from dataflows where id in ({','.join('?' * len(flows))})", *flows) if r["pipeline_id"]}
        except Exception:                                     # noqa: BLE001 — (no dataflows table yet: none)
            pass
    return out


def dataflow_pipeline(pid: str, df_id) -> dict:
    """The pipeline that runs a dataflow of this workspace (a Dataflow step runs its steps inside the run)."""
    r = db.q("select name, pipeline_id from dataflows where project_id=? and id=?", pid, int(df_id)) if str(df_id).isdigit() else []
    if not r:
        raise ApiError("Dataflow: pick a dataflow of this workspace.")
    if not r[0]["pipeline_id"]:
        raise ApiError(f"Dataflow {r[0]['name']} has no pipeline yet: save it once on its page.")
    return {"name": r[0]["name"], "pipeline_id": r[0]["pipeline_id"]}


def _resolve_items(pid: str, steps: list[dict]):
    """Dataflow and semantic model steps may name the item: kept as its id (it may be renamed)."""
    def one(s: dict):
        t = str(s.get("target") or "").strip()
        if s.get("kind") == "dataflow" and t and not t.isdigit():
            r = db.q("select id from dataflows where project_id=? and lower(name)=?", pid, t.lower())
            if not r:
                raise ApiError(f"Dataflow: there's no dataflow called {t} in this workspace.")
            s["target"] = str(r[0]["id"])
        if s.get("kind") == "semantic" and t and not t.isdigit():
            r = db.q("select id from semantic_models where project_id=? and name=?", pid, t.lower())
            if not r:
                raise ApiError(f"Refresh semantic model: there's no semantic model called {t} in this workspace.")
            s["target"] = str(r[0]["id"])
    for i, s in enumerate(steps, start=1):
        try:
            one(s)
            if inner_steps(s):
                inner = inner_steps(s)
                for x in inner:
                    one(x)
                s["inner"] = json.dumps(inner) if isinstance(s.get("inner"), str) else inner
        except ApiError as e:
            raise _of_step(i, e) from None


def reachable(pid: str, steps: list[dict]) -> dict[int, dict]:
    """The pipelines these steps run, and the ones those run, …: {id: pipeline}."""
    have = {p["id"]: p for p in list_for(pid)}
    out, todo = {}, list(calls(steps))
    while todo:
        i = todo.pop()
        if i in have and i not in out:
            out[i] = have[i]
            todo += calls(have[i]["steps"])
    return out


def callers(pid: str, pipeline_id: int) -> list[str]:
    return [p["name"] for p in list_for(pid) if pipeline_id in calls(p["steps"])]


def _other_ref(target) -> bool:
    from . import pipelinegrants as pg
    return pg.parse(target) is not None


def check_calls(pid: str, own_id: int | None, steps: list[dict]):
    """Run pipeline steps: no circles, not too deep, and parameters the other pipeline has."""
    if own_id and own_id in reachable(pid, steps):
        raise ApiError("These pipelines would run each other in a circle.")

    known: dict[tuple[int, int], int] = {}                # (each once per depth)

    def depth(ids, n=0):
        if not ids or n > MAX_DEPTH:
            return n
        for i in ids:
            if (i, n) not in known:
                known[i, n] = depth(calls(have[i]["steps"]), n + 1) if i in have else n + 1
        return max(known[i, n] for i in ids)
    have = reachable(pid, steps)
    if depth(calls(steps)) > MAX_DEPTH:
        raise ApiError(f"Pipelines running pipelines: at most {MAX_DEPTH} deep.")
    from . import pipelinegrants as pg
    for s in all_steps(steps):
        if s.get("kind") == "dataflow":
            child = have.get(dataflow_pipeline(pid, s.get("target"))["pipeline_id"])
            if child is None:
                raise ApiError("Dataflow: its pipeline isn't there any more; save the dataflow again on its page.")
            continue
        if s.get("kind") == "pipeline" and pg.parse(s.get("target")):          # another workspace's: a run of its own there
            other, ref = pg.parse(s["target"])
            child = pg.check(pid, other, ref)
            if s.get("mode") not in (None, "", "wait"):
                raise ApiError("Run pipeline in another workspace: start it (and go on), or wait until it ends (mode \"wait\").")
            pg.check_values(child, json.loads(s["parameters"]) if s.get("parameters") else {})
            continue
        if s.get("kind") == "pipeline":
            child = have.get(int(s["target"])) if str(s.get("target", "")).isdigit() else None
            if child is None:
                raise ApiError("Run pipeline: pick a pipeline of this workspace.")
            if any(x["kind"] in ("alert", "report") for x in child["steps"]):
                raise ApiError(f"{child['name']} is an alert or a report subscription: it can't be run as a step.")
            run_values(child["settings"], {k: str(v) for k, v in (json.loads(s["parameters"]) if s.get("parameters") else {}).items()})


def child_for_run(pid: str, steps: list[dict], pipeline_id: int, values: dict) -> dict:
    """What a Run pipeline step executes inside its run: the other pipeline's steps as they are now."""
    child = reachable(pid, steps).get(pipeline_id)
    if child is None:
        raise ApiError("this run has no step that runs that pipeline")
    if any(x["kind"] in ("alert", "report") for x in child["steps"]):
        raise ApiError(f"{child['name']} can't be run as a step")
    values = {k: "" if v is None else v if isinstance(v, str) else json.dumps(v) for k, v in values.items()}
    params = run_values(child["settings"], values)
    _validate_rendered(pid, check_templates(pid, child["steps"], child["settings"], values), None)
    return {"name": child["name"], "params": params, "steps": launch_steps(child["steps"])}


# ── each step kind's own rules (_validate_rendered) ──
def _check_lookup(pid, s, steps):
    if not (s.get("lakehouse") and s.get("sql", "").strip()):
        raise ApiError("Lookup steps need a lakehouse and a query.")
    if s.get("mode", "first") not in ("first", "all"):
        raise ApiError("Lookup: first row or all rows.")


def _check_set(pid, s, steps):
    if not NAME_RE.match(s.get("variable", "")):
        raise ApiError("Set variable: a variable name (letters, digits, _).")


def _check_until(pid, s, steps):
    if not s.get("condition", "").strip():
        raise ApiError("Until steps need a condition, e.g. steps.check.json.status == 'done'.")
    for k, what, lo, hi, d in (("tries", "tries", 1, 100, "10"), ("value", "seconds between tries", 0, 3600, "30")):
        if not re.fullmatch(r"\d{1,4}", s.get(k) or d) or not lo <= int(s.get(k) or d) <= hi:
            raise ApiError(f"Until: {what} {lo} to {hi}.")
    _validate_rendered(pid, inner_steps(s), None)


def _check_switch(pid, s, steps):
    if not s.get("condition", "").strip():
        raise ApiError("Switch steps need a value to look at, e.g. steps.kind.value or region.")
    cs = cases_of(s)
    if not 1 <= len(cs) <= 20 or len(set(cs)) != len(cs) or any(c == "default" or len(c) > 60 or ":" in c for c in cs):
        raise ApiError("Switch: 1 to 20 different cases (60 characters at most, without ':', and not 'default').")


def _check_pipeline(pid, s, steps):
    if not re.fullmatch(r"\d{1,12}", str(s.get("target", ""))) and not _other_ref(s.get("target")):
        raise ApiError("Run pipeline: pick a pipeline of this workspace.")


def _check_dataflow(pid, s, steps):
    dataflow_pipeline(pid, s.get("target"))


def _check_semantic(pid, s, steps):
    from . import semantic
    if not re.fullmatch(r"\d{1,12}", str(s.get("target", ""))):
        raise ApiError("Refresh semantic model: pick a semantic model of this workspace.")
    m = semantic.get(pid, int(s["target"]))
    if not (m.get("lakehouse") and m.get("schema_name")):
        raise ApiError(f"Refresh semantic model: {m['name']} isn't published yet; publish it once (its page, or publish_semantic_model), "
                       "then this step publishes it there again.")


def _check_foreach(pid, s, steps):
    if not s.get("items", "").strip():
        raise ApiError("For each steps need a list, e.g. steps.regions.rows or ['EU', 'US'].")
    if s.get("on_error", "stop") not in ("stop", "continue"):
        raise ApiError("For each, when an item fails: stop or continue.")
    if not re.fullmatch(r"[1-4]?", str(s.get("at_once") or "")):
        raise ApiError("For each: 1 to 4 items at the same time.")
    if str(s.get("at_once") or "1") != "1":
        bad = {x["kind"] for x in inner_steps(s)} & {"set", "notebook", "script", "pipeline"}
        if bad:
            raise ApiError(f"For each, several items at the same time: not with {', '.join(KIND_LABELS[k] for k in sorted(bad))} steps "
                           "(notebooks, scripts and other pipelines run one at a time; items would overwrite each other's variables).")
    _validate_rendered(pid, inner_steps(s), None)


def _check_if_step(pid, s, steps):
    if not s.get("condition", "").strip():
        raise ApiError("If steps need a condition, e.g. steps.check.value > 0.")


def _check_fail(pid, s, steps):
    if not s.get("value", "").strip():
        raise ApiError("Fail steps need a message.")


def _check_wait(pid, s, steps):
    try:
        secs = int(float(s.get("value") or 0))
    except ValueError:
        raise ApiError("Wait: a number of seconds.")
    if not 1 <= secs <= 6 * 3600:
        raise ApiError("Wait: 1 second to 6 hours.")


def _check_web(pid, s, steps):
    if not re.match(r"^https?://[^\s]+$", s.get("source_url", "")):
        raise ApiError("Web steps need an http(s) URL.")
    if s.get("headers"):
        try:
            h = json.loads(s["headers"])
        except ValueError:
            raise ApiError('Web step headers as a JSON object, e.g. {"Authorization": "Bearer …"}.')
        if not isinstance(h, dict) or not all(isinstance(v, str) for v in h.values()):
            raise ApiError('Web step headers as a JSON object of texts.')


def _check_notebook(pid, s, steps):
    if not s.get("notebook"):
        raise ApiError("Pick a notebook for each notebook step.")
    _check_environment(pid, s, steps)


def _check_environment(pid, s, steps):
    from . import environments
    if s.get("environment"):
        environments.named(s["environment"])


def _check_sql(pid, s, steps):
    if s.get("connection"):
        sql_on_connection(pid, s)
    else:
        if not (s.get("lakehouse") and s.get("sql", "").strip()):
            raise ApiError("SQL steps need a lakehouse (or a database connection) and a statement.")
        if s.get("mode") or s.get("target") or s.get("parameters"):
            raise ApiError("SQL on a lakehouse: a statement or a script; a stored procedure with parameters, or mode batch, is for SQL on a database connection.")


def _check_script_name(pid, s, steps):
    if not s.get("script", "").endswith(".py"):
        raise ApiError("Script steps run a .py file from the workspace.")


def _check_script_lakehouse(pid, s, steps):
    if s.get("lakehouse"):
        from . import lakefiles
        if lakefiles.project_of(s["lakehouse"]) != pid:
            raise ApiError(f"Spark job: {s['lakehouse']!r} isn't one of this workspace's lakehouses.")


def _check_alert(pid, s, steps):
    if not (s.get("lakehouse") and s.get("sql", "").strip()):
        raise ApiError("Alerts need a lakehouse and a SQL condition (fires when it returns rows).")
    from . import alerts
    acts = alerts.clean(s.get("actions"), pid)
    if s.get("source_url") and not re.match(r"^https?://[^\s]+$", s["source_url"]):
        raise ApiError("The alert's webhook is an http(s) URL.")
    if not s.get("source_url") and not acts:
        raise ApiError("An alert needs something to do: a webhook, an email, a pipeline or a notebook.")
    if s.get("mode") not in (None, "", "change"):
        raise ApiError("An alert acts at every check, or on change.")


def _check_mirror(pid, s, steps):
    if s.get("mode") == "stream":        # a database's changes into an eventstream (cdc.Stream)
        from . import connections, realtime as rt
        if not s.get("connection"):
            raise ApiError("A change stream needs a connection.")
        ck = connections.get_usable(pid, s["connection"])["kind"]
        if ck not in ("postgres", "mysql", "mssql", *connections.STREAM_KINDS):
            raise ApiError("Into an eventstream: a database's changes (Postgres, MySQL/MariaDB, SQL Server) or an outside stream (Kafka, MQTT, RabbitMQ, Kinesis, Pub/Sub).")
        if ck in connections.STREAM_KINDS:
            src = s.get("source_url") or ""
            levels = src.split("/")
            if not SOURCE_RE[ck].match(src) or (ck == "mqtt" and any(("#" in x and (x != "#" or i != len(levels) - 1)) or ("+" in x and x != "+")
                                                                     for i, x in enumerate(levels))):
                raise ApiError(SOURCE_HELP[ck])
        elif not re.match(r"^[A-Za-z_][\w$]{0,62}$", s.get("source_url", "") or "public"):
            raise ApiError("Mirror: the source schema name looks wrong.")
        if s.get("tables") and ck in connections.STREAM_KINDS:
            raise ApiError("A table list is for a database's changes, not an outside stream.")
        mirror_tables(s.get("tables"))
        if not re.match(r"^[a-z0-9][a-z0-9._-]{0,100}$", s.get("target", "")):
            raise ApiError("The eventstream: lowercase letters, digits, '.', '_' and '-'.")
        from . import wsevents
        if s["target"] == wsevents.TOPIC:
            raise ApiError(f"{wsevents.TOPIC} is the workspace's own events: send the changes to another eventstream.")
        if rt.info(pid) is None:
            raise ApiError("Turn on real-time for this workspace first (New item → Eventstream).")
    elif s.get("mode") == "open":   # open mirroring: change files in a landing zone in Files
        if not s.get("lakehouse"):
            raise ApiError("Open mirroring needs a lakehouse (its landing zone is in that lakehouse's Files).")
        if not re.match(r"^Files/[A-Za-z0-9_][A-Za-z0-9_ .-]{0,100}/?$", s.get("source_url", "")) or ".." in s.get("source_url", ""):
            raise ApiError("Open mirroring: the landing zone is a folder of the lakehouse's Files, e.g. Files/LandingZone.")
        if not re.match(r"^[a-z][a-z0-9_]{0,62}$", s.get("target", "")):
            raise ApiError("Open mirroring: target schema (lowercase, digits, _).")
        if s.get("tables"):
            raise ApiError("Open mirroring takes the tables that arrive in its landing zone: no table list.")
    else:
        if not (s.get("connection") and s.get("lakehouse")):
            raise ApiError("Mirror steps need a connection and a lakehouse.")
        if not re.match(r"^[A-Za-z_][\w$]{0,62}$", s.get("source_url", "") or "public"):
            raise ApiError("Mirror: the source schema name looks wrong.")
        if not re.match(r"^[a-z][a-z0-9_]{0,62}$", s.get("target", "")):
            raise ApiError("Mirror: target schema (lowercase, digits, _).")
        mirror_tables(s.get("tables"))
        if s.get("mode") not in (None, "", "overwrite", "cdc"):
            raise ApiError("Mirror: mode is overwrite (copy everything), cdc (only what changed) or stream (into an eventstream).")
        if s.get("mode") == "cdc":
            from . import connections
            if connections.get_usable(pid, s["connection"])["kind"] not in ("postgres", "mysql", "mssql"):
                raise ApiError("Only what changed (CDC) works with Postgres, MySQL/MariaDB and SQL Server; other sources are copied whole.")


def _check_copy_from_connection(pid, s, steps):
    if s.get("connection"):
        from . import connections
        ck = connections.get_usable(pid, s["connection"])["kind"]
        tgt = s.get("target", "")
        if ck in ("rest", "sftp") and (s.get("watermark") or s.get("deleted")):
            raise ApiError("Copy from an API or SFTP: no 'only what's new' column or deleted rows (SFTP copies only new files by itself).")
        if ck == "rest":                              # an API's records into a table (pipelines' copysources.py)
            if not re.match(r"^/[^\s#]{0,2000}$", s.get("source_url", "")):
                raise ApiError("Copy from an API: the request's path, e.g. /orders?status=open (after the connection's base path).")
            rest_options(s.get("parameters", ""))
            if s.get("method") not in (None, "", "GET", "POST"):
                raise ApiError("Copy from an API: GET or POST.")
            if s.get("method") == "POST" and (s.get("body") or "").strip():
                try:                                  # ({{ }} filled in at the run: checked with a stand-in)
                    json.loads(re.sub(r"\{\{(?:(?!\{\{).)*?\}\}", "0", s["body"]))
                except ValueError as e:
                    raise ApiError(f"Copy from an API: the body isn't JSON ({e}).") from None
        elif ck == "sftp":                            # files of an SFTP server into Files or a table
            if not re.match(r"^/[^\s]{0,1000}$", s.get("source_url", "")) or ".." in s.get("source_url", "").split("/"):
                raise ApiError("Copy from SFTP: a path on the server, e.g. /outgoing/*.csv or /outgoing/orders.parquet.")
            if tgt.startswith("Files/"):
                if ".." in tgt.split("/") or not re.match(r"^Files/[\w.\- /]{1,300}$", tgt):
                    raise ApiError("Copy into Files/<folder> (letters, digits, _ . - /).")
                if s.get("mode") == "upsert":
                    raise ApiError("Files are copied as they are: replace or add.")
        elif ck in ("postgres", "mysql", "mssql"):
            if not s.get("sql", "").strip():
                raise ApiError("Copy from a connection needs a source query.")
        else:
            raise ApiError("Copy steps read from databases, REST APIs and SFTP servers: that connection is none of them.")
        if not (ck == "sftp" and tgt.startswith("Files/")):
            t = tgt.split(".")
            if len(t) != 2 or not all(re.match(r"^[a-z][a-z0-9_]{0,62}$", x) for x in t):
                raise ApiError("Copy target as <schema>.<table>.")


FILE_OPTIONS = {"delimiter": "the character between values (tab: \"tab\")", "quote": "the character around values", "comment": "the character that starts a comment line",
                "skip_rows": "lines to leave out at the top", "null": "what stands for no value", "all_text": "every column as text",
                "header": "false: the first line is data", "encoding": "utf-8, latin-1 or utf-16", "file": "which file of a .zip (wildcards: several)"}
SECRET_HEADERS = re.compile(r"authorization|cookie|token|secret|password|api.?key|^x-.*key$", re.I)


def _check_file_options(s) -> None:
    """A Copy's file_options: how the files of a URL, of Files or of an SFTP server are written."""
    try:
        o = json.loads(s["file_options"])
    except ValueError:
        o = None
    if not isinstance(o, dict):
        raise ApiError('Copy: file_options is a JSON object, e.g. {"delimiter": "tab", "comment": "#"}.')
    if unknown := sorted(set(o) - set(FILE_OPTIONS)):
        raise ApiError(f"Copy: no file option {', '.join(unknown)}. There are: " + "; ".join(f"{k} ({v})" for k, v in FILE_OPTIONS.items()) + ".")
    one = lambda v: isinstance(v, str) and len(v) == 1 and v not in "\r\n"           # noqa: E731
    if "delimiter" in o and not (one(o["delimiter"]) or o["delimiter"] in ("tab", "\\t")):
        raise ApiError('Copy: the delimiter is one character, or "tab".')
    if "quote" in o and not (o["quote"] == "" or one(o["quote"])):
        raise ApiError("Copy: the quote is one character, or empty for none.")
    if "comment" in o and not one(o["comment"]):
        raise ApiError("Copy: a comment line starts with one character, e.g. #.")
    if "skip_rows" in o and (type(o["skip_rows"]) is not int or not 0 <= o["skip_rows"] <= 10_000):
        raise ApiError("Copy: skip_rows is a number of lines, 0 to 10,000.")
    nulls = [o["null"]] if isinstance(o.get("null"), str) else o.get("null", [])
    if not isinstance(nulls, list) or len(nulls) > 10 or not all(isinstance(x, str) and len(x) <= 50 for x in nulls):
        raise ApiError('Copy: null is a text, or a list of up to 10, e.g. ["-", "NA"].')
    for k in ("all_text", "header"):
        if k in o and not isinstance(o[k], bool):
            raise ApiError(f"Copy: {k} is true or false.")
    if o.get("encoding", "utf-8") not in ("utf-8", "latin-1", "utf-16"):
        raise ApiError("Copy: the encoding is utf-8, latin-1 or utf-16.")
    if "file" in o and not (isinstance(o["file"], str) and 0 < len(o["file"]) <= 300):
        raise ApiError("Copy: file is a file's name in the .zip, or a wildcard such as *.csv.")


def _check_copy_headers(s) -> None:
    if s.get("connection"):
        raise ApiError("Copy: request headers are for copies from a URL; a connection has its own.")
    try:
        h = json.loads(s["headers"])
    except ValueError:
        h = None
    if not isinstance(h, dict) or not all(isinstance(v, str) and "\n" not in v + k and "\r" not in v + k for k, v in h.items()):
        raise ApiError('Copy: request headers as a JSON object of texts, e.g. {"User-Agent": "our-team"}.')
    if bad := [k for k in h if SECRET_HEADERS.search(k)]:
        raise ApiError(f"Copy: {', '.join(bad)} holds a credential, and anyone who may edit the pipeline would see it: make a REST API "
                       "connection with it and copy from that.")


def _check_copy_options(pid, s, steps):
    if s.get("headers"):
        _check_copy_headers(s)
    if s.get("file_options"):
        if s.get("connection") and _conn_kind(pid, s["connection"], shared=True) != "sftp" or s.get("target", "").startswith("Files/"):
            raise ApiError("Copy: file_options are for files (a URL, Files or SFTP) loaded into a table.")
        _check_file_options(s)
    if s.get("parameters") and not (s.get("connection") and _conn_kind(pid, s["connection"], shared=True) == "rest"):
        raise ApiError("Copy: options (parameters) are for copies from an API only.")


def _check_copy_from_files(pid, s, steps):
    if not s.get("connection"):
        src, tgt = s.get("source_url", ""), s.get("target", "")
        if not src.startswith(("https://", "http://", "Files/")):
            raise ApiError("Copy steps need a source: a URL (http/https) or Files/<path> in the lakehouse.")
        if src.startswith("Files/"):
            if ".." in src.split("/") or (src.endswith("/") and not s.get("watermark")) or len(src) > 1000:
                raise ApiError("Copy from Files: one file, Files/<path> (a folder, Files/<folder>/, with only what's new).")
            if tgt.startswith("Files/"):
                raise ApiError("Copy from Files loads into a table.")
        if tgt.startswith("Files/"):
            if ".." in tgt.split("/") or not re.match(r"^Files/[\w.\- /]{1,300}$", tgt):
                raise ApiError("Copy into Files/<folder> (letters, digits, _ . - /).")
        else:
            t = tgt.split(".")
            if len(t) != 2 or not all(re.match(r"^[a-z][a-z0-9_]{0,62}$", x) for x in t):
                raise ApiError("Copy target as <schema>.<table> or Files/<folder>.")


def _check_refresh(pid, s, steps):
    if not s.get("lakehouse"):
        raise ApiError("Refresh steps need a lakehouse.")
    if s.get("target") and not re.match(r"^[a-z_][a-z0-9_]{0,62}\.[a-z_][a-z0-9_]{0,62}$", s["target"]):
        raise ApiError("Refresh: one lake view as <schema>.<name>, or leave it empty for all.")


def _check_quality(pid, s, steps):
    if not s.get("lakehouse"):
        raise ApiError("Quality steps need a lakehouse.")
    if s.get("target") and not re.match(r"^[a-z_][a-z0-9_]{0,62}\.[a-z_][a-z0-9_]{0,62}$", s["target"]):
        raise ApiError("Quality checks: one table as <schema>.<table>, or leave it empty for all that have checks.")
    if s.get("mode") not in (None, "", "warn", "quarantine"):
        raise ApiError("Quality checks: mode is empty (a failing check fails the step), warn, or quarantine.")
    if s.get("mode") == "quarantine" and not s.get("target"):
        raise ApiError("Quality checks in quarantine mode: name the table (<schema>.<table>) whose failing rows move aside.")


def _check_delete(pid, s, steps):
    from . import lakefiles
    if not s.get("lakehouse"):
        raise ApiError("Delete steps need a lakehouse.")
    lakefiles.delete_target(s.get("source_url", ""))
    if not re.fullmatch(r"\d{0,4}", (s.get("value") or "").strip()):
        raise ApiError("Delete: a number of days (0 to 9999), or empty for all.")
    if (s.get("value") or "").strip() and not s["source_url"].startswith("Files/"):
        raise ApiError("Delete, older than some days: for Files only (a table: a SQL step with DELETE … WHERE).")


def _check_ai(pid, s, steps):
    if not s.get("lakehouse"):
        raise ApiError("AI transform steps need a lakehouse.")
    src = s.get("source_url", "")
    if not src.startswith("Files/") or ".." in src.split("/") or len(src) > 1000 or "{{" in src:
        raise ApiError("AI transform: the source is Files/<folder>/ (its new files) or Files/<file>.")
    if not re.match(r"^[a-z][a-z0-9_]{0,62}\.[a-z][a-z0-9_]{0,62}$", s.get("target", "")):
        raise ApiError("AI transform: the table as <schema>.<table>.")


def _check_eventhouse(pid, s, steps):
    if not s.get("sql", "").strip():
        raise ApiError("Eventhouse steps need a statement.")


def _check_report(pid, s, steps):
    if (len(steps) != 1 or not re.fullmatch(r"(app:)?\d{1,9}", s.get("target", ""))):
        raise ApiError("Report subscriptions are made on the report's page (an app's on the app's page); a pipeline can't have other steps beside one.")


def _check_function(pid, s, steps):
    from . import udf
    m = udf.TARGET.match(s.get("target", ""))
    if not m:
        raise ApiError("Function steps need a function: <item>.<function>.")
    if m[2] not in {f["name"] for f in udf.find(pid, m[1])["functions"]}:
        raise ApiError(f"There's no function {m[2]} in {m[1]}.")


def _check_approval(pid, s, steps):
    from . import approvals
    approvals.hours(s.get("value"))


def _check_email(pid, s, steps):
    from . import mailer
    if not mailer.addresses(s.get("to")):
        raise ApiError("Email steps need at least one address (a member of this workspace).")
    if not s.get("subject", "").strip():
        raise ApiError("Email steps need a subject.")


def _check_copy_mode(pid, s, steps):
    mode = s.get("mode") or "overwrite"
    if mode not in ("append", "overwrite", "upsert"):
        raise ApiError("Copy mode is overwrite, append or upsert.")
    if s.get("watermark"):
        if not s.get("connection"):
            if s["watermark"] != "new":
                raise ApiError("Only what's new, from files: \"new\" (a column is for copies from a database).")
            if s.get("source_url", "").endswith("/") and mode == "overwrite" and not s.get("target", "").startswith("Files/"):
                raise ApiError("Only what's new of a folder: the rows are added to the table, or update it (not replace it).")
        elif mode == "overwrite":
            raise ApiError("Only what's new: the rows are added to the table, or update it (not replace it).")
        elif not re.match(r"^[A-Za-z_][\w$ ]{0,62}$", s["watermark"].strip()):
            raise ApiError("Only what's new: one column, e.g. updated_at.")
    if s.get("leading_zeros", "") not in ("", "text", "number"):
        raise ApiError("Values with leading zeros: text (kept as written, for codes) or number.")
    if s.get("deleted"):
        if s["deleted"] not in ("delete", "mark"):
            raise ApiError("Deleted rows: delete, mark, or empty (they stay).")
        if not s.get("connection") or mode != "upsert":
            raise ApiError("Deleted rows can be followed by a copy from a database that updates rows (upsert).")
    if mode == "upsert":
        if s.get("target", "").startswith("Files/"):
            raise ApiError("Upsert copies into a table, not into Files.")
        keys = [k.strip() for k in s.get("keys", "").split(",") if k.strip()]
        if not keys:
            raise ApiError("Upsert needs key columns: the columns that identify a row, e.g. order_id.")
        if len(keys) > 20 or not all(len(k) <= 128 for k in keys):
            raise ApiError("Upsert: at most 20 key columns.")


# kind -> its checks before and after the step's connection is looked up (the order decides which message comes first)
_STEP_CHECKS = {
    "lookup": ((_check_lookup,), ()),
    "set": ((_check_set,), ()),
    "until": ((_check_until,), ()),
    "switch": ((_check_switch,), ()),
    "pipeline": ((_check_pipeline,), ()),
    "dataflow": ((_check_dataflow,), ()),
    "semantic": ((_check_semantic,), ()),
    "foreach": ((_check_foreach,), ()),
    "if": ((_check_if_step,), ()),
    "fail": ((_check_fail,), ()),
    "wait": ((_check_wait,), ()),
    "web": ((_check_web,), ()),
    "notebook": ((_check_notebook,), ()),
    "sql": ((_check_sql,), ()),
    "script": ((_check_script_name, _check_script_lakehouse, _check_environment), ()),
    "alert": ((_check_alert,), ()),
    "mirror": ((), (_check_mirror,)),
    "copy": ((), (_check_copy_from_connection, _check_copy_options, _check_copy_from_files, _check_copy_mode)),
    "refresh": ((), (_check_refresh,)),
    "quality": ((), (_check_quality,)),
    "delete": ((), (_check_delete,)),
    "ai": ((), (_check_ai,)),
    "eventhouse": ((), (_check_eventhouse,)),
    "report": ((), (_check_report,)),
    "function": ((), (_check_function,)),
    "approval": ((), (_check_approval,)),
    "email": ((), (_check_email,)),
}


def _check_connection(pid, s):
    if s.get("connection"):
        from . import connections
        (connections.get_usable if s["kind"] in connections.SHARED_STEPS else connections.get)(pid, s["connection"])   # must exist in this workspace (or be shared with it)


def _validate_rendered(pid, steps, schedule):
    for s in steps:
        if s["kind"] not in KINDS:
            raise ApiError(f"unknown step type {s['kind']!r}")
        before, after = _STEP_CHECKS.get(s["kind"], ((), ()))
        for check in before:
            check(pid, s, steps)
        _check_connection(pid, s)
        for check in after:
            check(pid, s, steps)
    if not steps:
        raise ApiError("A pipeline needs at least one step.")
    from . import schedules
    schedules.validate(schedule)


SQL_DB_KINDS = ("postgres", "mysql", "mssql")
PROC_RE = re.compile(r"^[A-Za-z_][\w$]{0,127}(\.[A-Za-z_][\w$]{0,127}){0,2}$")      # (as poldrix_pipelines/dbscript.py)


def sql_on_connection(pid: str, s: dict):
    """Fabric's Script activity on an external database: statements and/or a stored procedure (target) with parameters,
    on a Postgres, MySQL/MariaDB or SQL Server connection (poldrix_pipelines/dbscript.py runs it, with the connection's login)."""
    from . import connections
    if s.get("lakehouse"):
        raise ApiError("SQL step: on a lakehouse or on a database connection, not both.")
    if connections.get(pid, s["connection"])["kind"] not in SQL_DB_KINDS:
        raise ApiError("SQL on a connection: a Postgres, MySQL/MariaDB or SQL Server connection.")
    if not (s.get("sql", "").strip() or s.get("target")):
        raise ApiError("SQL on a connection needs a statement, or a stored procedure to call (target).")
    if s.get("target") and not PROC_RE.match(s["target"]):
        raise ApiError("SQL on a connection: the stored procedure as name or schema.name (letters, digits, _ and $).")
    if s.get("mode") not in (None, "", "batch"):
        raise ApiError("SQL on a connection: mode empty (statements split at ;) or batch (sent as one batch, e.g. T-SQL or a DO block).")
    if s.get("parameters"):
        if not s.get("target"):
            raise ApiError("SQL on a connection: parameters are the stored procedure's (target); in statements, put values in with {{ x | sql }}.")
        prm = json.loads(s["parameters"]) if isinstance(s["parameters"], str) else s["parameters"]
        if len(prm) > 50 or any(isinstance(v, list) for v in prm.values()) or any(not re.match(r"^[A-Za-z_]\w{0,127}$", str(k)) for k in prm):
            raise ApiError("SQL on a connection: at most 50 procedure parameters, by name, each a text, number, true/false or null.")


def parameters_json(value) -> str:
    """A notebook step's parameters (papermill: they replace the notebook's parameters cell) as a
    JSON object of names to simple values; accepts a dict or its JSON text."""
    if isinstance(value, str):
        try:
            value = json.loads(value) if value.strip() else {}
        except ValueError:
            raise ApiError('Parameters as a JSON object, e.g. {"run_date": "2026-11-23", "limit": 100}.')
    if not isinstance(value, dict):
        raise ApiError('Parameters as a JSON object, e.g. {"run_date": "2026-11-23", "limit": 100}.')
    for k, v in value.items():
        if not re.match(r"^[A-Za-z_]\w{0,62}$", str(k)):
            raise ApiError(f"Parameter name {k!r}: letters, digits and _, not starting with a digit.")
        if not (v is None or isinstance(v, (str, int, float, bool)) or
                (isinstance(v, list) and all(isinstance(x, (str, int, float, bool)) for x in v))):
            raise ApiError(f"Parameter {k}: a text, number, true/false, null or a list of those.")
    return json.dumps(value) if value else ""


def is_spark_job(p: dict) -> bool:
    return bool((p.get("settings") or {}).get("spark_job"))


def _keep_job(pid, settings: dict, steps: list[dict]):
    """settings["copy_job"] stays only with the very steps it makes (copyjobs.matches); settings["spark_job"] only
    while the pipeline is one script step run with Spark."""
    if settings.get("spark_job") and not (len(steps) == 1 and steps[0].get("kind") == "script" and steps[0].get("lakehouse")):
        settings.pop("spark_job")
    if "copy_job" in settings:
        from . import copyjobs
        if not copyjobs.matches(pid, settings["copy_job"], steps):
            settings.pop("copy_job")


def _no_schedule_if_streaming(settings: dict, steps: list[dict], schedule, raw: dict):
    """A streaming job runs all the time once started (streamjobs.py): no schedule or trigger, and the job restarts itself."""
    if streaming_of({"settings": settings, "steps": steps}) is None:
        return
    if (schedule or "").strip() or raw.get("triggers"):
        raise ApiError("A streaming job runs all the time once you start it: leave the schedule and triggers out.")
    st = steps[0]
    if str(st.get("retries") or "0") != "0" or str(st.get("timeout") or "0") != "0":
        raise ApiError("A streaming job restarts itself when it fails (and gives up after the failures you set): no tries again or time limit.")


def failure_mail(user: User | None) -> dict:
    """A new pipeline's notification when its creator didn't choose one: an email to them when a run fails ({} without an
    address). They change or remove it in the pipeline's settings."""
    email = str(((getattr(user, "claims", None) or {}).get("email")) or "").strip().lower() if user else ""
    try:
        from . import mailer
        return {"on": "failure", "emails": mailer.addresses([email])} if email else {}
    except ApiError:
        return {}


def mail_note(settings: dict) -> str:
    """What to know about a pipeline's email notification: nothing, or that this platform sends no email."""
    from . import mailer
    if (settings.get("notify") or {}).get("emails") and not mailer.enabled():
        return "This platform has no email set up (an admin sets SMTP_HOST): the run emails aren't sent. A webhook works without."
    return ""


def create(pid, name, steps, schedule, user: User, settings: dict | None = None) -> int:
    raw = dict(settings or {})
    if "notify" not in raw and raw.get("notebook_run") is not True:   # (by default: its creator hears when a run fails)       # (by default: its creator hears when a run fails)
        raw["notify"] = failure_mail(user)
    settings = settings_clean(raw)
    _keep_job(pid, settings, steps)
    validate(pid, steps, schedule, settings)
    check_approvers(steps, user)
    _no_schedule_if_streaming(settings, steps, schedule, raw)
    check_calls(pid, None, steps)
    from . import triggers
    settings["schedules"], settings["triggers"] = raw.get("schedules") or [], triggers.clean(pid, None, raw.get("triggers"))
    triggers.check_writes(pid, steps, settings["triggers"])
    schedule = _sync_schedules(settings, schedule)
    new = db.x("insert into pipelines (project_id,name,steps,schedule,created_by,created_at,settings,updated_by) "
               "values (?,?,?,?,?,?,?,?)", pid, name, json.dumps(steps), schedule or None,
               user.username, db.now(), json.dumps(settings), user.username)
    from . import landingrules
    landingrules.carry(pid, steps, user.username)
    return new


def update(pid, pipeline_id, name, steps, schedule, settings: dict | None = None, user: User | None = None):
    """Save a pipeline; `user`: the person who does (from then on its last editor, approvals.may_answer). Studio's own
    saves (a rename, a schedule kept in step with a query's) leave the last editor as it was."""
    old = get(pid, pipeline_id)
    raw = old["settings"] if settings is None else {**{k: old["settings"][k] for k in ("overlap", "memory_gb") if k in old["settings"]},
                                                     **settings}          # (a caller that doesn't know these keeps them)
    settings = settings_clean(raw)
    _keep_job(pid, settings, steps)                                   # (steps changed some other way: a plain pipeline now)
    validate(pid, steps, schedule, settings)
    if user is not None:
        check_approvers(steps, user)
    _no_schedule_if_streaming(settings, steps, schedule, {"triggers": raw.get("triggers", old["settings"]["triggers"])})
    check_calls(pid, pipeline_id, steps)
    from . import triggers
    # (a caller that doesn't know about schedules / triggers keeps them)
    settings["schedules"] = raw.get("schedules", old["settings"]["schedules"])
    settings["triggers"] = old["settings"]["triggers"] if raw.get("triggers", old["settings"]["triggers"]) == old["settings"]["triggers"] else \
        triggers.clean(pid, pipeline_id, raw["triggers"])
    triggers.check_writes(pid, steps, settings["triggers"])
    schedule = _sync_schedules(settings, schedule)
    db.x("update pipelines set name=?, steps=?, schedule=?, settings=?, updated_by=coalesce(?, updated_by) where project_id=? and id=?",
         name, json.dumps(steps), schedule or None, json.dumps(settings), user.username if user is not None else None, pid, pipeline_id)
    from . import audit
    audit.renamed(old["name"], name)
    for line in switched(schedules_of(old), settings["schedules"]):
        audit.noted("schedules", line)
    from . import connections, landingrules
    connections.mirrors_changed(pid, old["steps"])
    landingrules.carry(pid, steps)


def last_editor(pipeline_id) -> str:
    """Who saved the pipeline last (its creator, for one not saved since this was kept)."""
    r = db.q("select coalesce(nullif(updated_by, ''), created_by) who from pipelines where id=?", int(pipeline_id or 0))
    return (r[0]["who"] or "") if r else ""


def check_approvers(steps: list[dict], user: User | None):
    """An Approval step may not name only the person saving the pipeline (its last editor from then on): they'd approve
    what they set up themselves. Named addresses filled in by a template are checked when somebody answers."""
    mine = str(((getattr(user, "claims", None) or {}).get("email")) or "").strip().lower() if user is not None else ""
    if not mine:
        return
    from . import mailer
    for s in all_steps(steps):
        if s.get("kind") != "approval" or "{{" in str(s.get("to") or "") or "{%" in str(s.get("to") or ""):
            continue
        try:
            to = mailer.addresses(s.get("to"))
        except ApiError:
            continue                                          # (validate says what's wrong with it)
        if to and set(to) == {mine}:
            raise ApiError(f"Approval step {s.get('name') or ''}: it may not name only you, who set the pipeline up: name somebody else "
                           "(too), or nobody (then the workspace's admins and members answer).".replace("step : ", "step: "))


def delete(pid, pipeline_id):
    db.x("delete from pipelines where project_id=? and id=?", pid, pipeline_id)
    from . import triggers
    triggers.forget(pipeline_id)
    from . import alerts
    alerts.forget(pipeline_id)
    from . import pipelinegrants
    pipelinegrants.forget_pipeline(pipeline_id)
    from . import appactions
    appactions.forget_pipeline(pipeline_id)
    from . import writeback
    writeback.forget_target("pipeline", pipeline_id)
    db.x("delete from report_subs where pipeline_id=?", pipeline_id)
    db.x("delete from copy_checks where pipeline_id=?", pipeline_id)
    from . import streamjobs
    streamjobs.forget(pipeline_id)                    # (a streaming job's run is stopped and its Kafka key revoked by the keeper)


def all_specs():
    from . import recycle
    gone = recycle.workspaces()
    return [{"id": p["id"], "workspace_id": p["project_id"], "workspace": p["project_id"],
             "name": p["name"], "schedule": p["schedule"], "steps": json.loads(p["steps"]),
             "settings": _settings(p.get("settings")),
             "schedules": schedules_of({**p, "settings": _settings(p.get("settings"))})}
            for p in db.q("select * from pipelines") if p["project_id"] not in gone]


# What a step may hold, as the editor and MCP save it (one list: the editor's own copy once lacked "actions" and dropped
# an alert's actions on save).
STEP_KEYS = ("kind", "notebook", "lakehouse", "sql", "script", "source_url", "target", "mode", "connection", "parameters",
             "retries", "retry_wait", "timeout", "method", "headers", "body", "name", "variable", "value", "after", "condition",
             "items", "on_error", "inner", "keys", "to", "subject", "actions", "cases", "tries", "at_once", "watermark", "deleted", "leading_zeros", "file_options", "tables", "idempotent", "environment")


# ── launching ───────────────────────────────────────────────────────────
LAUNCH_KEYS = ("notebook", "lakehouse", "sql", "script", "source_url", "target", "mode", "connection", "parameters",
               "method", "headers", "body", "variable", "value", "condition", "items", "on_error", "keys", "to", "subject", "actions", "cases", "tries", "at_once", "watermark", "deleted")


LAUNCH_IF_SET = ("leading_zeros", "file_options", "tables", "environment")      # (sent only when set, like idempotent: a runner older than the setting doesn't know it)


def _launch_step(s: dict, name: str) -> dict:
    """A step as the run gets it (a For each with its inner steps, as JSON)."""
    return {"kind": s["kind"], "name": name, **{k: s.get(k, "") for k in LAUNCH_KEYS},
            **({"idempotent": "true"} if s.get("idempotent") == "true" else {}),     # (only when set: runs of an older runner don't know it)
            **{k: s[k] for k in LAUNCH_IF_SET if s.get(k)},
            **{k: int(s.get(k) or d) for k, (_, _, d) in STEP_INTS.items()},
            "inner": json.dumps([_launch_step(x, x.get("name") or f"{name}_{k}")
                                 for k, x in enumerate(inner_steps(s), start=1)]) if inner_steps(s) else ""}


def launch_steps(steps: list[dict]) -> list[dict]:
    """The steps as a run gets them."""
    return [{**_launch_step(s, step_name(s, i)), "after": json.dumps(deps(s, i, steps))} for i, s in enumerate(steps, start=1)]


def launch_spec(pipeline: dict, trigger: str, by: str, values: dict | None = None, extra: dict | None = None,
                tags: dict | None = None, resume: dict | None = None, frozen: dict | None = None) -> dict:
    """`extra`: values Studio gives the run besides its parameters (trigger_files); `resume`: a rerun
    from the failed step ({"run", "params", "kept": {step: {"out", "vars"}}}); `frozen`: the steps and values of an
    earlier run to run again as they were ({"steps": launched steps, "params"}: a run continued after an approval)."""
    from . import recycle
    if pipeline["project_id"] in recycle.workspaces():
        raise ApiError("This workspace was deleted.")
    if identity(pipeline["project_id"]) is None:
        raise ApiError("Pipelines aren't enabled for this workspace yet (an admin enables them).")
    from . import landingrules                        # (a copy of a governed source lands with its rules, before any row: landingrules.py)
    landingrules.carry(pipeline["project_id"], pipeline["steps"], by)
    nonce = secrets.token_urlsafe(32)
    settings = pipeline.get("settings") or {"parameters": []}
    if frozen is not None:                            # (checked when they were launched first; not the pipeline as it is now)
        steps, params = frozen["steps"], dict(frozen.get("params") or {})
        values = {k: v for k, v in params.items() if not k.startswith("trigger_")} or None
    else:
        params = {**run_values(settings, values), **{k: v for k, v in (extra or {}).items() if k in ("trigger_file", "trigger_files", "trigger_event", "trigger_events")}}
        _validate_rendered(pipeline["project_id"], check_templates(pipeline["project_id"], pipeline["steps"], settings, values), None)
        from . import procedures
        steps = launch_steps(procedures.in_steps(pipeline["project_id"], pipeline["steps"]))     # (a procedure as it is now)
    # the code is bound to these steps: at redeem the run gets them from Studio and runs those
    db.x("insert into run_nonces (nonce, pipeline_id, created_at, steps, params, resume) values (?,?,?,?,?,?)",
         nonce, pipeline["id"], time.time(), json.dumps(steps), json.dumps(params), json.dumps(resume) if resume else None)
    return {
        "pipeline_id": pipeline["id"], "workspace_id": pipeline["project_id"], "nonce": nonce, "steps": steps,
        "tags": {"poldrix/workspace": pipeline["project_id"], "poldrix/pipeline": str(pipeline["id"]), "poldrix/pipeline-name": pipeline["name"][:200],
                 "poldrix/trigger": trigger, "poldrix/by": by,
                 **({"poldrix/params": json.dumps(values)[:1000]} if values else {}), **wslimits.tags(pipeline["project_id"]),
                 # (the queue: batch runs share their slots, a streaming job has a slot of its own: runs.LIMITS)
                 **({"poldrix/streaming": "1"} if streaming_of(pipeline) else {"poldrix/batch": "1"}),
                 # (one at a time: a run waits while one of its pipeline is going; its memory if it asks for its own)
                 **({"poldrix/one-at-a-time": "1"} if overlap(settings) != "allow" and not streaming_of(pipeline) else {}),
                 **({"poldrix/memory-mb": str(m)} if (m := memory_mb(settings)) and not streaming_of(pipeline) else {}),
                 **(tags or {})},
    }


async def redeem(nonce: str, run_id: str) -> dict:
    rows = db.q("select * from run_nonces where nonce=?", nonce)
    if not rows or rows[0]["used_at"] or time.time() - rows[0]["created_at"] > NONCE_TTL \
            or not rows[0]["steps"]:
        raise ApiError("invalid or expired run credential")
    # the code must come from the run Studio started with it (not just anyone who learned it): a running run of that
    # very pipeline, whose tags name the workspace and pipeline Studio launched it for
    from . import runs
    p0 = db.q("select project_id from pipelines where id=?", rows[0]["pipeline_id"])
    run = runs.get(run_id)
    if not p0 or not run or run["status"] not in ("STARTING", "STARTED") or not hmac.compare_digest(run["nonce"] or "", nonce) \
            or not await run_belongs(run_id, p0[0]["project_id"], rows[0]["pipeline_id"]):
        raise ApiError("run credential doesn't match a running run of this pipeline")
    db.x("update run_nonces set used_at=?, run_id=? where nonce=? and used_at is null",
         time.time(), run_id, nonce)
    if db.q("select run_id from run_nonces where nonce=?", nonce)[0]["run_id"] != run_id:
        raise ApiError("run credential already used")
    p = db.q("select * from pipelines where id=?", rows[0]["pipeline_id"])
    from . import recycle
    if not p or p[0]["project_id"] in recycle.workspaces():
        raise ApiError("pipeline no longer exists")
    t = await identity_token(p[0]["project_id"])
    from . import variables
    # The connection key unlocks connection passwords for this run (Copy / Mirror steps). Only
    # the run process holds it, in memory: user code (notebooks, scripts) runs as the sandbox
    # user with the identity token but without the key, so it can't fetch passwords.
    key = secrets.token_urlsafe(32)
    db.x("update run_nonces set conn_key_hash=? where nonce=?", hashlib.sha256(key.encode()).hexdigest(), nonce)
    runs.mark_started(run_id)
    return {"access_token": t["access_token"], "expires_in": t["expires_in"],
            "identity": t["identity"], "connection_key": key,
            # what this run executes, and its tags (how it started, its values)
            "tags": run["tags"], "pipeline_id": rows[0]["pipeline_id"], "workspace_id": p[0]["project_id"],
            "steps": json.loads(rows[0]["steps"]), "params": json.loads(rows[0]["params"] or "{}"), "library": variables.resolved(p[0]["project_id"]),
            "pipeline_name": p[0]["name"], "parallel": _settings(p[0].get("settings"))["parallel"], "resume": json.loads(rows[0]["resume"] or "null")}


# ── rerun from the failed step ──────────────────────────────────────────
def run_steps(run_id: str) -> list[dict] | None:
    """The steps a run was launched with (as Studio handed them over), if it still knows."""
    rows = db.q("select steps from run_nonces where run_id=?", run_id)
    try:
        return json.loads(rows[0]["steps"]) if rows and rows[0]["steps"] else None
    except ValueError:
        return None


def prune(now: float | None = None):
    """Run codes and records are for reruns: a month is enough (they hold the events a run got)."""
    now = now or time.time()
    # (not a run's that still runs: a streaming job runs for months, and its connection key is in its row)
    db.x("delete from run_nonces where created_at < ? and not exists (select 1 from runs where (runs.id = run_nonces.run_id or runs.nonce = run_nonces.nonce) "
         "and runs.status in ('QUEUED', 'STARTING', 'STARTED', 'CANCELING'))", now - 35 * 86400)
    db.x("delete from run_records where at < ?", now - 30 * 86400)


def copied(pipeline_id: int, step: str, scope: str) -> dict[str, str]:
    return {r["path"]: r["stamp"] for r in db.q("select path, stamp from copy_seen where pipeline_id=? and step=? and scope=?", pipeline_id, step[:200], scope[:500])}


def note_copied(pipeline_id: int, step: str, scope: str, files: dict):
    rows = [(pipeline_id, step[:200], scope[:500], str(p)[:1000], str(s)[:300]) for p, s in list(files.items())[:10_000]]
    with db.conn() as c:
        c.executemany("insert or replace into copy_seen values (?,?,?,?,?)", rows)
        # (a table that was made anew: what was copied into the one before is of no use)
        table = scope.rsplit(":", 1)[0] + ":" if ":" in scope else None
        if table:
            c.execute("delete from copy_seen where pipeline_id=? and step=? and scope != ? and substr(scope, 1, ?) = ?", (pipeline_id, step[:200], scope[:500], len(table), table))


def mirror_status(p: dict) -> dict | None:
    """A mirror's tables as its runs left them: {"tables": [{name, rows, changed, deleted, cdc, at}], "waiting": bytes, "synced"}."""
    s = p["steps"][0] if len(p["steps"]) == 1 and p["steps"][0]["kind"] == "mirror" else None
    if s is None:
        return None
    kind = {"cdc": "cdc", "stream": "stream"}.get(s.get("mode"), "mirror")
    scope = f"stream/{s.get('target')}" if kind == "stream" else f"{kind}/{s.get('lakehouse')}.{s.get('target')}"
    seen = {r["path"]: r["stamp"] for r in db.q("select path, stamp from copy_seen where pipeline_id=? and scope=?", p["id"], scope)}
    out = {"cdc": kind in ("cdc", "stream"), "stream": kind == "stream", "tables": [], "waiting": int(seen["waiting"]) if seen.get("waiting", "").isdigit() else None, "synced": int(seen["synced"]) if seen.get("synced", "").isdigit() else None,
           "lakehouse": s.get("lakehouse"), "schema": s.get("target")}
    for k, v in sorted(seen.items()):
        if k.startswith("t:") and v:
            try:
                out["tables"].append({"name": k[2:], **json.loads(v)})
            except ValueError:
                continue
    return out


def save_record(run_id: str, record: dict):
    """What a run's steps ended as, with their outputs (the run reports it after every step)."""
    db.x("insert or replace into run_records values (?,?,?)", run_id, json.dumps(record), time.time())
    _note_loads(run_id, record)


def loaded_tables(step: dict) -> list[tuple[str, str, str]]:
    """The lakehouse tables a Copy or Mirror step loads: [(catalog, schema, table)]; a whole mirrored schema is (…, "*")."""
    lh, target = step.get("lakehouse") or "", step.get("target") or ""
    if not lh or not target or target.startswith("Files/"):
        return []
    if step.get("kind") == "copy" and "." in target:
        sch, tab = target.split(".", 1)
        return [(lh, sch, tab)]
    if step.get("kind") == "mirror" and step.get("mode") != "stream":
        names = [t.strip() for t in (step.get("tables") or "").split(",") if t.strip()]
        return [(lh, target, t) for t in names] or [(lh, target, "*")]
    return []


def _note_loads(run_id: str, record: dict):
    """The tables this run's Copy and Mirror steps loaded successfully, when (once per run): a load that found nothing new
    writes nothing to the table, yet the table is as current as its source then (productwarranty's freshness counts it)."""
    rows = db.q("select steps from run_nonces where run_id=?", run_id)
    if not rows:
        return
    try:
        steps = json.loads(rows[0]["steps"] or "[]")
    except ValueError:
        return
    now = time.time()
    for st in steps:
        if (record.get(st.get("name")) or {}).get("state") != "success":
            continue
        for cat, sch, tab in loaded_tables(st):
            db.x("insert into table_loads values (?,?,?,?,?) on conflict (catalog, schema_name, name) do update "
                 "set at=excluded.at, run_id=excluded.run_id where table_loads.run_id != excluded.run_id", cat, sch, tab, now, run_id)


def last_load(catalog: str, schema: str, table: str) -> float | None:
    """When a pipeline last loaded the table successfully (a Copy or Mirror step), or None."""
    r = db.q("select max(at) as at from table_loads where catalog=? and schema_name=? and name in (?, '*')", catalog, schema, table)
    return r[0]["at"] if r and r[0]["at"] else None


def _bare(step: dict) -> dict:
    """A launched step without empty fields (fields added to Studio later aren't a change)."""
    out = {k: v for k, v in step.items() if v not in ("", 0, None) and k != "inner"}
    if step.get("inner"):
        out["inner"] = [_bare(x) for x in json.loads(step["inner"])]
    return out


def kept_steps(steps: list[dict], record: dict) -> list[str]:
    """The steps of a run that don't have to run again: they succeeded, what they produced is on
    record, and so for everything they run after."""
    kept = []
    for s in steps:
        r = record.get(s["name"]) or {}
        if r.get("state") == "success" and not r.get("partial") and all(d["step"] in kept for d in json.loads(s.get("after") or "[]")):
            kept.append(s["name"])
    return kept


def resume_of(pipeline: dict, run_id: str) -> dict:
    """The rerun of a failed run from where it broke, with the pipeline as it is now. Refused when a
    step that would be kept was changed or removed: its stored outputs wouldn't match."""
    old = db.q("select steps, params from run_nonces where run_id=? and pipeline_id=?", run_id, pipeline["id"])
    rec = db.q("select record from run_records where run_id=?", run_id)
    if not old or not rec:
        raise ApiError("This run can't be continued (it ran before Studio kept what's needed, or never started). Run the pipeline again instead.")
    old_steps, record = json.loads(old[0]["steps"]), json.loads(rec[0]["record"])
    kept = kept_steps(old_steps, record)
    now = {step_name(s, i): {**_launch_step(s, step_name(s, i)), "after": json.dumps(deps(s, i, pipeline["steps"]))}
           for i, s in enumerate(pipeline["steps"], start=1)}
    items = {n: r["items"] for n, r in failed_foreach(old_steps, record).items() if (now.get(n) or {}).get("kind") == "foreach"}
    if not kept and not items:
        raise ApiError("No finished step to keep: run the pipeline again instead.")
    if len(kept) == len(old_steps):
        raise ApiError("Every step of this run succeeded.")
    changed = [s["name"] for s in old_steps if s["name"] in kept and (s["name"] not in now or _bare(now[s["name"]]) != _bare(s))]
    if changed:
        raise ApiError(f"Steps before the failure were changed since ({', '.join(changed)}): what they produced may no longer fit. "
                       "Run the whole pipeline again.")
    return {"run": run_id, "params": json.loads(old[0]["params"] or "{}"),
            "kept": {n: {"out": record[n].get("out") or {}, "vars": record[n].get("vars") or {}} for n in kept},
            **({"items": items} if items else {})}


def failed_foreach(steps: list[dict], record: dict) -> dict:
    """The For each steps of a run that failed with items on record (the runner's _ItemsFailed): {name: record}. A rerun
    from the failed step does only those items, with the values they had (the step's inner steps as they are now)."""
    out = {}
    for s in steps:
        r = record.get(s["name"]) or {}
        it = r.get("items")
        if s.get("kind") == "foreach" and r.get("state") == "failed" and isinstance(it, dict) and it.get("items"):
            out[s["name"]] = r
    return out


def failed_items(run_id: str) -> dict:
    """What a run page shows of a For each whose items failed: {step: {"failed": [{"index", "value"}], "rerun": n, "count": n}}."""
    rows = db.q("select n.steps, r.record from run_nonces n join run_records r on r.run_id = n.run_id where n.run_id=?", run_id)
    if not rows:
        return {}
    try:
        got = failed_foreach(json.loads(rows[0]["steps"]), json.loads(rows[0]["record"]))
    except ValueError:
        return {}
    out = {}
    for name, r in got.items():
        values = {int(k): v for k, v in r["items"]["items"]}
        failed = [int(k) for k in r["items"].get("failed") or []]
        out[name] = {"failed": [{"index": k, "value": _short_value(values.get(k))} for k in failed[:50]], "more": max(0, len(failed) - 50),
                     "rerun": len(values), "count": r["items"].get("count") or len(values)}
    return out


def _short_value(v) -> str:
    text = v if isinstance(v, str) else json.dumps(v, default=str)
    return text if len(text) <= 120 else text[:119] + "…"


def resumable(run_ids) -> set[str]:
    """The runs with a finished step to keep (whether it still fits is checked on the rerun)."""
    ids, out = [r for r in run_ids if r], set()
    for i in range(0, len(ids), 500):
        part = ids[i:i + 500]
        for r in db.q("select n.run_id, n.steps, r.record from run_nonces n join run_records r on r.run_id = n.run_id "
                      f"where n.run_id in ({','.join('?' * len(part))})", *part):
            steps, record = json.loads(r["steps"]), json.loads(r["record"])
            if kept_steps(steps, record) or failed_foreach(steps, record):
                out.add(r["run_id"])
    return out


def stopped_at(run_ids) -> dict[str, dict]:
    """The step each failed run stopped at: {run id: {"n": its number, "name", "title", "more": how many others failed too}}, by the
    steps the run had. A step whose failure a later step dealt with doesn't count; a run that never got to a step isn't here."""
    ids, out = [r for r in run_ids if r][:500], {}
    for r in db.q("select n.run_id, n.steps, r.record from run_nonces n join run_records r on r.run_id = n.run_id "
                  f"where n.run_id in ({','.join('?' * len(ids))})", *ids) if ids else []:
        try:
            steps, record = json.loads(r["steps"] or "[]"), json.loads(r["record"] or "{}")
            dealt = {d["step"] for s in steps if s["name"] in record for d in json.loads(s.get("after") or "[]") if d["on"] in ("failure", "completion")}
        except (ValueError, KeyError, TypeError):
            continue
        bad = [(i, s) for i, s in enumerate(steps, start=1) if (record.get(s["name"]) or {}).get("state") == "failed"]
        bad = [x for x in bad if x[1]["name"] not in dealt] or bad
        if bad:
            i, s = bad[0]
            out[r["run_id"]] = {"n": i, "name": s["name"], "title": step_summary(s)[0] or s["name"], "more": len(bad) - 1}
    return out


def others_ended(steps: list[dict], states: list[dict], stopped: str) -> str:
    """How a failed run's other steps ended, as a sentence; "" when there are none. stopped: the name of the step it stopped at."""
    names = [step_name(s, i) for i, s in enumerate(steps, start=1)]
    behind = {stopped}                                    # (what runs after it, directly or through others)
    for i, s in enumerate(steps, start=1):
        if any(d["step"] in behind for d in deps(s, i, steps)):
            behind.add(names[i - 1])
    n = {"ok": 0, "behind": 0, "skipped": 0, "failed": 0, "canceled": 0}
    for name, st in zip(names, states):
        if name != stopped:
            k = {"success": "ok", "failed": "failed", "canceled": "canceled"}.get(st["state"], "behind" if name in behind else "skipped")
            n[k] += 1
    was = lambda k: "was" if n[k] == 1 else "were"                                            # noqa: E731
    parts = [f"{n['ok']} succeeded"] if n["ok"] else []
    parts += [f"{n['failed']} failed too"] if n["failed"] else []
    parts += [f"{n['canceled']} {was('canceled')} canceled"] if n["canceled"] else []
    parts += [f"{n['behind']} {was('behind')} skipped because of it"] if n["behind"] else []
    parts += [f"{n['skipped']} {was('skipped')} skipped, as {'its' if n['skipped'] == 1 else 'their'} conditions weren't met"] if n["skipped"] else []
    if not parts:
        return ""
    well = n["ok"] and not (n["failed"] or n["canceled"] or n["behind"])
    return ("The other steps ended well: " if well else "The other steps: ") + ", ".join(parts) + "."


async def continue_paused(pipeline: dict, run_id: str, user: User | None, tags: dict | None = None) -> str:
    """Continue a run that paused at its Approval step, from that step, with the steps and values it was launched with:
    an edit of the pipeline while it waited doesn't slip into what was approved. The steps that finished are kept."""
    old = db.q("select steps, params from run_nonces where run_id=? and pipeline_id=?", run_id, pipeline["id"])
    if not old or not old[0]["steps"]:
        raise ApiError("This run can't be continued (Studio no longer has the steps it ran). Run the pipeline again instead.")
    rec = db.q("select record from run_records where run_id=?", run_id)
    steps, record = json.loads(old[0]["steps"]), json.loads(rec[0]["record"]) if rec else {}
    kept = kept_steps(steps, record)
    items = {n: r["items"] for n, r in failed_foreach(steps, record).items()}
    new = await launch(pipeline, user, None, trigger="approval", by=user.username if user else "the approval",
                        tags={"poldrix/continues": run_id, **_kept_tags(run_id), **(tags or {})},
                        resume={"run": run_id, "kept": {n: {"out": record[n].get("out") or {}, "vars": record[n].get("vars") or {}} for n in kept},
                                **({"items": items} if items else {})},
                        frozen={"steps": steps, "params": json.loads(old[0]["params"] or "{}")})
    return new                                                # (an app's write-back follows by itself: writeback._follow)


def _kept_tags(run_id: str) -> dict:
    """What a run that goes on as a new one keeps: the write-back of an app it's for, and who asked for that or started the
    first run (they don't approve it, whoever reran it since: approvals.may_answer)."""
    from . import runs as rq
    t = (rq.get(run_id) or {}).get("tags") or {}
    return {k: t[k] for k in ("poldrix/writeback", "poldrix/app-viewer", "poldrix/first-started-by") if t.get(k)}


def run_people(run_id: str) -> tuple[str, str]:
    """(who started the run, the pipeline's last editor when it was launched), for its Approval steps. Runs launched
    before these were noted: the person for a run started by hand, an app's viewer, else the pipeline's last editor."""
    from . import runs as rq
    r = rq.get(run_id) or {"tags": {}, "pipeline_id": 0}
    t = r["tags"]
    editor = t.get("poldrix/editor") or last_editor(t.get("poldrix/pipeline") or r.get("pipeline_id") or 0)
    starter = t.get("poldrix/started-by") or t.get("poldrix/app-viewer") or \
        (t.get("poldrix/by") if t.get("poldrix/trigger") in ("manual", "livy") else "") or editor
    return starter, editor


async def rerun_failed(pipeline: dict, run_id: str, user: User) -> str:
    if await run_status(run_id) not in ("FAILURE", "CANCELED"):
        raise ApiError("Only a failed or canceled run can be continued.")
    r = resume_of(pipeline, run_id)
    declared = {x["name"] for x in pipeline["settings"]["parameters"]}
    from . import writeback
    asked = writeback.take_up(run_id)                         # (what an app asked to write back with it)
    try:
        new = await launch(pipeline, user, {k: v for k, v in r["params"].items() if k in declared}, extra=r["params"],
                           tags={"poldrix/continues": run_id, "poldrix/first-started-by": run_people(run_id)[0], **_kept_tags(run_id)},
                           resume={"run": run_id, "kept": r["kept"], **({"items": r["items"]} if r.get("items") else {})})
    except BaseException as e:
        if asked:
            writeback.put_back(asked, run_id, f"Running it again didn't start: {e}")
        raise
    if asked:
        writeback.goes_on(asked, new)
    return new


def connection_key_ok(run_id: str, key: str) -> bool:
    rows = db.q("select conn_key_hash from run_nonces where run_id=?", run_id)
    want = rows[0]["conn_key_hash"] if rows else None
    return bool(want and key) and hmac.compare_digest(want, hashlib.sha256(key.encode()).hexdigest())


async def identity_user(pid) -> User:
    """The workspace identity as a User (for what Studio does as it: lake views refreshed on change, the Observatory's demo)."""
    import base64
    tok = await identity_token(pid)
    t = tok["access_token"]
    part = t.split(".")[1]
    claims = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
    return User(sid="", sub=claims["sub"], username=claims.get("preferred_username") or tok["identity"], name="Workspace identity", token=t)


async def identity_token(pid) -> dict:
    """An access token of the workspace identity (client credentials)."""
    ident = identity(pid)
    if not ident:
        raise ApiError("pipelines aren't enabled in this workspace")
    async with httpx.AsyncClient(timeout=30) as h:
        r = await h.post(f"{config.REALM}/token", data={
            "grant_type": "client_credentials", "client_id": ident["client_id"],
            "client_secret": ident["secret"], "scope": "openid"})
    r.raise_for_status()
    return {**r.json(), "identity": ident["client_id"]}


def run_owner(run_id):
    """(project_id, pipeline_id, identity client_id) for a run that redeemed its credential."""
    rows = db.q("select n.pipeline_id, p.project_id, i.client_id from run_nonces n "
                "join pipelines p on p.id = n.pipeline_id join identities i on i.project_id = p.project_id "
                "where n.run_id=?", run_id)
    return rows[0] if rows else None


# ── outputs (object storage: _studio/runs/<project>/<pipeline>/<run>/) ─────────
def _out_key(pid, pipeline_id, run_id, name=""):
    return f"{RUNS}/{pid}/{pipeline_id}/{run_id}/{name}"


async def save_output(pid, pipeline_id, run_id, step, name, data: bytes):
    nbstore._check_name(name)
    await objstore.put(_out_key(pid, pipeline_id, run_id, f"{step:02d}-{name}"), data)


async def outputs(pid, pipeline_id, run_id) -> list[str]:
    _, files = await objstore.list_dir(_out_key(pid, pipeline_id, run_id))
    return sorted(f["name"] for f in files)


async def read_output(pid, pipeline_id, run_id, name) -> bytes:
    nbstore._check_name(name)
    got = await objstore.get(_out_key(pid, pipeline_id, run_id, name))
    if got is None:
        raise ApiError("output not found")
    return got[0]


async def delete_outputs(pid, pipeline_id=None):
    await objstore.delete_prefix(f"{RUNS}/{pid}/" + (f"{pipeline_id}/" if pipeline_id else ""))


# ── runs (runs.py) ────────────────────────────────────────────────────────
async def launch(pipeline: dict, user: User | None, values: dict | None = None, trigger: str = "manual", by: str = "", **kw) -> str:
    """Queue a run of the pipeline; its id. `kw`: launch_spec's (extra, tags, resume)."""
    if trigger != "streaming" and streaming_of(pipeline):
        raise ApiError("A streaming job isn't run, it's started and kept running: Start on its page (MCP: start_streaming_job).")
    who = by or (user.username if user else trigger)
    # who started it (approvals: they don't approve it): the person, an app's viewer, or for a schedule, trigger, alert or
    # another workspace the pipeline's last editor, who set that up; and its last editor at launch. A continued run keeps its first run's.
    editor = last_editor(pipeline["id"])
    given = kw.get("tags") or {}
    kw["tags"] = {"poldrix/started-by": user.username if user else given.get("poldrix/app-viewer") or editor, "poldrix/editor": editor, **given}
    from . import observatory, runs as rq
    if trigger in SKIPPED_TRIGGERS and overlap(pipeline.get("settings")) == "skip" and not streaming_of(pipeline) \
            and (going := rq.going(pipeline["id"])):
        raise RunSkipped(f"not started: run {going[:8]} of {pipeline['name']} is still going (the pipeline skips a run then: "
                         "its settings, \"When a run is still going\")")
    spec = launch_spec(pipeline, trigger, who, values, **kw)
    run_id = rq.enqueue(pipeline["id"], pipeline["project_id"], spec["tags"], spec["nonce"])
    try:
        observatory.run_started(pipeline["project_id"], pipeline, run_id, trigger, who, person=user is not None,
                                sub=getattr(user, "sub", "") if user else "")
    except Exception as e:                                    # noqa: BLE001 — (it's queued: an error here would have it started again)
        print(f"studio: run {run_id}: not told to the Observatory: {e!r}", flush=True)
    return run_id


def is_notebook_run(p: dict) -> bool:
    """A "Run: <notebook>" pipeline run_notebook made to run a notebook now (marked so when made: settings notebook_run), not
    one a person built, whatever its name."""
    return (p.get("settings") or {}).get("notebook_run") is True and not p.get("schedule")


def notebook_pipelines(pid: str, notebook: str) -> list[dict]:
    """The workspace's pipelines that run this notebook (Run now's, schedules, others)."""
    return [p for p in list_for(pid)
            if any(st.get("kind") == "notebook" and st.get("notebook") == notebook for st in all_steps(p["steps"]))]


async def run_notebook(pid: str, notebook: str, parameters: dict | None = None, **kw) -> tuple[dict, str]:
    """Run a workspace notebook without a person (an alert): like run_notebook_now; `kw`: launch's."""
    if not any(f["name"] == notebook for f in await nbstore.list_files(pid)):
        raise ApiError(f"No notebook {notebook} in this workspace.")
    params = parameters_json(parameters) if parameters else ""
    label = f"Run: {notebook[:-6]}"
    p = next((x for x in list_for(pid) if x["name"] == label), None)
    if p is None:
        create(pid, label, [{"kind": "notebook", "notebook": notebook}], "",
               User(sid="", sub="", username=kw.get("trigger", "alert"), name="", token=""), {"notebook_run": True})
        p = next(x for x in list_for(pid) if x["name"] == label)
    run = {**p, "steps": [{"kind": "notebook", "notebook": notebook, **({"parameters": params} if params else {})}]}
    return p, await launch(run, None, **kw)


async def run_notebook_now(user: User, pid: str, ws_name: str, notebook: str,
                           parameters: dict | None = None) -> tuple[dict, str]:
    """Run a workspace notebook now, headless, as the workspace identity: through a pipeline
    "Run: <notebook>" (made on first use; pipelines enabled if they aren't yet). `parameters`
    apply to this run only (the run's steps are bound to its run code). (pipeline, run id)."""
    params = parameters_json(parameters) if parameters else ""
    if identity(pid) is None:
        await enable(user, pid, ws_name)
    label = f"Run: {notebook[:-6]}"
    p = next((x for x in list_for(pid) if x["name"] == label), None)
    if p is None:
        create(pid, label, [{"kind": "notebook", "notebook": notebook}], "", user, {"notebook_run": True})
        p = next(x for x in list_for(pid) if x["name"] == label)
    run = {**p, "steps": [{"kind": "notebook", "notebook": notebook, **({"parameters": params} if params else {})}]}
    return p, await launch(run, user)


async def notebook_runs(pid: str, notebook: str, limit: int = 10) -> list[dict]:
    """Recent runs of the pipelines that run this notebook, newest first."""
    out = []
    for p in notebook_pipelines(pid, notebook):
        try:
            for r in await runs(p["id"], limit=limit):
                out.append({**r, "pipeline_id": p["id"], "pipeline": p["name"], "schedule": p["schedule"]})
        except Exception:                 # (the page still opens)
            continue
    return sorted(out, key=lambda r: r.get("start") or 0, reverse=True)[:limit]


async def runs(pipeline_id: int, limit=20) -> list[dict]:
    """The pipeline's runs, newest first: {id, status, start, end, trigger, by} (a run that paused for an answer: WAITING)."""
    from . import runs as rq
    out = [{"id": r["id"], "status": r["status"], "start": r["started"], "end": r["ended"],
            "trigger": r["tags"].get("poldrix/trigger"), "by": r["tags"].get("poldrix/by"),
            "moved": rq.moved(r)} for r in rq.find(pipeline_id=pipeline_id, limit=limit)]
    from . import approvals                                    # (a run that ended to wait for an answer: it waits, it didn't fail)
    paused = approvals.paused_runs([x["id"] for x in out if x["status"] == "FAILURE"])
    for r in out:
        r["status"] = paused.get(r["id"], r["status"])
    return out


async def queued(pipeline_id: int) -> int:
    """How many runs of this pipeline wait in the queue (not started yet)."""
    from . import runs as rq
    return rq.queued(pipeline_id)


def continues(run_id: str) -> str | None:
    """The run this one continues (a rerun from a failed or paused step), if any."""
    try:
        r = db.q("select resume from run_nonces where run_id=?", run_id)
        return (json.loads(r[0]["resume"]) or {}).get("run") if r and r[0]["resume"] else None
    except Exception:                                          # noqa: BLE001 — (no runs kept here: nothing continued)
        return None


async def run_belongs(run_id: str, pid: str, pipeline_id: int) -> bool:
    """Is this run one of this workspace pipeline's runs? (by the tags Studio set at launch)"""
    from . import runs as rq
    r = rq.get(run_id)
    return bool(r) and r["tags"].get("poldrix/workspace") == pid and r["tags"].get("poldrix/pipeline") == str(pipeline_id)


async def run_info(run_id: str) -> dict:
    """A run's status, when, how long, by whom, how it started and with which values."""
    from . import runs as rq
    r = rq.get(run_id) or {"status": None, "started": None, "ended": None, "tags": {}}
    tags = r["tags"]
    try:
        params = json.loads(tags["poldrix/params"]) if tags.get("poldrix/params") else {}
    except ValueError:
        params = {}
    status = r["status"]
    if status == "FAILURE":                                   # (ended to wait for an answer: it waits)
        from . import approvals
        status = approvals.paused_runs([run_id]).get(run_id, status)
    return {"status": status, "start": r["started"], "end": r["ended"], "trigger": tags.get("poldrix/trigger"),
            "by": tags.get("poldrix/by"), "params": params if isinstance(params, dict) else {}, "continues": tags.get("poldrix/continues")}


def handled(run_ids) -> dict[str, int]:
    """Runs with steps that failed while the run went on (a later step handled it): how many."""
    ids, out = [r for r in run_ids if r], {}
    for i in range(0, len(ids), 500):
        part = ids[i:i + 500]
        for r in db.q(f"select run_id, record from run_records where run_id in ({','.join('?' * len(part))})", *part):
            try:
                n = sum(1 for v in json.loads(r["record"]).values() if isinstance(v, dict) and v.get("state") == "failed")
            except ValueError:
                continue
            if n:
                out[r["run_id"]] = n
    return out


# What a person reads of a run: the engine's words without its wrapping, nothing twice
_TRINO = re.compile(r"Trino\w{0,40}Error\(type=\w{1,60}, name=\w{1,100}, message=\"((?:(?!Trino\w{0,40}Error\(type=).)*?)\"(?:, query_id=[\w]{1,60})?\)", re.S)
_STEP = re.compile(r"^(?:\s*step \d+/\d+ \([^)]*\):\s*)+")
WORDS = {"WAITING": "waiting for an answer", "CONTINUED": "paused, went on in a new run", "SUCCESS": "succeeded", "FAILURE": "failed", "STARTED": "running", "STARTING": "starting", "QUEUED": "queued", "NOT_STARTED": "queued",
         "CANCELED": "canceled", "CANCELING": "canceling", "MANAGED": "running",
         "success": "succeeded", "failed": "failed", "running": "running", "canceled": "canceled", "skipped": "skipped", "pending": "waiting"}


def word(status) -> str:
    """A run's or a step's state as people read it, the same everywhere."""
    return WORDS.get(str(status or ""), str(status or "unknown").lower())


async def mark_missing(pid: str, p: dict) -> dict:
    """The pipeline with the notebooks and scripts its steps name that aren't there (any more) marked: shown without a link."""
    from . import nbstore
    if not any(s.get("kind") in ("notebook", "script") for top in p["steps"] for s in [top, *inner_steps(top)]):
        return p
    try:
        have = {f["name"] for f in await nbstore.list_files(pid)}
    except Exception:                                         # noqa: BLE001 — not known: as it was
        return p
    def one(s):
        v = str(s.get(s.get("kind")) or "")
        s = {**s, "_missing": True} if s.get("kind") in ("notebook", "script") and v and "{{" not in v and v not in have else s
        inner = inner_steps(s)
        if inner and any(x.get("kind") in ("notebook", "script") for x in inner):
            s = {**s, "inner": json.dumps([one(x) for x in inner])}
        return s
    return {**p, "steps": [one(s) for s in p["steps"]]}


def _brief(text: str, most: int = 20_000) -> str:
    """A very long message: its beginning and its end."""
    return text if len(text) <= most else f"{text[:most // 2]} … {text[-most // 2:]}"


def readable(msg: str) -> str:
    """A step's error as a person reads it."""
    t = _STEP.sub("", _brief(str(msg or "")).removeprefix("error: "))
    t = _TRINO.sub(lambda m: m[1].replace('\\"', '"'), t)
    if m := re.search(r"can't read notebook '([^']+)': 404", t):
        return f"There's no notebook called {m[1].removesuffix('.ipynb')} in this workspace (renamed or deleted?). Edit the step to pick one."
    t = re.sub(r"can't read notebook '([^']+)': 403", r"the workspace identity may not read the notebook \1", t)
    return t.strip()


def internal(msg: str) -> bool:
    """A log line of the runner's own, marked "debug:" (kept in the full log, not in a step's). Any other line is the
    run's, whatever words it starts with."""
    return str(msg or "").startswith("debug:")


async def run_status(run_id: str) -> str | None:
    from . import runs as rq
    return rq.status(run_id)


async def run_events(run_id: str, limit=10_000) -> list[dict]:
    """A run's log events, oldest first: {message, timestamp, level}."""
    from . import runs as rq
    return rq.events(run_id, limit)


# ── who sees what a run produced, and a definition's secrets ──────────
HIDDEN = "(the workspace's writers see it)"   # (what viewers and readers get in place of a secret)


def hide_secrets(steps):
    """Steps as a reader or viewer sees them: a Web step's header values and an alert's webhook URLs (a Slack or Teams
    URL is itself the credential) left out, as list_quality leaves out a check's webhook."""
    out = []
    for st in steps if isinstance(steps, list) else []:
        if not isinstance(st, dict):
            out.append(st)
            continue
        st = dict(st)
        h = st.get("headers")
        if isinstance(h, str) and h.strip()[:1] == "{":
            try:
                h = json.loads(h)
            except ValueError:
                pass
        if isinstance(h, dict):
            st["headers"] = {k: HIDDEN for k in h}
        elif h:
            st["headers"] = HIDDEN
        if st.get("kind") == "alert" and st.get("source_url"):
            st["source_url"] = HIDDEN
        acts = st.get("actions")
        if isinstance(acts, str) and acts.strip()[:1] == "[":
            try:
                acts = json.loads(acts)
            except ValueError:
                pass
        if isinstance(acts, list):
            st["actions"] = [{k: (HIDDEN if k in ("url", "webhook", "emails", "to") else v) for k, v in a.items()} if isinstance(a, dict) else a
                             for a in acts]
        if isinstance(st.get("inner"), list):
            st["inner"] = hide_secrets(st["inner"])
        if isinstance(st.get("cases"), dict):
            st["cases"] = {c: hide_secrets(v) if isinstance(v, list) else v for c, v in st["cases"].items()}
        out.append(st)
    return out


OUTPUTS_HIDDEN = ("A run's log and outputs (what its steps printed, executed notebooks, step outputs) are for the workspace's "
                  "contributors, members and admins: runs read as the workspace identity, which row and column rules don't limit.")


async def sees_outputs(user, pid: str) -> bool:
    """May this person see what the workspace's runs produced: the run log, executed notebooks with what they printed,
    step outputs, the values of failed For each items, the Spark advisor's lines? Contributors, members and admins only.
    Viewers and readers see a run's status, its times and an error summary (error_summary): the steps ran as the workspace
    identity, so what they printed may hold rows the rules hide from them, or that a reader may not see at all."""
    from . import nbstore
    return bool((await nbstore.access(user, pid))[1])


def error_summary(run_id: str) -> str:
    """What a viewer or reader learns of why a run failed: the first line of its recorded error, short."""
    from . import runs as rq
    r = rq.get(run_id) or {}
    first = next((ln.strip() for ln in readable(r.get("error") or "").splitlines() if ln.strip()), "")
    return first if len(first) <= 300 else first[:299] + "…"


def bare_states(states: list[dict]) -> list[dict]:
    """Step states without their log lines, errors and outputs (what a viewer or reader sees of a run's steps)."""
    return [{"state": s.get("state"), "lines": [], "error": None, "outputs": []} for s in states]


async def delete_workspace(pid):
    for p in list_for(pid):
        delete(pid, p["id"])
    from . import pipelinegrants
    pipelinegrants.forget_workspace(pid)
    await delete_outputs(pid)
    await delete_identity(pid)



KIND_LABELS = {"notebook": "Notebook", "sql": "SQL", "script": "Script", "copy": "Copy data",
               "alert": "Alert", "mirror": "Mirror", "web": "Web", "lookup": "Lookup", "set": "Set variable",
               "if": "If", "fail": "Fail", "wait": "Wait", "foreach": "For each",
               "refresh": "Refresh lake views", "email": "Email", "approval": "Approval", "report": "Report by email",
               "pipeline": "Run pipeline", "until": "Until", "switch": "Switch", "function": "Function", "quality": "Quality checks", "delete": "Delete data", "eventhouse": "Eventhouse SQL",
               "dataflow": "Dataflow", "semantic": "Refresh semantic model", "ai": "AI transform"}


def step_line(s: dict) -> str:
    """What a step does and what happens when it fails, in a line above its settings (a run's page)."""
    if s.get("kind") == "copy":
        into = {"upsert": f"updates rows with the same {s.get('keys') or 'keys'}", "append": "adds to what is there"}.get(s.get("mode"), "replaces what is there")
        out = [f"copies from {s.get('connection') or (s.get('source_url') or '?').split('?')[0][:60]}, {into}"]
    else:
        out = [", ".join(x for x in step_summary(s) if x)]
    n = str(s.get("retries") or "0")
    if n != "0":
        out.append("retries " + ("once" if n == "1" else f"{n} times"))
    if str(s.get("timeout") or "0") != "0":
        out.append(f"stops after {s['timeout']} min")
    return " · ".join(x for x in out if x)


def step_summary(s: dict) -> tuple[str, str]:
    """(title, one-line detail) for a step box on the pipeline canvas."""
    k = s.get("kind")
    if k == "notebook":
        return s.get("notebook", "").removesuffix(".ipynb"), "notebook"
    if k == "sql" and s.get("connection"):
        return "SQL on " + s["connection"], (f"EXEC {s['target']}" if s.get("target") and not s.get("sql") else " ".join(s.get("sql", "").split()))[:70]
    if k == "sql":
        return "SQL on " + s.get("lakehouse", ""), " ".join(s.get("sql", "").split())[:70]
    if k == "script":
        return s.get("script", ""), "Python script"
    if k == "alert":
        n = len(json.loads(s.get("actions") or "[]"))
        return "Alert on " + s.get("lakehouse", ""), "→ " + (s["source_url"].split("?")[0][:50] if s.get("source_url") else "") + \
            (f"{' + ' if s.get('source_url') else ''}{n} action{'s' if n != 1 else ''}" if n else "")
    if k == "foreach":
        n = len(inner_steps(s))
        return "For each " + s.get("items", "")[:40], f"{n} step{'s' if n != 1 else ''} per item"
    if k == "refresh":
        return "Refresh " + (s.get("target") or "lake views"), "in " + s.get("lakehouse", "")
    if k == "dataflow":
        r = db.q("select name from dataflows where id=?", int(s["target"])) if str(s.get("target", "")).isdigit() else []
        return "Dataflow " + (r[0]["name"] if r else "(deleted)"), "inside this run"
    if k == "semantic":
        r = db.q("select name, lakehouse, schema_name from semantic_models where id=?", int(s["target"])) if str(s.get("target", "")).isdigit() else []
        return "Refresh " + (r[0]["name"] if r else "a deleted semantic model"), (f"views in {r[0]['lakehouse']}.{r[0]['schema_name']}" if r else "")
    if k == "delete":
        return ("Delete " if s.get("source_url", "").startswith("Files/") else "Empty ") + (s.get("source_url") or "?")[:50], "in " + s.get("lakehouse", "")
    if k == "ai":
        return f"AI {s.get('mode') or '?'} {(s.get('source_url') or '?')[:50]}", f"into {s.get('target') or '?'} in {s.get('lakehouse', '')}"
    if k == "eventhouse":
        return "SQL on the eventhouse", " ".join(s.get("sql", "").split())[:70]
    if k == "quality":
        return "Check " + (s.get("target") or "all tables with checks"), "in " + s.get("lakehouse", "") + ("; failing rows to quarantine" if s.get("mode") == "quarantine" else "")
    if k == "pipeline" and _other_ref(s.get("target")):
        from . import pipelinegrants as pg
        other, ref = pg.parse(s["target"])
        r = db.q("select name from pipelines where id=? and project_id=?", ref, other)
        return "Run " + (r[0]["name"] if r else "a pipeline") + " in " + pg.ws_name(other), "a run of its own there" + (", waits for it" if s.get("mode") == "wait" else "")
    if k == "pipeline":
        r = db.q("select name from pipelines where id=?", int(s["target"])) if str(s.get("target", "")).isdigit() else []
        return "Run " + (r[0]["name"] if r else "a deleted pipeline"), "inside this run"
    if k == "until":
        n = len(inner_steps(s))
        return "Until " + s.get("condition", "")[:40], f"{n} step{'s' if n != 1 else ''}, up to {s.get('tries') or 10} times"
    if k == "switch":
        return "Switch on " + s.get("condition", "")[:40], ", ".join(cases_of(s))[:70]
    if k == "report":
        return ("App snapshot by email" if str(s.get("target", "")).startswith("app:") else "Report by email"), "a subscription"
    if k == "function":
        return s.get("target", "").partition(".")[2] + "()", "in " + s.get("target", "").partition(".")[0]
    if k == "email":
        return "Email " + s.get("to", "")[:40], s.get("subject", "")[:70]
    if k == "if":
        return "If", s.get("condition", "")[:70]
    if k == "fail":
        return "Fail", s.get("value", "")[:70]
    if k == "wait":
        return f"Wait {s.get('value', '')} s", ""
    if k == "lookup":
        return "Lookup on " + s.get("lakehouse", ""), " ".join(s.get("sql", "").split())[:70]
    if k == "set":
        return f"Set {s.get('variable', '?')}", s.get("value", "")[:70]
    if k == "web":
        return f"{s.get('method') or 'GET'} {re.sub(r'^https?://([^/?]+).*$', r'\1', s.get('source_url', ''))}", \
            re.sub(r"^https?://[^/]+", "", s.get("source_url", ""))[:60] or "/"
    if k == "mirror" and s.get("mode") == "stream":
        return f"Into an eventstream: {s.get('connection')}", f"{s.get('source_url') or 'default schema'} → eventstream {s.get('target')}"
    if k == "mirror" and s.get("mode") == "open":
        return "Open mirroring", f"{s.get('lakehouse')}/{s.get('source_url')} → {s.get('lakehouse')}.{s.get('target')}"
    if k == "mirror":
        return f"Mirror {s.get('connection')}", f"{s.get('source_url') or 'default schema'} → {s.get('lakehouse')}.{s.get('target')}"
    if k == "copy" and s.get("connection"):
        if not s.get("target"):
            return f"Copy from {s['connection']}", f"in {s.get('lakehouse', '')}"
        return s["target"], f"copied from {s['connection']}" + (f" ({s['mode']})" if s.get("mode") else "")
    if k == "copy":
        src = s.get("source_url", "")
        host = re.sub(r"^https?://([^/]+).*$", r"\1", src)
        parts = [x for x in re.sub(r"^https?://[^/]+", "", src).split("/") if x]
        name = "/".join(parts[-2:]) + ("/" if src.endswith("/") else "") if src.endswith("/") else (parts[-1] if parts else src)
        tgt = s.get("target", "")
        return "Copy " + name, f"{host} → {tgt if tgt.startswith('Files/') else s.get('lakehouse', '') + '.' + tgt}"
    return k or "?", ""


def step_states(steps: list, status: str | None, events: list, outputs: list) -> list[dict]:
    """Per step of a run: state (pending/running/success/failed/canceled/skipped), its log
    lines, its error and its stored outputs, from the run's log ("step i/N (kind)" labels)."""
    n = len(steps)
    out = [{"state": "pending", "lines": [], "error": None,
            "outputs": [o for o in outputs if o.startswith(f"{i:02d}-")]} for i in range(1, n + 1)]
    setup, current = [], 0
    for e in events:
        msg = e.get("message", "")
        m = re.search(r"\bstep (\d+)/(\d+)\b", msg)
        if m and int(m.group(2)) == n and 1 <= int(m.group(1)) <= n:
            current = int(m.group(1))
        target = out[current - 1]["lines"] if current else setup
        line = {"level": (e.get("level") or "INFO").lower(), "message": msg, "internal": internal(msg) or (e.get("level") or "").upper() == "DEBUG"}
        target.append(line)
        if current and (line["level"] == "error" or msg.startswith("error:")):
            e_ = readable(msg)
            if msg.startswith("error:") and any(o["error"] and e_.endswith(o["error"].splitlines()[-1][:1000]) for o in out):
                continue                                      # (the run's summary repeats a failed step's error, or its last line)
            own = (steps[current - 1].get("name") if isinstance(steps[current - 1], dict) else None) or f"step{current}"
            out[current - 1]["error"] = e_[len(own) + 2:] if e_.startswith(own + ": ") else e_      # (the run's summary names the step first)
    st = (status or "").upper()
    marked = {}                     # "step i/N (kind): state <s>" lines (runs with dependencies)
    for e in events:
        m = re.search(r"\bstep (\d+)/(\d+) \([^)]{0,100}\): state (\w+)", e.get("message", ""))
        if m and int(m.group(2)) == n:
            marked[int(m.group(1))] = m.group(3)
    if marked:
        for i, step in enumerate(out, start=1):
            if i in marked:
                step["state"] = {"success": "success", "failed": "failed", "skipped": "skipped", "running": "running"}.get(marked[i], "success")
                if marked[i] == "running" and st in ("FAILURE", "CANCELED", "CANCELING", "SUCCESS"):     # cut off
                    step["state"] = "failed" if st == "FAILURE" else "canceled"
            elif i == current and st in ("STARTED", "STARTING", ""):
                step["state"] = "running"
            elif st in ("CANCELED", "CANCELING") and (i == current or any(not x["internal"] for x in step["lines"])):
                step["state"] = "canceled"                        # (it had begun: logged without a state of its own)
            elif st in ("FAILURE", "CANCELED", "SUCCESS"):
                step["state"] = "skipped" if st != "SUCCESS" else "skipped"
        return out
    for i, step in enumerate(out, start=1):
        if st == "SUCCESS":
            step["state"] = "success"
        elif i < current:
            step["state"] = "success"
        elif i == current:
            step["state"] = {"FAILURE": "failed", "CANCELED": "canceled", "CANCELING": "canceled"}.get(st, "running")
        else:
            step["state"] = "skipped" if st in ("FAILURE", "CANCELED") else "pending"
    if st == "FAILURE" and not current and n:           # failed before the first step (setup)
        out[0]["state"], out[0]["error"] = "failed", readable(next(
            (l["message"] for l in reversed(setup) if l["level"] == "error"), "failed during setup"))
    return out


_CELL = re.compile(r"^([A-Za-z_][\w.]*)(?:: (.*?))? \(cell (\d+)(?:, line (\d+)(?:: (.*))?)?\)$", re.S)
_TRY = re.compile(r"\btry (\d+) of (\d+) failed \((.*)\); trying again in \d+ s$", re.S)


def error_parts(state: dict) -> dict | None:
    """A failed step's error in its parts: {type, message, cell, line, code, tries, same} (type "" when it isn't a notebook
    cell's: message has it all). tries: how often it was tried; same: every try ended in this error."""
    error = _brief(state.get("error") or "")
    if not error:
        return None
    m = _CELL.match(error)
    earlier = [readable(t[3]) for ln in state.get("lines") or [] if (t := _TRY.search(_brief(str(ln.get("message") or ""))))]
    return {"type": m[1] if m else "", "message": (m[2] or "") if m else error, "cell": m[3] if m else None, "line": m[4] if m else None,
            "code": (m[5] or "") if m else "", "tries": len(earlier) + 1, "same": bool(earlier) and all(x == error for x in earlier)}


_ROWS_TO = re.compile(r"^step (\d+)/\d+ \((?:copy|foreach)\)[^:]*: (\d+) rows? -> ([^\s.]+)\.(\S+) \((.*)$", re.S)
_ROWS_NONE = re.compile(r"^step (\d+)/\d+ \(copy\): (?:the source has no rows; nothing to update|0 new or changed of \d+ file)")


def moved(steps: list, events: list) -> list[dict]:
    """What a run's copy steps brought in, from its log: [{step, lakehouse, into, rows, changed, connection}], per step and
    table. changed: rows new or changed; None when the table was copied whole (what was new in it isn't known)."""
    got: dict[tuple, dict] = {}
    for e in events:
        msg = str(e.get("message") or "")
        if m := _ROWS_TO.match(msg):
            i, lh, into, rows, how = int(m[1]), m[3], m[4], int(m[2]), m[5]
            c = re.search(r"\b(-?\d+) changed or new\b", how)
            changed = max(0, int(c[1])) if c else rows if how.startswith("append") else None
        elif (m := _ROWS_NONE.match(msg)) and int(m[1]) <= len(steps):
            s = steps[int(m[1]) - 1]
            i, lh, into, rows, changed = int(m[1]), s.get("lakehouse") or "", s.get("target") or "", 0, 0
        else:
            continue
        if not 1 <= i <= len(steps):
            continue
        t = got.setdefault((i, lh, into), {"step": i, "lakehouse": lh, "into": into, "rows": 0, "changed": 0,
                                           "connection": steps[i - 1].get("connection") or ""})
        t["rows"] += rows
        t["changed"] = None if changed is None or t["changed"] is None else t["changed"] + changed
    return [got[k] for k in sorted(got)]


def moved_words(tables: list[dict]) -> dict:
    """moved() in words: {"what": "Nothing new arrived", "where": "in 9 tables from sales_erp"}."""
    n = lambda k, one: f"{k:,} {one}{'' if k == 1 else 's'}"                          # noqa: E731
    known, whole = [t for t in tables if t["changed"] is not None], [t for t in tables if t["changed"] is None]
    total, source = sum(t["changed"] for t in known), {t["connection"] for t in tables}
    if not known:
        what = f"{n(sum(t['rows'] for t in whole), 'row')} copied"
    else:
        what = f"{total:,} new or changed row{'' if total == 1 else 's'}" if total else "Nothing new arrived"
    where = f"in {n(len(known or whole), 'table')}" + (f", {n(len(whole), 'table')} copied whole" if known and whole else "")
    return {"what": what, "where": where + (f" from {next(iter(source))}" if len(source) == 1 and "" not in source else "")}


def setup_lines(events: list, n: int) -> list[dict]:
    lines = []
    for e in events:
        if re.search(rf"\bstep \d+/{n}\b", e.get("message", "")):
            break
        lines.append({"level": (e.get("level") or "INFO").lower(), "message": e.get("message", "")})
    return lines


def is_alert(p) -> bool:
    return len(p["steps"]) == 1 and p["steps"][0]["kind"] == "alert"


async def cancel(run_id: str):
    from . import runs as rq
    await rq.cancel(run_id)

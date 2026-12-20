"""Pipelines another workspace may start (cross-workspace triggers).

A workspace admin lets another workspace start one named pipeline, as a table is shared. That workspace's Run pipeline steps,
alerts and streaming alerts may then name it as "<workspace id>/<pipeline id>" (MCP also takes names, resolved on save).
The grant is checked when they're saved and again whenever they start it: once it's taken back, they stop with an error.

What they start is a run of its own, in the pipeline's workspace and as that workspace's identity, never with the starting
workspace's rights. Its parameters are the only thing that goes in (names the pipeline has, nothing else); only its run id and
how it ended come back, none of its data or logs. The run notes who started it (trigger "workspace", by "<workspace>: <pipeline
or alert>", tags poldrix/from-workspace and poldrix/from-run), and the workspace's audit log says so too.

A grant is for the pipeline as it was when the admin gave it (its steps, those of the pipelines it runs inside, its
parameters: fingerprint). Once it's changed, the other workspace can't start it until an admin of its workspace grants it
again: saving it as such an admin does that too; the pipeline's page shows the grants that wait for it."""
import hashlib
import json
import re
import time

from . import db, services as svc
from .services import ApiError

SCHEMA = """
create table if not exists pipeline_grants (id integer primary key autoincrement, project_id text, pipeline_id integer, from_pid text,
  by text, at real, unique (pipeline_id, from_pid));
create table if not exists pipeline_grant_runs (run_id text primary key, project_id text, pipeline_id integer, from_pid text,
  from_run text, from_what text, at real);
"""
REF = re.compile(r"^([A-Za-z0-9][A-Za-z0-9_-]{0,63})/(\d{1,12})$")
NOT_ALLOWED = "{ws} doesn't let this workspace start that pipeline (any more): an admin there grants it on the pipeline's page."
CHANGED = ("{name} in {ws} was changed since its admins let this workspace start it: an admin there looks at it and grants it again "
           "(on the pipeline's page).")


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        c.execute("delete from pipeline_grant_runs where at < ?", (time.time() - 90 * 86400,))
        fresh = "fingerprint" not in {r[1] for r in c.execute("pragma table_info(pipeline_grants)")}
        if fresh:                                             # (the pipeline a grant is for, as it was then)
            c.execute("alter table pipeline_grants add column fingerprint text")
    if fresh:                                                 # (grants from before: for the pipeline as it is now)
        try:
            for g in db.q("select id, project_id, pipeline_id from pipeline_grants where fingerprint is null"):
                _stamp(g)
        except Exception as e:                                # noqa: BLE001 — (check() stamps what's left, at its first use)
            print(f"studio: pipeline grants: {e!r}", flush=True)


def _stamp(g: dict, p: dict | None = None) -> dict:
    """A grant from before grants named a version: for the pipeline as it is now."""
    p = p or _pipeline(g["project_id"], g["pipeline_id"])
    if p and not g.get("fingerprint"):
        fp = fingerprint(p)
        db.x("update pipeline_grants set fingerprint=? where id=? and fingerprint is null", fp, g["id"])
        g = {**g, "fingerprint": fp}
    return g


def fingerprint(p: dict) -> str:
    """What a grant is for: the pipeline's steps (as a run gets them), those of the pipelines of its workspace it runs inside
    it, and its parameters."""
    from . import pipelines as pl

    def bare(steps):
        return [pl._bare(x) for x in pl.launch_steps(steps)]
    try:
        inner = {str(i): bare(x["steps"]) for i, x in sorted(pl.reachable(p["project_id"], p["steps"]).items())}
    except ApiError:
        inner = {"unreachable": True}
    text = json.dumps({"steps": bare(p["steps"]), "inner": inner,
                       "parameters": (p.get("settings") or {}).get("parameters") or []}, sort_keys=True, default=str)
    return hashlib.sha256(text.encode()).hexdigest()


def changed(g: dict, p: dict | None = None) -> bool:
    """Was the pipeline changed since this grant was given?"""
    p = p or _pipeline(g["project_id"], g["pipeline_id"])
    return bool(p) and bool(g.get("fingerprint")) and g["fingerprint"] != fingerprint(p)


def parse(ref) -> tuple[str, int] | None:
    """("<workspace id>", <pipeline id>) of a pipeline in another workspace; None for one of this workspace (an id)."""
    m = REF.match(str(ref or "").strip())
    return (m.group(1), int(m.group(2))) if m else None


def ws_name(pid: str) -> str:
    """A workspace's name as far as Studio knows it now (datagov keeps the list)."""
    from . import datagov
    return datagov._ws_names["v"].get(pid) or "another workspace"


def _pipeline(pid: str, pipeline_id: int) -> dict | None:
    from . import pipelines as pl, recycle
    if pid in recycle.workspaces():
        return None
    try:
        p = pl.get(pid, pipeline_id)
    except ApiError:
        return None
    return None if any(s["kind"] in ("alert", "report") for s in p["steps"]) else p


def of_pipeline(pipeline_id: int) -> list[dict]:
    return db.q("select * from pipeline_grants where pipeline_id=? order by at", pipeline_id)


def given(pid: str) -> list[dict]:
    """What this workspace lets others start."""
    return db.q("select * from pipeline_grants where project_id=? order by pipeline_id, at", pid)


def granted_to(from_pid: str) -> list[dict]:
    """The pipelines of other workspaces this one may start, with what a step needs of them (names of their parameters, not
    their steps)."""
    from . import recycle
    out = []
    if from_pid in recycle.workspaces():
        return out
    for g in db.q("select * from pipeline_grants where from_pid=? order by project_id, pipeline_id", from_pid):
        p = _pipeline(g["project_id"], g["pipeline_id"])
        if p:
            out.append({"id": g["id"], "ref": f"{g['project_id']}/{g['pipeline_id']}", "workspace_id": g["project_id"], "workspace": ws_name(g["project_id"]),
                        "pipeline_id": p["id"], "pipeline": p["name"], "parameters": [x["name"] for x in p["settings"].get("parameters", [])],
                        "by": g["by"], "at": g["at"]})
    return out


def check(from_pid: str, to_pid: str, pipeline_id: int) -> dict:
    """The pipeline, when its workspace lets this one start it, as it was when it did; else a refusal that doesn't say
    whether it exists."""
    if to_pid == from_pid:
        raise ApiError("That pipeline is in this workspace: name it by its id alone.")
    from . import recycle
    if from_pid in recycle.workspaces():
        raise ApiError("This workspace was deleted.")
    g = db.q("select * from pipeline_grants where pipeline_id=? and project_id=? and from_pid=?", pipeline_id, to_pid, from_pid)
    p = _pipeline(to_pid, pipeline_id) if g else None
    if p is None:
        raise ApiError(NOT_ALLOWED.format(ws=ws_name(to_pid)))
    if changed(_stamp(g[0], p), p):
        raise ApiError(CHANGED.format(name=p["name"], ws=ws_name(to_pid)))
    return p


def check_values(p: dict, values: dict | None):
    """Parameters for it: only names it has (the only thing that goes across)."""
    from . import pipelines as pl
    pl.run_values(p["settings"], {k: "" for k in (values or {})})


def resolve(from_pid: str, ref: str, names: dict[str, str] | None = None) -> str:
    """ "<workspace>/<pipeline>" by ids or names (of what this workspace may start) as "<workspace id>/<pipeline id>"."""
    want = str(ref or "").strip().lower()
    hits = set()
    for g in granted_to(from_pid):
        ws = {g["workspace_id"].lower(), (names or {}).get(g["workspace_id"], g["workspace"]).lower()}
        pp = {str(g["pipeline_id"]), g["pipeline"].lower()}
        if any(f"{w}/{p}" == want for w in ws for p in pp):
            hits.add(g["ref"])
    if len(hits) == 1:
        return hits.pop()
    if len(hits) > 1:
        raise ApiError(f"{ref} names more than one pipeline: use \"<workspace id>/<pipeline id>\" (list_pipeline_triggers).")
    return str(ref).strip()


async def grant(user, pid: str, pipeline_id: int, from_pid: str) -> dict:
    """As a workspace admin of the pipeline's workspace: let another workspace you're in start it."""
    from . import audit, tenant
    tenant.require("sharing")
    await svc.require(user, pid, "read_grants", "let other workspaces start this workspace's pipelines")
    p = _pipeline(pid, pipeline_id)
    if p is None:
        raise ApiError("Pick a pipeline of this workspace (not an alert or a report subscription).")
    names = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    if from_pid == pid:
        raise ApiError("Its own workspace may start it already.")
    if from_pid not in names or not await svc.in_workspace(user, from_pid):          # (a role there: not only a table shared from it)
        raise ApiError("Pick a workspace you're in.")
    fp = fingerprint(p)
    if db.q("select 1 from pipeline_grants where pipeline_id=? and from_pid=? and fingerprint is not ?", pipeline_id, from_pid, fp):
        db.x("update pipeline_grants set fingerprint=?, by=?, at=? where pipeline_id=? and from_pid=?", fp, user.username, time.time(), pipeline_id, from_pid)
    db.x("insert or ignore into pipeline_grants (project_id, pipeline_id, from_pid, by, at, fingerprint) values (?,?,?,?,?,?)",
         pid, pipeline_id, from_pid, user.username, time.time(), fp)
    g = db.q("select * from pipeline_grants where pipeline_id=? and from_pid=?", pipeline_id, from_pid)[0]
    audit.record(user.username, user.sub, "studio", "Let another workspace start a pipeline", pid=pid, target=p["name"], detail={"workspace": names[from_pid]})
    return {**g, "pipeline": p["name"], "with": names[from_pid]}


async def renew(user, pid: str, pipeline_id: int) -> int:
    """A workspace admin saved the pipeline: its grants are for it as it is now (they looked at it). How many were renewed;
    nothing for anybody else (the grants then wait for an admin: changed())."""
    gs = [g for g in of_pipeline(pipeline_id) if g["project_id"] == pid]
    p = _pipeline(pid, pipeline_id) if gs else None
    if not p or not any(changed(g, p) for g in gs):
        return 0
    try:
        await svc.require(user, pid, "read_grants", "let other workspaces start this workspace's pipelines")
    except ApiError:
        return 0
    db.x("update pipeline_grants set fingerprint=? where pipeline_id=? and project_id=?", fingerprint(p), pipeline_id, pid)
    return len(gs)


async def revoke(user, pid: str, grant_id: int) -> dict:
    """Take a grant back: the other workspace's steps and alerts that start the pipeline fail from their next run on."""
    g = db.q("select * from pipeline_grants where id=? and project_id=?", grant_id, pid)
    if not g:
        raise ApiError("That workspace may not start it (any more).")
    await svc.require(user, pid, "read_grants", "stop other workspaces starting this workspace's pipelines")
    from . import audit
    db.x("delete from pipeline_grants where id=?", grant_id)
    audit.record(user.username, user.sub, "studio", "Stopped another workspace starting a pipeline", pid=pid, target=str(g[0]["pipeline_id"]),
                 detail={"workspace": ws_name(g[0]["from_pid"])})
    return g[0]


def forget_pipeline(pipeline_id: int):
    db.x("delete from pipeline_grants where pipeline_id=?", pipeline_id)


def forget_workspace(pid: str):
    db.x("delete from pipeline_grants where project_id=? or from_pid=?", pid, pid)


async def start(from_pid: str, what: str, to_pid: str, pipeline_id: int, values: dict | None, tags: dict, chain: int, from_run: str = "") -> dict:
    """Start the pipeline in its own workspace, as that workspace's identity, when the grant is (still) there. `what`: the
    pipeline, alert or streaming alert that starts it. Only the run id comes back."""
    from . import audit, datagov, pipelines as pl, tenant
    from .triggers import MAX_CHAIN
    tenant.require("sharing")
    await datagov.workspace_names(to_pid)                # (names for what the runs say)
    p = check(from_pid, to_pid, pipeline_id)
    if chain >= MAX_CHAIN:
        raise ApiError(f"stopped after {MAX_CHAIN} runs in a row")
    values = {k: "" if v is None else str(v) for k, v in (values or {}).items()}
    check_values(p, values)
    by = f"{ws_name(from_pid)}: {what}"[:200]
    try:
        rid = await pl.launch(p, None, values or None, trigger="workspace", by=by,
                              tags={**{k: v for k, v in tags.items() if k in ("poldrix/after-run", "poldrix/after-rule")}, "poldrix/chain": str(chain + 1),
                                    "poldrix/from-workspace": from_pid, **({"poldrix/from-run": from_run} if from_run else {})})
    except ApiError as e:
        msg = str(e)                                  # (what's wrong in there stays there: its own run history says)
        raise ApiError(msg if msg.startswith(("Pipelines aren't enabled", "This workspace was deleted")) else
                       f"{p['name']} in {ws_name(to_pid)} couldn't start; its workspace's admins can see why.") from None
    db.x("insert or replace into pipeline_grant_runs values (?,?,?,?,?,?,?)", rid, to_pid, pipeline_id, from_pid, from_run, what[:200], time.time())
    audit.record(by, "", "pipeline", "Pipeline started by another workspace", pid=to_pid, target=p["name"], detail={"run": rid, "workspace": ws_name(from_pid)})
    return {"run_id": rid, "pipeline": p["name"], "workspace": ws_name(to_pid)}


async def status(from_run: str, run_id: str) -> str:
    """How a run this run started in another workspace is doing (its status, nothing else). A run that paused at an Approval
    step waits (WAITING, not FAILURE: it ended only to free its place), and once answered it's the run it went on as."""
    from . import approvals, pipelines as pl
    if not db.q("select 1 from pipeline_grant_runs where run_id=? and from_run=?", run_id, from_run):
        raise ApiError("this run didn't start that run")
    rid = run_id
    for _ in range(50):                                       # (a run pauses once per Approval step)
        st = (await pl.run_status(rid)) or "UNKNOWN"
        paused = approvals.paused_runs([rid]).get(rid) if st == "FAILURE" else None
        if paused == "CONTINUED":
            rid = approvals.went_on(rid) or ""
            if not rid:
                return "WAITING"                              # (answered, its continuation being queued)
            continue
        return {"WAITING": "WAITING", "CANCELED": "CANCELED"}.get(paused or "", st)
    return "WAITING"


def started_by(run_id: str) -> dict | None:
    r = db.q("select * from pipeline_grant_runs where run_id=?", run_id)
    return r[0] if r else None

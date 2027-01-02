"""Approval steps: a pipeline run waits until somebody says yes (or no).

The run asks (POST …/approvals); Studio keeps the question, mails the approvers when mail is set up, and shows it on the run's page
with Approve and Reject. The run looks every few seconds for the answer, and goes on (approved: the step succeeds, with who and their
comment as its output) or stops there (rejected, or nobody answered in time: the step fails, so steps "on failure" can handle it).

Who may answer: the addresses the step names (members of the workspace), or, when it names none, the workspace's admins and members.
Never whoever started the run (four eyes, always): for a run a schedule, trigger, alert, another workspace or pipeline
started, the pipeline's last editor, who set that up, counts as its starter. A step may not name only the pipeline's last
editor (refused when the pipeline is saved, and when they answer).

A run doesn't hold one of the platform's few run slots while it waits (a weekday approval left for days took them all, and
every other run queued behind it): unanswered after a couple of minutes, the run pauses (the step marks its approval paused and
the run ends, its page saying it waits). An answer, or the deadline, continues it from that step as a run of its own (the
"continue a failed run" mechanism: the steps before are kept), and the step there finds its approval answered. It goes on with
the steps it was launched with (pipelines.continue_paused): an edit made while it waited doesn't slip into what was approved.
It goes on once: the continuation is claimed before the run is queued (the answer and the minute's tick may both try), and a
claim a stopped Studio left behind is settled by the run it queued (tag poldrix/approval), or freed."""
import json
import secrets
import time

from . import db
from .services import ApiError

SCHEMA = """
create table if not exists approvals (id integer primary key autoincrement, run_id text, project_id text, pipeline_id integer, step text,
  approvers text, subject text, body text, status text, asked_at real, deadline real, started_by text, by text, comment text, decided_at real);
create index if not exists approvals_run on approvals (run_id);
"""
MAX_HOURS = 168
OPEN = "waiting"


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        have = {r[1] for r in c.execute("pragma table_info(approvals)")}
        if "paused" not in have:                              # (the run paused while it waits: approvals.pause)
            c.execute("alter table approvals add column paused integer not null default 0")
        if "continued" not in have:                           # (the run that went on after the answer)
            c.execute("alter table approvals add column continued text")
        if "paused_run" not in have:                          # (the run that paused: its page says it went on)
            c.execute("alter table approvals add column paused_run text")
        if "editor" not in have:                              # (the pipeline's last editor when the run was launched)
            c.execute("alter table approvals add column editor text")


def hours(value) -> float:
    try:
        h = float(value or 24)
    except (TypeError, ValueError):
        raise ApiError("Approval: how many hours to wait, e.g. 24.") from None
    if not 0.05 <= h <= MAX_HOURS:
        raise ApiError(f"Approval: wait from a few minutes up to {MAX_HOURS} hours (a week).")
    return h


def get(aid: int) -> dict | None:
    r = db.q("select * from approvals where id=?", aid)
    return _expired(r[0]) if r else None


def _expired(a: dict) -> dict:
    if a["status"] == OPEN and time.time() > a["deadline"]:
        db.x("update approvals set status='expired', decided_at=? where id=? and status=?", time.time(), a["id"], OPEN)
        a = {**a, "status": "expired"}
    return a


def for_run(run_id: str) -> list[dict]:
    return [{**_expired(a), "approvers": json.loads(a["approvers"] or "[]")} for a in db.q("select * from approvals where run_id=? order by id", run_id)]


def waiting(pid: str) -> list[dict]:
    return [a for a in (_expired(x) for x in db.q("select * from approvals where project_id=? and status=? order by asked_at", pid, OPEN)) if a["status"] == OPEN]


async def ask(owner: dict, run_id: str, body: dict, started_by: str, editor: str = "") -> dict:
    """A run's approval step asks. Returns the approval (and mails the approvers when mail is set up). `started_by`: who
    started the run (pipelines.run_people), who may not answer; `editor`: the pipeline's last editor then."""
    from . import config, mailer, pipelines as pl
    step = str(body.get("step") or "approval")[:200]
    had = db.q("select * from approvals where run_id=? and step=? and status=?", run_id, step, OPEN)
    if had:                                                   # (the step tried again: the same question)
        return had[0]
    before = pl.continues(run_id)                             # (a run continued after a pause: its question, answered or not)
    if before:
        old = db.q("select * from approvals where run_id=? and step=? and paused=1 order by id desc limit 1", before, step)
        if old:
            db.x("update approvals set run_id=?, paused=0, continued=? where id=?", run_id, run_id, old[0]["id"])
            return get(old[0]["id"])
    to = mailer.addresses(body.get("to"))
    if to:
        await mailer.check(owner["project_id"], to)
    p = pl.get(owner["project_id"], owner["pipeline_id"])
    subject = str(body.get("subject") or "").strip()[:300] or f"Approve {p['name']}?"
    now = time.time()
    aid = db.x("insert into approvals (run_id, project_id, pipeline_id, step, approvers, subject, body, status, asked_at, deadline, started_by, editor) "
               "values (?,?,?,?,?,?,?,?,?,?,?,?)", run_id, owner["project_id"], owner["pipeline_id"], step, json.dumps(to), subject,
               str(body.get("body") or "")[:4000], OPEN, now, now + hours(body.get("hours")) * 3600, started_by, editor)
    link = f"{config.PUBLIC_URL}/w/{owner['project_id']}/pipelines/{p['id']}/runs/{run_id}#approval-{aid}"
    if to and mailer.enabled():
        try:
            await mailer.send(owner["project_id"], to, subject, f"{body.get('body') or ''}\n\nThe pipeline {p['name']} waits for your answer: {link}\n", run_id)
        except ApiError as e:
            print(f"studio: approval {aid}: not mailed: {e}", flush=True)
    return get(aid)


async def may_answer(user, a: dict) -> str:
    """'' when the person may answer; otherwise why not."""
    from . import services as svc
    if a["status"] != OPEN:
        return {"approved": "It's approved already.", "rejected": "It's rejected already.", "expired": "Nobody answered in time: the run went on without it.",
                "canceled": "The run ended."}.get(a["status"], "It's answered.")
    if a.get("started_by") and user.username == a["started_by"]:
        return ("Somebody else answers: you started this run." if a.get("started_by") != a.get("editor") else
                "Somebody else answers: you set this pipeline up last, so a run its schedule, trigger or another workspace starts counts as yours.")
    from . import runs
    tags = (runs.get(a["run_id"]) or {}).get("tags") or {}    # (whoever reran it since)
    if user.username == tags.get("poldrix/app-viewer"):
        return "Somebody else answers: you asked for this in an app."
    if user.username == tags.get("poldrix/first-started-by"):
        return "Somebody else answers: you started the run this one goes on from."
    approvers = json.loads(a["approvers"] or "[]") if a["approvers"] else []
    if approvers:
        mine = str((user.claims or {}).get("email") or "").strip().lower()
        if mine not in approvers:
            return "The step asks somebody else."
        if a.get("editor") and user.username == a["editor"] and set(approvers) == {mine}:
            return "The step names only you, the pipeline's last editor: somebody else answers (an admin names them on the step)."
        return ""
    role = (await svc.roles(await svc._ops(), a["project_id"])).get(user.lakekeeper_id, "")
    return "" if role in ("admin", "member") else "Workspace admins and members answer approvals."


async def answer(user, pid: str, aid: int, yes: bool, comment: str = "") -> dict:
    a = get(aid)
    if not a or a["project_id"] != pid:
        raise ApiError("There's no such approval.")
    if why := await may_answer(user, a):
        raise ApiError(why)
    at = time.time()
    db.x("update approvals set status=?, by=?, comment=?, decided_at=? where id=? and status=?",
         "approved" if yes else "rejected", user.username, comment.strip()[:1000], at, aid, OPEN)
    a = get(aid)
    if a["decided_at"] != at:
        raise ApiError("Somebody answered just now.")
    if a["paused"]:                                           # (its run paused: it goes on now; tick() tries again if it can't yet)
        try:
            await resume(a, user)
        except Exception as e:                                # noqa: BLE001 — the answer stands; the tick continues the run
            print(f"studio: approval {aid}: the run goes on at the next tick: {e}", flush=True)
    return a


# ── a run that waits gives its slot back ───────────────────────────────────────────────────────────────────────────────
def pause(run_id: str, aid: int) -> bool:
    """The step had no answer in its first minutes: the run ends, its approval stays open (and marked paused)."""
    return _changed("update approvals set paused=1, paused_run=? where id=? and run_id=? and status=?", run_id, aid, run_id, OPEN) > 0


def paused_runs(run_ids) -> dict[str, str]:
    """The runs among these that ended to wait for an answer, as their status reads: {run_id: WAITING (no answer yet),
    CONTINUED (it went on in a new run) or CANCELED (canceled while it waited)}. A run whose continuing failed isn't here."""
    ids = [r for r in run_ids if r]
    out = {}
    for i in range(0, len(ids), 500):
        part = ids[i:i + 500]
        for r in db.q(f"select paused_run, continued from approvals where paused_run in ({','.join('?' * len(part))})", *part):
            c = r["continued"]
            if c != "unable":
                out[r["paused_run"]] = "WAITING" if c is None else "CANCELED" if c == "canceled" else "CONTINUED"
    return out


def went_on(run_id: str) -> str | None:
    """The run a paused run went on as, once answered."""
    r = db.q("select continued from approvals where paused_run=? and continued not in ('canceled', 'unable') and continued not like ? "
             "order by id desc limit 1", run_id, CLAIM + "%")
    return r[0]["continued"] if r else None


def continued_run(aid: int) -> str | None:
    """The run an answered paused approval went on as (None while it's being queued, or when it couldn't go on)."""
    r = db.q("select continued from approvals where id=?", aid)
    c = r[0]["continued"] if r else None
    return None if not c or c in ("canceled", "unable") or c.startswith(CLAIM) else c


def waiting_runs(run_ids) -> set[str]:
    return {r for r, st in paused_runs(run_ids).items() if st == "WAITING"}


CLAIM = "claim:"                  # continued = "claim:<Studio process>:<when>" while the continuation is being queued
BOOT = secrets.token_hex(6)       # this Studio process (a claim of another one was left by a Studio that stopped)
CLAIM_STALE = 600                 # seconds after which even this process's claim counts as left behind


def _settle(aid: int):
    """A claim left behind (Studio stopped between claiming and noting the run): the run it queued, if it got that far
    (found by its tag poldrix/approval), else free again for the next try."""
    r = db.q("select continued from approvals where id=?", aid)
    c = (r[0]["continued"] or "") if r else ""
    if not c.startswith(CLAIM):
        return
    _, boot, at = (c.split(":") + ["", ""])[:3]
    try:
        age = time.time() - float(at)
    except ValueError:
        age = CLAIM_STALE + 1
    if boot == BOOT and age < CLAIM_STALE:
        return                                                # (being queued right now, here)
    got = db.q("select id from runs where json_extract(tags, '$.\"poldrix/approval\"')=? order by created limit 1", str(aid))
    db.x("update approvals set continued=? where id=? and continued=?", got[0]["id"] if got else None, aid, c)


async def resume(a: dict, user=None) -> str:
    """Continue the paused run from its approval step (the steps before kept, the steps it was launched with), once: the
    new run's step finds the answer. "" when another caller is queuing it right now."""
    from . import pipelines as pl
    _settle(a["id"])
    claim = f"{CLAIM}{BOOT}:{time.time():.3f}"
    if not _changed("update approvals set continued=? where id=? and continued is null", claim, a["id"]):
        r = db.q("select continued from approvals where id=?", a["id"])
        c = (r[0]["continued"] or "") if r else ""
        return "" if c.startswith(CLAIM) else c               # (went on already, or someone's queuing it)
    try:
        p = pl.get(a["project_id"], a["pipeline_id"])
        starter, editor = pl.run_people(a["run_id"])
        new = await pl.continue_paused(p, a["run_id"], user, tags={"poldrix/approval": str(a["id"]), "poldrix/started-by": starter,
                                                                    "poldrix/editor": editor})
    except ApiError as e:                                     # (e.g. the pipeline was deleted: it can't go on)
        db.x("update approvals set continued='unable' where id=? and continued=?", a["id"], claim)
        print(f"studio: approval {a['id']}: run {a['run_id']} can't go on: {e}", flush=True)
        raise
    except BaseException:
        db.x("update approvals set continued=null where id=? and continued=?", a["id"], claim)    # (the next tick tries again)
        raise
    db.x("update approvals set continued=? where id=? and continued=?", new, a["id"], claim)
    return new


async def tick():
    """Paused runs whose approval was answered, or whose time ran out, go on (the latter to the step's failure branch)."""
    for a in db.q("select * from approvals where paused=1 and (continued is null or continued like ?)", CLAIM + "%"):
        _settle(a["id"])
        a = _expired(a)
        if a["status"] == OPEN:
            continue
        try:
            await resume(a)
        except Exception as e:                                # noqa: BLE001 — the next tick tries again
            print(f"studio: approval {a['id']}: run not continued yet: {e}", flush=True)


async def loop():
    import asyncio
    while True:
        await asyncio.sleep(60)
        try:
            await tick()
        except Exception as e:                                # noqa: BLE001
            print(f"studio: approvals: {e}", flush=True)


def run_ended(run_id: str):
    """A run ended: what it still waited for is off, unless it paused to wait (then the answer continues it)."""
    db.x("update approvals set status='canceled', decided_at=? where run_id=? and status=? and paused=0", time.time(), run_id, OPEN)


def holding(pipeline_id: int) -> list[str]:
    """The pipeline's runs that wait for an answer right now (not the paused ones: those ended)."""
    return [r["run_id"] for r in db.q("select distinct run_id from approvals where pipeline_id=? and status=? and paused=0", pipeline_id, OPEN)]


def cancel_paused(run_id: str) -> bool:
    """Someone cancels a run that paused to wait: its question is off, nothing continues."""
    return _changed("update approvals set status=case when status=? then 'canceled' else status end, decided_at=coalesce(decided_at, ?), "
                    "continued='canceled' where paused_run=? and paused=1 and continued is null", OPEN, time.time(), run_id) > 0


def _changed(sql: str, *args) -> int:
    with db.conn() as c:
        return c.execute(sql, args).rowcount


def forget_workspace(pid: str):
    db.x("delete from approvals where project_id=?", pid)

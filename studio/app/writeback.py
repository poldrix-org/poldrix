"""Governed write-back: an app's button that changes something in a source system, for many rows at once.

poldrix_app.writeback("<action>", rows, idempotency_key) hands rows to an action a workspace admin defined on the app: a
user data function or a pipeline of the same workspace (never a table directly: how a system is written to stays in code
its team owns). The action says who may use it, which fields every row needs, how many rows go at once, and whether
somebody else approves first.

- **Once.** A key belongs to one set of rows: the same key and rows again give the first answer, other rows are refused.
  A request that failed may be sent again with its key; the target gets the key too, to skip what it did already.
- **Somebody else.** Approvers are people or groups the admin names, else the workspace's admins; never who asked.
- **Assistants ask, people decide.** What comes in through an MCP tool always waits for a person in Studio, also where
  the action normally runs at once (then the person whose token it was may confirm it: they could have pressed the button).
  There's no tool to approve.
- **What was asked is what runs.** A request keeps a fingerprint of its action and target (the function's file, the
  pipeline's steps). Changed since: it can't be approved any more, only rejected and sent again.
- **A pipeline is done when its run is.** The request stays `running` while the run goes, also while it waits at an Approval
  step and goes on as a new run; then it's `done`, or `failed`. A failed run rerun from where it stopped takes the request along.
- A Studio that stops halfway leaves a function's request `running`; after STALE seconds it shows as `unclear`: it may have happened,
  so nothing repeats it by itself. Its approvers look at the source, then run it again or close it.
"""
import hashlib
import json
import re
import sqlite3
import time

from . import db
from .services import ApiError, Forbidden

SCHEMA = """
create table if not exists app_writebacks (id integer primary key autoincrement, app_id integer not null, project_id text not null,
  name text not null, kind text not null, target_id integer not null, function text not null default '', who text not null default 'contributor',
  approval integer not null default 0, approvers text not null default '[]', max_rows integer not null, fields text not null default '[]',
  note text not null default '', by text, at real, unique (app_id, name));
create table if not exists app_writeback_requests (id integer primary key autoincrement, writeback_id integer not null, app_id integer not null,
  project_id text not null, action text not null, idempotency_key text not null, sha256 text not null, rows text not null,
  row_count integer not null, status text not null, fingerprint text not null, needs_other integer not null default 0, via text not null default 'app',
  note text not null default '', asked_by text not null, asked_sub text not null, asked_at real not null, by text, comment text, decided_at real,
  started_at real, done_at real, result text, error text, run_id text, unique (app_id, action, idempotency_key));
create index if not exists app_writeback_requests_ws on app_writeback_requests (project_id, status);
"""
KINDS = ("function", "pipeline")
WHO = ("contributor", "viewer")
ROLES = {"contributor": ("admin", "member", "contributor"), "viewer": ("admin", "member", "contributor", "viewer")}
NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
MAX_ROWS, MAX_FIELDS, MAX_APPROVERS = 1000, 100, 50
MAX_BYTES = {"function": 900_000, "pipeline": 60_000}      # (a function's arguments: 1 MB; a run's parameters travel with the run)
MAX_RESULT = 20_000
PER_PERSON = (60, 600)                                    # requests per person and app in 10 minutes
MAX_WAITING, MAX_WAITING_BYTES = 200, 20_000_000          # what may wait for an answer at once, per app
SHOWN_BYTES = 2_000_000                                   # rows shown on one page (the other requests: one at a time)
LISTED = ("id, writeback_id, app_id, project_id, action, idempotency_key, row_count, status, fingerprint, needs_other, via, note, asked_by, asked_sub, "
          "asked_at, by, comment, decided_at, started_at, done_at, result, error, run_id, length(cast(rows as blob)) as size")       # (not the rows)
STALE = 900                                               # (a function has two minutes, then its answer is written down)
STATUSES = ("waiting", "running", "done", "failed", "rejected", "unclear")


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        if "run_id" not in {r[1] for r in c.execute("pragma table_info(app_writeback_requests)")}:       # (a table from before it)
            c.execute("alter table app_writeback_requests add column run_id text")
        c.execute("create index if not exists app_writeback_requests_run on app_writeback_requests (run_id)")
        if c.execute("select 1 from sqlite_master where name='apps'").fetchone():
            for t in ("app_writebacks", "app_writeback_requests"):       # (up to 2027.01.0, deleting a workspace for good left these)
                c.execute(f"delete from {t} where app_id not in (select id from apps)")


# ── the actions an app has ────────────────────────────────────────────────────────────────────────────────────────────
def _target(w: dict) -> tuple[dict, str, str]:
    """(the function item or pipeline, its name as people read it, what its code is now). Refused when it's gone."""
    from . import pipelines as pl, udf
    if w["kind"] == "function":
        x = udf.get(w["project_id"], w["target_id"])
        if w["function"] not in {f["name"] for f in x["functions"]}:
            raise ApiError(f"There's no function {w['function']} in {x['name']} any more: an admin defines the write-back again.")
        return x, f"{x['name']}.{w['function']}", x["source"]
    p = pl.get(w["project_id"], w["target_id"])
    return p, p["name"], json.dumps([p["steps"], p.get("settings") or {}], sort_keys=True, default=str)


async def not_directly(user, pid: str, item: dict, function: str):
    """A function that an app's write-back calls: whoever can't change the workspace asks through the app, where their role,
    the number of rows and the approval are checked. (Contributors can change the function itself: for them it stays callable.)"""
    from . import nbstore
    if db.q("select 1 from app_writebacks where project_id=? and kind='function' and target_id=? and function=?", pid, item["id"], function) \
            and not (await nbstore.access(user, pid))[1]:
        raise ApiError(f"{item['name']}.{function} writes back for an app: ask for it in the app, not by calling it.")


def _takes(kind: str, target: dict, function: str) -> set[str]:
    """The parameters the target has; refused when it can't take rows, or wants something nobody will give it."""
    given = {"rows", "idempotency_key", "requested_by", "approved_by"}
    if kind == "pipeline":
        names = {p["name"] for p in (target.get("settings") or {}).get("parameters", [])}
    else:
        params = next(f for f in target["functions"] if f["name"] == function)["params"]
        names = {p["name"] for p in params}
        if more := [p["name"] for p in params if p.get("required") and p["name"] not in given]:
            raise ApiError(f"{function} also needs {', '.join(more)}, which a write-back doesn't give: it gives {', '.join(sorted(given))}.")
    if "rows" not in names:
        raise ApiError(f"The {kind} needs a parameter called rows: it gets the rows to write" + (" (as JSON text)." if kind == "pipeline" else "."))
    return names & given


def _fingerprint(w: dict, code: str) -> str:
    return hashlib.sha256(json.dumps([w["kind"], w["target_id"], w["function"], w["fields"], code]).encode()).hexdigest()


async def _approvers(pid: str, given) -> list[str]:
    """Addresses of workspace members and "group:<id>"s, from addresses and group names."""
    from . import groups, mailer
    parts = given if isinstance(given, list) else re.split(r"[,;\n]+", str(given or ""))
    parts = [str(p).strip() for p in parts if str(p).strip()]
    if len(parts) > MAX_APPROVERS:
        raise ApiError(f"At most {MAX_APPROVERS} approvers: name a group instead.")
    people = mailer.addresses([p for p in parts if "@" in p])
    out = []
    for p in (p for p in parts if "@" not in p):
        g = groups.find(p)
        if not g:
            raise ApiError(f"There's no group {p[:100]!r} (approvers: members' email addresses or groups).")
        out.append(g["ref"])
    if people and (outside := set(people) - set(await mailer.member_accounts(pid))):
        raise ApiError(f"Approvers are members of this workspace; not {', '.join(sorted(outside))[:300]}.")
    return list(dict.fromkeys(people + out))


def _shown(w: dict) -> dict:
    from . import groups
    names = groups.names()
    try:
        target = _target(w)[1]
    except ApiError:
        target = "(deleted)"
    return {"name": w["name"], "kind": w["kind"], "target": target, "who": w["who"], "approval": bool(w["approval"]),
            "approvers": [names.get(a, "(a deleted group)") if a.startswith("group:") else a for a in json.loads(w["approvers"])],
            "max_rows": w["max_rows"], "fields": json.loads(w["fields"]), "note": w["note"], "by": w["by"], "at": w["at"]}


def _find(app_id: int, name: str) -> dict:
    r = db.q("select * from app_writebacks where app_id=? and name=?", app_id, str(name or "").strip())
    if not r:
        raise ApiError(f"This app has no write-back {str(name)[:100]!r}: a workspace admin defines it (define_app_writeback).")
    return r[0]


def actions(app_id: int) -> list[dict]:
    return [_shown(w) for w in db.q("select * from app_writebacks where app_id=? order by name", app_id)]


async def define(user, pid: str, app_id: int, name: str, kind: str, target: str, who: str = "contributor", approval: bool = False,
                 approvers=None, max_rows: int = 100, fields=None, note: str = "") -> dict:
    """As a workspace admin: add a write-back to an app, or change it."""
    from . import appactions, apps, audit, services as svc
    await svc.require(user, pid, "read_grants", "define an app's write-back")
    name, kind = str(name or "").strip(), str(kind or "").strip().lower()
    if not NAME.match(name):
        raise ApiError("A write-back's name: letters, digits, _, . and - (64 at most).")
    if kind not in KINDS:
        raise ApiError("kind: function or pipeline. To write to a database, use a function of the team that owns it.")
    if who not in WHO:
        raise ApiError("who: contributor (contributors and up) or viewer (everyone who may open the app).")
    try:
        max_rows = int(max_rows)
    except (TypeError, ValueError):
        max_rows = 0
    if not 1 <= max_rows <= MAX_ROWS:
        raise ApiError(f"max_rows: from 1 to {MAX_ROWS:,}.")
    parts = fields if isinstance(fields, list) else str(fields or "").split(",")
    fields = list(dict.fromkeys(str(f).strip() for f in parts if str(f).strip()))
    if len(fields) > MAX_FIELDS or any(len(f) > 200 for f in fields):
        raise ApiError(f"fields: at most {MAX_FIELDS} names of 200 characters.")
    app = apps.get(pid, app_id)
    if kind == "function":
        item, dot, fn = str(target or "").strip().rpartition(".")
        if not dot or not item.strip():
            raise ApiError("target: \"<functions item>.<function>\".")
        t, fn = appactions._function(pid, item, fn.strip())
    else:
        t, fn = appactions._pipeline(pid, target), ""
    _takes(kind, t, fn)
    named = await _approvers(pid, approvers)
    db.x("insert into app_writebacks (app_id, project_id, name, kind, target_id, function, who, approval, approvers, max_rows, fields, note, by, at) "
         "values (?,?,?,?,?,?,?,?,?,?,?,?,?,?) on conflict (app_id, name) do update set kind=excluded.kind, target_id=excluded.target_id, "
         "function=excluded.function, who=excluded.who, approval=excluded.approval, approvers=excluded.approvers, max_rows=excluded.max_rows, "
         "fields=excluded.fields, note=excluded.note, by=excluded.by, at=excluded.at",
         app_id, pid, name, kind, t["id"], fn, who, int(bool(approval or named)), json.dumps(named), max_rows, json.dumps(fields),
         str(note or "").strip()[:500], user.username, time.time())
    out = _shown(_find(app_id, name))
    audit.record(user.username, user.sub, "studio", "Defined an app's write-back", pid=pid, target=app["name"],
                 detail={k: out[k] for k in ("name", "kind", "target", "who", "approval", "approvers", "max_rows")})
    return {"app": app["name"], **out}


async def remove(user, pid: str, app_id: int, name: str) -> dict:
    from . import apps, audit, services as svc
    await svc.require(user, pid, "read_grants", "remove an app's write-back")
    app, w = apps.get(pid, app_id), _find(app_id, name)
    db.x("delete from app_writebacks where id=?", w["id"])
    _close(w["id"], "The write-back was removed.")
    audit.record(user.username, user.sub, "studio", "Removed an app's write-back", pid=pid, target=app["name"], detail={"name": w["name"]})
    return {"app": app["name"], "name": w["name"], "removed": True}


def _close(writeback_id: int, why: str):
    db.x("update app_writeback_requests set status='rejected', comment=?, decided_at=? where writeback_id=? and status='waiting'",
         why, time.time(), writeback_id)


def forget_app(app_id: int):
    db.x("delete from app_writebacks where app_id=?", app_id)
    db.x("delete from app_writeback_requests where app_id=?", app_id)


def forget_workspace(pid: str):
    """Deleted for good: the requests hold rows people sent, and who sent them."""
    db.x("delete from app_writebacks where project_id=?", pid)
    db.x("delete from app_writeback_requests where project_id=?", pid)


def forget_target(kind: str, target_id: int):
    for w in db.q("select id from app_writebacks where kind=? and target_id=?", kind, target_id):
        db.x("delete from app_writebacks where id=?", w["id"])
        _close(w["id"], f"Its {kind} was deleted.")


# ── asking ────────────────────────────────────────────────────────────────────────────────────────────────────────────
def _rows(rows, w: dict) -> str:
    if not isinstance(rows, list) or not rows:
        raise ApiError("rows: a list of objects, one per row.")
    if len(rows) > w["max_rows"]:
        raise ApiError(f"{w['name']} takes at most {w['max_rows']:,} rows at once; these are {len(rows):,}.")
    names: set[str] = set()
    for i, r in enumerate(rows, 1):
        if not isinstance(r, dict):
            raise ApiError(f"Row {i} isn't an object of field names and values.")
        names.update(map(str, r))
        if len(names) > MAX_FIELDS:                            # (over all rows: the approver's page shows a column for each)
            raise ApiError(f"These rows have more than {MAX_FIELDS} different fields: give them all the same ones.")
        if len({str(k).strip().casefold() for k in r}) != len(r):
            raise ApiError(f"Row {i} has two fields whose names differ only in capitals or spaces: whoever approves it couldn't tell them apart.")
        for f in json.loads(w["fields"]):
            if r.get(f) is None or (isinstance(r[f], str) and not r[f].strip()):
                raise ApiError(f"Row {i} has no {f}.")
    try:
        text = json.dumps(rows, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError):
        raise ApiError("rows: only text, numbers, true/false, lists and objects (a date as text; no NaN).") from None
    if len(text.encode()) > MAX_BYTES[w["kind"]]:
        raise ApiError(f"These rows are too large for a {w['kind']} ({MAX_BYTES[w['kind']] // 1000} KB at most): send fewer at once.")
    return text


def _fresh(r: dict) -> dict:
    if r["status"] == "running" and not r["run_id"]:
        r = _adopt(r)
    if r["status"] == "running" and r["run_id"]:
        return _follow(r)
    if r["status"] == "running" and time.time() - (r["started_at"] or 0) > STALE:
        why = "Studio stopped while this ran: it may or may not have happened. Look at the source system first."
        db.claim("update app_writeback_requests set status='unclear', error=? where id=? and status='running' and started_at=?", why, r["id"], r["started_at"])
        return db.q("select * from app_writeback_requests where id=?", r["id"])[0]
    return r


def _adopt(r: dict) -> dict:
    """A request whose run was queued but not noted with it (the database was busy, Studio stopped): found by its tag."""
    got = db.q("select id from runs where workspace_id=? and created>=? and json_extract(tags, '$.\"poldrix/writeback\"')=? order by created desc limit 1",
               r["project_id"], r["started_at"], str(r["id"])) if r["started_at"] else []
    if got:
        _note(r["id"], got[0]["id"])
        return db.q("select * from app_writeback_requests where id=?", r["id"])[0]
    return r


def _note(rid: int, run_id: str, target: str = ""):
    """The run a request waits for now."""
    was = db.q("select result from app_writeback_requests where id=?", rid)
    result = {**json.loads((was[0]["result"] if was else None) or "{}"), **({"target": target} if target else {}), "run_id": run_id}
    db.x("update app_writeback_requests set run_id=?, result=?, error=null, done_at=null where id=? and status='running'", run_id, json.dumps(result), rid)


def _follow(r: dict) -> dict:
    """A pipeline's request, as its run is now: running until the run ended (not when it paused for an answer), then done or
    failed; unclear when steps failed and the run went on (the one that writes may be among them)."""
    from . import approvals, audit, pipelines as pl, runs
    rid, run_id = r["id"], r["run_id"]
    for _ in range(50):                                        # (a run may pause, and go on as a new one, more than once)
        run = runs.get(run_id)
        paused = approvals.paused_runs([run_id]).get(run_id) if run and run["status"] in runs.ENDED else None
        if paused != "CONTINUED" or not (new := approvals.went_on(run_id)):
            break
        run_id = new
    if run_id != r["run_id"]:
        _note(rid, run_id)
    if (run and run["status"] not in runs.ENDED) or paused in ("WAITING", "CONTINUED"):
        return db.q("select * from app_writeback_requests where id=?", rid)[0]
    if run is None:
        status, why = "unclear", "Studio no longer knows the pipeline's run: it may or may not have happened. Look at the source system first."
    elif run["status"] == "SUCCESS" and (n := pl.handled([run_id]).get(run_id)):
        status, why = "unclear", (f"The pipeline went on after {n} of its steps failed: it may or may not have been written back. "
                                  "Look at the run and the source system first.")
    elif run["status"] == "SUCCESS":
        status, why = "done", None
    else:
        status = "failed"
        why = "The pipeline's run was canceled." if "CANCELED" in (run["status"], paused) else \
            f"The pipeline's run failed: {pl.error_summary(run_id) or 'see the run'}"      # (who asked may be a viewer: no more than they read there)
    if db.claim("update app_writeback_requests set status=?, error=?, done_at=? where id=? and status='running' and run_id=?",
                status, why, time.time(), rid, run_id) and status != "unclear":
        app = db.q("select name from apps where id=?", r["app_id"])
        audit.record(r["asked_by"], r["asked_sub"], "app", "Wrote back from an app", r["project_id"], app[0]["name"] if app else "", ok=status == "done",
                     detail={"action": r["action"], "request": rid, "rows": r["row_count"], "asked_by": r["asked_by"], "key": r["idempotency_key"],
                             "run": run_id, **({"error": why[:200]} if why else {})})
    return db.q("select * from app_writeback_requests where id=?", rid)[0]


def _did_nothing_since(last: str, run_id: str) -> bool:
    """Whether the request's last run is a rerun of this one that never started (canceled in the queue): it can't be rerun
    itself, so this one may be once more. One that started may have written, also when it says nothing of it."""
    from . import runs
    for _ in range(50):
        if last == run_id:
            return True
        run = runs.get(last)
        if not run or run["status"] not in runs.ENDED or run["started"] or db.q("select 1 from run_records where run_id=?", last):
            return False
        last = run["tags"].get("poldrix/continues") or ""
    return False


def take_up(run_id: str) -> int:
    """Before a failed run is run again from where it broke: its request (0: it has none) goes along, and can't be sent
    again meanwhile. Refused when the request went on without this run: the rows would be written twice."""
    from . import runs
    run = runs.get(run_id)
    tag = str((run["tags"] if run else {}).get("poldrix/writeback") or "")
    got = db.q("select * from app_writeback_requests where id=?", int(tag)) if tag.isdigit() else []
    if not got:
        return 0
    r = _fresh(got[0])
    if r["status"] == "done" and not r["run_id"]:              # (asked up to 2027.01.0: done meant started)
        return 0
    if r["decided_at"]:                                       # (somebody said yes to what it did then)
        w = db.q("select * from app_writebacks where id=?", r["writeback_id"])
        if not w or _fingerprint(w[0], _target(w[0])[2]) != r["fingerprint"]:
            raise ApiError("What this write-back does was changed after it was approved: ask for it again in the app, so that somebody looks at it again.")
    if r["status"] == "failed" and r["run_id"] and _did_nothing_since(r["run_id"], run_id):
        db.claim("update app_writeback_requests set run_id=? where id=? and status='failed' and run_id=?", run_id, r["id"], r["run_id"])
        r = get(r["project_id"], r["id"])
    if r["run_id"] == run_id and db.claim("update app_writeback_requests set status='running', run_id=null, started_at=?, error=null, done_at=null "
                                          "where id=? and status='failed' and run_id=?", time.time(), r["id"], run_id):
        return r["id"]
    raise ApiError(f"This run was for a write-back of an app that went on without it (request {r['id']}: {get(r['project_id'], r['id'])['status']}): "
                   "running it again could write the same rows twice. See the app's write-backs.")


def put_back(rid: int, run_id: str, why: str):
    """The run that would go on wasn't started: the request is as it was."""
    db.x("update app_writeback_requests set status='failed', run_id=?, error=?, done_at=? where id=? and status='running' and run_id is null",
         run_id, why[:500], time.time(), rid)


def goes_on(rid: int, new: str):
    """The request goes along with the new run. The run is queued: nothing here may look as if it wasn't (_adopt finds it)."""
    try:
        _note(rid, new)
    except Exception as e:                                     # noqa: BLE001
        print(f"studio: write-back {rid}: run {new} not noted yet: {e!r}", flush=True)


def run_ended(run_id: str):
    """A run ended (runs.py): the request it was for says how."""
    for r in db.q("select * from app_writeback_requests where run_id=? and status='running'", run_id):
        _follow(r)


def _answer(r: dict) -> dict:
    from .config import PUBLIC_URL
    return {"request_id": r["id"], "action": r["action"], "status": r["status"], "rows": r["row_count"], "idempotency_key": r["idempotency_key"],
            "asked_by": r["asked_by"], "asked_at": r["asked_at"], "via": r["via"], "note": r["note"], "decided_by": r["by"], "comment": r["comment"],
            "decided_at": r["decided_at"], "result": json.loads(r["result"]) if r["result"] else None, "error": r["error"],
            "url": f"{PUBLIC_URL}/w/{r['project_id']}/writebacks#request-{r['id']}"}


async def submit(user, role: str, pid: str, app_id: int, action: str, rows, idempotency_key: str, note: str = "",
                 test: bool = False, via: str = "app") -> dict:
    """The viewer pressed the app's button (via "app"), or an assistant asks for them (via "assistant": it always waits)."""
    from . import apps, audit
    key = str(idempotency_key or "").strip()
    if not key or len(key) > 128:
        raise ApiError("idempotency_key: a text of up to 128 characters that names this change, the same when it's sent again.")
    if test and not app_id:                                    # (the builder's try-out of an app that has no write-backs yet)
        return {"status": "test", "test": True, "action": str(action), "note": "A try-out writes nothing back."}
    w = _find(app_id, action)
    text = _rows(rows, w)
    if test:
        return {"status": "test", "test": True, "action": w["name"], "rows": len(rows), "note": "A try-out checks the rows and writes nothing back."}
    if role not in ROLES[w["who"]]:
        raise Forbidden(f"Only {'contributors and up' if w['who'] == 'contributor' else 'members of the workspace'} may use {w['name']}.")
    sha = hashlib.sha256(text.encode()).hexdigest()
    before = db.q("select * from app_writeback_requests where app_id=? and action=? and idempotency_key=?", app_id, w["name"], key)
    if before:
        r = _fresh(before[0])
        if r["sha256"] != sha:
            raise ApiError(f"The key {key!r} was used for other rows: another change needs a key of its own.")
        if r["status"] != "failed":
            return {**_answer(r), "repeated": True}
    n, window = PER_PERSON
    if db.q("select count(*) n from app_writeback_requests where app_id=? and asked_sub=? and asked_at>?", app_id, user.sub, time.time() - window)[0]["n"] >= n:
        raise ApiError(f"At most {n} write-backs in {window // 60} minutes from this app: try again later.")
    app, now = apps.get(pid, app_id), time.time()
    print_ = _fingerprint(w, _target(w)[2])
    waits = bool(w["approval"]) or via != "app"
    status, started = ("waiting", None) if waits else ("running", now)
    if waits:
        q = db.q("select count(*) as n, coalesce(sum(length(cast(rows as blob))), 0) as b from app_writeback_requests where app_id=? and status='waiting'", app_id)[0]
        if q["n"] >= MAX_WAITING or q["b"] + len(text.encode()) > MAX_WAITING_BYTES:
            raise ApiError("Too much of this app waits for an answer already: have those answered first.")
    values = (w["id"], status, print_, w["approval"], via, str(note or "").strip()[:500], user.username, user.sub, now, started)
    if before:                                                 # (it failed: the same change once more, asked again when it needs a yes)
        if not db.claim("update app_writeback_requests set writeback_id=?, status=?, fingerprint=?, needs_other=?, via=?, note=?, asked_by=?, asked_sub=?, "
                        "asked_at=?, started_at=?, by=null, comment=null, decided_at=null, done_at=null, result=null, error=null, run_id=null where id=? and status='failed'",
                        *values, before[0]["id"]):
            return {**_answer(get(pid, before[0]["id"])), "repeated": True}
        rid = before[0]["id"]
    else:
        try:
            rid = db.x("insert into app_writeback_requests (writeback_id, status, fingerprint, needs_other, via, note, asked_by, asked_sub, asked_at, started_at, "
                       "app_id, project_id, action, idempotency_key, sha256, rows, row_count) values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                       *values, app_id, pid, w["name"], key, sha, text, len(rows))
        except sqlite3.IntegrityError:                         # (a double click: the other one is the request)
            r = db.q("select * from app_writeback_requests where app_id=? and action=? and idempotency_key=?", app_id, w["name"], key)[0]
            if r["sha256"] != sha:
                raise ApiError(f"The key {key!r} was used for other rows: another change needs a key of its own.") from None
            return {**_answer(r), "repeated": True}
    if not waits:
        return {**await _run(user, w, get(pid, rid)), "repeated": False}
    audit.record(user.username, user.sub, "app" if via == "app" else "mcp", "Asked for a write-back", pid, app["name"],
                 detail={"action": w["name"], "request": rid, "rows": len(rows), "key": key})
    await _mail(w, app, get(pid, rid))
    return {**_answer(get(pid, rid)), "repeated": False}


async def _mail(w: dict, app: dict, r: dict):
    """The approvers named get a mail, when the platform sends any."""
    from . import groups, mailer
    if not mailer.enabled():
        return
    named = json.loads(w["approvers"])
    try:
        accounts = await mailer.member_accounts(w["project_id"])
        to = {a for a in named if not a.startswith("group:")}
        to |= {str(m["email"]).lower() for g in groups.listing() if g["ref"] in named for m in g["members"] if m["email"]}
        to = sorted(a for a in to & set(accounts) if accounts[a][0] != r["asked_sub"])
        if to:
            await mailer.send(w["project_id"], to, f"Approve {w['name']} in {app['name']}?",
                              f"{r['asked_by']} asks to write back {r['row_count']} row{'s' if r['row_count'] != 1 else ''}."
                              f"\n\n{r['note']}\n\nLook at them and answer: {_answer(r)['url']}\n")
    except ApiError as e:
        print(f"studio: write-back {r['id']}: not mailed: {e}", flush=True)


async def _run(user, w: dict, r: dict) -> dict:
    """Do it (the request is claimed: running). `user`: who pressed the button, or who said yes."""
    from . import apps, audit, pipelines as pl, udf
    app = apps.get(r["project_id"], r["app_id"])
    try:
        t, target, _ = _target(w)
        give = {"rows": json.loads(r["rows"]) if w["kind"] == "function" else r["rows"], "idempotency_key": r["idempotency_key"],
                "requested_by": r["asked_by"], "approved_by": r["by"] or ""}
        give = {k: v for k, v in give.items() if k in _takes(w["kind"], t, w["function"])}
        if w["kind"] == "function":
            out = await udf.run(user, r["project_id"], t, w["function"], give, via="app")
            if "error" in out:
                raise ApiError(str(out["error"]))
            result = {"target": target, "result": out.get("result")}
        else:
            run = await pl.launch(t, None, give, trigger="app", by=f"{r['asked_by']} in {app['name']}"[:200],
                                  tags={"poldrix/from-app": str(app["id"]), "poldrix/app-viewer": r["asked_by"], "poldrix/writeback": str(r["id"])})
    except Exception as e:                                     # noqa: BLE001  (whatever it was, the request says so)
        why = str(e)[:500] or type(e).__name__
        db.x("update app_writeback_requests set status='failed', error=?, done_at=? where id=? and status='running'", why, time.time(), r["id"])
        audit.record(user.username, user.sub, "app", "Wrote back from an app", r["project_id"], app["name"], ok=False,
                     detail={"action": w["name"], "request": r["id"], "rows": r["row_count"], "asked_by": r["asked_by"], "error": why[:200]})
        if isinstance(e, ApiError):
            return _answer(get(r["project_id"], r["id"]))
        raise
    if w["kind"] == "pipeline":                                # (queued, not done: the run says how it ended, _follow)
        try:
            _note(r["id"], run, target)
        except Exception as e:                                 # noqa: BLE001 — (it runs: never "failed"; _adopt finds it)
            print(f"studio: write-back {r['id']}: run {run} not noted yet: {e!r}", flush=True)
        audit.record(user.username, user.sub, "app", "Started a pipeline to write back from an app", r["project_id"], app["name"],
                     detail={"action": w["name"], "request": r["id"], "rows": r["row_count"], "asked_by": r["asked_by"], "key": r["idempotency_key"], "run": run})
        return _answer(get(r["project_id"], r["id"]))
    text = json.dumps(result, default=str)
    if len(text) > MAX_RESULT:
        text = json.dumps({"target": target, "note": "The answer is too long to keep."})
    db.x("update app_writeback_requests set status='done', result=?, error=null, done_at=? where id=?", text, time.time(), r["id"])
    audit.record(user.username, user.sub, "app", "Wrote back from an app", r["project_id"], app["name"],
                 detail={"action": w["name"], "request": r["id"], "rows": r["row_count"], "asked_by": r["asked_by"], "key": r["idempotency_key"]})
    return _answer(get(r["project_id"], r["id"]))


# ── answering (in Studio only) ────────────────────────────────────────────────────────────────────────────────────────
def get(pid: str, rid: int) -> dict:
    r = db.q("select * from app_writeback_requests where id=? and project_id=?", int(rid), pid)
    if not r:
        raise ApiError("There's no such write-back request.")
    return _fresh(r[0])


def _named(user, w: dict | None, role: str) -> bool:
    """Whether the action asks this person: named, in a group named, or a workspace admin when nobody is."""
    from . import groups
    named = json.loads(w["approvers"]) if w else []
    if not role:
        return False
    if not named:
        return role == "admin"
    mine = str((user.claims or {}).get("email") or "").strip().lower()
    return bool(mine and mine in named) or bool(groups.membership().get(user.lakekeeper_id, set()) & set(named))


def why_not(user, r: dict, w: dict | None, role: str) -> str:
    """'' when the person may answer; otherwise why not."""
    if r["status"] not in ("waiting", "unclear"):
        return "It's answered."
    if r["asked_sub"] == user.sub:
        # (as it is now, not as it was when they asked: an approval switched on since, or a role they no longer have)
        if r["needs_other"] or not role or (w and w["approval"]):
            return "Somebody else answers: you asked for it."
        return "" if not w or role in ROLES[w["who"]] else "Your role no longer allows this write-back: somebody else answers."
    return "" if _named(user, w, role) else "The write-back asks somebody else."


async def answer(user, role: str, pid: str, rid: int, yes: bool, comment: str = "") -> dict:
    """Yes: it runs now, as the person who says so (the target gets who asked and who approved). No: it's closed."""
    from . import apps, audit
    r = get(pid, rid)
    found = db.q("select * from app_writebacks where id=?", r["writeback_id"])
    w = found[0] if found else None
    if why := why_not(user, r, w, role):
        raise ApiError(why)
    comment, now, was = str(comment or "").strip()[:1000], time.time(), r["status"]
    if not yes:
        if not db.claim("update app_writeback_requests set status='rejected', by=?, comment=?, decided_at=? where id=? and status=?",
                        user.username, comment, now, r["id"], was):
            raise ApiError("Somebody else just answered it.")
        audit.record(user.username, user.sub, "studio", "Rejected a write-back", pid=pid, target=apps.get(pid, r["app_id"])["name"],
                     detail={"action": r["action"], "request": r["id"], "asked_by": r["asked_by"], "comment": comment[:200]})
        return _answer(get(pid, rid))
    if not w:
        raise ApiError("This write-back was removed: it can only be rejected.")
    if _fingerprint(w, _target(w)[2]) != r["fingerprint"]:
        raise ApiError("What this write-back does was changed after it was asked: reject it, and let it be asked again.")
    if not db.claim("update app_writeback_requests set status='running', by=?, comment=?, decided_at=?, started_at=?, error=null, result=null, run_id=null where id=? and status=?",
                    user.username, comment, now, now, r["id"], was):
        raise ApiError("Somebody else just answered it.")
    audit.record(user.username, user.sub, "studio", "Approved a write-back", pid=pid, target=apps.get(pid, r["app_id"])["name"],
                 detail={"action": r["action"], "request": r["id"], "asked_by": r["asked_by"], "rows": r["row_count"], "comment": comment[:200]})
    return await _run(user, w, get(pid, rid))


def requests(user, role: str, pid: str, app_id: int | None = None, status: str = "", rows: bool = False, only: int = 0) -> list[dict]:
    """The requests this person has to do with, newest first: their own, the ones they may answer, and all for an admin.
    rows: with their rows ("values"), up to SHOWN_BYTES in all; None for the rest (only: that one request, always with its rows)."""
    from . import apps
    if status and status not in STATUSES:
        raise ApiError(f"status: {', '.join(STATUSES)}.")
    names = {x["id"]: x["name"] for x in apps.list_for(pid)}
    ws = {w["id"]: w for w in db.q("select * from app_writebacks where project_id=?", pid)}
    out, room = [], SHOWN_BYTES
    for r in db.q(f"select {LISTED} from app_writeback_requests where project_id=? and (?=0 or id=?) "
                  "order by (status in ('waiting','unclear')) desc, id desc limit 500", pid, only, only):
        size = r["size"]
        r = _fresh(r)
        w = ws.get(r["writeback_id"])
        if (app_id is not None and r["app_id"] != app_id) or (status and r["status"] != status):
            continue
        if role != "admin" and r["asked_sub"] != user.sub and not _named(user, w, role):
            continue
        if len(out) == 200:
            break
        show = rows and (only or size <= room)
        room -= size if show else 0
        out.append({**_answer(r), "app": names.get(r["app_id"], ""), "app_id": r["app_id"], "why_not": why_not(user, r, w, role),
                    **({"values": json.loads(db.q("select rows from app_writeback_requests where id=?", r["id"])[0]["rows"]) if show else None} if rows else {})})
    return out


def to_answer(user, role: str, pid: str) -> int:
    """How many requests wait for this person."""
    if not db.q("select 1 from app_writeback_requests where project_id=? and status in ('waiting','unclear') limit 1", pid):
        return 0
    return sum(1 for r in requests(user, role, pid) if r["status"] in ("waiting", "unclear") and not r["why_not"])

"""What an alert does when its condition returns rows (Fabric Activator actions): besides its webhook,
email members of the workspace, run a pipeline, run a notebook.

The alert's run checks the condition as the workspace identity and reports the outcome here
(api.alert_outcome, with the run's connection key); Studio decides whether it fires and acts:
* mode "" : at every check while the condition holds;
* mode "change": once when it starts to hold, again only after a check without rows.
An email carries the rows (up to 20) only to the workspace's contributors and admins: they were read as the workspace
identity, which no row rule or mask limits; viewers and readers get the alert, the count and the link.
A run acts once, whatever it reports (retries). Pipelines and notebooks run as the workspace
identity (a pipeline of another workspace that lets this one start it: as that one's, pipelinegrants.py); their parameters may use {{ alert }}, {{ count }}, {{ row.<column> }} and {{ rows }}.
"""
import json
import logging
import re
import time

from . import db, mailer, nbstore, pipeline_templates as T
from .services import ApiError

log = logging.getLogger("studio.alerts")
NAMES = {"alert", "count", "row", "rows"}
KINDS = ("email", "pipeline", "notebook")
ROWS_TO = ("admin", "member", "contributor")        # (an email's rows: read as the workspace, so to those who read all of it)
WITHOUT_ROWS = ("The rows it found aren't in this email: they were read as the workspace, without the row rules and masks "
                "that apply to you (only its contributors and admins get them). The link shows what you may see.")

SCHEMA = """
create table if not exists alert_state (pipeline_id integer, step text, firing integer, last_run text, primary key (pipeline_id, step));
create table if not exists alert_events (id integer primary key autoincrement, pipeline_id integer, run_id text, at real,
  count integer, results text);
create table if not exists alert_claims (kind text, ref integer, state text, sub text, name text, at real, primary key (kind, ref));
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        c.execute("delete from alert_events where at < ?", (time.time() - 90 * 86400,))


# ── who has it: somebody took a firing alert ("alert": a pipeline's id, "stream": a rule's, "quality": a checked table's that has no
#    incident; an incident has an owner of its own). It ends when the alert stops firing: who takes the next one says so again. ──
def take(kind: str, ref: int, state: str, user):
    db.x("insert or replace into alert_claims values (?,?,?,?,?,?)", kind, ref, state, user.sub, getattr(user, "name", "") or user.username, time.time())


def unclaim(kind: str, ref: int, state: str = ""):
    """(state: only one taken in that state)"""
    db.x("delete from alert_claims where kind=? and ref=?" + (" and state=?" if state else ""), kind, ref, *([state] if state else []))


def claims() -> dict[tuple, str]:
    """{(kind, id, the state it was taken in): who has it}"""
    return {(r["kind"], r["ref"], r["state"]): r["name"] for r in db.q("select kind, ref, state, name from alert_claims")}


def forget(pipeline_id: int):
    unclaim("alert", pipeline_id)
    db.x("delete from alert_state where pipeline_id=?", pipeline_id)
    db.x("delete from alert_events where pipeline_id=?", pipeline_id)


def actions_of(step: dict) -> list[dict]:
    try:
        lst = json.loads(step.get("actions") or "[]")
    except ValueError:
        return []
    return [a for a in lst if isinstance(a, dict)] if isinstance(lst, list) else []


def parameters(text, pid: str = "") -> dict:
    """Parameters as an object, or as lines "name = value"."""
    if isinstance(text, dict):
        out = text
    else:
        out = {}
        for line in str(text or "").splitlines():
            if not line.strip():
                continue
            k, eq, v = line.partition("=")
            if not eq:
                raise ApiError(f"Parameters as lines of name = value, not {line.strip()[:60]!r}.")
            out[k.strip()] = v.strip()
    for k, v in out.items():
        if not re.match(r"^[A-Za-z_]\w{0,62}$", str(k)):
            raise ApiError(f"Parameter name {str(k)[:60]!r}: letters, digits and _.")
        if T.has_template(v):
            try:
                bad = T.names(v) - NAMES
                T.render(v, {"alert": "x", "count": 1, "row": T.Anything(), "rows": [T.Anything()]}, f"parameter {k}", 2)
            except T.TemplateProblem as e:
                raise ApiError(str(e))
            if bad:
                raise ApiError(f"Parameter {k}: unknown name(s) {', '.join(sorted(bad))} (alert, count, row, rows).")
    return out


def clean(raw, pid: str = "") -> list[dict]:
    """The actions' shape, at most one of each kind."""
    if raw is None:
        raw = []
    if isinstance(raw, str):
        try:
            raw = json.loads(raw or "[]")
        except ValueError:
            raise ApiError("Alert actions as a list.")
    if not isinstance(raw, list):
        raise ApiError("Alert actions as a list.")
    out, seen = [], set()
    for a in raw:
        kind = (a or {}).get("kind") if isinstance(a, dict) else None
        if kind not in KINDS:
            raise ApiError("An alert action is email, pipeline or notebook.")
        if kind in seen:
            raise ApiError(f"One {kind} action per alert.")
        seen.add(kind)
        if kind == "email":
            to = mailer.addresses(a.get("to"))
            if not to:
                raise ApiError("The alert's email needs an address.")
            out.append({"kind": kind, "to": ", ".join(to)})
        elif kind == "pipeline":
            from . import pipelinegrants as pg
            other = pg.parse(a.get("pipeline")) or (pg.parse(f"{a['workspace']}/{a.get('pipeline')}") if a.get("workspace") else None)
            try:
                ref = other[1] if other else int(a.get("pipeline") or 0)
            except (TypeError, ValueError):
                raise ApiError("Pick the pipeline the alert runs (in another workspace: \"<workspace id>/<pipeline id>\").")
            out.append({"kind": kind, "pipeline": ref, **({"workspace": other[0]} if other else {}), "parameters": parameters(a.get("parameters"), pid),
                        **({"name": str(a["name"])[:200]} if a.get("name") else {})})
        else:
            nb = str(a.get("notebook") or "").strip()
            if not nb.endswith(".ipynb"):
                raise ApiError("Pick the notebook the alert runs.")
            out.append({"kind": kind, "notebook": nb, "parameters": parameters(a.get("parameters"), pid)})
    return out


async def check(pid: str, steps: list[dict], own_id: int | None = None):
    """On save: what the actions name exists in this workspace."""
    from . import pipelines as pl
    for s in steps:
        if s.get("kind") != "alert":
            continue
        for a in clean(s.get("actions")):
            if a["kind"] == "email":
                await mailer.check(pid, mailer.addresses(a["to"]))
            elif a["kind"] == "pipeline" and a.get("workspace"):         # another workspace's, which lets this one start it
                from . import pipelinegrants as pg
                pg.check_values(pg.check(pid, a["workspace"], a["pipeline"]), a["parameters"])
            elif a["kind"] == "pipeline":
                if a["pipeline"] == own_id:
                    raise ApiError("An alert can't run itself.")
                p = pl.get(pid, a["pipeline"])
                pl.run_values(p["settings"], {k: str(v) for k, v in a["parameters"].items()})
            elif not any(f["name"] == a["notebook"] for f in await nbstore.list_files(pid)):
                raise ApiError(f"No notebook {a['notebook']} in this workspace.")


def describe(a: dict, names: dict[int, str] | None = None) -> str:
    if a["kind"] == "email":
        return f"emails {a['to']}"
    if a["kind"] == "pipeline" and a.get("workspace"):
        from . import pipelinegrants as pg
        r = db.q("select name from pipelines where id=? and project_id=?", a["pipeline"], a["workspace"])
        return f"starts the pipeline {r[0]['name'] if r else 'that was deleted'} in {pg.ws_name(a['workspace'])}"
    if a["kind"] == "pipeline":
        return f"runs the pipeline {(names or {}).get(a['pipeline'], 'that was deleted')}"
    return f"runs the notebook {a['notebook'].removesuffix('.ipynb')}"


def step_actions(step: dict, pid: str) -> list[str]:
    names = {r["id"]: r["name"] for r in db.q("select id, name from pipelines where project_id=?", pid)}
    return [describe(a, names) for a in actions_of(step)]


def events(pipeline_id: int, n: int = 10) -> list[dict]:
    out = db.q("select * from alert_events where pipeline_id=? order by id desc limit ?", pipeline_id, n)
    for e in out:
        e["results"] = json.loads(e["results"] or "[]")
    return out


def _fires(pipeline_id: int, step: dict, run_id: str, count: int) -> tuple[bool, str]:
    """Does this outcome fire? Remembers it."""
    with db.conn() as c:
        r = c.execute("select firing, last_run from alert_state where pipeline_id=? and step=?", (pipeline_id, step["name"])).fetchone()
        was, last = (bool(r[0]), r[1]) if r else (False, "")
        if count and last == run_id:
            return False, "this run acted already"
        c.execute("insert or replace into alert_state values (?,?,?,?)",
                  (pipeline_id, step["name"], 1 if count else 0, run_id if count else last))
        if not count:
            c.execute("delete from alert_claims where kind='alert' and ref=?", (pipeline_id,))
    if not count:
        return False, "no rows"
    if step.get("mode") == "change" and was:
        return False, "it fired before and still holds"
    return True, ""


async def outcome(pid: str, pipeline_id: int, run_id: str, step: dict, body: dict) -> dict:
    """The alert's run checked its condition: decide, act, and say what happened."""
    from . import pipelines as pl
    from .config import PUBLIC_URL
    rows = [r for r in body.get("rows") or [] if isinstance(r, dict)][:20]
    count = int(body.get("count") or 0)
    fire, why = _fires(pipeline_id, step, run_id, count)
    if not fire:
        return {"fire": False, "reason": why, "actions": []}
    p = pl.get(pid, pipeline_id)
    run = await _tags(run_id)
    chain = int(run.get("poldrix/chain") or 0) if str(run.get("poldrix/chain") or "0").isdigit() else 0
    msg = f"{p['name']}: condition met on {step['lakehouse']} ({count}{'+' if body.get('more') else ''} row{'s' if count != 1 else ''})"
    results = await act(pid, p["name"], actions_of(step), rows, count, msg, f"{PUBLIC_URL}/w/{pid}/pipelines/{pipeline_id}/runs/{run_id}", run_id, {"poldrix/after-run": run_id}, chain)
    db.x("insert into alert_events (pipeline_id, run_id, at, count, results) values (?,?,?,?,?)",
         pipeline_id, run_id, time.time(), count, json.dumps(results))
    return {"fire": True, "message": msg, "actions": results}


async def act(pid: str, name: str, actions: list[dict], rows: list[dict], count: int, msg: str, link: str, ident: str, tags: dict, chain: int,
              webhook: str = "", extra: dict | None = None) -> list[dict]:
    """Do an alert's actions (and call a streaming rule's webhook); what came of each."""
    from . import pipelines as pl
    ctx = {"alert": name, "count": count, "row": {**(extra or {}), **rows[0]} if rows else dict(extra or {}), "rows": rows}
    fill = lambda prm: {k: T.render(v, ctx, f"parameter {k}") if isinstance(v, str) else v for k, v in prm.items()}   # noqa: E731
    tags = {**tags, "poldrix/chain": str(chain + 1)}
    table = "\n".join(", ".join(f"{k}: {v}" for k, v in r.items())[:500] for r in rows)
    results = []
    for a in [*([{"kind": "webhook"}] if webhook else []), *actions]:
        label = a["kind"]
        try:
            if label == "webhook":
                from . import notify
                code = await notify._post(webhook, {"title": name, "text": f"{msg}\n{table}".strip()[:3000], "link": link, "ok": False},
                                          {"alert": name, "message": msg, "count": count, "rows": rows, "url": link, **(extra or {})})
                if code >= 400:
                    raise ApiError(f"it answered {code}")
                text = f"answered {code}"
            elif label == "email":
                to = mailer.addresses(a["to"])
                try:
                    accounts = await mailer.member_accounts(pid)
                    members, full = set(accounts), {x for x, (_, role) in accounts.items() if role in ROWS_TO}
                except Exception:                           # noqa: BLE001 — can't tell now: mailer.send checks; no rows to anyone
                    members, full = set(to), set()
                gone = [x for x in to if x not in members]      # (somebody left the workspace: the others still get it)
                if gone and len(gone) == len(to):
                    raise ApiError(f"none of the recipients is a member of the workspace any more ({', '.join(gone)[:200]})")
                keep = [x for x in to if x in members]
                # the rows were read as the workspace (no row rules, no masks): only to those who read it all the same
                rows_to, brief = [x for x in keep if x in full or not table], [x for x in keep if x not in full and table]
                sent = skipped = 0
                for who, body in ((rows_to, f"{msg}\n\n{table}\n\n{link}\n"), (brief, f"{msg}\n\n{WITHOUT_ROWS}\n\n{link}\n")):
                    if who:
                        out = await mailer.send(pid, who, msg, body, ident)
                        sent, skipped = sent + out["sent"], skipped + out["skipped"]
                text = f"{sent} sent" + (f", {skipped} test address(es) skipped" if skipped else "") + \
                    (f" ({len(brief)} without the rows: not contributors or admins)" if brief else "") + \
                    (f"; not to {', '.join(gone)} (no longer a member)" if gone else "")
            else:
                from .triggers import MAX_CHAIN
                if chain >= MAX_CHAIN:
                    raise ApiError(f"stopped after {MAX_CHAIN} runs in a row")
                if label == "pipeline" and a.get("workspace"):       # another workspace's: a run of its own there, as its identity
                    from . import pipelinegrants as pg
                    got = await pg.start(pid, name, a["workspace"], a["pipeline"], {k: str(v) for k, v in fill(a["parameters"]).items()},
                                         tags, chain, from_run=ident if not str(ident).startswith("rule-") else "")
                    target, rid = {"name": f"{got['pipeline']} in {got['workspace']}"}, got["run_id"]
                elif label == "pipeline":
                    target = pl.get(pid, a["pipeline"])
                    rid = await pl.launch(target, None, {k: str(v) for k, v in fill(a["parameters"]).items()} or None,
                                          trigger="alert", by=name, tags=tags)
                else:
                    target, rid = await pl.run_notebook(pid, a["notebook"], fill(a["parameters"]), trigger="alert", by=name, tags=tags)
                text = f"{target['name']}: run {rid[:8]}"
            results.append({"action": label, "ok": True, "text": text})
        except Exception as e:                        # noqa: BLE001 — the other actions still happen
            if label == "webhook":                    # (its URL's path or query is often its credential: never in logs or results)
                from . import notify
                e = notify.error_text(e, webhook)
            log.warning("alert %s, %s: %s", name, label, e)
            results.append({"action": label, "ok": False, "text": str(e)[:300] or type(e).__name__})
    return results


async def _tags(run_id: str) -> dict:
    from .notify import _run
    try:
        return ((await _run(run_id)) or {}).get("tags") or {}
    except Exception:                                 # noqa: BLE001
        return {}

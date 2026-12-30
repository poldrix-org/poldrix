"""Report subscriptions (Fabric: subscribe to a report): a picture or PDF of a report, by email to
members of its workspace, on a schedule.

Each recipient gets the report (the app) opened as them, under their own access (row rules, masks, what they may open):
one render per recipient, never the subscriber's view sent to someone else. So a recipient allows it too, once (the same
permission as the subscriber's, below); one who hasn't, who may not open it (readers) or who left the workspace gets
nothing, and the run, the subscriber's own copy (or a note to them) say who and why.

A subscription is a pipeline of one `report` step, so schedules, Run now, Monitor and the run's own
container (started for the run, with the browser in it) are the ordinary ones. What it shows and to
whom is this module's record, not the step: only the person who made it can change that.

Reports query as the viewer, so a scheduled one needs a viewer: each recipient. They allow it once,
through Keycloak (an offline token, kept encrypted, like a personal access token), and can withdraw
it. At a run Studio checks that the subscriber is still a member, and gives the run process (not user code:
such a pipeline has no other step) a short-lived access token of one recipient at a time.
"""
import asyncio
import json
import re
import logging
import time

import httpx

from . import config, crypto, db, mailer, reports as rpt, services as svc, tokens
from .services import ApiError, Forbidden

log = logging.getLogger("studio.subs")
FORMATS = {"png": "a picture in the email", "pdf": "a PDF attached"}
MAX_FILE = 10 * 1024 * 1024
VIEWER_MAX = 5                       # a viewer's own subscriptions in a workspace (viewers subscribe themselves)


def viewer_checks(user, pid: str, to: list[str], schedule: str, pipeline_id: int | None):
    """A viewer subscribes only themselves, at most once an hour, and keeps a few: contributors subscribe others."""
    mine = str((user.claims or {}).get("email") or "").strip().lower()
    if not mine:
        raise ApiError("Your account has no email address, so there's nowhere to send it.")
    if to != [mine]:
        raise ApiError(f"As a viewer you subscribe yourself only ({mine}): a contributor can send it to others.")
    minute = (schedule or "").split()[0] if (schedule or "").split() else ""
    if not re.fullmatch(r"\d{1,2}", minute):
        raise ApiError("As a viewer: at most once an hour (a schedule at one minute of the hour, e.g. every day at 07:00).")
    have = db.q("select count(*) n from report_subs where project_id=? and owner_sub=?", pid, user.sub)[0]["n"]
    if pipeline_id is None and have >= VIEWER_MAX:
        raise ApiError(f"You have {have} subscriptions in this workspace already (viewers: at most {VIEWER_MAX}): remove one first.")

SCHEMA = """
create table if not exists offline_grants (sub text primary key, username text, refresh_enc text, created real, refreshed real);
create table if not exists report_subs (pipeline_id integer primary key, project_id text, dashboard_id integer, owner_sub text,
  owner text, recipients text, format text, note text, created real);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        if "app_id" not in {r[1] for r in c.execute("pragma table_info(report_subs)")}:
            c.execute("alter table report_subs add column app_id integer")      # (an app's snapshot: dashboard_id is 0 then)
        c.execute("delete from report_subs where pipeline_id not in (select id from pipelines)")


# ── the subscriber's permission ───────────────────────────────────────────
def granted(sub: str) -> bool:
    return bool(db.q("select 1 from offline_grants where sub=?", sub))


def store_grant(sub: str, username: str, refresh: str):
    db.x("insert or replace into offline_grants values (?,?,?,?,?)", sub, username, crypto.seal(refresh), time.time(), time.time())


async def withdraw(sub: str):
    rows = db.q("select refresh_enc from offline_grants where sub=?", sub)
    db.x("delete from offline_grants where sub=?", sub)
    if rows:
        tokens.ended(sub, rows[0]["refresh_enc"])


async def token_of(sub: str) -> str:
    """A current access token of a person who allowed it."""
    rows = db.q("select refresh_enc from offline_grants where sub=?", sub)
    if not rows:
        raise ApiError("the subscriber withdrew their permission to open reports while they're away")
    async with httpx.AsyncClient(timeout=15) as h:
        r = await h.post(f"{config.REALM}/token", data={"grant_type": "refresh_token", "refresh_token": crypto.unseal(rows[0]["refresh_enc"]),
                                                        "client_id": config.CLIENT_ID, "client_secret": config.CLIENT_SECRET})
    if r.status_code != 200:
        raise ApiError("Keycloak no longer accepts the subscriber's permission (unused for long, or the account changed): they allow it again on the report's subscriptions page")
    tok = r.json()
    db.x("update offline_grants set refresh_enc=?, refreshed=? where sub=?",
         crypto.seal(tok["refresh_token"]) if tok.get("refresh_token") else rows[0]["refresh_enc"], time.time(), sub)
    return tok["access_token"]


async def keep_alive():
    """Grants in use are refreshed weekly: Keycloak drops one that's idle for 30 days (a monthly report)."""
    for g in db.q("select sub from offline_grants where refreshed < ? and sub in (select owner_sub from report_subs)", time.time() - 7 * 86400):
        try:
            await token_of(g["sub"])
        except Exception as e:                     # noqa: BLE001 — the next run says so
            log.info("grant of %s: %s", g["sub"], e)


async def loop():
    while True:
        await asyncio.sleep(3600)
        try:
            await tokens.close()
            await keep_alive()
        except Exception as e:                     # noqa: BLE001
            log.warning("grants: %s", e)


# ── subscriptions ─────────────────────────────────────────────────────────
def is_sub(p: dict) -> bool:
    return any(s.get("kind") == "report" for s in p["steps"])


def get(pipeline_id: int) -> dict | None:
    r = db.q("select * from report_subs where pipeline_id=?", pipeline_id)
    return r[0] if r else None


def list_for(pid: str, dash_id: int, app_id: int | None = None) -> list[dict]:
    from . import pipelines as pl
    out = []
    rows = db.q("select * from report_subs where project_id=? and app_id=? order by created", pid, app_id) if app_id else \
        db.q("select * from report_subs where project_id=? and dashboard_id=? and app_id is null order by created", pid, dash_id)
    for s in rows:
        try:
            out.append({**s, "pipeline": pl.get(pid, s["pipeline_id"])})
        except ApiError:
            continue
    return out


async def save(user, pid: str, dash_id: int, title: str, recipients, fmt: str, schedule: str, note: str = "", pipeline_id: int | None = None,
               writer: bool = True) -> int:
    from . import pipelines as pl, tenant
    tenant.require("subscriptions")
    if not granted(user.sub):
        raise ApiError("First allow Studio to open reports as you while you're away.")
    if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)):
        raise ApiError("This report isn't part of the workspace.")
    if fmt not in FORMATS:
        raise ApiError("A picture or a PDF.")
    to = mailer.addresses(recipients)
    if not to:
        raise ApiError("Give at least one address (a member of this workspace).")
    if not schedule.strip():
        raise ApiError("Pick when it's sent.")
    if not writer:
        viewer_checks(user, pid, to, schedule, pipeline_id)
    if not mailer.enabled():
        raise ApiError("Email isn't set up on this platform.")
    await mailer.check(pid, to)
    if pl.identity(pid) is None:
        raise ApiError("Subscriptions run as a pipeline: the workspace needs its identity first (Settings).")
    from . import nativereports as nr
    if not nr.is_native(dash_id):
        if url := await rpt.authorize_url(user, dash_id):   # (opened as them: Superset's permission first, not a failing first run)
            raise rpt.OAuth2Needed(url)
    steps = [{"kind": "report", "name": "report", "target": str(dash_id)}]
    name = f"{title[:150]}: email to {to[0]}" + (f" + {len(to) - 1}" if len(to) > 1 else "")
    if pipeline_id is None:
        pipeline_id = pl.create(pid, name, steps, schedule, user)
        db.x("insert into report_subs (pipeline_id, project_id, dashboard_id, owner_sub, owner, recipients, format, note, created) values (?,?,?,?,?,?,?,?,?)",
             pipeline_id, pid, dash_id, user.sub, user.username, json.dumps(to), fmt, note.strip()[:1000], time.time())
    else:
        s = get(pipeline_id)
        if not s or s["project_id"] != pid or s["dashboard_id"] != dash_id or s["owner_sub"] != user.sub:
            raise Forbidden("Only the person who made a subscription can change it.")
        p = pl.get(pid, pipeline_id)
        pl.update(pid, pipeline_id, name, p["steps"], schedule)
        db.x("update report_subs set recipients=?, format=?, note=? where pipeline_id=?", json.dumps(to), fmt, note.strip()[:1000], pipeline_id)
    return pipeline_id


async def save_app(user, pid: str, app_id: int, recipients, fmt: str, schedule: str, note: str = "", pipeline_id: int | None = None,
                   writer: bool = True) -> int:
    """A snapshot of an app, as its subscriber sees it, by email on a schedule: a pipeline of one report step whose
    target is app:<id> (so schedules, Run now and Monitor are the ordinary ones)."""
    from . import apps, pipelines as pl, tenant
    tenant.require("subscriptions")
    if not granted(user.sub):
        raise ApiError("First allow Studio to open apps and reports as you while you're away.")
    x = apps.get(pid, app_id)
    if not (x["code"] or "").strip():
        raise ApiError("The app isn't published yet.")
    if fmt not in FORMATS:
        raise ApiError("A picture or a PDF.")
    to = mailer.addresses(recipients)
    if not to:
        raise ApiError("Give at least one address (a member of this workspace).")
    if not schedule.strip():
        raise ApiError("Pick when it's sent.")
    if not writer:
        viewer_checks(user, pid, to, schedule, pipeline_id)
    if not mailer.enabled():
        raise ApiError("Email isn't set up on this platform.")
    await mailer.check(pid, to)
    if pl.identity(pid) is None:
        raise ApiError("Subscriptions run as a pipeline: the workspace needs its identity first (Settings).")
    steps = [{"kind": "report", "name": "app", "target": f"app:{app_id}"}]
    name = f"{x['name'][:150]}: email to {to[0]}" + (f" + {len(to) - 1}" if len(to) > 1 else "")
    if pipeline_id is None:
        pipeline_id = pl.create(pid, name, steps, schedule, user)
        db.x("insert into report_subs (pipeline_id, project_id, dashboard_id, owner_sub, owner, recipients, format, note, created, app_id) values (?,?,?,?,?,?,?,?,?,?)",
             pipeline_id, pid, 0, user.sub, user.username, json.dumps(to), fmt, note.strip()[:1000], time.time(), app_id)
    else:
        s = get(pipeline_id)
        if not s or s["project_id"] != pid or s["app_id"] != app_id or s["owner_sub"] != user.sub:
            raise Forbidden("Only the person who made a subscription can change it.")
        pl.update(pid, pipeline_id, name, pl.get(pid, pipeline_id)["steps"], schedule)
        db.x("update report_subs set recipients=?, format=?, note=? where pipeline_id=?", json.dumps(to), fmt, note.strip()[:1000], pipeline_id)
    return pipeline_id


# ── at a run ──────────────────────────────────────────────────────────────
async def _checked(pipeline_id: int) -> dict:
    from . import tenant
    tenant.require("subscriptions")                        # (switched off: its runs send nothing)
    s = get(pipeline_id)
    if s is None:
        raise ApiError("not a subscription made on a report's or an app's page")
    roles = await svc.roles(await svc._ops(), s["project_id"])
    if f"oidc~{s['owner_sub']}" not in roles:
        raise ApiError(f"{s['owner']}, who made this subscription, is no longer a member of the workspace")
    if s.get("app_id"):
        from . import apps
        try:
            if not (apps.get(s["project_id"], s["app_id"])["code"] or "").strip():
                raise ApiError("the app isn't published any more")
        except ApiError:
            raise ApiError("the app isn't there any more, or not published") from None
    elif not any(r["dashboard_id"] == s["dashboard_id"] for r in rpt.linked(s["project_id"])):
        raise ApiError("the report isn't part of the workspace any more")
    return s


async def plan(pid: str, recipients, owner_sub: str, app: bool = False) -> tuple[list[dict], list[str], str]:
    """Who gets it, each opened as themselves: ([{"to": address, "sub": their account}], the addresses left out with why,
    the subscriber's own address or ""). The subscriber's own copy comes first (as them, as before). A recipient gets one
    only while a member who may open the workspace's reports (apps: readers may not), and who allowed Studio to open them
    as them while they're away (granted): what's mailed to them is what they may see, never someone else's view."""
    from . import apps
    may, what = (apps.VIEWERS, "apps") if app else (rpt.SUPERSET_ROLES, "reports")
    accounts = await mailer.member_accounts(pid)
    mine = next((a for a, (sub, _) in accounts.items() if sub == owner_sub), "")
    renders, left = [], []
    for a in mailer.addresses(recipients):
        sub, role = accounts.get(a, ("", ""))
        if not sub:
            left.append(f"{a} (not a member of the workspace any more)")
        elif role not in may:
            left.append(f"{a} (may not open the workspace's {what}: {role or 'no role'})")
        elif sub != owner_sub and not granted(sub):
            left.append(f"{a} (hasn't allowed Studio to open {what} as them while they're away: they do that once on the "
                        f"{what[:-1]}'s subscriptions page)")
        else:
            renders.append({"to": a, "sub": sub})
    renders.sort(key=lambda r: r["sub"] != owner_sub)
    return renders, left, mine


async def _render_for(s: dict, to: str = "") -> tuple[dict, list[dict], list[str], str]:
    renders, left, mine = await plan(s["project_id"], json.loads(s["recipients"]), s["owner_sub"], bool(s.get("app_id")))
    if not renders:
        raise ApiError("nobody gets it: " + "; ".join(left)[:600])
    r = next((r for r in renders if r["to"] == to.strip().lower()), None) if to else renders[0]
    if r is None:
        raise ApiError(f"{to[:200]} doesn't get this subscription (any more)")
    return r, renders, left, mine


async def for_run(pipeline_id: int, to: str = "") -> dict:
    """What the run opens for one recipient (to; none: the first), and as whom: that recipient (their short-lived token; an
    app: a one-time ticket that opens it as them, apps.py). "renders": every recipient, one render each."""
    s = await _checked(pipeline_id)
    r, renders, left, _ = await _render_for(s, to)
    each = {"to": r["to"], "renders": [x["to"] for x in renders], "left_out": left}
    if s.get("app_id"):
        from . import apps
        await token_of(r["sub"])                           # (their permission still holds: said now, not as a blank page)
        return {"kind": "app", "token": "", "format": s["format"], **each,
                "url": await apps.subscriber_ticket(r["sub"], s["project_id"], s["app_id"])}
    from . import nativereports as nr
    if nr.is_native(s["dashboard_id"]):
        return {"kind": "native_report", "token": await token_of(r["sub"]), "format": s["format"], **each,
                "url": f"{config.PUBLIC_URL}/embed/w/{s['project_id']}/report/{s['dashboard_id']}"}
    return {"token": await token_of(r["sub"]), "format": s["format"], **each,
            "url": f"{rpt.SUPERSET}/superset/dashboard/{s['dashboard_id']}/?standalone=3"}


async def deliver(pipeline_id: int, run_id: str, data: bytes, errors: int, to: str = "") -> dict:
    """One recipient's picture or PDF (to; none: the first), opened as them, to them only."""
    s = await _checked(pipeline_id)
    if not data or len(data) > MAX_FILE:
        raise ApiError(f"the report's file is empty or over {MAX_FILE // 1024 // 1024} MB")
    if not data.startswith(b"%PDF" if s["format"] == "pdf" else b"\x89PNG"):
        raise ApiError("that isn't the file this subscription sends")
    r, renders, left, mine = await _render_for(s, to)
    if s.get("app_id"):
        from . import apps
        title = apps.get(s["project_id"], s["app_id"])["name"]
        link = f"{config.PUBLIC_URL}/w/{s['project_id']}/apps/{s['app_id']}"
        what, where, bad = "part", "app's", "showed an error"
    else:
        title = next((x["title"] for x in rpt.linked(s["project_id"]) if x["dashboard_id"] == s["dashboard_id"]), "Report")
        link = f"{config.PUBLIC_URL}/w/{s['project_id']}/report/{s['dashboard_id']}"
        what, where, bad = "chart", "report's", "couldn't be loaded"
    first, own = r is renders[0], r["sub"] == s["owner_sub"]
    missed = (f"\nNot sent to: {'; '.join(left)}.\n" if first and own and left else "")
    text = (f"{s['note']}\n\n" if s["note"] else "") + f"{title}, as you see it (opened as you).\n{link}\n" + \
        (f"\n{errors} {what}{'s' if errors != 1 else ''} {bad}.\n" if errors else "") + missed + \
        f"\n-- \nA subscription by {s['owner']} in Poldrix; they can change or remove it on the {where} subscriptions page.\n"
    out = await mailer.send(s["project_id"], [r["to"]], title, text, run_id, file=(f"report.{s['format']}", data))
    if first and left and not own and mine:             # (the subscriber gets no copy: told in a note, without data)
        try:
            await mailer.send(s["project_id"], [mine], f"{title}: not sent to everyone",
                              f"Your subscription to {title} wasn't sent to: {'; '.join(left)}.\n\n"
                              f"Each recipient gets it opened as them, so they see only what they may.\n{link}\n", run_id)
        except ApiError as e:
            log.info("subscription %s: the note to %s: %s", pipeline_id, mine, e)
    return {**out, **({"left_out": left} if first and left else {})}

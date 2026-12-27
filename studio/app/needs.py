"""What needs a platform admin now: the "Needs you" box on top of the Status page.

It puts together what the alerts watch (platformalerts.found: host, services, backups, sinks, syncs, streaming jobs), whether
alerts can reach anybody, lakehouses whose nightly maintenance fails, and pipelines whose last run failed in the last 24 hours.
Something that has righted itself (a run that failed, then succeeded) isn't here.

Everybody can close the box: that hides the problems it shows then, for them only. A hidden problem is back when it gets worse
(check → problem) or when it comes back after it was gone; a new one shows at once. "Show" brings them all back."""
import datetime as dt
import json
import re
import time

from . import config, db

DOCS = "https://github.com/poldrix-org/poldrix/blob/main/docs/"
SCHEMA = """
create table if not exists needs_hidden (sub text, key text, level text, at real, primary key (sub, key));
"""
SLACK = 600                     # seconds: the watch dates a problem when it first sees it, which may be after somebody hid it
SLOW = 60                       # maintenance and runs are read at most this often (the page asks every 5 seconds)
ORDER = {"bad": 0, "warn": 1}
DAY = 86400
NAMED = 3                       # pipelines named in the line about failed runs


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def item(key: str, level: str, title: str, detail: str = "", since: float | None = None, link: str = "", label: str = "", **more) -> dict:
    return {"key": key, "level": level, "title": title, "detail": detail, "since": since, "link": link, "label": label, **more}


# ── what's wrong ──────────────────────────────────────────────────────────
def _watched(live: dict, now: float) -> list[dict]:
    """The Status page's own problems, with how long the watch (platformalerts) has seen them and whether it told anybody."""
    from . import platformalerts as pa
    known = {r["key"]: r for r in db.q("select key, first_seen, notified_at from platform_alerts where resolved_at is null")}
    out = {}
    for key, level, text in pa.found(live, every=True):
        r = known.get(key) or {}
        kind, _, rest = key.partition(":")
        i = item(key, level, text, since=r.get("first_seen"), told=r.get("notified_at"), watched=bool(r))
        if key == "backup" and (live["host"] or {}).get("backup") is None:
            i.update(title="No backup recorded", detail="Poldrix looks for it in /var/backups/poldrix/last-ok.",
                     link=DOCS + "backup.md#setting-them-up", label="How to set it up")
        elif key == "backup":
            i.update(link=DOCS + "operate.md#backups", label="About backups")
        elif kind in ("disk", "memory", "load"):
            i.update(link="/admin/capacity", label="See what uses it")
        elif kind == "svc":
            i.update(link=f"#st-{rest.split(':')[0]}", label="See the service")
        elif kind == "sync":
            i.update(link="/admin/people#directory", label="Open the directory")
        if key not in out or ORDER[level] < ORDER[out[key]["level"]]:      # (several rows can share a key: the worst counts)
            out[key] = i
    return list(out.values())


def _mail(admins: list[str]) -> dict | None:
    """Alerts that can't reach anybody. (A restore drill's copy mails nobody on purpose.)"""
    from . import mailer
    if config.DRILL or (mailer.enabled() and admins):
        return None
    if mailer.enabled():
        return item("mail", "bad", "Alerts reach nobody", "No platform admin with an email address used Poldrix in the last 30 days, so "
                    "problems are only shown on this page.", link="/admin/people", label="Open people")
    return item("mail", "bad", "Alerts reach nobody", "Email isn't set up (SMTP_HOST in .env), so problems are only shown on this page.",
                link=DOCS + "install-your-way.md#5-mail", label="How to set it up")


def maintenance(now: float, mine: set[str]) -> list[dict]:
    """The lakehouses whose nightly maintenance failed last night, and for how many nights in a row."""
    from zoneinfo import ZoneInfo
    from . import maintenance as mt, recycle, schedules
    tz, gone = ZoneInfo(schedules.TZ), recycle.workspaces()
    day = lambda t: dt.datetime.fromtimestamp(t, tz).date()                                   # noqa: E731
    lakes = {r["catalog"]: r for r in db.q("select l.catalog, l.project_id, m.last_night from lakehouses l join lake_maintenance m on m.catalog = l.catalog")
             if r["project_id"] not in gone}
    nights: dict[str, list[dict]] = {}
    for j in db.q("select project_id, title, url, status, message, started from jobs where kind='maintenance' and who='schedule' and started > ? "
                  "order by started desc", now - 60 * DAY):
        m = re.search(r"\((.+)\)$", j["title"] or "")
        if m and m[1] in lakes and lakes[m[1]]["project_id"] == j["project_id"]:
            nights.setdefault(m[1], []).append(j)
    out, today = [], day(now)
    for catalog, js in sorted(nights.items()):
        last = lakes[catalog]["last_night"]
        # (a night with nothing to do leaves no job; tonight's may still run: until it's over, last night's stands)
        running = last == today.isoformat() and mt.window(dt.datetime.fromtimestamp(now, tz))
        if js[0]["status"] != "failed" or (day(js[0]["started"]).isoformat() != last and not running):
            continue
        n = 1
        while n < len(js) and js[n]["status"] == "failed" and day(js[n]["started"]) == day(js[n - 1]["started"]) - dt.timedelta(days=1):
            n += 1
        here = js[0]["project_id"] in mine
        out.append(item(f"maintenance:{catalog}", "bad" if n > 1 else "warn", f"Maintenance of {catalog} failed " + (f"{n} nights in a row" if n > 1 else "last night"),
                        _short(_plain(js[0]["message"] or "")), since=js[n - 1]["started"], link=js[0]["url"] if here else "/admin/workspaces",
                        label="Open the job" if here else "Find the workspace"))
    return out


def _plain(text: str) -> str:
    """Two writers at once is what a table's failed commit means: said in words, after the table and the step."""
    return re.sub(r"^((?:[\w.\-]+: )?[\w \-]+): .*(?:CommitConflict|CommitFailed|commit conflict).*$", r"\1, a clash of two writers", text, flags=re.S | re.I)


def _short(text: str, most: int = 200) -> str:
    text = " ".join((text or "").split())
    return text[:most].rstrip() + ("…" if len(text) > most else "")


def failed_runs(now: float, names: dict[str, str], mine: set[str]) -> list[dict]:
    """The pipelines whose runs failed in the last 24 hours and haven't succeeded since, one each; `since`: when they began to."""
    from . import approvals, recycle, testtraces
    hide = testtraces.workspaces() | recycle.workspaces()
    got = db.q("select id, pipeline_id, workspace_id, ended from runs where status='FAILURE' and ended >= ? order by ended desc limit 2000", now - DAY)
    paused = approvals.paused_runs([r["id"] for r in got])                 # (waits for an answer: not failed)
    by: dict[int, list[dict]] = {}
    for r in got:
        if r["id"] not in paused and r["pipeline_id"] and r["workspace_id"] not in hide:
            by.setdefault(r["pipeline_id"], []).append(r)
    ids = json.dumps(sorted(by))
    since = {r["pipeline_id"]: r["since"] for r in db.q(
        "with ok as (select pipeline_id, max(ended) at from runs where status='SUCCESS' and pipeline_id in (select value from json_each(?)) group by pipeline_id) "
        "select r.pipeline_id, min(r.ended) since from runs r left join ok on ok.pipeline_id = r.pipeline_id where r.status='FAILURE' and r.pipeline_id in "
        "(select value from json_each(?)) and r.ended > coalesce(ok.at, 0) group by r.pipeline_id", ids, ids)} if by else {}
    named = {r["id"]: r["name"] for r in db.q("select id, name from pipelines where id in (select value from json_each(?))", ids)} if by else {}
    out = []
    for p, rs in by.items():
        if p in since and p in named:                                      # (a deleted pipeline needs nobody)
            fresh = [r for r in rs if r["ended"] >= since[p]]
            pid = rs[0]["workspace_id"]
            out.append(item(f"run:{p}", "warn", named[p], since=since[p], n=len(fresh), last=fresh[0]["ended"], workspace=names.get(pid, ""),
                            link=f"/w/{pid}/pipelines/{p}/runs/{fresh[0]['id']}" if pid in mine else "/admin/runs"))
    return out


# ── one person's box ──────────────────────────────────────────────────────
async def items(user, live: dict, now: float | None = None) -> list[dict]:
    """Everything that needs somebody, one entry per problem."""
    from . import datagov, platformalerts as pa, services as svc, status
    now = now or time.time()

    async def slow():
        try:
            mine = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
        except Exception:                                                  # noqa: BLE001 — then without links into workspaces
            mine = {}
        names = {**await datagov.workspace_names(), **mine}
        return maintenance(now, set(mine)) + failed_runs(now, names, set(mine))
    mail = _mail(await pa.admins())
    if not mail:                                                           # (put right: hidden no more, should it break again)
        db.x("delete from needs_hidden where key='mail'")
    out = _watched(live, now) + ([mail] if mail else []) + await status._cached(f"needs:{user.sub}", SLOW, slow)
    return sorted(out, key=lambda i: ORDER[i["level"]])


def hidden(i: dict, kept: dict[str, dict]) -> bool:
    h = kept.get(i["key"])
    return bool(h) and ORDER[i["level"]] >= ORDER.get(h["level"], 1) and not (i["since"] and i["since"] > h["at"] + SLACK)


def _together(found: list[dict]) -> list[dict]:
    """The lines to show: failed runs share one."""
    runs = sorted((i for i in found if i["key"].startswith("run:")), key=lambda i: -i["last"])
    out = [i for i in found if not i["key"].startswith("run:")]
    if runs:
        n = sum(r["n"] for r in runs)
        one = len(runs) == 1
        out.append(item("runs", "warn", f"{n} pipeline run{'s' if n != 1 else ''} failed in the last 24 hours", link=runs[0]["link"] if one else "/admin/runs",
                        label="Open the run" if one and runs[0]["link"] != "/admin/runs" else "Open runs", runs=runs[:NAMED], more=max(0, len(runs) - NAMED)))
    return out


async def box(user, live: dict) -> dict:
    """{shown: lines, hidden: how many lines are closed, keys: what closing hides, bad, unknown: the collector doesn't answer}"""
    found = await items(user, live)
    kept = {r["key"]: r for r in db.q("select key, level, at from needs_hidden where sub=?", user.sub)}
    away = [i for i in found if hidden(i, kept)]
    here = [i for i in found if not hidden(i, kept)]
    return {"shown": _together(here), "hidden": len(_together(away)), "keys": [f"{i['level']}:{i['key']}" for i in here],
            "bad": any(i["level"] == "bad" for i in here), "unknown": bool(live["errors"])}


def hide(sub: str, keys: list[str], now: float | None = None):
    """Close what the box showed: exactly these problems at these levels, so one that turned up meanwhile stays."""
    now = now or time.time()
    with db.conn() as c:
        for k in keys[:200]:
            level, _, key = k.partition(":")
            if level in ORDER and key:
                c.execute("insert or replace into needs_hidden (sub, key, level, at) values (?,?,?,?)", (sub, key[:300], level, now))


def show(sub: str):
    db.x("delete from needs_hidden where sub=?", sub)

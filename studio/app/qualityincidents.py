"""Data quality incidents, built so they can't pile up (docs/data-quality.md, "Incidents").

- Only checks with severity "fail" open one; warnings show on the quality pages and nothing more.
- At most one open incident per table: checks of the table that fail join it (each with when it started failing, its %
  then and now). A run that fails again within 7 days of the table's last incident closing reopens that one.
- Caused upstream: when a table this one is written from (lineage) has an open incident, this table's failing checks join
  that incident as "affected" instead of opening their own.
- It closes itself when every check in it passed 2 runs in a row (a flapping check doesn't open and close all day): closed
  "recovered", with how long it took. A check removed meanwhile counts as resolved.
- Accepted: its owner marks it "known, accepted until <date>" with a note. It leaves the to-do; it comes back when the
  date passes or a check's % gets worse than when it was accepted.
- Who: the table's owner, else its steward, else the workspace's admins. A mail when it opens (or comes back), and one
  daily digest per person of what's still open, not one mail per run.
"""
import asyncio
import datetime as dt
import logging
import time

from . import db

log = logging.getLogger("studio.quality")
REOPEN_DAYS = 7
OK_RUNS = 2
DIGEST_HOUR = 8
BUSINESS_KINDS = frozenset({"drift", "in_list", "rule", "group_rule", "reconcile", "aggregate", "query_rule"})


def route_role(checks: list[dict] | None) -> str:
    """Classify failing checks into 'business' (Steward/Owner: drift, picklist, reconciliation, rules)
    vs 'infra' (Data Engineer/Owner/Admins: freshness, volume, nulls, uniqueness)."""
    if not checks:
        return "infra"
    return "business" if any(c.get("kind") in BUSINESS_KINDS for c in checks) else "infra"

SCHEMA = """
create table if not exists quality_incidents (id integer primary key autoincrement, project_id text, table_id integer, catalog text,
  schema_name text, table_name text, state text, opened_at real, updated_at real, closed_at real, closed_how text,
  accepted_until text, accepted_pct real, note text, by text, owner_sub text, owner_name text, reopened integer default 0, mailed real);
create table if not exists quality_incident_checks (incident_id integer, check_id integer, table_id integer, role text, first_at real,
  last_at real, first_pct real, last_pct real, worst_pct real, failing integer, ok_runs integer default 0, runs_failing integer default 0,
  text text, primary key (incident_id, check_id));
create index if not exists quality_incident_checks_check on quality_incident_checks (check_id);
create table if not exists quality_incident_digest (sub text primary key, day text);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        have = {r[1] for r in c.execute("pragma table_info(quality_incidents)")}
        for name, typ in (("told_at", "real"), ("told_by", "text"), ("owner_at", "real")):       # (when the owners of what it touches were told: qualityaffected.py; since when it is with its owner)
            if name not in have:
                c.execute(f"alter table quality_incidents add column {name} {typ}")


# ── reading ───────────────────────────────────────────────────────────────
def _checks_of(iid: int) -> list[dict]:
    from . import quality, qualityrules as qr
    out = []
    for r in db.q("select ic.*, t.catalog, t.schema_name, t.table_name from quality_incident_checks ic left join quality_tables t on t.id=ic.table_id "
                  "where incident_id=? order by ic.failing desc, ic.first_at", iid):
        c = quality.check(r["check_id"])
        last = db.q("select text, broken from quality_results where check_id=? order by id desc limit 1", r["check_id"]) if c else []
        out.append({**r, "text_check": quality.describe(c) if c else "a check that was removed", "title": qr.title(c) if c else "a check that was removed",
                    "sql": [v for _, v in qr.own_sql(c)] if c and qr.title(c) != quality.describe(c) else [],
                    "broken": qr.why_broken(last[0]["text"]) if last and last[0]["broken"] and r["failing"] else "",
                    "table": f"{r['catalog']}.{r['schema_name']}.{r['table_name']}" if r["catalog"] else ""})
    return out


def get(iid: int) -> dict | None:
    r = db.q("select * from quality_incidents where id=?", int(iid))
    if not r:
        return None
    i = dict(r[0])
    i["checks"] = _checks_of(i["id"])
    i["title"] = title(i)
    i["affected"] = sorted({c["table"] for c in i["checks"] if c["role"] == "affected" and c["table"]})
    return i


def title(i: dict) -> str:
    n = sum(1 for c in i["checks"] if c["failing"] and c["role"] == "cause")
    first = next((c["title"] for c in i["checks"] if c["role"] == "cause"), "")
    t = f"{i['table_name']}: {first}" if n <= 1 else f"{i['table_name']}: {n} checks fail"
    return t


def open_for_table(tid: int) -> list[dict]:
    """The incidents a table is in now (its own, or one upstream it's affected by), open or accepted."""
    ids = [r["id"] for r in db.q("select id from quality_incidents where table_id=? and state in ('open','accepted')", tid)]
    ids += [r["incident_id"] for r in db.q("select distinct ic.incident_id from quality_incident_checks ic join quality_incidents i on i.id=ic.incident_id "
                                           "where ic.table_id=? and ic.role='affected' and i.state in ('open','accepted')", tid)]
    return [get(i) for i in dict.fromkeys(ids)]


def open_by_table(pid: str) -> dict[int, dict]:
    """{table id: the incident it's in now (its own, else the one upstream it's affected by), open or accepted} of a workspace's tables, in one question."""
    out = {r["for_table"]: r for r in db.q(
        "select distinct ic.table_id as for_table, i.* from quality_incident_checks ic join quality_incidents i on i.id=ic.incident_id "
        "join quality_tables t on t.id=ic.table_id where t.project_id=? and ic.role='affected' and i.state in ('open','accepted') order by i.id", pid)}
    return out | {r["table_id"]: r for r in db.q("select * from quality_incidents where project_id=? and state in ('open','accepted')", pid)}


def for_workspace(pid: str, closed_days: int = 30) -> list[dict]:
    rows = db.q("select id from quality_incidents where project_id=? and (state in ('open','accepted') or closed_at > ?) order by "
                "case state when 'open' then 0 when 'accepted' then 1 else 2 end, opened_at desc", pid, time.time() - closed_days * 86400)
    return [get(r["id"]) for r in rows]


def open_for(sub: str) -> list[dict]:
    """Open incidents assigned to a person (for the governance to-do and the digest)."""
    return [get(r["id"]) for r in db.q("select id from quality_incidents where owner_sub=? and state='open' order by opened_at", sub)]


def failing_tables_open(pid: str) -> set[str]:
    """catalog.schema.table of a workspace's tables with an open (not accepted) incident: the to-do's "quality" issue."""
    return {f"{r['catalog']}.{r['schema_name']}.{r['table_name']}" for r in
            db.q("select catalog, schema_name, table_name from quality_incidents where project_id=? and state='open'", pid)}


def accepted_tables(pid: str) -> set[str]:
    return {f"{r['catalog']}.{r['schema_name']}.{r['table_name']}" for r in
            db.q("select catalog, schema_name, table_name from quality_incidents where project_id=? and state='accepted'", pid)}


# ── after each run ────────────────────────────────────────────────────────
def _owner(pid: str, t: dict, checks: list[dict] | None = None) -> tuple[str | None, str]:
    from . import datagov
    try:
        i = datagov.info(pid, datagov.table_ref(t["catalog"], t["schema_name"], t["table_name"]))
    except Exception:                                    # noqa: BLE001
        i = {}
    # Business-meaning failures (drift, reconciliation, rules) route to Steward first, then Owner;
    # infrastructure/pipeline failures route to Owner first, then Steward/workspace admins.
    order = ("steward", "owner") if checks and route_role(checks) == "business" else ("owner", "steward")
    for k in order:
        if i.get(f"{k}_sub"):
            return i[f"{k}_sub"], i.get(f"{k}_name") or ""
    return None, "the workspace admins"


def _upstream_open(t: dict, depth: int = 3) -> int | None:
    """An open incident on a table this one is written from (lineage, up to 3 steps up)."""
    from . import openlineage
    seen, frontier = set(), [(t["catalog"], t["schema_name"], t["table_name"])]
    for _ in range(depth):
        nxt = []
        for cat, sch, tab in frontier:
            for w in openlineage.into(cat, sch, tab):
                if w["src_kind"] != "table" or w["src"] in seen:
                    continue
                seen.add(w["src"])
                parts = w["src"].split(".")
                if len(parts) != 3:
                    continue
                r = db.q("select id from quality_incidents where catalog=? and schema_name=? and table_name=? and state='open'", *parts)
                if r:
                    return r[0]["id"]
                nxt.append(tuple(parts))
        frontier = nxt
    return None


def after_run(pid: str, t: dict, checks: list[dict], found: list[dict], now: float) -> list[dict]:
    """Update incidents with a table's run. Returns [(event, incident id)] for mails: opened, reopened, back (accepted no more)."""
    events = []
    fails = {x["id"]: f for x, f in zip(checks, found) if x["severity"] == "fail" and f.get("ok") is False}
    oks = {x["id"]: f for x, f in zip(checks, found) if f.get("ok")}
    with db.conn() as c:
        # the checks already in an incident: count passing runs, update the %
        for r in c.execute("select ic.incident_id, ic.check_id, ic.ok_runs, ic.worst_pct, i.state, i.accepted_pct from quality_incident_checks ic "
                           "join quality_incidents i on i.id=ic.incident_id where ic.table_id=? and i.state in ('open','accepted')", (t["id"],)).fetchall():
            iid, cid, ok_runs, worst, state, acc = r
            if cid in fails:
                f = fails.pop(cid)
                c.execute("update quality_incident_checks set failing=1, ok_runs=0, runs_failing=runs_failing+1, last_at=?, last_pct=?, "
                          "worst_pct=min(coalesce(worst_pct, 100), coalesce(?, 100)), text=? where incident_id=? and check_id=?",
                          (now, f.get("pct"), f.get("pct"), f["text"][:300], iid, cid))
                if state == "accepted" and acc is not None and f.get("pct") is not None and f["pct"] < acc - 0.005:
                    c.execute("update quality_incidents set state='open', accepted_until=null, updated_at=? where id=?", (now, iid))
                    events.append(("back", iid))
            elif cid in oks:
                c.execute("update quality_incident_checks set failing=0, ok_runs=ok_runs+1, last_pct=?, text=? where incident_id=? and check_id=?",
                          (oks[cid].get("pct"), oks[cid]["text"][:300], iid, cid))
            c.execute("update quality_incidents set updated_at=? where id=?", (now, iid))
        if fails:
            iid, role = None, "cause"
            own = c.execute("select id from quality_incidents where table_id=? and state in ('open','accepted')", (t["id"],)).fetchone()
            if own:
                iid = own[0]
            else:
                up = _upstream_open(t)
                if up:
                    iid, role = up, "affected"
                else:
                    old = c.execute("select id from quality_incidents where table_id=? and state='closed' and closed_at > ? order by closed_at desc limit 1",
                                    (t["id"], now - REOPEN_DAYS * 86400)).fetchone()
                    if old:
                        iid = old[0]
                        c.execute("update quality_incidents set state='open', closed_at=null, closed_how=null, reopened=reopened+1, updated_at=? where id=?", (now, iid))
                        events.append(("reopened", iid))
                    else:
                        failing_defs = [x for x in checks if x["id"] in fails]
                        sub, name = _owner(pid, t, failing_defs)
                        cur = c.execute("insert into quality_incidents (project_id, table_id, catalog, schema_name, table_name, state, opened_at, updated_at, owner_sub, owner_name, owner_at) "
                                        "values (?,?,?,?,?,'open',?,?,?,?,?)", (pid, t["id"], t["catalog"], t["schema_name"], t["table_name"], now, now, sub, name, now))
                        iid = cur.lastrowid
                        events.append(("opened", iid))
            for cid, f in fails.items():
                c.execute("insert into quality_incident_checks (incident_id, check_id, table_id, role, first_at, last_at, first_pct, last_pct, worst_pct, failing, ok_runs, runs_failing, text) "
                          "values (?,?,?,?,?,?,?,?,?,1,0,1,?) on conflict (incident_id, check_id) do update set failing=1, ok_runs=0, runs_failing=runs_failing+1, "
                          "last_at=excluded.last_at, last_pct=excluded.last_pct, worst_pct=min(coalesce(worst_pct, 100), coalesce(excluded.last_pct, 100)), text=excluded.text",
                          (iid, cid, t["id"], role, now, now, f.get("pct"), f.get("pct"), f.get("pct"), f["text"][:300]))
    _settle(now)
    for ev, iid in events:
        _mail_soon(ev, iid)
    return events


def _settle(now: float | None = None):
    """Close incidents whose checks all recovered (or went); accepted ones whose date passed come back."""
    now = now or time.time()
    today = dt.date.today().isoformat()
    for i in db.q("select * from quality_incidents where state in ('open','accepted')"):
        cs = db.q("select ic.*, (select 1 from quality_checks q where q.id=ic.check_id) as present from quality_incident_checks ic where incident_id=?", i["id"])
        if cs and all((not c["present"]) or (not c["failing"] and c["ok_runs"] >= OK_RUNS) for c in cs):
            db.x("update quality_incidents set state='closed', closed_at=?, closed_how='recovered', updated_at=? where id=?", now, now, i["id"])
        elif not cs:
            db.x("update quality_incidents set state='closed', closed_at=?, closed_how='its checks were removed', updated_at=? where id=?", now, now, i["id"])
        elif i["state"] == "accepted" and i["accepted_until"] and i["accepted_until"] < today:
            db.x("update quality_incidents set state='open', accepted_until=null, updated_at=? where id=?", now, i["id"])
            _mail_soon("back", i["id"])


def forget_table(tid: int):
    """A table's checks are gone: its incidents close, and it leaves others."""
    now = time.time()
    from . import alerts
    alerts.unclaim("quality", tid)
    db.x("delete from quality_incident_checks where table_id=? and role='affected'", tid)
    db.x("update quality_incidents set state='closed', closed_at=?, closed_how='its checks were removed', updated_at=? where table_id=? and state != 'closed'", now, now, tid)


# ── people acting on it ───────────────────────────────────────────────────
async def may_act(user, i: dict) -> bool:
    from . import nbstore, services as svc
    if getattr(user, "kind", "") == "admin" or user.sub == i["owner_sub"]:
        return True
    from . import datagov
    info = datagov.info(i["project_id"], datagov.table_ref(i["catalog"], i["schema_name"], i["table_name"]))
    if user.sub in (info.get("owner_sub"), info.get("steward_sub")):
        return True
    return "read_grants" in await svc.allowed(user, i["project_id"]) or (await nbstore.access(user, i["project_id"]))[1]


def accept(user, iid: int, until: str, note: str) -> dict:
    from .services import ApiError
    i = get(iid)
    if not i or i["state"] == "closed":
        raise ApiError("That incident isn't open.")
    try:
        day = dt.date.fromisoformat(str(until)[:10])
    except ValueError:
        raise ApiError("Accepted until: a date (YYYY-MM-DD).") from None
    if day <= dt.date.today() or day > dt.date.today() + dt.timedelta(days=366):
        raise ApiError("Accepted until: a date after today, within a year.")
    if not str(note or "").strip():
        raise ApiError("Say why it's accepted (a note).")
    pcts = [c["last_pct"] for c in i["checks"] if c["failing"] and c["last_pct"] is not None]
    db.x("update quality_incidents set state='accepted', accepted_until=?, accepted_pct=?, note=?, by=?, updated_at=? where id=?",
         day.isoformat(), min(pcts) if pcts else None, str(note).strip()[:1000], getattr(user, "name", "") or user.username, time.time(), iid)
    return get(iid)


def reopen(user, iid: int) -> dict:
    db.x("update quality_incidents set state='open', accepted_until=null, by=?, updated_at=? where id=? and state='accepted'",
         getattr(user, "name", "") or user.username, time.time(), iid)
    return get(iid)


def assign(iid: int, sub: str, name: str) -> dict:
    db.x("update quality_incidents set owner_sub=?, owner_name=?, owner_at=?, updated_at=? where id=?", sub, name, time.time(), time.time(), iid)
    return get(iid)


# ── mail ──────────────────────────────────────────────────────────────────
_tasks: set = set()


def _mail_soon(event: str, iid: int):
    try:
        job = asyncio.get_running_loop().create_task(_mail(event, iid))
    except RuntimeError:
        return
    _tasks.add(job)
    job.add_done_callback(_tasks.discard)


async def _recipients(i: dict) -> list[str]:
    from . import people, services as svc
    everyone = {x["sub"]: x for x in await people.people()}
    if i["owner_sub"] and everyone.get(i["owner_sub"], {}).get("email"):
        return [everyone[i["owner_sub"]]["email"]]
    try:
        ops = await svc._ops()
        roles = await svc.roles(ops, i["project_id"])
        subs = {s.removeprefix("oidc~") for s, r in roles.items() if r == "admin"}
        return sorted({everyone[s]["email"] for s in subs if everyone.get(s, {}).get("email")})
    except Exception:                                    # noqa: BLE001
        return []


async def _mail(event: str, iid: int):
    from . import config, mailer
    if not mailer.enabled():
        return
    i = get(iid)
    if not i:
        return
    try:
        to = await _recipients(i)
        if not to:
            return
        link = f"{config.PUBLIC_URL}/w/{i['project_id']}/quality/incidents/{iid}"
        word = {"opened": "Data quality incident", "reopened": "Data quality incident again", "back": "Accepted data quality incident is back"}[event]
        lines = [f"- {c['table']}: {c['text_check']}: {c['text']}" for c in i["checks"] if c["failing"]]
        text = (f"{word}: {i['title']}\n\n" + "\n".join(lines) + "\n\nIt closes by itself when the checks pass twice in a row. "
                f"If it's known, accept it until a date there.\n\n{link}\n")
        await mailer.send(i["project_id"], to, f"{word}: {i['title']}", text)
        db.x("update quality_incidents set mailed=? where id=?", time.time(), iid)
    except Exception as e:                               # noqa: BLE001
        log.warning("mailing about incident %s: %s", iid, e)


def _incident_route(i: dict) -> str:
    from . import quality
    defs = [c for ck in i.get("checks") or [] if ck.get("failing") and (c := quality.check(ck["check_id"]))]
    return route_role(defs)


def morning_digest(pids: list[str]) -> dict:
    """Morning Confidence Digest (CORE-04) of these workspaces (the caller's to see): partitions open incidents into
    business-meaning drift (Steward/Owner) vs infrastructure/freshness health (Data Engineer/Admins) alongside table
    readiness and statistical drops."""
    from . import quality, qualityscores
    summary = qualityscores.confidence_summary(pids)
    open_inc = [i for pid in pids for i in for_workspace(pid, closed_days=0) if i and i["state"] == "open"]
    unusual = [x for pid in pids for x in quality.unusual(pid)]
    business_drift, infra_health = [], []
    for i in open_inc:
        entry = {
            "id": i["id"], "project_id": i["project_id"],
            "table": f"{i['catalog']}.{i['schema_name']}.{i['table_name']}",
            "title": i["title"], "owner": i["owner_name"],
            "failing_checks": [c["text_check"] + ": " + c["text"] for c in i["checks"] if c["failing"]],
        }
        if _incident_route(i) == "business":
            business_drift.append(entry)
        else:
            infra_health.append(entry)
    return {
        "overall_status": summary["status"],
        "label": summary["label"],
        "score": summary.get("score"),
        "business_drift": business_drift,
        "infra_health": infra_health,
        "unusual": unusual[:10],
        "open_count": len(open_inc),
        "tables": summary.get("tables", 0),
        "tables_passing": summary.get("tables_passing", 0),
    }


async def digest(now: dt.datetime | None = None):
    """Once a day (from 08:00): each person with open incidents gets one persona-grouped Morning Confidence Digest mail."""
    from . import config, mailer, people
    now = now or dt.datetime.now()
    if now.hour < DIGEST_HOUR or not mailer.enabled():
        return
    today = now.date().isoformat()
    everyone = {x["sub"]: x for x in await people.people()}
    for r in db.q("select distinct owner_sub from quality_incidents where state='open' and owner_sub is not null"):
        sub = r["owner_sub"]
        if db.q("select 1 from quality_incident_digest where sub=? and day=?", sub, today) or not everyone.get(sub, {}).get("email"):
            continue
        mine = open_for(sub)
        if not mine:
            continue
        biz = [i for i in mine if _incident_route(i) == "business"]
        inf = [i for i in mine if _incident_route(i) != "business"]
        fmt = lambda items: "\n".join(f"- {i['title']} (open since {dt.datetime.fromtimestamp(i['opened_at']).strftime('%d %b')}): "
                                      f"{config.PUBLIC_URL}/w/{i['project_id']}/quality/incidents/{i['id']}" for i in items)
        sections = []
        if biz:
            sections.append("Business-meaning & picklist drift (Steward / Owner):\n" + fmt(biz))
        if inf:
            sections.append("Freshness & pipeline health (Data Engineering):\n" + fmt(inf))
        body = "Morning Confidence Digest — open data quality incidents:\n\n" + "\n\n".join(sections) + \
               "\n\nThey close by themselves when their checks pass twice in a row.\n"
        try:
            await mailer.send(mine[0]["project_id"], [everyone[sub]["email"]], f"{len(mine)} data quality incident{'s' if len(mine) != 1 else ''} still open", body)
            db.x("insert or replace into quality_incident_digest values (?,?)", sub, today)
        except Exception as e:                           # noqa: BLE001
            log.warning("quality digest for %s: %s", sub, e)


async def loop():
    while True:
        await asyncio.sleep(900)
        try:
            _settle()
            await digest()
        except Exception as e:                           # noqa: BLE001
            log.warning("quality incidents: %s", e)

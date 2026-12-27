"""What's going on across somebody's workspaces: every alert (on SQL, streams, data quality), and every eventstream."""
import asyncio
import logging
import time

from . import alerts, db, nbstore, pipelines as pl, quality, qualityincidents, qualityrules as qr, realtime as rt, schedules, streamrules

log = logging.getLogger("studio.overview")
KINDS = {"alert": "SQL alert", "stream": "Streaming alert", "quality": "Data quality"}
STATES = {"firing": "firing", "watching": "watching", "warning": "warning", "error": "can't watch", "off": "off"}
ORDER = ("firing", "error", "warning", "watching", "off")
STILL = 8 * 86400                    # checks without a schedule of their own (a pipeline's, or by hand) still look when they ran within this


async def mine(user) -> list[dict]:
    """The workspaces somebody has access to: [{pid, name, write}]."""
    wss = await nbstore.workspaces(user)
    acc = await asyncio.gather(*(nbstore.access(user, w["project-id"]) for w in wss))
    return [{"pid": w["project-id"], "name": w["project-name"], "write": a[1]} for w, a in zip(wss, acc) if a[0]]


def alerts_of(w: dict, visible: set[str] = frozenset(), sub: str = "") -> list[dict]:
    """A workspace's alerts: {kind, name, url, what, state, on, last, last_text}; and for the page: lines (what's wrong, in plain
    words), under (what it watches, short), since (when that began), with (who is on it, None when nothing's wrong) and incident
    ({id, url}). One that doesn't look any more is "off", with what it last found. visible: the workspaces the person is in (an
    incident of another workspace's table isn't named). sub: the person, for what they may take."""
    from . import datagov
    pid, out, has = w["pid"], [], alerts.claims()
    base = {"pid": pid, "workspace": w["name"], "write": w["write"], "since": None, "with": None, "incident": None, "take": ""}      # (take: what "Take it" sends)
    info = datagov.all_info(pid) if sub and not w["write"] else {}                      # (a table's owner and steward act on its checks too)
    taken = lambda kind, ref, state: {"with": has.get((kind, ref, state), "nobody yet"), "take": f"{kind}:{ref}"}      # noqa: E731
    firing_now = {r["pipeline_id"] for r in db.q("select distinct s.pipeline_id from alert_state s join pipelines p on p.id=s.pipeline_id where p.project_id=? and s.firing=1", pid)}
    for p in pl.list_for(pid):
        if not pl.is_alert(p):
            continue
        s = p["steps"][0]
        ev = alerts.events(p["id"], 1)
        firing = p["id"] in firing_now
        scheduled = pl.schedules_of(p)
        on = any(schedules.is_on(e) for e in scheduled) or bool(p["settings"].get("triggers"))
        rows = f"{ev[0]['count']} row{'' if ev[0]['count'] == 1 else 's'}" if ev else ""
        a = {**base, "kind": "alert", "name": p["name"], "url": f"/w/{pid}/pipelines/{p['id']}", "what": f"on {s.get('lakehouse', '')}: " + " ".join(s.get("sql", "").split())[:120],
             "state": "off" if not on else "firing" if firing else "watching", "on": on, "last": ev[0]["at"] if ev else None, "last_text": rows,
             "lines": [], "under": f"SQL on {s.get('lakehouse', '')}", "off": "" if on else "schedule off" if scheduled else "no schedule"}
        if a["state"] == "firing":
            a.update(lines=[f"{rows} found" if rows else "Its query finds rows"], since=a["last"], **taken("alert", p["id"], "firing"))
        elif not on and firing and ev:
            a["found"] = f"{rows} found"
        out.append(a)
    for r in streamrules.list_for(pid):
        ev = streamrules.events(r["id"], 1)
        recent = bool(ev) and time.time() - ev[0]["at"] < streamrules.FIRING
        a = {**base, "kind": "stream", "name": r["name"], "url": f"/w/{pid}/rules/{r['id']}", "what": f"on {r['stream']}: {streamrules.describe(r['definition'])}", "id": r["id"],
             "state": "off" if not r["enabled"] else "error" if r["error"] else "firing" if recent else "watching", "on": bool(r["enabled"]), "last": ev[0]["at"] if ev else None,
             "last_text": (f"{ev[0]['key']} {ev[0]['what']}".strip() if ev else "") or r["error"], "lines": [], "off": ""}
        a["under"] = a["what"]
        if a["state"] in ("error", "firing"):
            a.update(lines=[r["error"] if a["state"] == "error" else a["last_text"] or "It fired"], since=a["last"] if a["state"] == "firing" else None, **taken("stream", r["id"], a["state"]))
        out.append(a)
    incidents = qualityincidents.open_by_table(pid)
    for t in quality.list_for(pid):
        bad = [c for c in t["checks"] if c["last"] and not c["last"]["ok"]]
        looks = bool(t["schedule"]) or (t["checked"] or 0) > time.time() - STILL
        state = {"failing": "firing", "broken": "error", "warning": "warning"}.get(t["state"]) if looks else None
        a = {**base, "kind": "quality", "name": t["name"], "url": f"/w/{pid}/lh/{t['catalog']}?schema={t['schema_name']}&table={t['table_name']}#quality",
             "what": f"{len(t['checks'])} check{'' if len(t['checks']) == 1 else 's'}",
             "state": state or ("watching" if looks else "off"), "on": bool(t["schedule"]),
             "last": max((c["last"]["at"] for c in bad), default=None), "last_text": "; ".join(f"{c['text']}: {c['last']['text']}" for c in bad)[:200], "looked": t["checked"], "off": ""}
        a["under"] = a["what"]
        a["lines"] = findings(bad) if state else []
        if state and all(c["kind"] == "fresh" and not c["broken"] for c in bad):      # (only late: grouped() puts what's late together)
            ages = [(c["last"]["at"] - c["last"]["value"]) / 3600 for c in bad if c["last"].get("value") is not None]
            a["late"] = {"catalog": t["catalog"], "schema": t["schema_name"], "table": t["table_name"], "age": max(ages, default=None),
                         "every": sorted({c["params"]["hours"] for c in bad})}
        if state:
            i = incidents.get(t["id"])
            began = [_began(c["history"]) for c in bad]
            a["since"] = i["opened_at"] if i else min(began) if all(began) else None
            seen = i and (i["project_id"] == pid or i["project_id"] in visible)
            if i:
                a["with"], a["take"] = ((i["owner_name"] or "nobody yet"), f"incident:{i['id']}") if seen else ("the team of a table it's written from", "")
            else:
                a.update(taken("quality", t["id"], "failing"))
            ti = info.get(datagov.table_ref(t["catalog"], t["schema_name"], t["table_name"])) or {}
            a["may"] = bool(sub) and sub in (ti.get("owner_sub"), ti.get("steward_sub"), i and i["owner_sub"])
            a["incident"] = {"id": i["id"], "url": f"/w/{i['project_id']}/quality/incidents/{i['id']}", "accepted_until": i["accepted_until"]} if seen else None
        elif not looks:
            a["off"] = "not checked lately" if t["checked"] else "not checked yet"
            if bad:
                a["found"], a["last"] = f"{len(bad)} check{'' if len(bad) == 1 else 's'} failed", t["checked"]
        out.append(a)
    return out


def grouped(found: list[dict]) -> list[dict]:
    """The alerts as the page lists them: tables of one schema that are late together, and filled by the same pipeline (tablefill), are
    one line where the first of them was, with `tables` (their own alerts), `pipe` (that pipeline: tablefill.state, what starts it, and
    whether its last run brought in nothing) and `incidents`. A table whose pipeline isn't known, or that has more wrong, keeps its own."""
    from . import tablefill
    late: dict[tuple, list[dict]] = {}
    for a in found:
        if a.get("late"):
            late.setdefault((a["pid"], a["late"]["catalog"], a["late"]["schema"], a["state"]), []).append(a)
    fills, first, inside = {}, {}, set()
    for (pid, catalog, schema, _), rows in late.items():
        if len(rows) < 2:
            continue
        if catalog not in fills:
            fills[catalog] = tablefill.of_lakehouse(catalog)
        by: dict[int, tuple[dict, list]] = {}
        for a in rows:
            p = fills[catalog].get((schema, a["late"]["table"])) or fills[catalog].get((schema, "*"))
            if p:
                by.setdefault(p["id"], (p, []))[1].append(a)
        for p, together in by.values():
            if len(together) > 1:
                first[id(together[0])] = _late_together(pid, catalog, schema, p, together)
                inside |= {id(a) for a in together}
    return [first.get(id(a), a) for a in found if id(a) in first or id(a) not in inside]


def _late_together(pid: str, catalog: str, schema: str, p: dict, rows: list[dict]) -> dict:
    from . import runs as rq, tablefill
    pipe = {**tablefill.state(p), "starts": " · ".join(pl.trigger_lines(p)), "nothing": False}
    if pipe["status"] == "SUCCESS":                       # (known for the tables its own copy steps load)
        came = {t["into"]: t["changed"] for t in rq.moved(rq.get(pipe["run"]) or {}) if t["lakehouse"] == catalog}
        pipe["nothing"] = all(came.get(f"{schema}.{a['late']['table']}") == 0 for a in rows)
    since = [a["since"] for a in rows]
    who, free = sorted({a["with"] for a in rows} - {None, "nobody yet"}), sum(a["with"] == "nobody yet" for a in rows)
    has = ", ".join(who[:2]) + (f" and {len(who) - 2} more" if len(who) > 2 else "")
    return {**rows[0], "name": f"{catalog}.{schema}", "url": f"/w/{pid}/lh/{catalog}?schema={schema}", "lines": [_late_words([a["late"] for a in rows])], "pipe": pipe,
            "since": min(since) if all(since) else None, "with": f"{has}; nobody yet for {free}" if has and free else has or "nobody yet", "incident": None, "tables": rows,
            "incidents": len({a["incident"]["id"] for a in rows if a["incident"]})}


def _late_words(late: list[dict]) -> str:
    """"Nothing new for 5 to 21 days; they should change every hour"."""
    ages = sorted(x["age"] for x in late if x["age"] is not None)
    if not ages:
        what = "They never changed"
    else:
        (n, unit), (m, unit2) = _length(ages[0]), _length(ages[-1])
        what = "Nothing new for " + (f"{n} {unit}" if (n, unit) == (m, unit2) else f"{n} to {m} {unit}" if unit == unit2 else f"{n} {unit} to {m} {unit2}")
        if len(ages) < len(late):
            what += f", {len(late) - len(ages)} never changed"
    every = {h for x in late for h in x["every"]}
    return what + (f"; they should change every {qr.span(min(every))}" if len(every) == 1 else "")


def _length(hours: float) -> tuple[str, str]:
    n, unit = (hours * 60, "minutes") if hours < 2 else (hours, "hours") if hours < 48 else (hours / 24, "days")
    return f"{n:.0f}", unit


def findings(bad: list[dict], most: int = 4) -> list[str]:
    """Failing checks (quality.with_results) as plain lines: a line each, those that can't run together by why."""
    out = [qr.finding(c, c["last"]) for c in bad if not c["broken"]]
    why: dict[str, int] = {}
    for c in bad:
        if c["broken"]:
            why[c["broken"]] = why.get(c["broken"], 0) + 1
    out = out[:most] + ([f"and {len(out) - most} more"] if len(out) > most else [])
    return out + [f"{n} check{'' if n == 1 else 's'} can't run: {w}" for w, n in why.items()]


def _began(history: list[dict]) -> float | None:
    """When a check that fails now began to (its history, newest first); None when it's failed for as long as was read."""
    at = None
    for h in history:
        if h["ok"]:
            return at
        at = h["at"]
    return None if len(history) >= 30 else at


def may_take(user, a: dict) -> bool:
    """Shown "Take it": nobody has it, and it's theirs to act on (take() asks again)."""
    return bool(a["take"]) and a["with"] == "nobody yet" and (a["write"] or a.get("may", False) or getattr(user, "kind", "") == "admin")


async def take(user, pid: str, target: str):
    """Somebody takes a firing alert of this workspace: "alert:<pipeline>", "stream:<rule>", "quality:<table>" (its checks, with no
    incident) or "incident:<id>". The same people as for a quality incident (qualityincidents.may_act)."""
    from .services import ApiError, Forbidden
    kind, _, ref = str(target).partition(":")
    ref = int(ref) if ref.isdigit() else 0
    if kind == "incident":
        i = qualityincidents.get(ref)
        if not i or i["state"] == "closed" or not await qualityincidents.may_act(user, i):
            raise Forbidden("Its owner, the table's steward and the workspace's writers act on it.")
        qualityincidents.assign(ref, user.sub, user.name or user.username)
        return
    mine = kind in ("alert", "stream", "quality") and next((a for a in alerts_of({"pid": pid, "name": "", "write": False}) if a["take"] == f"{kind}:{ref}"), None)
    if not mine:
        raise ApiError("That alert doesn't fire any more.")
    if kind == "quality":
        t = db.q("select * from quality_tables where id=?", ref)[0]
        ok = await qualityincidents.may_act(user, {**{k: t[k] for k in ("project_id", "catalog", "schema_name", "table_name")}, "owner_sub": None})
    else:
        ok = getattr(user, "kind", "") == "admin" or (await nbstore.access(user, pid))[1]
    if not ok:
        raise Forbidden("The workspace's contributors and admins take its alerts.")
    if mine["with"] != "nobody yet":                                                      # (somebody was first)
        raise ApiError(f"{mine['with']} has it already.")
    alerts.take(kind, ref, "failing" if kind == "quality" else mine["state"], user)


async def all_alerts(user, ws: str = "", kind: str = "", state: str = "") -> list[dict]:
    out, wss = [], await mine(user)
    visible = {w["pid"] for w in wss}
    for w in wss:
        if not ws or w["pid"] == ws:
            out += alerts_of(w, visible, user.sub)
    out = [a for a in out if (not kind or a["kind"] == kind) and (not state or a["state"] == state)]
    return sorted(out, key=lambda a: (ORDER.index(a["state"]), -(a["last"] or 0), a["name"].lower()))


# ── what somebody who only reads opens (home) ─────────────────────────────
async def to_open(user, wss: dict[str, str]) -> list[dict] | None:
    """The reports and apps somebody who only reads may open, across their workspaces ({pid: name}), what they opened last first:
    [{type, name, url, where, about (an app's description)}]. None: they make things somewhere (home shows what they worked on). A workspace's reports, the ones
    shared with it and its published apps are its viewers' (report_page._no_reader, apps.VIEWERS), not its readers'."""
    from . import dataroles, finder, recycle
    if getattr(user, "kind", "") == "admin" or not wss:
        return None
    roles = dict(zip(wss, await asyncio.gather(*(dataroles.role_of(user, p) for p in wss))))
    if set(roles.values()) - {"viewer", "reader"}:
        return None
    views = [p for p, r in roles.items() if r == "viewer"]
    if not views:
        return []
    here, gone = ",".join("?" * len(views)), recycle.workspaces()
    rows = db.q(f"select 'report' as type, project_id as pid, dashboard_id as id, title as name, '' as about, project_id as owner from reports where project_id in ({here}) "
                "union select 'report', s.to_pid, r.dashboard_id, r.title, '', s.project_id from item_shares s join reports r on r.dashboard_id=cast(s.ref as integer) "
                f"and r.project_id=s.project_id where s.kind='report' and s.to_pid in ({here}) "
                f"union select 'app', project_id, id, name, coalesce(description, ''), project_id from apps where project_id in ({here}) and coalesce(code, '') != ''", *views, *views, *views)
    opened = finder.opened_urls(user.sub)
    out = [{"type": r["type"], "name": r["name"], "where": wss[r["pid"]], "about": r["about"], "url": f"/w/{r['pid']}/{'report' if r['type'] == 'report' else 'apps'}/{r['id']}"}
           for r in rows if r["owner"] not in gone]
    return sorted(out, key=lambda x: (-opened.get(x["url"], 0), x["name"].lower()))


# ── what needs somebody (home) ────────────────────────────────────────────
_needs: dict[str, tuple[float, list]] = {}
_working: dict[str, asyncio.Task] = {}
NEEDS_TTL = 60


def needs_known(user) -> list[dict] | None:
    """What needs this person as counted in the last minute; None: not known (needs() counts it)."""
    at, rows = _needs.get(user.sub, (0.0, []))
    return rows if time.time() - at < NEEDS_TTL else None


def _still_failing(runs: dict, status: str) -> dict:
    """Home's card of what still fails (monitor.still_failing): what, for how long; the failures that came right in one line."""
    from . import monitor
    bad, now = runs["failing"], time.time()
    n, fine = len(bad), sum(runs["recovered"].values())
    one = "pipeline" if all(r["kind"] == "pipeline" for r in bad) else "job"

    def long(r):
        if r["times"] == 1:
            return f"since {_ago(now - r['since'])} ago"
        often = monitor.how_long(r)
        return often if "night" in often else f"{often}, for {_ago(now - r['since'])}"
    lines = [f"{r['name']}, {long(r)}" for r in bad[:3]] + ([f"and {n - 3} more"] if n > 3 else [])
    # one pipeline: its page, which says why; else Monitor's list of exactly these
    url = f"/w/{bad[0]['pid']}/pipelines/{bad[0]['pipeline_id']}" if n == 1 and bad[0]["pipeline_id"] else f"/monitor?view=runs&status={status}"
    return {"n": n, "what": f"{one}{'' if n == 1 else 's'} still failing", "url": url, "level": "bad", "lines": lines,
            "about": f"{fine:,} other failure{'' if fine == 1 else 's'} in 7 days, {'fine' if fine == 1 else 'all fine'} since" if fine else ""}


def _ago(seconds: float) -> str:
    """A length of time in its biggest unit: "3 h", "2 days"."""
    m = max(0, seconds) / 60
    if m < 60:
        return f"{max(1, round(m))} min"
    if m < 48 * 60:
        return f"{round(m / 60)} h"
    return f"{round(m / 1440)} days"


def _firing(rows: list[dict], most: int = 3) -> list:
    """Home's lines of what fires: its name, what's wrong, who has it; ({"text", "nobody"}: nobody has it yet)."""
    out: list = []
    for a in rows[:most]:
        who, wrong = a.get("with") or "", (a.get("lines") or [""])[0]
        text = f"{a.get('name', '')}: {wrong}" if wrong and a["kind"] != "alert" else a.get("name", "")      # (an SQL alert's name says it)
        out.append({"text": text, "nobody": True} if who in ("", "nobody yet") else {"text": f"{text}, with {who}", "nobody": False})
    return out + ([{"text": f"and {len(rows) - most} more", "nobody": False}] if len(rows) > most else [])


async def _asks(user) -> dict | None:
    """Home's card of who waits for this person's answer: to join, workspaces for a domain (wsrequests), and what the governance
    to-do lists (waiting.for_person)."""
    from . import datagov, waiting, wsrequests
    asks, answers = [], []
    try:
        asks = await wsrequests.waiting_for(user)
        answers = await waiting.for_person(user, await datagov.workspace_names())
    except Exception as e:                               # noqa: BLE001 — the rest stands
        log.info("requests: %s", e)
    n = len(asks) + len(answers)
    if not n:
        return None
    kinds = {x["what"] for x in asks}
    lines = [{"text": f"{x['title']}{', ' + x['where'] if x['where'] else ''}", "nobody": False} for x in answers[:3]] + \
        ([{"text": f"and {len(answers) - 3} more", "nobody": False}] if len(answers) > 3 else [])
    about = "" if not asks else "To join your workspaces" if kinds == {"join"} else "Workspaces proposed for your domain" if kinds == {"domain"} else "About workspaces"
    return {"n": n, "what": f"request{'' if n == 1 else 's'} to answer", "url": (answers[0]["url"] if n == 1 else "/governance#todo") if answers else asks[0]["url"],
            "level": "warn", "lines": lines, "about": about}


async def _platform(user) -> dict | None:
    """The platform's own problems, for its admins: the lines of "Needs you" on the Status page (needs.box)."""
    from . import needs as nd, status
    if getattr(user, "kind", "") != "admin":
        return None
    try:
        rows = (await nd.box(user, await asyncio.wait_for(status.live(), 15)))["shown"]
    except Exception as e:                               # noqa: BLE001
        log.info("platform problems: %s", e)
        return None
    if not rows:
        return None
    n = len(rows)
    return {"n": n, "what": f"platform problem{'' if n == 1 else 's'}", "url": "/admin/status", "level": "bad" if any(r["level"] == "bad" for r in rows) else "warn",
            "lines": [{"text": r["title"], "nobody": False} for r in rows[:3]] + ([{"text": f"and {n - 3} more", "nobody": False}] if n > 3 else []), "about": ""}


async def _count_needs(user) -> list[dict]:
    from . import datagov, monitor, services as svc
    out = [x for x in (await _asks(user), await _platform(user)) if x]                # (somebody waits: first)
    firing = grouped(await all_alerts(user, state="firing"))        # (the lines the page shows behind the link)
    if firing:
        kinds = {k: sum(a["kind"] == k for a in firing) for k in KINDS}
        out.append({"n": len(firing), "what": f"alert{'' if len(firing) == 1 else 's'} firing", "url": "/alerts?state=firing", "level": "bad", "lines": _firing(firing),
                    "about": "Tables behind or failing their checks" if kinds["quality"] == len(firing) else
                    ", ".join(f"{n} {KINDS[k][0].lower() + KINDS[k][1:] if k != 'alert' else KINDS[k]}" for k, n in kinds.items() if n)})
    wss = {w["project-id"]: w["project-name"] for w in await svc.my_workspaces(user)}
    runs = await asyncio.to_thread(monitor.still_failing, wss)
    if runs["failing"]:
        out.append(_still_failing(runs, monitor.STILL))
    todo = datagov.todo_count(user)
    if todo:
        out.append({"n": todo, "what": f"table{'' if todo == 1 else 's'} need{'s' if todo == 1 else ''} you", "url": "/governance", "level": "warn", "about": "Your Data Governance to-do"})
    return out


async def needs(user) -> list[dict]:
    """What needs this person: firing alerts, what still fails, their governance to-do ([{n, what, about, url, level, lines}], without
    what there's none of). Alerts look at every workspace, so it's counted at most once a minute per person."""
    if (known := needs_known(user)) is not None:
        return known
    t = _working.get(user.sub)
    if t is None:
        t = _working[user.sub] = asyncio.create_task(_count_needs(user))
        t.add_done_callback(lambda _: _working.pop(user.sub, None))
    rows = await asyncio.shield(t)
    now = time.time()
    for k in [k for k, (at, _) in _needs.items() if now - at > NEEDS_TTL]:
        _needs.pop(k, None)
    _needs[user.sub] = (now, rows)
    return rows


async def streams(user) -> list[dict]:
    """Every eventstream of somebody's workspaces, with what listens to it (the counts come apart: they ask the broker)."""
    ws = [w for w in await mine(user) if rt.info(w["pid"]) is not None]

    async def one(w):
        try:
            names = await asyncio.wait_for(rt.topics(w["pid"]), 15)
        except Exception as e:                           # noqa: BLE001 — one workspace doesn't hide the others
            log.info("streams of %s: %s", w["pid"], e)
            return []
        rules = {}
        for r in streamrules.list_for(w["pid"]):
            rules.setdefault(r["stream"], []).append(r["name"])
        starts = {}
        for p in pl.list_for(w["pid"]):
            for t in p["settings"].get("triggers") or []:
                if t.get("kind") == "stream":
                    starts.setdefault(t["stream"], []).append(p["name"])
        return [{"pid": w["pid"], "workspace": w["name"], "name": t["short"], "url": f"/w/{w['pid']}/eventstreams/{t['short']}", "partitions": t["partitions"],
                 "alerts": rules.get(t["short"], []), "pipelines": starts.get(t["short"], [])} for t in names]
    return [s for rows in await asyncio.gather(*(one(w) for w in ws)) for s in rows]

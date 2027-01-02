"""Monitor (Fabric: Monitor hub): runs across a person's workspaces, with filters (status,
workspace, item type, time range, who started it, name), each failure's reason inline, rerun and
cancel; per-pipeline health; upcoming scheduled runs; active sessions (notebook kernels, running
SQL queries) with Stop; and a count of failures since the person last looked (the sidebar badge).

Runs come from three places: pipeline runs (runs.py; scheduled notebooks, mirrors, alerts and lake
view schedules are pipelines too), lake view refreshes people start (SQL, notebooks), and
Studio's background jobs (Load to table, Refresh all). Only the workspaces a person belongs to
(platform admins: all of them); one seen only through a shared table isn't theirs to watch."""
import datetime as dt
import json
import re
import time
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx

from . import config, db, jobs, nbstore, pipelines as pl, plainwhy, schedules, services as svc
from .auth import User

RANGES = {"24h": ("Last 24 hours", 86400), "7d": ("Last 7 days", 7 * 86400), "30d": ("Last 30 days", 30 * 86400)}
TYPES = {"pipeline": "Pipeline", "notebook": "Scheduled notebook", "mirror": "Mirror", "alert": "Alert",
         "lakeview": "Lake view refresh", "job": "Background job"}
STATUSES = {"failed": "Failed", "running": "Running", "success": "Succeeded", "canceled": "Canceled"}
LINE = 90                            # characters of a reason that surely show whole in its two lines
STILL = "still"                      # (of the Runs filter: only what still fails, still_failing)
_RUN_STATUS = {"SUCCESS": "success", "FAILURE": "failed", "CANCELED": "canceled", "CANCELING": "running",
            "QUEUED": "running", "NOT_STARTED": "running", "STARTING": "running", "STARTED": "running",
            "MANAGED": "running"}
WINDOW = RANGES["30d"][1]            # (Pipeline health, and a workspace's last run)
PAGE = 100                           # runs on a page of the list; the counts are of the whole period

SCHEMA = """
create table if not exists monitor_seen (sub text primary key, seen real);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def item_type(p: dict) -> str:
    kinds = [s.get("kind") for s in p.get("steps") or []]
    if pl.is_alert(p):
        return "alert"
    if kinds and all(k == "mirror" for k in kinds):
        return "mirror"
    if kinds == ["notebook"]:
        return "notebook"
    return "pipeline"


async def pipeline_runs(pid: str, since: float, limit=300) -> list[dict]:
    """A workspace's pipeline runs created since, newest first ({runId, status, creationTime, startTime, endTime, tags})."""
    from . import runs as rq
    out = [rq.summary(r) for r in rq.find(workspace_id=pid, since=since, limit=limit)]
    from . import approvals                               # (ended to wait for an answer: waiting, not failed)
    paused = approvals.paused_runs([r["runId"] for r in out if r["status"] == "FAILURE"])
    return [{**r, "status": paused[r["runId"]]} if r["runId"] in paused else r for r in out]


# every run of the period, from its three tables, as rows the database counts, filters and pages: kind, id, start, finish, status,
# trigger, who, workspace, item. :mine = the workspaces as a JSON list. A run that ended to wait for an answer isn't failed.
_TAG = "case when json_valid(r.tags) then json_extract(r.tags, '$.\"poldrix/{}\"') end"
_PIPELINE_RUNS = f"""
select 'pipeline' as kind, r.id as id, coalesce(r.started, r.created) as start, r.ended as finish,
  case r.status when 'SUCCESS' then 'success' when 'CANCELED' then 'canceled' when 'FAILURE' then coalesce(
      (select case when a.continued is null then 'waiting' when a.continued='canceled' then 'canceled' else 'continued' end
       from approvals a where a.paused_run=r.id and coalesce(a.continued, '') != 'unable' order by a.id desc limit 1), 'failed')
    else 'running' end as status,
  coalesce({_TAG.format('trigger')}, '') as trigger, coalesce({_TAG.format('by')}, '') as who, r.workspace_id as pid, r.pipeline_id as item,
  coalesce({_TAG.format('pipeline-name')}, '') as name
from runs r where r.workspace_id in (select value from json_each(:mine)) and r.created >= :since - 86400 and coalesce(r.started, r.created) >= :since"""
_ALL_RUNS = _PIPELINE_RUNS + """
union all
select 'lakeview', v.id, v.started, v.finished, case v.status when 'success' then 'success' else 'failed' end, v.trigger, v.who, l.project_id, null,
  'Refresh lake views (' || v.catalog || ')'
from lake_view_runs v join lakehouses l on l.catalog=v.catalog
where l.project_id in (select value from json_each(:mine)) and v.started >= :since and v.who not like 'service-account-%' and v.trigger != 'job'
union all
select 'job', j.id, j.started, j.finished, case when j.status in ('running', 'success') then j.status else 'failed' end, 'manual', j.who, j.project_id, null, j.title
from jobs j where j.project_id in (select value from json_each(:mine)) and j.started >= :since"""


def latest(pids, per: int = 1, pipeline_ids=None) -> dict[int, list[dict]]:
    """Each pipeline's last runs, newest first, in Monitor's words: {pipeline id: [{run_id, status, start, end}]}."""
    from . import approvals, runs as rq
    got = rq.latest(pids, per, pipeline_ids)
    paused = approvals.paused_runs([r["id"] for rs in got.values() for r in rs if r["status"] == "FAILURE"])
    out = {}
    for pipe, rs in got.items():
        out[pipe] = []
        for r in rs:
            raw = paused.get(r["id"], r["status"])
            out[pipe].append({"run_id": r["id"], "status": _RUN_STATUS.get(raw, raw.lower()), "start": r["started"] or r["created"], "end": r["ended"]})
    return out


def recent(wss: dict[str, str], limit: int = 8, per: int = 8) -> list[dict]:
    """What ran lately in these workspaces ({pid: name}), one row for each pipeline, lake view refresh or background job:
    its last run, and up to `per` last results (oldest first)."""
    names = {p["id"]: (p, pid) for pid in wss for p in pl.list_for(pid)}
    out = []
    for i, rs in latest(wss, per).items():
        p, pid = names[i] if i in names else (None, None)
        if p:
            out.append({"kind": "pipeline", "name": p["name"], "pid": pid, "url": f"/w/{pid}/pipelines/{i}/runs/{rs[0]['run_id']}", "results": rs})
    lhs = {r["catalog"]: r["project_id"] for r in db.q("select catalog, project_id from lakehouses") if r["project_id"] in wss}
    once: dict[tuple, dict] = {}
    if lhs:                                                # (started by people; scheduled ones are pipeline runs already)
        for r in db.q(f"select catalog, status, started, finished from lake_view_runs where catalog in ({','.join('?' * len(lhs))}) "
                      "and who not like 'service-account-%' and trigger != 'job' order by id desc limit 100", *lhs):
            pid = lhs[r["catalog"]]
            once.setdefault(("lakeview", pid, r["catalog"]), {"kind": "lakeview", "name": f"Refresh lake views ({r['catalog']})", "pid": pid,
                                                             "url": f"/w/{pid}/lh/{r['catalog']}?pane=lakeviews", "results": []})["results"].append(
                {"status": "success" if r["status"] == "success" else "failed", "start": r["started"], "end": r["finished"]})
    for j in jobs.recent(wss, 100):
        once.setdefault(("job", j["project_id"], j["title"]), {"kind": "job", "name": j["title"], "pid": j["project_id"], "url": j["url"], "results": []})["results"].append(
            {"status": {"running": "running", "success": "success"}.get(j["status"], "failed"), "start": j["started"], "end": j["finished"]})
    out += once.values()
    out.sort(key=lambda r: r["results"][0]["start"] or 0, reverse=True)
    return [{**r, "workspace": wss[r["pid"]], "last": r["results"][0], "results": r["results"][:per][::-1]} for r in out[:limit]]


def _named(sql: str, **args) -> list[dict]:
    with db.conn() as c:
        c.create_function("day", 1, _day, deterministic=True)
        return [dict(r) for r in c.execute(sql, args).fetchall()]


def _where(user: User, pipes: dict[int, dict], wss: dict[str, str], type_: str, by: str, q: str) -> tuple[str, dict]:
    """The Runs filters as SQL over _ALL_RUNS (all but the status)."""
    where, args = ["1"], {}
    if type_ in ("lakeview", "job"):
        where.append("kind=:kind")
        args["kind"] = type_
    elif type_:
        args["items"] = json.dumps([i for i, p in pipes.items() if item_type(p) == type_])
        args["known"] = json.dumps(list(pipes))
        where.append("kind='pipeline' and (item in (select value from json_each(:items))"
                     + (" or item is null or item not in (select value from json_each(:known)))" if type_ == "pipeline" else ")"))
    if by == "mine":
        where.append("who != '' and who in (:username, :sub)")
        args |= {"username": user.username, "sub": user.sub}
    elif by == "schedule":
        where.append("trigger='schedule'")
    q = q.strip().lower()
    if q:
        args["found"] = json.dumps([i for i, p in pipes.items() if q in p["name"].lower()])
        args["known"] = json.dumps(list(pipes))
        args["places"] = json.dumps([pid for pid, name in wss.items() if q in name.lower()])
        args["q"] = q
        where.append("(pid in (select value from json_each(:places)) or item in (select value from json_each(:found)) or "
                     "((item is null or item not in (select value from json_each(:known))) and instr(lower(name), :q) > 0))")
    return " and ".join(where), args


_WHAT = "kind || ' ' || pid || ' ' || coalesce(item, name)"       # (which pipeline, lake view refresh or background job a run is of)
# (the same for what still fails: a lakehouse maintained by hand makes last night's failure good)
_NIGHTLY = "name like 'Nightly maintenance (%)'"
_ITS = f"case when kind='job' and {_NIGHTLY} then 'job ' || pid || ' Maintain ' || substr(name, 22, length(name) - 22) else {_WHAT} end"
# runs that ended well or not, with that one's number of runs since (nth) and its last good one; not of a deleted pipeline
_DECIDED = f"""select *, {_ITS} what, row_number() over (partition by {_ITS} order by start desc, id desc) nth,
  max(case when status='success' then start end) over (partition by {_ITS}) ok_at
from ({_ALL_RUNS}) where status in ('success', 'failed') and (kind != 'pipeline' or item in (select id from pipelines))"""


def still_failing(wss: dict[str, str], days: int = 7) -> dict:
    """What fails now in these workspaces: {"failing": the pipelines, refreshes and jobs whose last run failed, in the last `days`, each
    its last run as Monitor shows it with `times` (failures in a row, of the last 30 days; `nights`: of the nightly maintenance) and `since`
    (when the first of them started), newest first; "recovered": {workspace: failed runs of the last `days` that a success followed}}. A run that still runs, waits or was
    canceled says nothing either way."""
    now = time.time()
    args = {"mine": json.dumps(list(wss)), "since": now - WINDOW, "from": now - days * 86400}
    # (what recovered comes on every row, and alone on one without a run where nothing fails: the runs are read once)
    got = _named(f"with d as materialized ({_DECIDED}), s as (select what, count(*) times, sum({_NIGHTLY}) nights, min(start) first from d "
                 "where status='failed' and (ok_at is null or start > ok_at) group by what) "
                 "select f.*, r.fine from (select json_group_object(pid, n) fine from (select pid, count(*) n from d where status='failed' and start >= :from "
                 "and start <= ok_at group by pid)) r left join (select d.*, s.times, s.nights, s.first from d join s on s.what=d.what "
                 "where nth=1 and status='failed' and start >= :from) f on 1 order by f.start desc, f.id desc", **args)
    fine = json.loads(got[0]["fine"])
    got = [r for r in got if r["id"] is not None]
    pipes = {p["id"]: p for pid in {r["pid"] for r in got} for p in pl.list_for(pid)}
    return {"failing": [{**row, "id": r["id"], "times": r["times"], "nights": r["nights"] or 0, "since": r["first"]} for r, row in zip(got, _rows(got, pipes, wss))], "recovered": fine}


FOLD = 2                             # so many good runs of one pipeline on one day share a line
# the list as lines: a line for the good runs of a pipeline, refresh or job on one day, where its newest one stands, with their n, first, last,
# took (the median) and bys ([[trigger, who], …]); every other run has its own. `before`: the runs of the lines above it
_LINES = f"""
with f as materialized (select *, case when status='success' then {_WHAT} || ' ' || day(start) else kind || ' ' || id end grp from ({_ALL_RUNS}) where {{where}}),
r as (select *, count(*) over (partition by grp) n, row_number() over (partition by grp order by start desc, id desc) nth,
  row_number() over (partition by grp order by finish - start) slow from f),
g as (select grp, min(start) first, max(start) last, max(case when slow = (n + 1) / 2 then finish - start end) took, json_group_array(distinct json_array(trigger, who)) bys from r group by grp)
select r.*, g.first, g.last, g.took, g.bys, sum(n) over (order by start desc, id desc rows unbounded preceding) - n before from r join g on g.grp=r.grp where nth=1"""


def _day(t) -> str:
    """The day of a run, in the platform's time zone (as the page writes its time)."""
    return dt.datetime.fromtimestamp(float(t or 0), ZoneInfo(schedules.TZ)).strftime("%Y-%m-%d")


def runs(user: User, wss: dict[str, str], status="", ws="", type_="", range_="7d", by="", q="", page: int = 0, size: int = PAGE, fold: bool = False,
         one: dict | None = None) -> dict:
    """The runs of these workspaces ({pid: name}) in a period, newest first, one page of them:
    {rows, counts ({status: n} of the whole period, whatever the status filter), all, total (with the status filter), page, pages, from, to}.
    status "still": only the last run of what still fails (still_failing). All numbers count runs.
    fold: FOLD or more good runs of one pipeline on one day are one row, its newest run with fold: {n, first, last, took, bys}; a page has
    `size` such rows then (from, to: runs still, as the lines before and on this page hold them). one: only the runs of one fold ({kind, pid, item, name, first, last}), not folded."""
    mine = {ws: wss[ws]} if ws in wss else {} if ws else wss
    pipes = {p["id"]: p for pid in mine for p in pl.list_for(pid)}
    where, args = _where(user, pipes, mine, type_, by, q)
    args |= {"mine": json.dumps(list(mine)), "since": time.time() - RANGES.get(range_, RANGES["7d"])[1]}
    per = {r["status"]: r["n"] for r in _named(f"select status, count(*) n from ({_ALL_RUNS}) where {where} group by status", **args)}
    wanted = [s for s in (status or "").split(",") if s in STATUSES]       # several at once: "failed,running"
    total = sum(n for s, n in per.items() if not wanted or s in wanted)
    if status == STILL:
        args["still"] = json.dumps([f"{r['kind']} {r['id']}" for r in still_failing(mine, RANGES.get(range_, RANGES["7d"])[1] // 86400)["failing"]])
        where += " and kind || ' ' || id in (select value from json_each(:still))"
        total = _named(f"select count(*) n from ({_ALL_RUNS}) where {where}", **args)[0]["n"]
    if wanted:
        where += " and status in (select value from json_each(:wanted))"
        args["wanted"] = json.dumps(wanted)
    if one:
        where += (" and status='success' and kind=:o_kind and pid=:o_pid and start between :o_first and :o_last and "
                  + ("item=:o_item" if one.get("item") else "item is null and name=:o_name"))
        args |= {f"o_{k}": v for k, v in one.items()}
        total = _named(f"select count(*) n from ({_ALL_RUNS}) where {where}", **args)[0]["n"]
    out = {"counts": {s: per.get(s, 0) for s in STATUSES}, "all": sum(per.values()), "total": total}
    if fold:
        lines = _LINES.format(where=where)
        ask = f"select *, count(*) over () lines from ({lines}) order by start desc, id desc limit :size offset :skip"
        page = max(0, int(page))
        got = _named(ask, **args, size=size, skip=page * size)
        if page and not got:                               # (past the end: the last page)
            n = _named(f"select count(*) n from ({lines})", **args)[0]["n"]
            page = max(0, (n - 1) // size)
            got = _named(ask, **args, size=size, skip=page * size)
        rows = [{**row, "fold": {"n": r["n"], "first": r["first"], "last": r["last"], "took": r["took"], "bys": [{"trigger": t, "by": w} for t, w in json.loads(r["bys"])],
                                 "item": r["item"] or "", "name": r["name"] if not r["item"] else ""} if r["n"] >= FOLD else None} for r, row in zip(got, _rows(got, pipes, mine))]
        return {**out, "rows": rows, "page": page, "pages": ((got[0]["lines"] - 1) // size + 1) if got else 0, "from": got[0]["before"] + 1 if got else 0,
                "to": got[-1]["before"] + got[-1]["n"] if got else 0}
    page = max(0, min(int(page), max(0, (total - 1) // size)))
    got = _named(f"select * from ({_ALL_RUNS}) where {where} order by start desc, id desc limit :size offset :skip", **args, size=size, skip=page * size)
    return {**out, "rows": _rows(got, pipes, mine), "page": page, "pages": (total - 1) // size + 1, "from": page * size + 1 if got else 0, "to": page * size + len(got)}


def _rows(got: list[dict], pipes: dict[int, dict], wss: dict[str, str]) -> list[dict]:
    """What the page shows of each: its item's name and link, and why a refresh or job failed."""
    def full(table, kind):
        ids = [r["id"] for r in got if r["kind"] == kind]
        return {x["id"]: x for x in _named(f"select * from {table} where id in (select value from json_each(:ids))", ids=json.dumps(ids))} if ids else {}
    views, work = full("lake_view_runs", "lakeview"), full("jobs", "job")
    out = []
    for r in got:
        row = {"kind": r["kind"], "type": r["kind"], "name": r["name"], "url": None, "pid": r["pid"], "workspace": wss.get(r["pid"], ""), "status": r["status"],
               "start": r["start"], "end": r["finish"], "trigger": r["trigger"], "by": r["who"], "pipeline_id": None, "run_id": None, "message": ""}
        if r["kind"] == "pipeline":
            p = pipes.get(r["item"])
            row |= {"type": item_type(p) if p else "pipeline", "name": p["name"] if p else r["name"] or "(deleted pipeline)", "pipeline_id": r["item"],
                    "url": f"/w/{r['pid']}/pipelines/{r['item']}/runs/{r['id']}" if p else None, "exists": p is not None, "run_id": r["id"]}
        elif r["kind"] == "lakeview" and (v := views.get(r["id"])):
            row |= {"url": f"/w/{r['pid']}/lh/{v['catalog']}?pane=lakeviews", "explain": f"lakeview/{r['id']}",
                    "message": _refresh_errors(v) if r["status"] == "failed" else ""}
        elif j := work.get(r["id"]):
            row |= {"url": j["url"], "message": plainwhy.whole(j["message"]) if r["status"] == "failed" else "", "explain": f"job/{r['id']}"}
        out.append(row)
    return out


def how_long(r: dict) -> str:
    """How often one of still_failing failed, in words; "" for once."""
    if r.get("nights", 0) > 1:                                    # (at most one a night)
        return f"{r['nights']} nights in a row"
    return f"{r['times']} times in a row" if r["times"] > 1 else ""


def maintained(r: dict) -> str:
    """The lakehouse whose maintenance this run is (all of it), "" for another run."""
    m = re.fullmatch(r"Nightly maintenance \((\w+)\)|Maintain (\w+)", r["name"]) if r["kind"] == "job" else None
    return (m[1] or m[2]) if m else ""


def failing_now(wss: dict[str, str], days: int = 7, writable: set[str] | None = None) -> list[dict]:
    """What still fails (still_failing), each with why in a line, in plain words where Studio knows it (plainwhy), and `full`: the whole
    message, when the line isn't all of it. writable: the workspaces whose runs' whole errors the person may read (they may quote
    rows: pl.sees_outputs); of a pipeline run elsewhere they get the summary. None: all of them."""
    out = still_failing(wss, days)["failing"]
    ids = [r["run_id"] for r in out if r["kind"] == "pipeline"]
    errors = {r["id"]: r["error"] for r in _named("select id, error from runs where id in (select value from json_each(:ids))", ids=json.dumps(ids))} if ids else {}
    for r in out:
        text = pl.readable(errors.get(r["run_id"]) or "") if r["kind"] == "pipeline" else r["message"]
        line = plainwhy.step(text) if r["kind"] == "pipeline" else next((ln.strip() for ln in text.splitlines() if ln.strip()), "")
        r["maintain"] = maintained(r)
        r["why"] = plainwhy.cut(plainwhy.plain(line), 299)
        if r["kind"] == "pipeline" and writable is not None and r["pid"] not in writable:
            r["why"], r["full"] = pl.error_summary(r["run_id"]), ""
            continue
        r["full"] = text.strip() if r["why"] != text.strip() or len(r["why"]) > LINE else ""
    return out


def _refresh_errors(v: dict) -> str:
    try:
        return "; ".join(f"{d.get('name', '')}: {d.get('message', '')}" for d in json.loads(v["detail"] or "[]")
                         if d.get("status") not in ("success", "skipped") and d.get("message"))[:800]
    except (ValueError, AttributeError):
        return ""


def counted(pids, since: float) -> dict[str, dict]:
    """{pid: {"n": its runs, "failed", "secs": how long they took}} since then: every kind of run Monitor lists, counted as it does
    (also for All workspaces and Capacity)."""
    return {r["pid"]: {"n": r["n"], "failed": r["bad"], "secs": r["secs"] or 0.0} for r in _named(
        f"select pid, count(*) n, sum(status='failed') bad, sum(max(finish - start, 0)) secs from ({_ALL_RUNS}) group by pid", mine=json.dumps(list(pids)), since=since)}


def per_workspace(wss: dict[str, str], days: int = 7) -> dict[str, dict]:
    """{pid: {"last": its newest run of the last 30 days (None), "failed": how many failed in the last `days`, "still": how many of its
    pipelines and jobs still fail (still_failing)}}, for the lists of workspaces."""
    out = {pid: {"last": None, "failed": 0, "still": 0} for pid in wss}
    for r in still_failing(wss, days)["failing"]:
        out[r["pid"]]["still"] += 1
    now, args = time.time(), {"mine": json.dumps(list(wss))}
    for pid, r in counted(wss, now - days * 86400).items():
        out[pid]["failed"] = r["failed"]
    newest = _named(f"select * from (select *, row_number() over (partition by pid order by start desc) nth from ({_ALL_RUNS})) where nth=1", **args, since=now - WINDOW)
    pipes = {p["id"]: p for pid in {r["pid"] for r in newest} for p in pl.list_for(pid)}
    for row in _rows(newest, pipes, wss):
        out[row["pid"]]["last"] = row
    return out


def health(wss: dict[str, str], ws: str = "") -> list[dict]:
    """One row per pipeline: last 10 runs (oldest → newest), and over all its runs of the last 30 days the success rate, typical
    duration and last failure; schedule and next run."""
    mine = {pid: name for pid, name in wss.items() if not ws or pid == ws}
    args = {"mine": json.dumps(list(mine)), "since": time.time() - WINDOW}
    totals = {r["item"]: r for r in _named(f"select item, count(*) n, sum(status='success') good, sum(status='failed') bad from ({_PIPELINE_RUNS}) group by item", **args)}
    newest, failed, typical = {}, {}, {}
    for r in _named(f"select * from (select *, row_number() over (partition by item order by start desc, id desc) nth from ({_PIPELINE_RUNS})) where nth <= 10 order by nth", **args):
        newest.setdefault(r["item"], []).append(r)
    for r in _named(f"select * from (select *, row_number() over (partition by item order by start desc) nth from ({_PIPELINE_RUNS}) where status='failed') where nth=1", **args):
        failed[r["item"]] = r
    for r in _named(f"select item, avg(took) took from (select item, finish - start took, row_number() over (partition by item order by finish - start) nth, "
                    f"count(*) over (partition by item) n from ({_PIPELINE_RUNS}) where status='success' and finish is not null) where nth in ((n + 1) / 2, (n + 2) / 2) group by item", **args):
        typical[r["item"]] = r["took"]                     # (the median)
    out = []
    for pid, name in mine.items():
        pipes = {p["id"]: p for p in pl.list_for(pid)}
        for i, p in pipes.items():
            t = totals.get(i) or {"n": 0, "good": 0, "bad": 0}
            done, rs = t["good"] + t["bad"], _rows(newest.get(i, []), pipes, mine)
            nxt = sorted(x for e in pl.schedules_of(p) for x in schedules.next_of(e, 1))
            out.append({"pid": pid, "workspace": name, "pipeline_id": i, "name": p["name"],
                        "type": item_type(p), "url": f"/w/{pid}/pipelines/{i}",
                        "recent": list(reversed(rs)), "runs": t["n"],
                        "rate": round(100 * t["good"] / done) if done else None,
                        "typical": typical.get(i),
                        "last_failure": _rows([failed[i]], pipes, mine)[0] if i in failed else None,
                        "last": rs[0] if rs else None,
                        "schedule": " · ".join(pl.trigger_lines(p)),
                        "next": nxt[0].timestamp() if nxt else None})
    # the ones needing attention first: failing most recently, then least reliable, then by name
    out.sort(key=lambda h: (h["last"] is None or h["last"]["status"] != "failed",
                            h["rate"] if h["rate"] is not None else 101, h["name"].lower()))
    return out


def upcoming(wss: dict[str, str], ws: str = "", n_each: int = 3, horizon: int = 7 * 86400) -> list[dict]:
    """Scheduled runs in the next week, soonest first (each pipeline's next few)."""
    end = time.time() + horizon
    out = []
    for pid, name in wss.items():
        if ws and pid != ws:
            continue
        for p in pl.list_for(pid):
            times = sorted((t, i) for i, e in enumerate(pl.schedules_of(p)) for t in schedules.next_of(e, n_each))
            for t, i in times[:n_each]:
                if t.timestamp() <= end:
                    out.append({"at": t.timestamp(), "pid": pid, "workspace": name, "pipeline_id": p["id"],
                                "name": p["name"], "type": item_type(p), "url": f"/w/{pid}/pipelines/{p['id']}",
                                "schedule": schedules.describe_entry(pl.schedules_of(p)[i])})
    return sorted(out, key=lambda u: u["at"])


async def run_error(run_id: str) -> list[str]:
    """Why a pipeline run failed: its error lines (the last few)."""
    try:
        ev = await pl.run_events(run_id)
    except Exception:
        return []
    errs = [e["message"] for e in ev if e.get("level") == "ERROR" and e.get("message")
            and not e["message"].startswith(("Execution of step", "Execution of run"))]   # (older runs' engine wrappers)
    seen, out = set(), []
    for m in reversed(errs):
        if m not in seen:
            seen.add(m)
            out.append(m[:800])
        if len(out) == 3:
            break
    return list(reversed(out))


# ── failures since the person last looked (the sidebar badge) ──────────────
_badge: dict[str, tuple[float, int]] = {}
BADGE_TTL = 60


def seen(user: User) -> float:
    rows = db.q("select seen from monitor_seen where sub=?", user.sub)
    return rows[0]["seen"] if rows else time.time() - 86400


def mark_seen(user: User):
    db.x("insert or replace into monitor_seen values (?,?)", user.sub, time.time())
    _badge.pop(user.sub, None)


async def unseen_failures(user: User, wss: dict[str, str]) -> int:
    """Failed runs in these workspaces since the person last opened Monitor (at most a week back); cached a minute."""
    hit = _badge.get(user.sub)
    if hit and time.time() - hit[0] < BADGE_TTL:
        return hit[1]
    since = max(seen(user), time.time() - 7 * 86400)
    n = 0
    try:
        from . import approvals, runs as rq
        got = [r for r in rq.find(statuses=["FAILURE"], ended_since=since, limit=1000) if r["workspace_id"] in wss]
        waiting = approvals.paused_runs([r["id"] for r in got])             # (paused for an answer: not failed)
        n += sum(r["id"] not in waiting for r in got)
    except Exception:
        pass
    lhs = [r["catalog"] for r in db.q("select catalog, project_id from lakehouses") if r["project_id"] in wss]
    if lhs:
        marks = ",".join("?" * len(lhs))
        n += db.q(f"select count(*) n from lake_view_runs where catalog in ({marks}) and status != 'success' "
                  f"and finished >= ? and who not like 'service-account-%' and trigger != 'job'", *lhs, since)[0]["n"]
    if wss:
        marks = ",".join("?" * len(wss))
        n += db.q(f"select count(*) n from jobs where project_id in ({marks}) and status in ('failed', 'interrupted') "
                  f"and finished >= ?", *wss, since)[0]["n"]
    _badge[user.sub] = (time.time(), n)
    return n


# ── active sessions ─────────────────────────────────────────────────────────
def _ts(iso):
    import datetime as dt
    try:
        return dt.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
    except (AttributeError, ValueError):
        return None


def _abs(base: str) -> str:
    """A person's server URL as the hub gives it: absolute with user subdomains, else a path."""
    return config.HUB_PROXY.rstrip("/") + base if base.startswith("/") else base


async def kernels(user: User, wss_all: list[dict]) -> list[dict]:
    """Running notebook kernels: the person's own; a platform admin's view has everyone's."""
    folders = {v: k for k, v in nbstore.folder_names(wss_all).items()}      # folder -> pid
    names = {w["project-id"]: w["project-name"] for w in wss_all}
    if user.kind == "admin":
        r = await svc.hub("GET", "/users", params={"state": "active"})
        people = [(u["name"], (u.get("servers") or {}).get("", {}).get("url") or u.get("server"))
                  for u in (r.json() if r.status_code == 200 else [])]
    else:
        r = await svc.hub("GET", f"/users/{quote(user.username, safe='')}")
        people = [(user.username, r.json().get("server") if r.status_code == 200 else None)]
    out = []
    async with httpx.AsyncClient(timeout=15) as c:
        for who, base in people:
            if not base:
                continue
            base = _abs(base)
            h = await svc.server_headers(who)
            if not h:
                continue
            try:
                s = await c.get(f"{base}api/sessions", headers=h)
            except httpx.HTTPError:
                continue
            if s.status_code != 200:
                continue
            for sess in s.json():
                k = sess.get("kernel") or {}
                path = sess.get("path") or ""
                parts = path.split("/")
                pid = folders.get(parts[1]) if len(parts) == 3 and parts[0] == "shared" else None
                out.append({"who": who, "id": sess.get("id"), "path": path, "name": parts[-1].removesuffix(".ipynb"),
                            "pid": pid, "workspace": names.get(pid, ""),
                            "url": f"/w/{pid}/nb/{parts[-1]}" if pid else None,
                            "state": k.get("execution_state", "?"), "last_activity": _ts(k.get("last_activity")),
                            "connections": k.get("connections", 0), "mine": who == user.username})
    return out


SESSION_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


async def stop_kernel(user: User, who: str, session_id: str) -> str:
    """Stop one notebook session of a person's server. The id must be one of that server's own
    sessions (a UUID it lists right now): it goes into a URL sent with Studio's hub token, so
    anything else (e.g. "../../hub/api/users/x") could reach the hub's admin API."""
    if who != user.username and user.kind != "admin":
        raise svc.Forbidden("You can only stop your own notebooks.")
    if not SESSION_ID.match(session_id or ""):
        raise svc.ApiError("That isn't a notebook session.")
    r = await svc.hub("GET", f"/users/{quote(who, safe='')}")
    base = (r.json().get("server") if r.status_code == 200 else None) or ""
    if not base:
        return "none"
    base = _abs(base)
    h = await svc.server_headers(who)
    if not h:
        return "none"
    async with httpx.AsyncClient(timeout=20) as c:
        listed = await c.get(f"{base}api/sessions", headers=h)
        if listed.status_code != 200 or not any(x.get("id") == session_id for x in listed.json()):
            return "none"
        d = await c.delete(f"{base}api/sessions/{quote(session_id, safe='')}", headers=h)
    return "stopped" if d.status_code in (200, 204) else "none"


async def queries(user: User) -> list[dict]:
    """The person's queries running in the SQL engine (Trino shows each person only their own)."""
    try:
        cols, rows = await svc.run_sql(user, "SELECT query_id, state, query, created, source FROM system.runtime.queries "
                                             "WHERE state NOT IN ('FINISHED', 'FAILED') ORDER BY created", limit=200)
    except svc.ApiError:
        return []
    out = []
    for qid, state, text, created, source in rows:
        if "system.runtime.queries" in (text or ""):
            continue                                     # this very listing
        out.append({"id": qid, "state": state, "sql": " ".join((text or "").split())[:300],
                    "created": created.timestamp() if hasattr(created, "timestamp") else None, "source": source})
    return out


async def kill_query(user: User, query_id: str):
    """Cancel one of the person's queries (Trino checks it's theirs: it runs with their token)."""
    import re
    if not re.fullmatch(r"\d{8}_\d{6}_\d{5}_[a-z0-9]{5}", query_id):
        raise svc.ApiError("Not a query id.")
    async with httpx.AsyncClient(timeout=15) as c:
        r = await c.delete(f"https://{config.TRINO_HOST}/v1/query/{query_id}",
                           headers={"Authorization": f"Bearer {user.token}"})
    if r.status_code not in (200, 204):
        raise svc.ApiError(f"The SQL engine refused to stop it ({r.status_code}).")

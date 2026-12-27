"""Capacity over time, for platform admins (Fabric: the capacity metrics app).

* Every minute: the host's and containers' CPU and memory (sysmon, as on the Status page), kept as
  5-minute averages and peaks for a week and hourly ones for KEEP_DAYS.
* Once a day (and after a start): storage per lakehouse (everything under its prefix: tables with
  their history and dropped ones, and Files).
* Once a day too: what fills the disk, by kind, from sysmon's figures (Docker's own, the backup's size, the filesystem).
* SQL time comes from query insights and pipeline time from finished runs, which are noted hourly.
Containers are shared by workspaces, so memory is per service; what workspaces use is their SQL's CPU
time, their runs' duration and their storage."""
import asyncio
import datetime as dt
import logging
import time

from . import db, objstore

log = logging.getLogger("studio.capacity")
KEEP_DAYS, FINE_DAYS, FINE, COARSE = 90, 8, 300, 3600
SCHEMA = """
create table if not exists cap_samples (step integer, at integer, key text, n integer, cpu real, cpu_max real, mem real, mem_max real,
  primary key (step, key, at));
create table if not exists cap_range (sub text primary key, value text);
create table if not exists cap_storage (day text, catalog text, project_id text, bytes integer, files integer, primary key (day, catalog));
create table if not exists cap_disk (day text, kind text, bytes integer, primary key (day, kind));
create table if not exists cap_runs (run_id text primary key, project_id text, pipeline_id integer, name text, start real, secs real, ok integer);
create index if not exists ix_cap_runs_start on cap_runs(start);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


# ── sampling ──────────────────────────────────────────────────────────────
def note(key: str, cpu: float | None, mem: float | None, now: float):
    """One reading into its 5-minute and hourly averages."""
    if cpu is None and mem is None:
        return
    cpu, mem = cpu or 0.0, mem or 0.0
    with db.conn() as c:
        for step in (FINE, COARSE):
            at = int(now // step * step)
            c.execute("insert into cap_samples values (?,?,?,1,?,?,?,?) on conflict(step, key, at) do update set "
                      "cpu=(cpu*n+excluded.cpu)/(n+1), mem=(mem*n+excluded.mem)/(n+1), n=n+1, "
                      "cpu_max=max(cpu_max, excluded.cpu_max), mem_max=max(mem_max, excluded.mem_max)", (step, at, key, cpu, cpu, mem, mem))


def readings(host: dict, containers: list[dict]) -> dict[str, tuple[float | None, float | None]]:
    """{key: (CPU in % of one core, memory)} of the host (% of all cores), each service, each person's
    notebook server, and pipeline runs together."""
    from . import status as st
    out = {"host": ((host.get("cpu") or {}).get("pct"), (host.get("mem") or {}).get("used"))}
    for fs in (host.get("fs") or [])[:1]:
        out["disk"] = (None, fs.get("used"))
    sums: dict[str, list] = {}
    for c in containers:
        if c.get("state") != "running":
            continue
        g = st.group_of(c)
        key = f"notebook:{st.nb_user(c['name'])}" if c["name"].startswith("poldrix-nb-") else "runs" if g == "pipelines" and \
            (c.get("labels") or {}).get("poldrix.role") == "pipeline-run" else \
            f"service:{(c.get('labels') or {}).get('com.docker.compose.service') or c['name']}"
        if g == "tests":
            continue
        s = sums.setdefault(key, [0.0, 0.0])
        s[0] += c.get("cpu") or 0
        s[1] += c.get("mem") or 0
    sums.setdefault("runs", [0.0, 0.0])
    return {**out, **{k: (v[0], v[1]) for k, v in sums.items()}}


async def sample(now: float | None = None):
    from . import status as st
    host, ctrs = await asyncio.gather(st.collector("/v1/host"), st.collector("/v1/containers"))
    now = now or time.time()
    for k, (cpu, mem) in readings(host, ctrs.get("containers") or []).items():
        note(k, cpu, mem, now)


async def storage(day: str):
    """Each lakehouse's bytes today."""
    for r in db.q("select catalog, project_id, warehouse_name from lakehouses"):
        files = await objstore.walk(f"ws/{r['project_id']}/{r['warehouse_name']}/", deep=True, limit=2_000_000)
        db.x("insert or replace into cap_storage values (?,?,?,?,?)", day, r["catalog"], r["project_id"], sum(f["size"] for f in files), len(files))


# what fills the disk Docker is on: kind -> (what it's called, the stack's volumes that are it)
KINDS = {"images": ("Container images", ()), "cache": ("Build cache", ()), "objects": ("Lakehouse files", ("seaweed-",)),
         "databases": ("Databases and streams", ("poldrix-db", "sqldb-data", "studio-data", "kafka-data", "risingwave-data", "openmetadata-opensearch")),
         "volumes": ("Notebooks and other volumes", ()), "backups": ("Backups on this server", ()), "other": ("System, logs and other", ())}
UNUSED = "images_unused"                  # (part of "images": what no container uses, and no used image shares)
DF_WAIT = 130                             # seconds: Docker adds up every volume


def disk_kinds(host: dict, df: dict) -> dict[str, int]:
    """{kind: bytes} of the filesystem Docker is on, from sysmon's answers; what no kind explains is "other". {}: can't be told."""
    fs = next((f for f in host.get("fs") or [] if "/var/lib/docker" in f["paths"]), None)
    if not fs or "images" not in df:
        return {}
    out = {"images": df["images"]["size"], "cache": df["build_cache"], "objects": 0, "databases": 0, "volumes": df.get("volumes_other") or 0}
    for v in df["volumes"]:
        name = v["name"].split("_", 1)[-1]
        out[next((k for k, (_, starts) in KINDS.items() if starts and name.startswith(starts)), "volumes")] += v["size"]
    if "/var/backups/poldrix" in fs["paths"] and host.get("backup_size"):
        out["backups"] = host["backup_size"]
    out["other"] = max(0, fs["used"] - sum(out.values()))
    if "unused_own" in df["images"]:
        out[UNUSED] = df["images"]["unused_own"]
    return {k: int(v) for k, v in out.items()}


async def disk(day: str):
    """What fills the disk today; an answer that says nothing is an error, so it's asked again later."""
    from . import status as st
    df = await st.collector("/v1/docker-df", DF_WAIT)
    got = disk_kinds(await st.collector("/v1/host"), df)
    if not got:
        raise RuntimeError("no disk figures")
    with db.conn() as c:
        c.execute("delete from cap_disk where day=?", (day,))
        c.executemany("insert into cap_disk values (?,?,?)", [(day, k, v) for k, v in got.items()])


async def runs(since: float):
    """Finished runs, with their duration."""
    from . import runs as rq
    names = {r["id"]: r["name"] for r in db.q("select id, name from pipelines")}
    for r in rq.find(statuses=rq.ENDED, ended_since=since, limit=100_000):
        if not r["started"] or not r["ended"] or not r["workspace_id"]:
            continue
        pid = int(r["pipeline_id"] or 0)
        db.x("insert or ignore into cap_runs values (?,?,?,?,?,?,?)", r["id"], r["workspace_id"], pid,
             names.get(pid) or r["tags"].get("poldrix/pipeline-name") or str(pid), r["started"], r["ended"] - r["started"], int(r["status"] == "SUCCESS"))


def prune(now: float | None = None):
    now = now or time.time()
    db.x("delete from cap_samples where step=? and at < ?", FINE, now - FINE_DAYS * 86400)
    db.x("delete from cap_samples where at < ?", now - KEEP_DAYS * 86400)
    db.x("delete from cap_runs where start < ?", now - KEEP_DAYS * 86400)
    db.x("delete from cap_disk where day < ?", dt.date.fromtimestamp(now - KEEP_DAYS * 86400).isoformat())
    db.x("delete from cap_storage where day < ?", dt.date.fromtimestamp(now - KEEP_DAYS * 86400).isoformat())


async def loop():
    n, stored, measured, again = 0, "", "", 0           # (again: the round the disk is asked about next, after a failure)
    await asyncio.sleep(20)
    while True:
        jobs = [("sample", sample())]
        if n % 60 == 0:
            newest = db.q("select max(start) m from cap_runs")[0]["m"]
            jobs.append(("runs", runs(newest - 86400 if newest else time.time() - KEEP_DAYS * 86400)))
        day = dt.date.today().isoformat()
        if day != stored:
            jobs.append(("storage", storage(day)))
        if day != measured and n >= again:
            jobs.append(("disk", disk(day)))
        for what, job in jobs:
            try:
                await job
                if what == "storage":
                    stored = day
                    prune()
                if what == "disk":
                    measured = day
            except Exception as e:                        # noqa: BLE001
                if what == "disk":
                    again = n + 60
                log.info("capacity %s: %s", what, e)
        n += 1
        await asyncio.sleep(60)


# ── reading ───────────────────────────────────────────────────────────────
RANGES = {"1d": ("24 hours", 1), "7d": ("7 days", 7), "30d": ("30 days", 30), "90d": ("90 days", 90)}


def series(key: str, days: int, now: float | None = None) -> list[dict]:
    now = now or time.time()
    step = FINE if days <= 1 else COARSE
    return db.q("select at, cpu, cpu_max, mem, mem_max from cap_samples where step=? and key=? and at>=? order by at", step, key, now - days * 86400)


def chosen(sub: str, asked: str = "") -> str:
    """The time somebody looks at: what they ask for now (kept for next time, for them only), else what they asked for last."""
    if asked in RANGES:
        db.x("insert or replace into cap_range values (?,?)", sub, asked)
        return asked
    kept = db.q("select value from cap_range where sub=?", sub)
    return kept[0]["value"] if kept and kept[0]["value"] in RANGES else "7d"


def chart(rows: list[dict], field: str, top: float | None = None, scale: float = 1.0, width: int = 600, height: int = 120) -> dict:
    """A line as SVG, broken where readings are missing, with its points for the pointer."""
    pts = [(r["at"], (r[field] or 0) * scale) for r in rows]
    if len(pts) < 2:
        return {}
    top = top or max(v for _, v in pts) * 1.1 or 1.0
    t0, t1 = pts[0][0], pts[-1][0]
    gap = 3 * max(1, sorted(b[0] - a[0] for a, b in zip(pts, pts[1:]))[len(pts) // 2 - 1 if len(pts) > 2 else 0])
    x = lambda t: (t - t0) / max(1, t1 - t0) * width                      # noqa: E731
    y = lambda v: height - min(v, top) / top * (height - 4) - 2           # noqa: E731
    path, last = "", None
    for t, v in pts:
        path += f"{'M' if last is None or t - last > gap else 'L'}{x(t):.1f},{y(v):.1f}"
        last = t
    return {"path": path, "w": width, "h": height, "top": top, "from": t0, "to": t1, "now": pts[-1][1], "max": max(v for _, v in pts),
            "avg": sum(v for _, v in pts) / len(pts), "points": [[t, round(v, 2), round(x(t), 1), round(y(v), 1)] for t, v in pts]}


def services(days: int, now: float | None = None) -> list[dict]:
    """What each service, notebook server and the runs used, by average memory."""
    now = now or time.time()
    out = db.q("select key, sum(cpu*n)/sum(n) cpu, max(cpu_max) cpu_max, sum(mem*n)/sum(n) mem, max(mem_max) mem_max from cap_samples "
               "where step=? and at>=? and key not in ('host', 'disk') group by key order by mem desc", COARSE, now - days * 86400)
    for r in out:
        kind, _, name = r["key"].partition(":")
        r["kind"], r["name"] = {"service": "service", "notebook": "notebook server", "runs": "pipeline runs"}[kind], name or "Pipeline runs"
    return out


def growth(rows: list[dict], total: float | None, free: float | None = None) -> dict | None:
    """What the disk has free now and how much it grew between the first and the last reading; `short` when that's more than is free;
    `full`: when it's full at this pace ("5 weeks"), None when it didn't grow, with under 3 days of readings or over a year away."""
    if not rows or not total:
        return None
    left = free if free is not None else max(0, total - (rows[-1]["mem"] or 0))
    secs = rows[-1]["at"] - rows[0]["at"]
    grew = (rows[-1]["mem"] or 0) - (rows[0]["mem"] or 0)
    n, unit = (round(secs / 86400), "day") if secs >= 86400 else (round(secs / 3600), "hour")
    return {"free": left, "total": total, "grew": grew if n else None, "over": f"{n} {unit}{'s' if n != 1 else ''}", "short": grew > left,
            "full": _ahead(left / (grew / secs)) if grew > 0 and secs >= FULL_AFTER * 86400 else None}


FULL_AFTER = 3                         # days of readings before the page says when the disk is full


def _ahead(secs: float) -> str | None:
    """About how long: days for two weeks, weeks for two months, then months; None when it's over a year."""
    days = secs / 86400
    if days > 365:
        return None
    n, unit = (days, "day") if days < 14 else (days / 7, "week") if days < 61 else (days / 30.4, "month")
    n = max(1, round(n))
    return f"{n} {unit}{'s' if n != 1 else ''}"


def fills(days: int, now: float | None = None) -> dict | None:
    """What fills the disk, as last measured, with how much each kind grew since the first measurement in this time (`over`; None
    with one only): the biggest first, the rest last; `most`: the kind that grew most. None: not measured yet."""
    since = dt.date.fromtimestamp((now or time.time()) - days * 86400).isoformat()
    last = db.q("select max(day) d from cap_disk")[0]["d"]
    if not last:
        return None
    first = db.q("select min(day) d from cap_disk where day >= ?", since)[0]["d"] or last
    of = lambda day: {r["kind"]: r["bytes"] for r in db.q("select kind, bytes from cap_disk where day=?", day)}        # noqa: E731
    now_, before = of(last), of(first) if first < last else {}
    rows = [{"kind": k, "name": KINDS[k][0], "bytes": b, "grew": b - before[k] if k in before else None} for k, b in now_.items() if k in KINDS and b]
    rows.sort(key=lambda r: (r["kind"] == "other", -r["bytes"]))
    most = max((r for r in rows if (r["grew"] or 0) > 0), key=lambda r: r["grew"], default=None)
    n = (dt.date.fromisoformat(last) - dt.date.fromisoformat(first)).days
    return {"day": last, "rows": rows, "over": f"{n} day{'s' if n != 1 else ''}" if n else None, "most": most["kind"] if most else None, "unused": now_.get(UNUSED)}


def workspaces(days: int, names: dict[str, str], now: float | None = None, tests: bool = True, deleted: set[str] = frozenset(), known: bool = True) -> list[dict]:
    """names: every live workspace's. One that isn't there counts as deleted when the names could be read (known), or when it's in
    the recycle bin (deleted); otherwise it stands on its own line, without a name."""
    now = now or time.time()
    since = now - days * 86400
    out: dict[str, dict] = {}
    row = lambda pid: out.setdefault(pid, {"pid": pid, "name": names.get(pid) or f"Workspace …{pid[-8:]}", "bytes": 0, "before": None, "sql": 0.0, "queries": 0, "read": 0, "runs": 0, "secs": 0.0, "failed": 0})  # noqa: E731
    last = db.q("select max(day) d from cap_storage")[0]["d"]
    first = db.q("select min(day) d from cap_storage where day >= ?", dt.date.fromtimestamp(since).isoformat())[0]["d"]
    for r in db.q("select day, project_id, sum(bytes) b from cap_storage where day in (?, ?) group by day, project_id", last, first):
        w = row(r["project_id"])
        if r["day"] == last:
            w["bytes"] = r["b"]
        if r["day"] == first and first != last:
            w["before"] = r["b"]
    for r in db.q("select projects, sum(cpu) cpu, count(*) n, sum(bytes) b from trino_queries where at >= ? group by projects", since):
        for pid in [p for p in r["projects"].split(",") if p]:
            w = row(pid)
            w["sql"] += r["cpu"] or 0
            w["queries"] += r["n"]
            w["read"] += r["b"] or 0
    from . import monitor
    ran = {r["p"] for r in db.q("select distinct workspace_id p from runs where created >= ? - 86400", since) if r["p"]}
    for pid, r in monitor.counted({*names, *out, *ran}, since).items():        # (the runs Monitor and All workspaces count)
        w = row(pid)
        w["runs"], w["secs"], w["failed"] = r["n"], r["secs"], r["failed"]
    if not tests:
        from . import testtraces
        hide = testtraces.workspaces()
        out = {pid: w for pid, w in out.items() if pid not in hide}
    is_gone = lambda pid: pid in deleted or (known and pid not in names)               # noqa: E731
    gone = [w for pid, w in out.items() if is_gone(pid)]
    here = sorted((w for pid, w in out.items() if not is_gone(pid)), key=lambda w: -w["bytes"])
    if gone:
        here.append({"pid": "", "name": f"{len(gone)} deleted workspace{'s' if len(gone) != 1 else ''}", "before": None,
                     **{k: sum(w[k] for w in gone) for k in ("bytes", "sql", "queries", "read", "runs", "secs", "failed")}})
    return here


def items(days: int, names: dict[str, str], now: float | None = None, tests: bool = True) -> dict:
    since = (now or time.time()) - days * 86400
    no = "" if tests else "and project_id not in (select pid from test_workspaces) "
    noq, noargs = "", []
    if not tests:
        from . import insights
        cond, noargs = insights.without_tests()
        noq = f"and {cond} "
    return {"pipelines": db.q("select project_id, pipeline_id, max(name) name, count(*) n, sum(secs) secs, max(secs) longest, sum(1 - ok) failed from cap_runs "
                              f"where start >= ? {no}group by project_id, pipeline_id order by secs desc limit 10", since),
            "tables": db.q("select t.catalog, t.schema_name, t.table_name, t.bytes, t.rows, l.project_id from table_maintenance t "
                           "join lakehouses l on l.catalog = t.catalog where t.bytes > 0 order by t.bytes desc limit 10"),
            "queries": db.q("select shape, max(sql) sql, count(*) n, sum(cpu) cpu, sum(bytes) bytes from trino_queries where at >= ? "
                            f"{noq}group by shape order by cpu desc limit 10", since, *noargs)}

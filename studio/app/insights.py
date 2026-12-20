"""Query insights: every query on the lakehouses' SQL engine (Studio, notebooks, pipelines, reports,
other tools), as Trino reports it when it ends (its HTTP event listener; deploy/trino-insights.properties);
kept KEEP_DAYS.

A query belongs to the workspaces whose lakehouses it read or wrote (or had as its catalog). Platform
admins see all, workspace admins their own workspace's. Metadata look-ups (SHOW, DESCRIBE, the
engine's own tables) aren't kept."""
import asyncio
import datetime as dt
import hashlib
import logging
import re
import time

from . import db

log = logging.getLogger("studio.insights")
KEEP_DAYS = 90
MAX_SQL = 10_000
MAX_ROWS = 500_000                     # a runaway client doesn't fill the disk
SCHEMA = """
create table if not exists insights_range (sub text primary key, value text);
create table if not exists trino_queries (query_id text primary key, at real, sub text, source text, type text, state text, catalog text,
  projects text, tables text, sql text, shape text, wall real, cpu real, queued real, bytes integer, rows integer, memory integer, error text);
create index if not exists ix_trino_queries_at on trino_queries(at);
create index if not exists ix_trino_queries_shape on trino_queries(shape, at);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


# ── from Trino ────────────────────────────────────────────────────────────
_UNITS = {"ns": 1e-9, "us": 1e-6, "ms": 1e-3, "s": 1, "m": 60, "h": 3600, "d": 86400}


def seconds(v) -> float:
    """A duration as Trino's JSON has it: seconds, or text like "1.50s"."""
    if isinstance(v, (int, float)):
        return float(v)
    m = re.match(r"^([0-9.]+)\s*([a-z]+)$", str(v or ""))
    return float(m[1]) * _UNITS.get(m[2], 1) if m else 0.0


def shape(sql: str) -> str:
    """The same query with other values is the same query."""
    s = re.sub(r"--[^\n]*|/\*.*?\*/", " ", sql, flags=re.S)
    s = re.sub(r"'(?:[^']|'')*'", "?", s)
    s = re.sub(r"\b\d+(?:\.\d+)?\b", "?", s)
    s = re.sub(r"\s*,\s*", ",", s)
    s = re.sub(r"\(\s*\?(\s*,\s*\?)*\s*\)", "(?)", s)
    return hashlib.sha256(re.sub(r"\s+", " ", s).strip().lower().encode()).hexdigest()[:24]


def add(e: dict) -> bool:
    """One QueryCompletedEvent; False when it's not one to keep."""
    meta, ctx, st, io = (e.get(k) or {} for k in ("metadata", "context", "statistics", "ioMetadata"))
    qid, sql = str(meta.get("queryId") or ""), str(meta.get("query") or "")
    if not re.fullmatch(r"\d{8}_\d{6}_\d{5}_\w{1,10}", qid) or not sql:
        return False
    kind = str(ctx.get("queryType") or "")
    refs = [(i.get("catalogName") or "", i.get("schema") or "", i.get("table") or "") for i in io.get("inputs") or []]
    if io.get("output"):
        o = io["output"]
        refs.append((o.get("catalogName") or "", o.get("schema") or "", o.get("table") or ""))
    if kind in ("DESCRIBE", "EXPLAIN") or (refs and all(c in ("system", "") or s in ("information_schema", "metadata") for c, s, _ in refs)) \
            or re.match(r"(?is)^\s*(create|drop)\s+catalog\b", sql):
        return False
    lhs = {r["catalog"]: r["project_id"] for r in db.q("select catalog, project_id from lakehouses")}
    projects = sorted({lhs[c] for c in {r[0] for r in refs} | {ctx.get("catalog") or ""} if c in lhs})
    tables = sorted({".".join(r) for r in refs if r[1] != "information_schema"})
    fail = e.get("failureInfo") or {}
    err = ""
    if fail:
        err = f"{(fail.get('errorCode') or {}).get('name', '')}: {fail.get('failureMessage') or ''}".strip(": ")[:1000]
    db.x("insert or replace into trino_queries values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", qid, _time(e.get("createTime")),
         str(ctx.get("principal") or ctx.get("user") or ""), str(ctx.get("source") or "")[:100], kind, str(meta.get("queryState") or ""),
         str(ctx.get("catalog") or ""), "," + ",".join(projects) + ",", ", ".join(tables)[:1000], sql[:MAX_SQL], shape(sql),
         seconds(st.get("wallTime")), seconds(st.get("cpuTime")), seconds(st.get("queuedTime")), int(st.get("totalBytes") or st.get("physicalInputBytes") or 0),
         int(st.get("outputRows") or 0), int(st.get("peakUserMemoryBytes") or 0), err)
    from . import observatory
    observatory.queried({"query_id": qid, "tables": ", ".join(tables), "projects": "," + ",".join(projects) + ",", "source": str(ctx.get("source") or ""),
                         "type": kind, "state": str(meta.get("queryState") or ""), "wall": seconds(st.get("wallTime")), "cpu": seconds(st.get("cpuTime")), "rows": int(st.get("outputRows") or 0),
                         "bytes": int(st.get("totalBytes") or st.get("physicalInputBytes") or 0), "error": err, "who": str(ctx.get("principal") or ctx.get("user") or "")})
    return True


def _time(v) -> float:
    if isinstance(v, (int, float)):
        return float(v) if v < 1e11 else v / 1000
    try:
        return dt.datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return time.time()


# ── reading ───────────────────────────────────────────────────────────────
RANGES = {"1d": ("24 hours", 1), "7d": ("7 days", 7), "30d": ("30 days", 30), "90d": ("90 days", 90)}
VIEWS = {"frequent": "Frequent", "slow": "Slow", "failed": "Failed", "recent": "Recent", "people": "By person"}
LIMIT = 100


def chosen(sub: str, asked: str = "") -> str:
    """The time somebody looks at: what they ask for now (kept for next time, for them only), else what they asked for last."""
    if asked in RANGES:
        db.x("insert or replace into insights_range values (?,?)", sub, asked)
        return asked
    kept = db.q("select value from insights_range where sub=?", sub)
    return kept[0]["value"] if kept and kept[0]["value"] in RANGES else "7d"


GROUPED = {"runs": "n", "average": "avg", "longest": "max", "cpu": "cpu", "read": "bytes", "failed": "failed", "last": "at"}
COLUMNS = {  # view -> [(key, head, what it's sorted by)]; texts start with A, everything else with the most
    "frequent": [("query", "Query", "lower(sql)"), ("runs", "Runs", "n"), *((k, h, GROUPED[k]) for k, h in (("average", "Average"), ("longest", "Longest"), ("cpu", "CPU"), ("read", "Read"), ("failed", "Failed"), ("last", "Last")))],
    "people": [("person", "Person", "who"), ("runs", "Queries", "n"), *((k, h, GROUPED[k]) for k, h in (("average", "Average"), ("longest", "Longest"), ("cpu", "CPU"), ("read", "Read"), ("failed", "Failed"), ("last", "Last")))],
    "recent": [("query", "Query", "lower(sql)"), ("person", "Who", "who"), ("when", "When", "at"), ("took", "Took", "wall"), ("read", "Read", "bytes"), ("rows", "Rows", "rows")],
}
COLUMNS["slow"], COLUMNS["failed"] = COLUMNS["frequent"], COLUMNS["recent"]
TEXT = ("query", "person")
NAME = "lower(coalesce((select max(username) from sessions s where s.sub=trino_queries.sub), sub)) who"


def ordered(view: str, sort: str, direction: str) -> tuple[str, str, str]:
    """(the sorted column, asc or desc, the order for the query): what the view starts with when nothing (valid) is asked."""
    by = {k: x for k, _, x in COLUMNS[view]}
    start = {"frequent": ("runs", "n desc, total desc"), "slow": ("average", "avg desc"), "people": ("cpu", "cpu desc")}.get(view, ("when", "at desc"))
    if sort not in by:
        return start[0], "desc", start[1]
    d = direction if direction in ("asc", "desc") else "asc" if sort in TEXT else "desc"
    return sort, d, f"{by[sort]} {d}, at desc"


def _scope(pid, days, q, sub, tests=True):
    w, a = ["at >= ?"], [time.time() - days * 86400]
    if pid is not None:
        w.append("projects like ?"); a.append(f"%,{pid},%")
    if q:
        w.append("(sql like ? escape '\\' or tables like ? escape '\\')")
        a += ["%" + q.strip().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"] * 2
    if sub:
        w.append("sub=?"); a.append(sub)
    if not tests:                                          # (a workspace identity's queries: by the workspace)
        w.append("sub not in (select sub from test_people) and not exists (select 1 from test_workspaces t where instr(projects, ',' || t.pid || ',') > 0)")
    return " and ".join(w), a


def totals(pid, days, q="", sub="", tests=True) -> dict:
    w, a = _scope(pid, days, q, sub, tests)
    return db.q(f"select count(*) n, sum(error != '') failed, avg(wall) avg, max(wall) max, sum(cpu) cpu, sum(bytes) bytes, count(distinct sub) people "
                f"from trino_queries where {w}", *a)[0]


def rows(view: str, pid, days: int, q="", sub="", tests=True, sort="", direction="") -> list[dict]:
    w, a = _scope(pid, days, q, sub, tests)
    order = ordered(view, sort, direction)[2]
    if view in ("frequent", "slow"):
        return db.q("select shape, count(*) n, avg(wall) avg, max(wall) max, sum(wall) total, sum(cpu) cpu, sum(bytes) bytes, sum(error != '') failed, "
                    f"count(distinct sub) people, max(at) at, sql, tables, source from trino_queries where {w} "
                    + ("and error='' " if view == "slow" else "") + f"group by shape order by {order} limit ?", *a, LIMIT)
    if view == "people":
        return db.q(f"select sub, {NAME}, count(*) n, avg(wall) avg, max(wall) max, sum(cpu) cpu, sum(bytes) bytes, sum(error != '') failed, max(at) at "
                    f"from trino_queries where {w} group by sub order by {order} limit ?", *a, LIMIT)
    return db.q(f"select *, {NAME} from trino_queries where {w} {'and error != ?' if view == 'failed' else ''} order by {order} limit ?",
                *a, *([""] if view == "failed" else []), LIMIT)


async def names(subs) -> dict[str, str]:
    """People's names; a workspace identity (pipelines) by its workspace."""
    out = {}
    ids = {r["sa_user_id"]: r["project_id"] for r in db.q("select sa_user_id, project_id from identities")}
    for s in subs:
        if s in ids:
            out[s] = "pipelines"
    for r in db.q("select distinct sub, username from sessions"):
        out.setdefault(r["sub"], r["username"])
    if any(s not in out for s in subs):
        try:
            from . import people
            for p in await people.people():
                out.setdefault(p["sub"], p.get("username") or p.get("email") or p["sub"])
        except Exception as e:                            # noqa: BLE001 — the id is shown instead
            log.warning("names: %s", e)
    return out


def source_label(s: str) -> str:
    if s.startswith("poldrix-studio"):
        return "Studio"
    if s.startswith("pipeline:"):
        return "Pipeline " + s[9:]
    if s.startswith("notebook"):
        return "Notebook"
    return {"Apache Superset": "Reports", "trino-python-client": "Python", "trino-cli": "CLI"}.get(s, s or "other")


def prune(now: float | None = None):
    db.x("delete from trino_queries where at < ?", (now or time.time()) - KEEP_DAYS * 86400)
    db.x("delete from trino_queries where query_id in (select query_id from trino_queries order by at desc limit -1 offset ?)", MAX_ROWS)


async def loop():
    while True:
        try:
            prune()
        except Exception as e:                            # noqa: BLE001
            log.warning("insights: %s", e)
        await asyncio.sleep(6 * 3600)

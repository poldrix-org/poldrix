"""Query insights: every query on the lakehouses' SQL engine (Studio, notebooks, pipelines, reports,
other tools), as Trino reports it when it ends (its HTTP event listener; deploy/trino-insights.properties);
kept KEEP_DAYS.

A query belongs to the workspaces whose lakehouses it read or wrote (or had as its catalog). Platform
admins see all, workspace admins their own workspace's. Metadata look-ups (SHOW, DESCRIBE, the
engine's own tables) aren't kept."""
import asyncio
import datetime as dt
import hashlib
import json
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
        if "own" not in {r[1] for r in c.execute("pragma table_info(trino_queries)")}:       # (Poldrix's own upkeep, not people's use)
            c.execute("alter table trino_queries add column own integer default 0")
            services = _services(c)
            for r in c.execute("select query_id, source, sub, sql, tables from trino_queries where source like 'poldrix-studio%' and "
                               "(tables like '%$%' or sql like '%$%' or sql like '%alter%' or sql like '%analyze%' or sql like '%create%')").fetchall():
                if is_own(r["source"], r["sub"], r["sql"], r["tables"], services):
                    c.execute("update trino_queries set own=1 where query_id=?", (r["query_id"],))
        if "checks" not in {r[1] for r in c.execute("pragma table_info(trino_queries)")}:    # (the table a quality check ran on)
            c.execute("alter table trino_queries add column checks text default ''")
            for r in c.execute("select query_id, sql, tables from trino_queries where source like 'poldrix-studio%' and own = 0 and "
                               "(sql like 'SELECT count%' or sql like 'SELECT coalesce(sum(n)%')").fetchall():
                if table := checked_before(r["sql"], r["tables"]):
                    c.execute("update trino_queries set checks=? where query_id=?", (table, r["query_id"]))
        c.execute("create index if not exists ix_trino_queries_projects on trino_queries(projects)")
        c.execute("create index if not exists ix_trino_queries_failed on trino_queries(at) where error != ''")


# ── Poldrix's own ─────────────────────────────────────────────────────────
UPKEEP = "poldrix-maintenance"          # the source of what Studio runs by itself (services.SOURCE)
_UPKEEP_SQL = re.compile(r"(?is)^\s*(alter\s+table\b.*\bexecute\b|analyze\b|create\s+schema\b)")
_META = re.compile(r'\$(files|snapshots|partitions|history|manifests|refs|entries|properties|metadata_log_entries)\b')


def _services(c) -> set[str]:
    """The workspace identities' ids."""
    if not c.execute("select 1 from sqlite_master where type='table' and name='identities'").fetchone():
        return set()
    return {r[0] for r in c.execute("select sa_user_id from identities where sa_user_id != ''")}


def is_own(source: str, sub: str, sql: str, tables: str, services: set[str]) -> bool:
    """Is it a query Poldrix runs for itself (the nightly maintenance, counting a table's files and snapshots) and not
    somebody's use of the data? By its source; what's older than that source, by what it does."""
    if (source or "").startswith(UPKEEP):
        return True
    if not (source or "").startswith(("poldrix-studio", CHECKS)):
        return False
    names = [t for t in (tables or "").split(", ") if t]
    if sub in services and (_UPKEEP_SQL.match(sql or "") or (not names and _META.search(sql or ""))):
        return True
    return bool(names) and all("$" in t for t in names)


# ── quality checks, and what a query writes ───────────────────────────────
CHECKS = "poldrix-checks"               # the source of a table's quality checks, with the table: poldrix-checks:<lakehouse>.<schema>.<table>
_CHECK_SQL = re.compile(                # what ran before they had their own source: the queries qualityrules.py writes
    r'(?s)^SELECT (?:count\(\*\), count_if\(.*?\), count_if\(\(.*?\) AND \('
    r'|coalesce\(sum\(n\), 0\), coalesce\(sum\(n\), 0\) - coalesce\(sum\(n - 1\) FILTER'
    r'|count_if\(ok IS NOT NULL\), count_if\(ok\) FROM '
    r'|count\(\*\), count\(r\.__found\) FROM '
    r'|count\(\*\), count_if\(here = 1 AND there = 1 AND )')
_FROM = re.compile(r'\bFROM "([^"]+)"\."([^"]+)"\."([^"]+)"')
_PART = r'(?:"(?:[^"]|"")+"|\w+)'
# (*+ and (?>…): never tried again another way. Without, 40 spaces before a SELECT keep Studio busy for days)
_WRITES = re.compile(r"(?is)^(?>\s+|--[^\n]*\n|/\*.*?(?:\*/|\Z))*+"
                     r"(create\s+(?:or\s+replace\s+)?(?:materialized\s+view|table|view)(?:\s+if\s+not\s+exists)?|refresh\s+materialized\s+view"
                     r"|insert\s+into|merge\s+into|update|delete\s+from|truncate\s+table)"
                     rf"\s+({_PART}(?:\s*\.\s*{_PART}){{0,2}})")
_DOES = {"create": "Builds", "refresh": "Builds", "insert": "Adds to", "merge": "Updates", "update": "Updates", "delete": "Deletes from", "truncate": "Empties"}


def checks_source(table: str) -> str:
    """services.SOURCE for the checks of a table (a header: only plain letters fit; else the query's own tables tell)."""
    return f"{CHECKS}:{table}" if table.isascii() and table.isprintable() else CHECKS


def _only(tables: str) -> str:
    names = [t for t in (tables or "").split(", ") if t]
    return names[0] if len(names) == 1 else ""


def checked_before(sql: str, tables: str) -> str:
    """The table an older quality check was about, by the shape of its SQL; "" when it isn't one."""
    if not _CHECK_SQL.match(sql or ""):
        return ""
    m = _FROM.search(sql)
    return ".".join(m.groups()) if m else _only(tables)


def writes(sql: str, tables: str = "", catalog: str = "") -> tuple[str, str] | None:
    """("Builds", "sales.gold.orders") for a query that writes; None for one that only reads."""
    m = _WRITES.match(sql or "")
    if not m:
        return None
    parts = [p[1:-1].replace('""', '"') if p.startswith('"') else p.lower() for p in re.findall(_PART, m[2])]
    name = ".".join(parts)
    if len(parts) < 3:                                    # (named from where it ran: the engine reported it in full)
        full = [t for t in (tables or "").split(", ") if t.endswith("." + name)]
        name = full[0] if len(full) == 1 else f"{catalog}.{name}" if len(parts) == 2 and catalog else name
    return _DOES[m[1].split()[0].lower()], name


def titled(r: dict) -> tuple[str, str]:
    """A query's name in the lists: (what it does, or "" when it only reads; the table that is about, or the ones it reads)."""
    if r.get("checks"):
        return "Checks", r["checks"]
    return writes(r["sql"], r["tables"], r.get("catalog") or "") or ("", r["tables"] or named(r["sql"]))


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
    s = re.sub(r"--[^\n]*|/\*.*?(?:\*/|\Z)", " ", sql, flags=re.S)
    s = re.sub(r"'(?:[^']|'')*'", "?", s)
    s = re.sub(r"\b\d+(?:\.\d+)?\b", "?", s)
    s = re.sub(r"(?<!\s)\s*,\s*", ",", s)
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
    sub, source, checks = str(ctx.get("principal") or ctx.get("user") or ""), str(ctx.get("source") or ""), ""
    if source.startswith(CHECKS):                          # (the table apart: the source is also in other workspaces' monitoring)
        source, _, checks = source.partition(":")
        checks = checks or _only(", ".join(tables)) or named(sql)
    source = source[:100]
    with db.conn() as c:
        own = is_own(source, sub, sql, ", ".join(tables), _services(c))
    db.x("insert or replace into trino_queries (query_id, at, sub, source, type, state, catalog, projects, tables, sql, shape, wall, cpu, queued, "
         "bytes, rows, memory, error, own, checks) values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", qid, _time(e.get("createTime")),
         sub, source, kind, str(meta.get("queryState") or ""),
         str(ctx.get("catalog") or ""), "," + ",".join(projects) + ",", ", ".join(tables)[:1000], sql[:MAX_SQL], shape(sql),
         seconds(st.get("wallTime")), seconds(st.get("cpuTime")), seconds(st.get("queuedTime")), int(st.get("totalBytes") or st.get("physicalInputBytes") or 0),
         int(st.get("outputRows") or 0), int(st.get("peakUserMemoryBytes") or 0), err, int(own), "" if own else checks)
    from . import observatory
    observatory.queried({"query_id": qid, "tables": ", ".join(tables), "projects": "," + ",".join(projects) + ",", "source": source,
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
VIEWS = {"heaviest": "Heaviest", "slow": "Slow", "failed": "Failed", "recent": "Recent", "people": "By person", "frequent": "Frequent"}
GROUPS = ("heaviest", "frequent", "slow")        # a line per query, not per run; "frequent" is "heaviest" sorted by its runs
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
    "frequent": [("query", "Query", "lower(sql)"), ("runs", "Runs", "n"), ("people", "People", "people"), *((k, h, GROUPED[k]) for k, h in (("average", "Average"), ("longest", "Longest"), ("cpu", "CPU"), ("read", "Read"), ("failed", "Failed"), ("last", "Last")))],
    "people": [("person", "Person", "who"), ("runs", "Queries", "n"), *((k, h, GROUPED[k]) for k, h in (("average", "Average"), ("longest", "Longest"), ("cpu", "CPU"), ("read", "Read"), ("failed", "Failed"), ("last", "Last")))],
    "recent": [("query", "Query", "lower(sql)"), ("person", "Who", "who"), ("when", "When", "at"), ("took", "Took", "wall"), ("read", "Read", "bytes"), ("rows", "Rows", "rows")],
}
COLUMNS["heaviest"], COLUMNS["slow"], COLUMNS["failed"] = COLUMNS["frequent"], COLUMNS["frequent"], COLUMNS["recent"]
TEXT = ("query", "person")
NAME = "lower(coalesce((select max(username) from sessions s where s.sub=trino_queries.sub), sub)) who"


def ordered(view: str, sort: str, direction: str) -> tuple[str, str, str]:
    """(the sorted column, asc or desc, the order for the query): what the view starts with when nothing (valid) is asked."""
    by = {k: x for k, _, x in COLUMNS[view]}
    start = {"heaviest": ("cpu", "cpu desc"), "frequent": ("runs", "n desc, total desc"), "slow": ("average", "avg desc"), "people": ("cpu", "cpu desc")}.get(view, ("when", "at desc"))
    if sort not in by:
        return start[0], "desc", start[1]
    d = direction if direction in ("asc", "desc") else "asc" if sort in TEXT else "desc"
    return sort, d, f"{by[sort]} {d}, at desc"


def without_tests() -> tuple[str, list]:
    """The condition that leaves the live tests' queries out (theirs, and in their workspaces), and its arguments. The
    workspaces are looked up once, among the few combinations queries touch: comparing every query with every test
    workspace took a minute on a busy platform."""
    from . import testtraces
    hide = testtraces.workspaces()
    seen = [r["projects"] for r in db.q("select distinct projects from trino_queries where projects != ''")] if hide else []
    theirs = [p for p in seen if not hide.isdisjoint(p.split(","))]
    return "sub not in (select sub from test_people) and coalesce(projects, '') not in (select value from json_each(?))", [json.dumps(theirs)]


def _scope(pid, days, q, sub, tests=True, own=True):
    w, a = ["at >= ?"], [time.time() - days * 86400]
    if pid is not None:
        w.append("projects like ?"); a.append(f"%,{pid},%")
    if q:
        w.append("(sql like ? escape '\\' or tables like ? escape '\\')")
        a += ["%" + q.strip().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"] * 2
    if sub:
        w.append("sub=?"); a.append(sub)
    if not tests:                                          # (a workspace identity's queries: by the workspace)
        cond, args = without_tests()
        w.append(cond); a += args
    if not own:
        w.append("coalesce(own, 0) = 0")
    return " and ".join(w), a


def totals(pid, days, q="", sub="", tests=True, own=True) -> dict:
    """own=False: without Poldrix's own queries, which are counted apart (own, own_failed)."""
    w, a = _scope(pid, days, q, sub, tests)
    f, more = ("", "") if own else ("filter (where coalesce(own, 0) = 0)", ", sum(own) own, sum(own and error != '') own_failed")
    return db.q(f"select count(*) {f} n, sum(error != '') {f} failed, avg(wall) {f} avg, max(wall) {f} max, sum(cpu) {f} cpu, sum(bytes) {f} bytes, "
                f"count(distinct sub) {f} people{more} from trino_queries where {w}", *a)[0]


COMMON, COMMON_SHARE = 5, 1 / 3        # failures on one table are worth a line from this many, and this part of all of them


def _failed_on(tables: str, sql: str) -> set[str]:
    """The tables a failed query was about: what Trino reported, else (it failed before it read) the first one its SQL names."""
    names = {t.split("$")[0] for t in (tables or "").split(", ") if t.count(".") >= 2}
    if not names and (m := re.search(r'(?<!\w)"?(\w+)"?\."?(\w+)"?\."?(\w+)', sql or "")):
        names = {".".join(m.groups())}
    return names


def named(sql: str) -> str:
    """The table a query's SQL names first (for one that failed before it read any); "" when it names none in full."""
    return next(iter(_failed_on("", sql)), "")


def failing(pid, days, tests=True, sub="") -> dict | None:
    """What most failed queries have in common: the table most of them are on, the statement that fails most there, and its last
    error. Poldrix's own queries count too: a broken table shows in its maintenance first. None when nothing stands out."""
    w, a = _scope(pid, days, "", sub, tests)
    rows_ = db.q(f"select tables, shape, sql, error, own, max(at) at, count(*) n from trino_queries where {w} and error != '' group by tables, shape", *a)
    on: dict[str, list] = {}
    for r in rows_:
        for t in _failed_on(r["tables"], r["sql"]):
            on.setdefault(t, []).append(r)
    total = sum(r["n"] for r in rows_)
    if not on:
        return None
    table, its = max(on.items(), key=lambda x: (sum(r["n"] for r in x[1]), x[0]))
    n = sum(r["n"] for r in its)
    if n < COMMON or n < total * COMMON_SHARE:
        return None
    top = max(its, key=lambda r: (r["n"], r["at"]))
    runs = db.q(f"select count(*) n from trino_queries where {w} and shape=?", *a, top["shape"])[0]["n"]
    m = re.search(r"(?i)\bexecute\s+(\w+)", top["sql"]) if _UPKEEP_SQL.match(top["sql"]) else None
    what = m[1].lower() if m else "analyze" if re.match(r"(?i)\s*analyze\b", top["sql"]) else ""
    error = re.sub(r"^[A-Z][A-Z_]+: ", "", " ".join(top["error"].split()))
    return {"table": table, "n": n, "total": total, "runs": runs, "runs_failed": sum(r["n"] for r in its if r["shape"] == top["shape"]),
            "what": what, "error": error[:160] + ("…" if len(error) > 160 else ""), "at": max(r["at"] for r in its), "own": any(r["own"] for r in its),
            "own_counted": any(r["own"] for r in rows_)}


def people_in(pid, days: int, q="", sub="", tests=True, own=True) -> set[str]:
    """Everyone whose queries these are: their names, for a list sorted by name."""
    w, a = _scope(pid, days, q, sub, tests, own)
    return {r["sub"] for r in db.q(f"select distinct sub from trino_queries where {w}", *a) if r["sub"]}


def rows(view: str, pid, days: int, q="", sub="", tests=True, sort="", direction="", own=True, shown: dict[str, str] | None = None,
         by_table=False) -> list[dict]:
    """shown: {sub: the name the page shows}, to sort by it (else by the sign-in name). by_table: the quality checks of one table
    are one line, with its queries in "each"."""
    w, a = _scope(pid, days, q, sub, tests, own)
    order = ordered(view, sort, direction)[2]
    if shown and sort == "person" and view in ("people", "recent", "failed"):
        order = order.replace("who ", "coalesce((select lower(value) from json_each(?) where key=trino_queries.sub), who) ", 1)
        a = [*a, *([""] if view == "failed" else []), json.dumps(shown)]
        if view != "people":
            return db.q(f"select *, {NAME} from trino_queries where {w} {'and error != ?' if view == 'failed' else ''} order by {order} limit ?", *a, LIMIT)
    if view in GROUPS:
        line = "case when coalesce(checks, '') != '' then 'checks:' || checks else shape end" if by_table else "shape"
        some = " and error=''" if view == "slow" else ""
        out = db.q("select shape, count(*) n, avg(wall) avg, max(wall) max, sum(wall) total, sum(cpu) cpu, sum(bytes) bytes, sum(error != '') failed, "
                    f"count(distinct sub) people, max(at) at, sql, tables, source, catalog, checks from trino_queries where {w}{some} "
                   f"group by {line} order by {order} limit ?", *a, LIMIT)
        if by_table and (tables := [r["checks"] for r in out if r["checks"]]):
            each: dict[str, list] = {}
            for r in db.q("select checks, sql, count(*) n, avg(wall) avg, sum(cpu) cpu, sum(error != '') failed, max(at) at from trino_queries "
                          f"where {w}{some} and checks in (select value from json_each(?)) group by checks, shape order by cpu desc", *a, json.dumps(tables)):
                each.setdefault(r["checks"], []).append(r)
            for r in out:
                r["each"] = each.get(r["checks"], []) if r["checks"] else []
        return out
    if view == "people":
        return db.q(f"select sub, {NAME}, count(*) n, avg(wall) avg, max(wall) max, sum(cpu) cpu, sum(bytes) bytes, sum(error != '') failed, max(at) at "
                    f"from trino_queries where {w} group by sub order by {order} limit ?", *a, LIMIT)
    return db.q(f"select *, {NAME} from trino_queries where {w} {'and error != ?' if view == 'failed' else ''} order by {order} limit ?",
                *a, *([""] if view == "failed" else []), LIMIT)


async def names(subs, workspaces: dict[str, str] | None = None) -> dict[str, str]:
    """People by name, a workspace's identity as "Pipelines of <workspace>" (shownames.py: `workspaces` are those the reader may
    see, None on the platform's own pages); an account without a name by its sign-in name. Who isn't known isn't in it."""
    from . import shownames
    out = await shownames.of(subs, workspaces)
    unnamed = [s for s, name in out.items() if s == name]
    if unnamed:
        users = {r["sub"]: r["username"] for r in db.q("select sub, max(username) username from sessions where sub in (select value from json_each(?)) "
                                                       "group by sub", json.dumps(unnamed))}
        for s in unnamed:
            if users.get(s):
                out[s] = users[s]
            else:
                del out[s]
    return out


def source_label(s: str) -> str:
    if s.startswith(UPKEEP):
        return "Poldrix's maintenance"
    if s.startswith(CHECKS):
        return "Quality checks"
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

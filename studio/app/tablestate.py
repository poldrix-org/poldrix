"""How the tables around one stand: when each last changed, whether its checks pass, what the pipeline that fills it brought in,
and the way its newest data came, back to the source system. For the table's header and its Lineage tab.

- When a table changed is read from the table itself, as the person ($snapshots): maintenance's measure is last night's. It asks
  the engine per table, so pages load it after themselves.
- The way back (chain) follows what is recorded: lake views' queries, shortcuts, and what wrote each table (openlineage). At each
  table it takes the input that the column of its freshness check is made of; without such a check, the input that changed last.
  When that can't be told (an input the person can't see, one without a time, no source at the end) there is no chain."""
import asyncio
import datetime as dt
import json

from . import columnlineage, connections, db, lakefiles, openlineage, quality, runs, schedules, services as svc, shortcuts
from .services import ApiError

AT_ONCE, MOST, HOPS = 8, 40, 8


async def newest(user, catalog: str, schema: str, table: str, wait: float = 5) -> float | None:
    """When a table's contents last changed (compaction doesn't count); None when it can't be read in time."""
    try:
        _, r = await asyncio.wait_for(svc.run_sql(user, "SELECT to_unixtime(max(committed_at) FILTER (WHERE operation <> 'replace')) "
                                                        f"FROM {svc._q(catalog, schema, table + '$snapshots')}", limit=1), wait)
        return float(r[0][0]) if r and r[0][0] else None
    except (ApiError, asyncio.TimeoutError, ValueError, TypeError):          # (a view, not theirs to read, or slow)
        return None


async def standing(user, catalog: str, schema: str, table: str, wait: float = 5) -> dict:
    """A table as it is now: {"at": when its contents last changed, "rows": how many it has}, each None when not known. The rows are
    the current state's own count, as its History tab counts them (history.listing): read from the table's metadata, not its data."""
    el = lambda k: f"TRY_CAST(element_at(s.summary, '{k}') AS bigint)"                  # noqa: E731
    sql = (f"SELECT to_unixtime(max(s.committed_at) FILTER (WHERE s.operation <> 'replace')), max({el('total-records')}) FILTER (WHERE r.name = 'main'), "
           f"max({el('total-position-deletes')}) FILTER (WHERE r.name = 'main'), max({el('total-equality-deletes')}) FILTER (WHERE r.name = 'main') "
           f"FROM {svc._q(catalog, schema, table + '$snapshots')} s LEFT JOIN {svc._q(catalog, schema, table + '$refs')} r ON r.snapshot_id = s.snapshot_id AND r.name = 'main'")
    try:
        _, got = await asyncio.wait_for(svc.run_sql(user, sql, limit=1), wait)
        at, total, gone, by_value = (list(got[0]) + [None] * 4)[:4] if got else (None,) * 4
        return {"at": float(at) if at else None,                     # (rows deleted by value: unknown how many)
                "rows": None if total is None or int(by_value or 0) else int(total) - int(gone or 0)}
    except (ApiError, asyncio.TimeoutError, ValueError, TypeError):          # (not theirs to read, or slow)
        return {"at": None, "rows": None}


async def changed(user, names) -> dict[str, float]:
    """{lakehouse.schema.table: when it last changed} of these tables, as far as it's known."""
    gate = asyncio.Semaphore(AT_ONCE)

    async def one(n):
        async with gate:
            return n, await newest(user, *n.split(".", 2))
    got = await asyncio.gather(*(one(n) for n in list(dict.fromkeys(names))[:MOST] if n.count(".") == 2))
    return {n: at for n, at in got if at}


def checks(names) -> dict[str, dict]:
    """{lakehouse.schema.table: how its checks stand (quality.briefs)} of the tables that have checks."""
    out, names = {}, set(names)
    for cat in sorted({n.split(".")[0] for n in names}):
        for (s, t), b in quality.briefs(lakefiles.project_of(cat), cat).items():
            if f"{cat}.{s}.{t}" in names:
                out[f"{cat}.{s}.{t}"] = b
    return out


WORST = {"failing": 0, "broken": 1, "warning": 2}


# ── the pipeline that fills it ────────────────────────────────────────────
def brought(run_id: str | None, catalog: str, schema: str, table: str) -> str:
    """What a run that succeeded brought in, in words, from its own record (runs.moved); "" when that says nothing."""
    r = runs.get(run_id) if run_id else None
    if not r or r["status"] != "SUCCESS":
        return ""
    got = runs.moved(r)
    mine = [m for m in got if (m["lakehouse"], m["into"]) == (catalog, f"{schema}.{table}")]
    if any(m["changed"] for m in mine or got):
        return "brought in new rows"
    if mine and all(m["changed"] == 0 for m in mine):
        return "found nothing new"
    return ""


def soon(at: dt.datetime | None) -> str:
    """A coming time as people say it: "today 14:30", "tomorrow 03:30", "Mon 28 Dec 03:30"."""
    if not at:
        return ""
    from zoneinfo import ZoneInfo
    at = at.astimezone(ZoneInfo(schedules.TZ))
    days = (at.date() - dt.datetime.now(at.tzinfo).date()).days
    return {0: "today", 1: "tomorrow"}.get(days, f"{at:%a} {at.day} {at:%b}") + f" {at:%H:%M}"


# ── the way back to the source ────────────────────────────────────────────
def _inputs(name: str) -> list[str]:
    """The tables this one is made of."""
    cat, sch, tab = name.split(".", 2)
    out = [".".join(d) for r in db.q("select deps from lake_views where catalog=? and schema_name=? and name=?", cat, sch, tab) for d in json.loads(r["deps"] or "[]")]
    sc = shortcuts.get(cat, "table", f"{sch}.{tab}")
    if sc and sc["source"].get("table"):
        out.append(sc["source"]["table"])
    out += [w["src"] for w in openlineage.into(cat, sch, tab) if w["src_kind"] == "table"]
    return [n for n in dict.fromkeys(out) if n != name and n.count(".") == 2]


def _source(name: str, visible: set[str], tables: bool) -> dict | None:
    """What loads a table from outside: {"name", "kind", "by", "url"} of the connection its Copy or Mirror step reads, else (when it
    isn't made of other `tables`) the files or the outside address a write of it read."""
    from . import pipelines as pl
    from .qualityaffected import _writer
    cat, sch, tab = name.split(".", 2)
    pid = lakefiles.project_of(cat)
    if pid not in visible:
        return None
    for p in pl.list_for(pid):
        for s in pl.all_steps(p["steps"]):
            if s.get("connection") and any(t in ((cat, sch, tab), (cat, sch, "*")) for t in pl.loaded_tables(s)):
                try:
                    kind = connections.KINDS[connections.get_usable(pid, s["connection"])["kind"]][0].split(" / ")[0]
                except (ApiError, KeyError):                                  # (gone since)
                    kind = ""
                return {"name": s["connection"], "kind": kind, "by": p["name"], "url": f"/w/{pid}/pipelines/{p['id']}"}
    for w in [] if tables else openlineage.into(cat, sch, tab):
        if w["src_kind"] in ("files", "external") and w["src"]:
            if w["src_kind"] == "files" and lakefiles.project_of(w["src"].split("/")[0]) not in visible:
                return None
            return {"name": w["src"].replace("/Files", " · Files", 1) if w["src_kind"] == "files" else w["src"], "kind": "files" if w["src_kind"] == "files" else "",
                    "by": _writer(w, visible), "url": ""}
    return None


def _fresh_column(name: str) -> str:
    """The column a table's freshness check reads."""
    r = db.q("select c.columns from quality_checks c join quality_tables t on t.id=c.table_id where c.kind='fresh' and t.catalog=? and t.schema_name=? and t.table_name=? "
             "order by c.id", *name.split(".", 2))
    return next((cols[0].lower() for x in r if (cols := json.loads(x["columns"] or "[]"))), "")


async def chain(user, name: str, visible: set[str], times: dict[str, float]) -> list[dict] | None:
    """The way a table's newest data came, source first: [{"source": …}, {"name", "at", "url"}, …]; None when it can't be followed.
    times: what `changed` found already (it's added to)."""
    edges, _ = await asyncio.to_thread(columnlineage._lake_view_edges)
    made: dict[tuple, list[tuple[str, str]]] = {}
    for e in edges:
        if e["kind"] != "filter":
            made.setdefault((e["dst_table"], e["dst_col"]), []).append((e["src_table"], e["src_col"]))
    way, cur, col = [name], name, ""
    for _ in range(HOPS):
        ups = _inputs(cur)
        src = _source(cur, visible, bool(ups))
        if src:
            missing = [n for n in way if n not in times]
            times.update(await changed(user, missing))
            return [{"source": src}] + [{"name": n, "at": times.get(n), "url": _url(n)} for n in reversed(way)]
        if not ups or any(n in way for n in ups):
            return None
        col = col or _fresh_column(cur)
        from_ = {s: c for s, c in made.get((cur.lower(), col), []) + made.get((cur.lower(), "*"), [])} if col else {}
        by_col = [n for n in ups if n.lower() in from_]
        if len(by_col) == 1:
            nxt = by_col[0]
            col = col if from_[nxt.lower()] == "*" else from_[nxt.lower()]
        else:
            if len(ups) > 1:
                if any(lakefiles.project_of(n.split(".")[0]) not in visible for n in ups):
                    return None
                times.update(await changed(user, [n for n in ups if n not in times]))
                if any(n not in times for n in ups):
                    return None
            nxt, col = max(ups, key=lambda n: times.get(n, 0)), ""
        if lakefiles.project_of(nxt.split(".")[0]) not in visible:
            return None
        way.append(nxt)
        cur = nxt
    return None


def _url(name: str) -> str:
    from urllib.parse import quote
    cat, sch, tab = name.split(".", 2)
    return f"/w/{lakefiles.project_of(cat)}/lh/{cat}?schema={quote(sch)}&table={quote(tab)}"


# ── who can read it ───────────────────────────────────────────────────────
def readers(roles: dict[str, str], catalog: str, schema: str, table: str, limited: bool, names: dict[str, str] | None = None) -> dict:
    """The people of its workspace who can read a table, by role: {"all": how many read all of it, "part": how many within its rules,
    "read": names, "change": names}. Names only when given (who may see the workspace's members); readers count where a data
    access role gives them the table."""
    from . import dataroles, tablesecurity
    given = {m for r in dataroles.of_lakehouse(catalog) if schema in r["tables"] or f"{schema}.{table}" in r["tables"] for m in r["members"]}
    change = [u for u, role in roles.items() if role in tablesecurity.WRITERS]
    read = [u for u, role in roles.items() if role == "viewer" or (role == "reader" and u in given)]

    def called(ids):
        return sorted((names[u] for u in ids if u in names), key=str.lower) if names else []
    return {"all": len(change) + (0 if limited else len(read)), "part": len(read) if limited else 0, "read": called(read), "change": called(change)}

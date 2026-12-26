"""Reconcile and aggregate checks against a connection's database (Postgres, MySQL/MariaDB, SQL Server): did the copy in
the lakehouse get everything from the source?

The lakehouse side is read through Trino as the check's reader; the source side runs the check's own query on the
connection, with the connection's stored login, in that database's own SQL. Both come to Studio as rows (at most
connections.MAX_QUERY_ROWS each: for bigger tables compare totals per group, the aggregate check, which only moves one
row per group) and are compared here, key by key, with the check's tolerance."""
import asyncio
import datetime as dt
import decimal
import re

from . import connections, qualityrules as qr, services as svc
from .services import ApiError

CAP = connections.MAX_QUERY_ROWS
DATEISH = re.compile(r"^\d{4}-\d{2}-\d{2}([ T]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?)?$")


def _norm(v):
    """One value, as both sides can agree on it (a Decimal and a float of the same amount are the same; a date the same as
    its midnight timestamp)."""
    if v is None:
        return None
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, (int, float, decimal.Decimal)):
        try:
            return decimal.Decimal(str(v)).normalize()
        except decimal.InvalidOperation:
            return str(v)
    if isinstance(v, dt.datetime):
        return (v.astimezone(dt.timezone.utc).replace(tzinfo=None) if v.tzinfo else v).isoformat(sep=" ")
    if isinstance(v, dt.date):
        return dt.datetime(v.year, v.month, v.day).isoformat(sep=" ")
    if isinstance(v, (bytes, bytearray)):
        return v.hex()
    s = str(v)
    if DATEISH.match(s):                                     # dates and times as text on one side (a connection's rows come as JSON)
        try:
            return _norm(dt.datetime.fromisoformat(s.replace("Z", "+00:00")) if len(s) > 10 else dt.date.fromisoformat(s))
        except ValueError:
            return s
    try:                                                     # numbers as text on one side ("10.50" vs 10.5)
        return decimal.Decimal(s).normalize() if qr.NUMBER.match(s.strip()) else s
    except decimal.InvalidOperation:
        return s


def same(a, b, p: dict) -> bool:
    if a == b:
        return True
    if isinstance(a, decimal.Decimal) and isinstance(b, decimal.Decimal):
        allowed = decimal.Decimal(str(p.get("tolerance") or 0))
        if p.get("tolerance_pct"):
            allowed += abs(b) * decimal.Decimal(str(p["tolerance_pct"])) / 100
        return abs(a - b) <= allowed
    return False


def _quote(kind: str, name: str) -> str:
    if kind == "mysql":
        return "`" + name.replace("`", "``") + "`"
    if kind == "mssql":
        return "[" + name.replace("]", "]]") + "]"
    return '"' + name.replace('"', '""') + '"'


def _index(cols: list[str], rows, keys: list[str], vals: list[str], side: str) -> dict:
    low = [c.lower() for c in cols]
    try:
        ki = [low.index(k.lower()) for k in keys]
        vi = [low.index(v.lower()) for v in vals]
    except ValueError:
        missing = [x for x in keys + vals if x.lower() not in low]
        raise ApiError(f"The {side} has no column {', '.join(missing)} (name the columns as this table's, e.g. SELECT CustomerID AS customer_id …).") from None
    out = {}
    for r in rows:
        out[tuple(_norm(r[i]) for i in ki)] = tuple(_norm(r[i]) for i in vi)
    return out


async def _source(pid: str, c: dict, sql: str) -> tuple[list[str], list, str]:
    connections.refuse_sqldb_own(c["params"]["other"]["connection"])       # (its own login runs nobody's SQL: compare its mirror)
    conn = connections.get(pid, c["params"]["other"]["connection"], with_secret=True)
    if not conn:
        raise ApiError(f"The connection {c['params']['other']['connection']} isn't there any more.")
    from . import sourceguard
    conn = await sourceguard.marked(conn, "", pid, "quality-check")
    got = await asyncio.to_thread(connections.query_sync, conn, sql, None, CAP)
    if got.get("truncated"):
        raise ApiError(f"The source returned more than {CAP:,} rows: compare totals per group (a totals check) instead, or filter the query.")
    return got["columns"], got["rows"], conn["kind"]


async def measure(user, pid: str, c: dict, ref: str, catalog: str) -> dict:
    """{in_scope, passed, only_here, only_there, different, sample}: the comparison, with up to 100 rows that differ."""
    p = c["params"]
    keys = c["columns"]
    if c["kind"] == "reconcile":
        vals = p["compare"]
        here_sql = f"SELECT {', '.join(qr.col(x) for x in keys + vals)} FROM {ref}" + (f" WHERE ({p['where']})" if p.get("where") else "")
        there_sql = p["other"]["sql"]
    else:
        ms = p["measures"]
        vals = [f"{m['agg']}_{m['column']}".replace("*", "rows") for m in ms]
        by = f" GROUP BY {', '.join(qr.col(x) for x in keys)}" if keys else ""
        here_sql = (f"SELECT {', '.join([qr.col(x) for x in keys] + [qr._agg(m) + ' AS ' + qr.col(v) for m, v in zip(ms, vals)])} FROM {ref}"
                    + (f" WHERE ({p['where']})" if p.get("where") else "") + by)
        there_sql = None                                     # (built once the source's dialect is known)
    hc, hr = await svc.run_sql(user, here_sql, catalog=catalog, limit=CAP + 1)
    if len(hr) > CAP:
        raise ApiError(f"This table has more than {CAP:,} rows to compare: compare totals per group (a totals check) instead, or add a filter.")
    if there_sql is None:
        conn = connections.get(pid, p["other"]["connection"])
        if not conn:
            raise ApiError(f"The connection {p['other']['connection']} isn't there any more.")
        q = lambda n: _quote(conn["kind"], n)
        aggs = [("count(*)" if m["column"] == "*" else f"{m['agg']}({q(m['column'])})") + f" AS {q(v)}" for m, v in zip(ms, vals)]
        there_sql = (f"SELECT {', '.join([q(k) for k in keys] + aggs)} FROM ({p['other']['sql']}) src"
                     + (f" GROUP BY {', '.join(q(k) for k in keys)}" if keys else ""))
    tc, tr, _ = await _source(pid, c, there_sql)
    here = _index(hc, hr, keys, vals, "lakehouse table")
    there = _index(tc, tr, keys, vals, "source query")
    out = {"only_here": 0, "only_there": 0, "different": 0, "passed": 0, "sample": []}
    names = keys + [f"{v} here" for v in vals] + [f"{v} there" for v in vals] + ["problem"]
    for k in here.keys() | there.keys():
        a, b = here.get(k), there.get(k)
        if a is None:
            what = "only there"
        elif b is None:
            what = "only here"
        elif all(same(x, y, p) for x, y in zip(a, b)):
            out["passed"] += 1
            continue
        else:
            what = "different"
        out[what.replace(" ", "_")] += 1
        if len(out["sample"]) < 100:
            out["sample"].append([str(x) if x is not None else None for x in (*k, *(a or [None] * len(vals)), *(b or [None] * len(vals)))] + [what])
    out["in_scope"] = len(here.keys() | there.keys())
    out["columns"] = names
    return out

"""Query results as a file (CSV, Excel), and each person's own query history.

A download runs the query again, as the person, up to MAX_ROWS rows: only statements that read. The
history is private to the person: what they ran in Studio's SQL editors, how long it took, and whether
it failed; the last KEEP of them."""
import re
import csv
import io
import time

from . import db, nbai, services as svc
from .services import ApiError

MAX_ROWS = 100_000
SHOWN = 500           # (what Studio's SQL editors show on screen: svc.run_sql's limit; with downloads off, MCP gets as many)
KEEP = 200
DAYS = 30
TYPES = {"csv": "text/csv; charset=utf-8", "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"}

SCHEMA = """
create table if not exists query_history (id integer primary key autoincrement, sub text, project_id text, target text, sql text,
  at real, secs real, rows integer, error text);
create index if not exists ix_query_history on query_history(sub, project_id, id);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        c.execute("delete from query_history where at < ?", (time.time() - DAYS * 86400,))


def reads(sql: str) -> bool:
    """One statement that only reads."""
    parts = svc.split_sql(svc.short(sql))
    return len(parts) == 1 and bool(nbai.READ_SQL.match(parts[0])) and not nbai.EXECUTES.match(parts[0])


_busy: set[str] = set()


async def fetch(user, pid: str, target: str, sql: str, can_write: bool):
    if user.sub in _busy:
        raise ApiError("Another download of yours is being made; try again when it's done.")
    _busy.add(user.sub)
    try:
        return await _fetch(user, pid, target, sql)
    finally:
        _busy.discard(user.sub)


async def _fetch(user, pid: str, target: str, sql: str):
    if target.startswith("files:"):                        # (only reads, whatever it is: filesql.py)
        from . import filesql
        return await filesql.run(user, pid, target.split(":", 1)[1], sql, limit=MAX_ROWS)
    if not reads(sql):
        raise ApiError("Only the result of a single query (SELECT, WITH, SHOW, DESCRIBE, …) can be downloaded.")
    sql = svc.split_sql(sql)[0]
    if target == "eventhouse":
        from . import dataroles, realtime as rt
        await dataroles.no_eventhouse(user, pid)
        return await rt.sql(pid, False, sql, limit=MAX_ROWS)
    return await svc.run_sql(user, sql, catalog=target.split(":", 1)[1], limit=MAX_ROWS)


def safe_cell(x):
    """Text a spreadsheet would take for a formula, as text."""
    return "'" + x if isinstance(x, str) and x[:1] in ("=", "+", "-", "@", "\t", "\r") and not re.fullmatch(r"[+-]?\d+([.,]\d+)*", x) else x


def as_csv(cols, rows) -> bytes:
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow([safe_cell(c) for c in cols])
    w.writerows([["" if v is None else safe_cell(v) for v in r] for r in rows])
    return b"\xef\xbb\xbf" + out.getvalue().encode("utf-8", "replace")      # (Excel reads UTF-8 only with the mark)


def as_xlsx(cols, rows) -> bytes:
    import datetime as dt
    import decimal
    from openpyxl import Workbook
    from openpyxl.cell import WriteOnlyCell
    from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE

    def cell(ws, v):
        if isinstance(v, bool) or v is None:
            return v
        if isinstance(v, decimal.Decimal):
            return float(v) if v.is_finite() else str(v)
        if isinstance(v, int):
            return v if abs(v) < 10 ** 15 else str(v)              # (Excel keeps 15 digits)
        if isinstance(v, float):
            return v if v == v and abs(v) != float("inf") else str(v)
        if isinstance(v, (dt.datetime, dt.date, dt.time)) and not getattr(v, "tzinfo", None):
            return v
        c = WriteOnlyCell(ws, value=ILLEGAL_CHARACTERS_RE.sub("", str(v))[:32_000])
        c.data_type = "s"                                          # text stays text: =1+1 isn't a formula
        return c
    if len(cols) > 16_384:
        from .services import ApiError
        raise ApiError("Excel has at most 16,384 columns: download it as CSV, or select fewer.")
    wb = Workbook(write_only=True)
    ws = wb.create_sheet("Result")
    ws.append([cell(ws, str(c)) for c in cols])
    for r in rows:
        ws.append([cell(ws, v) for v in r])
    out = io.BytesIO()
    wb.save(out)
    return out.getvalue()


# ── history ───────────────────────────────────────────────────────────────
def note(user, pid: str, target: str, sql: str, secs: float, rows: int | None, error: str = ""):
    if not sql.strip():
        return
    db.x("insert into query_history (sub, project_id, target, sql, at, secs, rows, error) values (?,?,?,?,?,?,?,?)",
         user.sub, pid, target, sql.strip()[:20_000], time.time(), secs, rows, error[:500])
    db.x("delete from query_history where sub=? and id <= (select id from query_history where sub=? order by id desc limit 1 offset ?)",
         user.sub, user.sub, KEEP)


def history(user, pid: str, target: str, n: int = 50) -> list[dict]:
    return db.q("select * from query_history where sub=? and project_id=? and target=? order by id desc limit ?", user.sub, pid, target, n)


def clear(user, pid: str, target: str):
    db.x("delete from query_history where sub=? and project_id=? and target=?", user.sub, pid, target)


async def noted(user, pid: str, target: str, sql: str, coro):
    """Await a query's result, (cols, rows), writing it into the person's history."""
    t0 = time.monotonic()
    try:
        cols, rows = await coro
    except ApiError as e:
        note(user, pid, target, sql, time.monotonic() - t0, None, str(e))
        raise
    note(user, pid, target, sql, time.monotonic() - t0, len(rows or []))
    return cols, rows

"""Stored procedures (Fabric: a warehouse's stored procedures): a saved SQL query with parameters.

Its text names them as {{ name }}; each has a type (text, integer, number, date, boolean) and maybe a default. Run it from its
page with values, from SQL as  EXEC <name>(value, …)  or  EXEC <name> @param = value, …  (on its own lakehouse, as whoever runs it),
from a pipeline's SQL step the same way (values may be {{ … }} there), or with run_saved_query. Values go in as SQL literals of
their type, never as SQL text: a value can't change what the procedure does."""
import datetime as dt
import json
import re
from decimal import Decimal

from . import db
from .services import ApiError, split_sql

TYPES = {"text": "Text", "integer": "Whole number", "number": "Number", "date": "Date", "boolean": "Yes/no"}
PLACEHOLDER = re.compile(r"\{\{\s*([A-Za-z_]\w{0,62})\s*\}\}")
MOST, EXECS = 2_000_000, 500                              # characters, and EXECs, of one script (or one pipeline) with its procedures put in
EXEC = re.compile(r"^\s*exec\s+(\"[^\"]+\"|[A-Za-z_][\w.]*)\s*(.*)$", re.I | re.S)


class Room:
    """What one script or pipeline may still become."""

    def __init__(self):
        self.left, self.execs = MOST, EXECS

    def take(self, length: int, execs: int = 0):
        self.left, self.execs = self.left - length, self.execs - execs
        if self.left < 0:
            raise ApiError(f"Too long with its values and procedures put in: {MOST:,} characters at most.")
        if self.execs < 0:
            raise ApiError(f"Too many EXECs: {EXECS} at most.")


def placeholders(sql: str) -> list[str]:
    """The parameters a text names, in order (each once)."""
    return list(dict.fromkeys(m[1] for m in PLACEHOLDER.finditer(sql or "")))


def _quoted(sql: str) -> list[tuple[int, int]]:
    """Where the text is inside '…', "…", -- … or /* … */ (as split_sql reads it)."""
    out, i, n = [], 0, len(sql)
    while i < n:
        if sql[i] in "'\"":
            q, j = sql[i], i + 1
            while j < n and not (sql[j] == q and sql[j + 1:j + 2] != q):
                j += 2 if sql[j] == q else 1
            out.append((i, j + 1))
            i = j + 1
        elif sql.startswith("--", i):
            j = sql.find("\n", i)
            j = n if j < 0 else j
            out.append((i, j))
            i = j
        elif sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            j = n if j < 0 else j + 2
            out.append((i, j))
            i = j
        else:
            i += 1
    return out


def check_text(sql: str):
    sql = sql or ""
    if len(sql) > MOST:
        raise ApiError(f"A procedure is at most {MOST:,} characters.")
    rest = PLACEHOLDER.sub("", sql)
    if "{{" in rest or "{%" in rest:
        raise ApiError("A procedure's parameters are written {{ name }} (a name only: letters, digits, _).")
    spans, k = _quoted(sql), 0
    for m in PLACEHOLDER.finditer(sql):
        while k < len(spans) and spans[k][1] <= m.start():   # (both in order)
            k += 1
        if k < len(spans) and spans[k][0] <= m.start():
            raise ApiError(f"Write {{{{ {m[1]} }}}} without quotes around it, and not in a comment: the value comes in as a value of its type "
                           f"(e.g. region = {{{{ {m[1]} }}}}; for LIKE: '%' || {{{{ {m[1]} }}}} || '%').")
    if placeholders(sql) and any(EXEC.match(p) for p in split_sql(sql)):
        raise ApiError("A procedure with parameters can't EXEC another one (yet): put that one's statements in.")


def params_of(q: dict) -> list[dict]:
    """The parameters of a saved query: what its text names, with the type and default kept for each."""
    try:
        kept = {p["name"]: p for p in json.loads(q.get("params") or "[]") if isinstance(p, dict) and p.get("name")}
    except (ValueError, TypeError):
        kept = {}
    return [{"name": n, "type": kept.get(n, {}).get("type") if kept.get(n, {}).get("type") in TYPES else "text",
             "default": str(kept.get(n, {}).get("default") or "")} for n in placeholders(q.get("sql") or "")]


def clean(sql: str, params) -> str:
    """What's saved of the parameters (only those the text names)."""
    given = {p.get("name"): p for p in (params or []) if isinstance(p, dict)}
    out = []
    for n in placeholders(sql):
        p = given.get(n, {})
        t = p.get("type") if p.get("type") in TYPES else "text"
        d = str(p.get("default") or "").strip()
        if d:
            literal(t, d, n)                              # (a default that can't be used is said now)
        out.append({"name": n, "type": t, "default": d})
    return json.dumps(out)


def literal(kind: str, value, name: str = "") -> str:
    """A value as a SQL literal of its type."""
    v = "" if value is None else str(value).strip()
    say = f"{name}: " if name else ""
    if kind == "integer":
        if not re.fullmatch(r"[+-]?\d{1,18}", v):
            raise ApiError(f"{say}a whole number, e.g. 12 (not {v!r}).")
        return str(int(v))
    if kind == "number":
        if not re.fullmatch(r"[+-]?(\d{1,30}(\.\d{0,30})?|\.\d{1,30})", v):
            raise ApiError(f"{say}a number written with a point, e.g. 1234.5 (not {v!r}).")
        d = format(Decimal(v), "f")
        return f"DECIMAL '{d}'" if "." in d else d
    if kind == "date":
        try:
            return f"DATE '{dt.date.fromisoformat(v[:10]).isoformat()}'"
        except ValueError:
            raise ApiError(f"{say}a date, e.g. 2024-01-31 (not {v!r}).") from None
    if kind == "boolean":
        if v.lower() not in ("true", "false", "1", "0", "yes", "no"):
            raise ApiError(f"{say}true or false (not {v!r}).")
        return "true" if v.lower() in ("true", "1", "yes") else "false"
    return "'" + v.replace("'", "''") + "'"


def templated(kind: str, expr: str) -> str:
    """A pipeline's {{ … }} value, made a literal of its type when the run renders it."""
    e = f"({expr})"
    return {"integer": f"{{{{ {e} | int }}}}", "number": f"{{{{ {e} | float }}}}", "date": f"DATE {{{{ {e} | string | sql }}}}",
            "boolean": f"{{{{ 'true' if ({e} | string | lower) in ('true', '1', 'yes') else 'false' }}}}"}.get(kind, f"{{{{ {e} | string | sql }}}}")


def render(q: dict, values: dict, templates: bool = False, room: Room | None = None) -> str:
    """The procedure's statements with these values (missing ones: the defaults)."""
    sub = {}
    for p in params_of(q):
        v = values.get(p["name"])
        v = p["default"] if v is None or str(v).strip() == "" else v
        if str(v).strip() == "":
            raise ApiError(f"Give a value for {p['name']} ({q['name']}).")
        s = str(v).strip()
        m = re.fullmatch(r"\{\{((?:(?!\}\}).)+)\}\}", s, re.S)
        if not m and ("{{" in s or "{%" in s):
            raise ApiError(f"{p['name']}: a value, or one {{{{ … }}}} (to join text: {{{{ 'in_' ~ trigger_file }}}}).")
        if m:
            if not templates:
                raise ApiError(f"{p['name']}: a value here, not {{{{ … }}}} (that's for pipelines).")
            sub[p["name"]] = templated(p["type"], m[1].strip())
        else:
            sub[p["name"]] = literal(p["type"], s, p["name"])
    (room or Room()).take(len(q["sql"]) + sum(len(sub[m[1]]) for m in PLACEHOLDER.finditer(q["sql"])))      # (before it's made)
    return PLACEHOLDER.sub(lambda m: sub[m[1]], q["sql"])


def _args(text: str) -> list[str]:
    """Comma-separated values, commas in quotes, brackets and {{ }} kept."""
    out, cur, depth, quote, i = [], "", 0, "", 0
    while i < len(text):
        ch = text[i]
        if quote:
            cur += ch
            if ch == quote:
                if text[i + 1:i + 2] == quote:
                    cur += quote
                    i += 1
                else:
                    quote = ""
        elif ch in "'\"":
            quote, cur = ch, cur + ch
        elif ch in "({[":
            depth, cur = depth + 1, cur + ch
        elif ch in ")}]":
            depth, cur = depth - 1, cur + ch
        elif ch == "," and depth == 0:
            out.append(cur.strip())
            cur = ""
        else:
            cur += ch
        i += 1
    if cur.strip():
        out.append(cur.strip())
    return out


def _value(arg: str) -> str:
    """A value as written in an EXEC: a SQL literal (its value) or {{ … }} (kept)."""
    a = arg.strip()
    if m := re.fullmatch(r"'((?:[^']|'')*)'", a, re.S):
        return m[1].replace("''", "'")
    if m := re.fullmatch(r"(?i)(?:date|timestamp)\s*'([^']*)'", a):
        return m[1]
    if re.fullmatch(r"[+-]?\d+(\.\d+)?", a) or re.fullmatch(r"(?i)true|false", a) or re.fullmatch(r"\{\{.+\}\}", a, re.S):
        return a
    raise ApiError(f"EXEC takes values ('text', 12, DATE '2024-01-31', true{', {{ … }}' if '{' in a else ''}), not {a[:60]!r}.")


def find(pid: str, name: str) -> dict:
    n = name.strip().strip('"')
    key = lambda s: re.sub(r"[\s_]+", "_", s.strip().lower())                 # noqa: E731
    hits = [q for q in db.q("select * from queries where project_id=?", pid) if key(q["name"]) in (key(n), key(n.split(".")[-1]))]
    if not hits:
        raise ApiError(f"There's no saved query called {n} in this workspace (EXEC runs one).")
    if len(hits) > 1:
        raise ApiError(f"Several saved queries are called {n}: rename one.")
    return hits[0]


def is_exec(sql: str) -> bool:
    return bool(EXEC.match(sql or ""))


def expand_one(pid: str, statement: str, catalog: str, templates: bool = False, room: Room | None = None) -> list[str]:
    """EXEC name(…) as the procedure's statements."""
    room = room or Room()
    room.take(0, 1)
    m = EXEC.match(statement)
    q = find(pid, m[1])
    if templates:                                          # (a pipeline's SQL step: its run has no IF/WHILE of Studio's)
        from . import procflow
        if procflow.has_flow(split_sql(q["sql"] or "")):
            raise ApiError(f"{q['name']} has IF / WHILE / variables: run it from Studio, MCP or the SQL editor (EXEC there); a pipeline's SQL step can't yet.")
    if any(is_exec(p) for p in split_sql(q["sql"] or "")):
        raise ApiError(f"{q['name']} EXECs another query itself: EXEC that one, or put its statements in.")
    if q["target"] != f"lakehouse:{catalog}":
        where = q["target"].split(":", 1)[-1]
        raise ApiError(f"{q['name']} runs on {'the eventhouse' if q['target'] == 'eventhouse' else 'lakehouse ' + where}: EXEC it there.")
    rest = m[2].strip()
    if rest.startswith("(") and rest.endswith(")"):
        rest = rest[1:-1]
    params = [p["name"] for p in params_of(q)]
    values: dict = {}
    for k, a in enumerate(_args(rest)):
        named = re.match(r"^@?([A-Za-z_]\w*)\s*(?:=>|=)\s*(.+)$", a, re.S)
        if named and named[1] in params:
            values[named[1]] = _value(named[2])
        elif named and a.startswith("@"):
            raise ApiError(f"{q['name']} has no parameter {named[1]} (it has {', '.join(params) or 'none'}).")
        elif k < len(params):
            values[params[k]] = _value(a)
        else:
            raise ApiError(f"{q['name']} takes {len(params)} value{'s' if len(params) != 1 else ''} ({', '.join(params) or 'none'}).")
    return split_sql(render(q, values, templates, room))


def together(steps: list[dict]):
    """(each is split into statements)"""
    from .services import MAX_SCRIPT
    if sum(len(str(s.get("sql") or "")) + len(str(s.get("inner") or "")) for s in steps) > MAX_SCRIPT:
        raise ApiError(f"The SQL of a pipeline's steps is at most {MAX_SCRIPT:,} characters together.")


def in_steps(pid: str, steps: list[dict], room: Room | None = None) -> list[dict]:
    """A pipeline's steps with EXEC in SQL steps made the procedures' statements (as a run gets them; inner steps too)."""
    room = room or Room()
    together(steps)

    def one(s):
        if s.get("kind") in ("sql", "lookup") and s.get("lakehouse") and is_exec_in(s.get("sql") or ""):
            s = {**s, "sql": expand(pid, s["sql"], s["lakehouse"], templates=True, room=room)}
        if s.get("inner"):
            raw = s["inner"]
            try:
                lst = json.loads(raw) if isinstance(raw, str) else raw
            except ValueError:
                return s
            if isinstance(lst, list):
                lst = [one(x) if isinstance(x, dict) else x for x in lst]
                s = {**s, "inner": json.dumps(lst) if isinstance(raw, str) else lst}
        return s
    return [one(s) for s in steps]


def is_exec_in(sql: str) -> bool:
    return bool(re.search(r"(?im)^[ \t]*exec\s", sql or "")) and any(is_exec(p) for p in split_sql(sql))


def expand(pid: str, sql: str, catalog: str, templates: bool = False, room: Room | None = None) -> str:
    """A script with each EXEC made the procedure's statements (unchanged when there's none)."""
    parts = split_sql(sql or "")
    if not any(is_exec(p) for p in parts):
        return sql
    out, room = [], room or Room()
    for p in parts:
        out += expand_one(pid, p, catalog, templates, room) if is_exec(p) else [p]
    return ";\n".join(out)

# SPDX-License-Identifier: AGPL-3.0-only
"""The column builder of a data product's new major version (docs/data-products.md, "Versions"): what a column that's gone is made
from, without typing SQL. Whatever is clicked together here ends as the same expression over the new version's columns that
products.py keeps and productmigrate.py moves subscribers with.

- combine: columns and the text between them; a column without a value is left out, with its separator
- calculate: + - * / and round() over number columns; the result keeps the old column's type
- a suggestion, worked out from sample rows of both versions (no AI): a column that only got another name, columns joined with
  text, or a simple sum
- in your own words, when AI is on: the model sees the columns' names and types, never a value
- a preview: the old version's rows beside what the expression makes of the new one's, lined up on a column that is unique in both

Everything is read as the person who builds it."""
import datetime as dt
import re
from decimal import Decimal, InvalidOperation

import sqlglot
from sqlglot import exp

from . import products, services as svc
from .services import ApiError

SAMPLE = 20                # rows compared
LOOK = 200                 # rows looked at for a column that lines them up
NUMBER = re.compile(r"^(tinyint|smallint|integer|bigint|real|double|decimal)\b")
TEXT = re.compile(r"^(varchar|char)\b")
PLAIN = re.compile(r"^(tinyint|smallint|integer|bigint|real|double|decimal|varchar|char|boolean|date|time|timestamp|uuid)\b")
KEY = re.compile(r"^(tinyint|smallint|integer|bigint|varchar|char|uuid|decimal)\b")
KEY_NAME = re.compile(r"(^|_)(id|key|no|nr|number|code|uuid|guid)$")
MAX_PARTS = 40


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _name(name: str) -> str:
    """A column as people write it: quoted only when it has to be."""
    return exp.to_identifier(name, quoted=not re.fullmatch(r"[a-z_][a-z0-9_]*", name)).sql(dialect="trino")


def _lit(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


# ── combine: [{"col": name} | {"text": between}] ────────────────────────────────────────────────────────────────────
def _split(parts: list[dict], types: dict[str, str]) -> tuple[str, list[str], list[str], str]:
    """(text before, columns, the separators between them, text after)"""
    if not isinstance(parts, list) or len(parts) > MAX_PARTS:
        raise ApiError(f"Combine at most {MAX_PARTS // 2} columns.")
    cols, seps, text = [], [], ""
    lead = ""
    for x in parts:
        if isinstance(x, dict) and isinstance(x.get("col"), str):
            if x["col"] not in types:
                raise ApiError(f"{x['col']} isn't a column of the new version.")
            if not PLAIN.match(types[x["col"]]):
                raise ApiError(f"{x['col']} holds {types[x['col']].split('(')[0]} values: use Advanced to take a part of it.")
            if cols:
                seps.append(text)
            else:
                lead = text
            cols.append(x["col"])
            text = ""
        elif isinstance(x, dict) and isinstance(x.get("text"), str):
            text += x["text"][:200]
        else:
            raise ApiError("Parts: {\"col\": name} or {\"text\": what's between}.")
    if not cols:
        raise ApiError("Add a column.")
    return lead, cols, seps, text


def _outer(seps: list[str]) -> str:
    """The separator that divides first: one with punctuation before a mere space, then the one used most."""
    return max(dict.fromkeys(seps), key=lambda s: (bool(s.strip()), seps.count(s)))


def _groups(cols: list, seps: list[str]) -> tuple[str, list[tuple[list, list[str]]]]:
    o = _outer(seps)
    out, c, s = [], [cols[0]], []
    for col, sep in zip(cols[1:], seps):
        if sep == o:
            out.append((c, s))
            c, s = [col], []
        else:
            c.append(col)
            s.append(sep)
    return o, [*out, (c, s)]


def combine_sql(parts: list[dict], types: dict[str, str]) -> str:
    lead, cols, seps, tail = _split(parts, types)

    def one(c):
        return f"nullif({_name(c)}, '')" if TEXT.match(types[c]) else f"CAST({_name(c)} AS varchar)"

    def nest(c, s):
        if len(c) == 1:
            return one(c[0])
        o, groups = _groups(c, s)
        return f"concat_ws({_lit(o)}, " + ", ".join(nest(*g) if len(g[0]) == 1 else f"nullif({nest(*g)}, '')" for g in groups) + ")"
    if len(cols) == 1 and not lead and not tail:
        return _name(cols[0]) if TEXT.match(types[cols[0]]) else one(cols[0])
    body = nest(cols, seps)
    return f"concat({', '.join(x for x in (_lit(lead) if lead else '', body, _lit(tail) if tail else '') if x)})" if lead or tail else body


def fill(parts: list[dict], row: dict[str, str | None]) -> str | None:
    """What combine_sql makes of a row, here: for trying templates on the sample."""
    lead, cols, seps, tail = _split(parts, dict.fromkeys(row, "varchar"))

    def nest(c, s):
        if len(c) == 1:
            return row[c[0]] or None
        o, groups = _groups(c, s)
        return o.join(x for x in (nest(*g) for g in groups) if x) or None
    body = nest(cols, seps)
    if lead or tail:
        return None if body is None and len(cols) == 1 else lead + (body or "") + tail
    return body if body is not None or len(cols) == 1 else ""


def said(parts: list[dict]) -> str:
    """Parts in words: "address_line_1, city and state, joined with a comma"."""
    cols = [x["col"] for x in parts if "col" in x]
    seps = [x["text"] for x in parts if "text" in x]
    names = ", ".join(cols[:-1]) + (" and " if len(cols) > 1 else "") + cols[-1]
    word = {", ": "a comma", ",": "a comma", " ": "a space", "-": "a dash", " - ": "a dash", "/": "a slash", "_": "an underscore"}
    how = list(dict.fromkeys(word.get(s, f"“{s}”") for s in seps))
    return names + (f", joined with {' and '.join(how[:3])}" if how else "")


# ── calculate ───────────────────────────────────────────────────────────────────────────────────────────────────────
_CALC = (exp.Column, exp.Identifier, exp.Literal, exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Neg, exp.Paren, exp.Round, exp.Abs)


def calc_sql(formula: str, types: dict[str, str], old_type: str) -> str:
    text = str(formula or "").strip().replace("×", "*").replace("÷", "/").replace("−", "-")
    if not text:
        raise ApiError("Type a formula, like quantity * unit_price.")
    try:
        e = sqlglot.parse_one(text[:2000], read="trino")
    except (sqlglot.errors.SqlglotError, RecursionError):
        raise ApiError("That formula doesn't read: columns, numbers, + - * / and round(), like round(amount * 1.21, 2).") from None
    if sum(1 for _ in e.find_all(exp.Div)) > 30:                       # (each is worked on with all that's under it)
        raise ApiError("At most 30 divisions in one formula.")
    for n in e.walk():
        if not isinstance(n, _CALC) or (isinstance(n, exp.Literal) and n.is_string):
            raise ApiError("Calculate takes columns, numbers, + - * / and round(). For anything else, use Advanced.")
        if isinstance(n, exp.Column):
            if n.name not in types:
                raise ApiError(f"{n.name} isn't a column of the new version.")
            if not NUMBER.match(types[n.name]):
                raise ApiError(f"{n.name} isn't a number.")
    if not list(e.find_all(exp.Column)):
        raise ApiError("Use at least one column of the new version.")

    def exact(n):                                                    # (7 / 2 is 3.5, and by nothing is nothing)
        if isinstance(n, exp.Div):
            by = n.expression
            return exp.Div(this=exp.cast(n.this, "double", dialect="trino"),
                           expression=by if isinstance(by, exp.Literal) else exp.Nullif(this=by, expression=exp.Literal.number(0)), typed=True)
        return n
    for n in reversed(list(e.find_all(exp.Div))):
        new = exact(n.copy())
        if n is e:
            e = new
        else:
            n.replace(new)
    sql = e.sql(dialect="trino")
    return f"CAST({sql} AS {old_type})" if NUMBER.match(old_type) and not isinstance(e, exp.Column) else sql


# ── an expression kept before, back in the builder ──────────────────────────────────────────────────────────────────
def _bare(e):
    """Without what the builder adds itself: nullif(…, '') and casts to varchar."""
    while (isinstance(e, exp.Nullif) and isinstance(e.expression, exp.Literal) and e.expression.is_string and not e.expression.name) \
            or isinstance(e, exp.Paren) or (isinstance(e, exp.Cast) and e.to.this in (exp.DataType.Type.VARCHAR, exp.DataType.Type.TEXT)) \
            or (isinstance(e, exp.Coalesce) and len(e.expressions) == 1 and isinstance(e.expressions[0], exp.Literal) and not e.expressions[0].name):
        e = e.this
    return e


def _parts(e) -> list[dict] | None:
    e = _bare(e)
    if isinstance(e, exp.Column):
        return [{"col": e.name}]
    if isinstance(e, exp.Literal) and e.is_string:
        return [{"text": e.name}]
    if isinstance(e, exp.ConcatWs):
        sep, args = _bare(e.expressions[0]), e.expressions[1:]
        if not (isinstance(sep, exp.Literal) and sep.is_string):
            return None
    elif isinstance(e, exp.Concat):
        sep, args = None, e.expressions
    else:
        return None
    out: list[dict] = []
    for a in args:
        got = _parts(a)
        if got is None:
            return None
        if out and sep is not None:
            out.append({"text": sep.name})
        out += got
    merged: list[dict] = []
    for x in out:
        if "text" in x and merged and "text" in merged[-1]:
            merged[-1] = {"text": merged[-1]["text"] + x["text"]}
        elif x.get("text") != "":
            merged.append(dict(x))
    return merged


def read_back(sql: str, types: dict[str, str], old_type: str) -> dict:
    """{"mode": "combine", "parts"} | {"mode": "calc", "formula"} | {"mode": "sql"}: only what gives the same expression again."""
    try:
        e = sqlglot.parse_one(sql, read="trino")
        same = lambda a: sqlglot.parse_one(a, read="trino").sql(dialect="trino") == e.sql(dialect="trino")      # noqa: E731
        if NUMBER.match(old_type):
            inner = e.this if isinstance(e, exp.Cast) else e
            inner = inner.copy()
            for n in [x for x in inner.find_all(exp.Div)]:
                if isinstance(n.this, exp.Cast):
                    n.set("this", n.this.this)
                if isinstance(n.expression, exp.Nullif):
                    n.set("expression", n.expression.this)
            f = inner.sql(dialect="trino")
            if same(calc_sql(f, types, old_type)):
                return {"mode": "calc", "formula": f}
        else:
            parts = _parts(e)
            if parts and same(combine_sql(parts, types)):
                return {"mode": "combine", "parts": parts}
    except (ApiError, sqlglot.errors.SqlglotError):
        pass
    return {"mode": "sql"}


# ── a suggestion, from sample rows ──────────────────────────────────────────────────────────────────────────────────
def _readings(s: str, vals: dict[str, str], words: bool, most: int = 60) -> list[list[dict]]:
    """The ways a text reads as these values with text between them, each value used once (words: whole words only)."""
    out: list[list[dict]] = []
    steps = [0]

    def go(pos, used, parts):
        steps[0] += 1
        if len(out) >= most or steps[0] > 4000:
            return
        if pos >= len(s):
            if used:
                out.append(parts)
            return
        hits = [c for c, v in vals.items() if c not in used and s.startswith(v, pos)
                and (not words or ((pos == 0 or not (s[pos - 1].isalnum() and v[0].isalnum()))
                                   and (pos + len(v) == len(s) or not (s[pos + len(v)].isalnum() and v[-1].isalnum()))))]
        for c in sorted(hits, key=lambda c: -len(vals[c]))[:4]:
            go(pos + len(vals[c]), used | {c}, [*parts, {"col": c}])
        if not hits:
            if parts and "text" in parts[-1]:
                go(pos + 1, used, [*parts[:-1], {"text": parts[-1]["text"] + s[pos]}])
            else:
                go(pos + 1, used, [*parts, {"text": s[pos]}])
    go(0, frozenset(), [])
    return out


def _enough(hits: int, rows: int) -> bool:
    return rows > 0 and (hits == rows if rows < 5 else hits >= rows * 0.8)


LONG = 500


def guess_text(rows: list[tuple[str, dict[str, str | None]]], fresh: list[str]) -> dict | None:
    """{"parts", "hits"}: the columns and the text between them that give the old values, or None. fresh: columns the new version adds."""
    # (a longer value isn't part of a text of at most 500: cut, it still isn't)
    rows = [(s[:LONG + 1], {c: v and v[:LONG + 1] for c, v in r.items()}) for s, r in rows if s]
    best = None
    for words in (True, False):
        tried = set()
        for s, r in sorted(rows, key=lambda x: -sum(1 for c in fresh if x[1].get(c)))[:3]:
            if len(s) > LONG:                             # (a step per character; such a text isn't put together from columns)
                continue
            for names in (fresh, list(r)):
                vals = {c: r[c] for c in names if r.get(c) and (words or len(r[c]) > 1)}
                for parts in _readings(s, vals, words):
                    k = repr(parts)
                    if k in tried:
                        continue
                    tried.add(k)
                    hits = sum(len(o) <= LONG and fill(parts, x) == o for o, x in rows)
                    text = "".join(p["text"] for p in parts if "text" in p)
                    if not _enough(hits, len(rows)) or (len({o for o, _ in rows}) < 2):
                        continue
                    score = (hits, -sum(ch.isalnum() for ch in text), sum(1 for p in parts if p.get("col") in fresh), -len(parts))
                    if best is None or score > best[0]:
                        best = (score, {"parts": parts, "hits": hits})
        if best:
            return best[1]
    return None


def _num(x) -> Decimal | None:
    try:
        if len(str(x)) > LONG:
            return None
        d = Decimal(str(x))
        return d if d.is_finite() else None
    except InvalidOperation:
        return None


def same_value(old, new, old_type: str) -> bool:
    if old is None or new is None:
        return old is None and new is None
    if NUMBER.match(old_type):
        a, b = _num(old), _num(new)
        return a is not None and b is not None and abs(a - b) <= max(abs(a), Decimal(1)) * (Decimal("1e-6") if old_type == "real" else Decimal("1e-9"))
    return str(old) == str(new)


def guess_sum(rows: list[tuple[str, dict[str, str | None]]], fresh: list[str]) -> dict | None:
    """{"formula", "hits"}: one column times a number, or two columns with + - * /, that give the old numbers."""
    data = [(_num(o), {c: _num(v) for c, v in r.items() if v is not None}) for o, r in rows]
    data = [(o, r) for o, r in data if o is not None]
    if len(data) < 3 or len({o for o, _ in data}) < 3:
        return None
    places = max(0, *(-o.as_tuple().exponent for o, _ in data))
    room = Decimal(1).scaleb(-min(places, 9)) / 2                    # (the old value was rounded to what it shows)
    close = lambda a, b: abs(a - b) <= max(room if places else Decimal(0), abs(a) * Decimal("1e-9"))      # noqa: E731
    names = [c for c in dict.fromkeys([*fresh, *(c for _, r in data for c in r)]) if sum(c in r for _, r in data) >= len(data) * 0.8][:12]

    def hits(f, *cols):
        n = 0
        for o, r in data:
            if all(c in r for c in cols):
                try:
                    n += close(o, f(*(r[c] for c in cols)))
                except (InvalidOperation, ZeroDivisionError):
                    pass
        return n
    for c in names:
        big = max((x for x in data if x[1].get(c)), key=lambda x: abs(x[1][c]), default=None)
        if not big:
            continue
        k = big[0] / big[1][c]
        for digits in range(1, 7):
            kk = Decimal(f"{k:.{digits - 1}e}")
            if kk and _enough(h := hits(lambda a, kk=kk: a * kk, c), len(data)):
                return {"formula": _name(c) if kk == 1 else f"{_name(c)} * {kk:f}", "col": c if kk == 1 else None, "hits": h}
    ops = {"*": lambda a, b: a * b, "+": lambda a, b: a + b, "-": lambda a, b: a - b, "/": lambda a, b: a / b}
    for op, f in ops.items():
        for i, a in enumerate(names):
            for j, b in enumerate(names):
                if i == j or (op in "*+" and j < i) or not (a in fresh or b in fresh):
                    continue
                if _enough(h := hits(f, a, b), len(data)):
                    return {"formula": f"{_name(a)} {op} {_name(b)}", "col": None, "hits": h}
    return None


# ── the two versions' rows ──────────────────────────────────────────────────────────────────────────────────────────
class Gone:
    """A column the latest version has and the draft doesn't: where its values were, and the new columns."""

    def __init__(self, p: dict, ref: str):
        g = next((g for g in products.gaps(p) if g["column"] and f"{g['table']}.{g['column']}" == ref), None)
        if g is None:
            raise ApiError(f"{ref} isn't a column this version leaves out.")
        self.p, self.table, self.column, self.options = p, g["table"], g["column"], g["options"]
        self.version = products.latest(p["id"])
        t = next(t for t in self.version["tables"] if t["table"] == self.table)
        was = {c[0]: c[1] for c in t["columns"]}
        self.type = products_type(was[self.column])
        target = ((p.get("changes") or {}).get("tables") or {}).get(self.table, {}).get("to") or self.table
        self.types = {c: products_type(x) for c, x in products.interface(p)[target]}
        self.fresh = [c for c in self.types if c not in was]
        new = next(x for x in p["tables"] if x["table"] == target)
        self.new = ".".join(_q(x) for x in (p["catalog"], new["schema"], new["table"]))
        at = dt.datetime.fromtimestamp(self.version["at"], dt.UTC).strftime("%Y-%m-%d %H:%M:%S")
        self.old = [".".join(_q(x) for x in (p["catalog"], products.view_schema(p), t["view"]))]
        if t.get("schema"):                                          # (the column left the table itself: as it was when published)
            self.old.append(".".join(_q(x) for x in (p["catalog"], t["schema"], self.table)) + f" FOR TIMESTAMP AS OF TIMESTAMP '{at} UTC'")
        self.shared = [c for c in self.types if c in was and KEY.match(self.types[c]) and products_type(was[c]) == self.types[c]]

    def checked(self, sql: str) -> str:
        """The expression as products.py would keep it (ApiError: why not)."""
        raw = {"tables": (self.p.get("changes") or {}).get("tables") or {}, "columns": {self.table: {self.column: {"expr": sql}}}}
        return products._changes(self.p, raw)["columns"][self.table][self.column]["expr"]


def products_type(t: str) -> str:
    from . import contracts
    return contracts.spelled(t)


async def _keys(user, g: Gone) -> tuple[str, list[list[str]]]:
    """(what the old values are read from, the columns that could line the rows up, best first)."""
    err = None
    for src in g.old:
        cols = ", ".join(f"CAST({_q(c)} AS varchar)" for c in g.shared) or "1"
        try:
            _, rows = await svc.run_sql(user, f"SELECT {cols} FROM {src} WHERE {_q(g.column)} IS NOT NULL LIMIT {LOOK}", catalog=g.p["catalog"], limit=LOOK)
        except ApiError as e:
            err = err or e
            continue
        if not rows or not g.shared:
            return src, []
        order = sorted(range(len(g.shared)), key=lambda i: (not KEY_NAME.search(g.shared[i].lower()), i))
        unique = lambda ix: len({tuple(r[i] for i in ix) for r in rows}) == len(rows) and all(r[i] is not None for r in rows for i in ix)      # noqa: E731
        ones = [[i] for i in order if unique([i])]
        twos = [[i, j] for a, i in enumerate(order[:6]) for j in order[a + 1:6] if unique([i, j])] if not ones else []
        return src, [[g.shared[i] for i in ix] for ix in (ones or twos)[:4]]
    raise ApiError(f"The values of {g.version['version']} can't be read any more, so there's nothing to compare with: {str(err)[:200]}")


async def _rows(user, g: Gone, src: str, key: list[str], sql: str | None, cols: list[str]) -> list[dict]:
    """Sample rows of both versions, lined up: [{key, old, new, cols}]; two new rows for one old one: both are there."""
    k = ", ".join(f"{_q(c)} AS __k{i}" for i, c in enumerate(key))
    n = ", ".join([*(f"{_q(c)} AS __k{i}" for i, c in enumerate(key)), f"CAST(({sql or 'NULL'}) AS varchar) AS __now",
                   *(f"CAST({_q(c)} AS varchar) AS __c{i}" for i, c in enumerate(cols))])
    q = (f"WITH o AS (SELECT {k}, CAST({_q(g.column)} AS varchar) AS __was FROM {src} WHERE {_q(g.column)} IS NOT NULL"
         + "".join(f" AND {_q(c)} IS NOT NULL" for c in key) + f" LIMIT {SAMPLE}) "
         f"SELECT {', '.join([f'CAST(o.__k{i} AS varchar)' for i in range(len(key))] + ['o.__was', 'n.__now'] + [f'n.__c{i}' for i in range(len(cols))])} "
         f"FROM o JOIN (SELECT {n} FROM {g.new}) n ON {' AND '.join(f'o.__k{i} = n.__k{i}' for i in range(len(key)))}")
    _, rows = await svc.run_sql(user, q, catalog=g.p["catalog"], limit=SAMPLE * 5)
    m = len(key)
    return sorted(({"key": [str(x) for x in r[:m]], "old": r[m], "new": r[m + 1], "cols": dict(zip(cols, r[m + 2:]))} for r in rows), key=lambda x: x["key"])


def _once(rows: list[dict]) -> bool:
    return len({tuple(r["key"]) for r in rows}) == len(rows)


async def _preview(user, g: Gone, sql: str, src: str | None, key: list[str]) -> dict:
    """{"key", "rows": [{key, old, new, same}] (what differs first), "hits", "of"}; without a key only what the expression makes."""
    if src and key:
        rows = await _rows(user, g, src, key, sql, [])
        if rows:
            for r in rows:
                r["same"] = same_value(r["old"], r["new"], g.type)
                r.pop("cols")
            return {"key": key, "rows": sorted(rows, key=lambda r: r["same"])[:3], "hits": sum(r["same"] for r in rows), "of": len(rows)}
    _, rows = await svc.run_sql(user, f"SELECT CAST(({sql}) AS varchar) FROM {g.new} LIMIT 3", catalog=g.p["catalog"], limit=3)
    return {"key": [], "rows": [{"key": [], "old": None, "new": r[0], "same": None} for r in rows], "hits": 0, "of": 0}


async def _suggest(user, g: Gone, src: str, keys: list[list[str]]) -> tuple[dict | None, list[str]]:
    """(the suggestion or None, the key that lines the rows up)."""
    cols = [c for c in [*g.fresh, *(c for c in g.types if c not in g.fresh)] if PLAIN.match(g.types[c])][:40]
    for key in keys:
        rows = await _rows(user, g, src, key, None, cols)
        if not rows or not _once(rows):
            continue
        pairs = [(r["old"], r["cols"]) for r in rows]
        fresh = [c for c in g.fresh if c in cols]
        if NUMBER.match(g.type):
            numbers = {c for c in cols if NUMBER.match(g.types[c])}
            s = guess_sum([(o, {c: v for c, v in r.items() if c in numbers}) for o, r in pairs], [c for c in fresh if c in numbers])
            if s:
                what = {"to": s["col"]} if s["col"] in g.fresh else {"mode": "calc", "formula": s["formula"], "sql": g.checked(calc_sql(s["formula"], g.types, g.type))}
                return {**what, "said": s["formula"], "hits": s["hits"], "of": len(rows)}, key
        elif TEXT.match(g.type):
            s = guess_text(pairs, fresh)
            if s:
                one = s["parts"][0].get("col") if len(s["parts"]) == 1 else None
                what = {"to": one} if one in g.fresh else {"mode": "combine", "parts": s["parts"], "sql": g.checked(combine_sql(s["parts"], g.types))}
                return {**what, "said": said(s["parts"]), "hits": s["hits"], "of": len(rows)}, key
        return None, key
    return None, []


SYSTEM = """You write one Trino SQL expression that rebuilds a table's old column from the new table's columns, row by row.
Answer with the expression only: no SELECT, no alias, no explanation, no code fence. Use only the columns listed. Columns may be NULL.
The result must have the old column's type."""


async def _words(user, g: Gone, words: str) -> str:
    from . import aiconfig, aifunctions
    if not aiconfig.allowed(user):
        raise ApiError("AI isn't available to you (a platform admin sets that up in Configuration › AI).")
    conn = aiconfig.default_model(with_key=True)
    if not conn:
        raise ApiError("No AI model is set up (Configuration › AI).")
    words = str(words or "").strip()[:2000]
    if not words:
        raise ApiError("Say how the old column is made from the new ones.")
    ask = (f"Old column: {g.column} ({g.type})\nNew table's columns:\n" + "\n".join(f"- {_name(c)} ({t})" for c, t in g.types.items())
           + f"\n\nHow it's made: {words}")
    text, err = await aifunctions._one_text(aiconfig.quick(conn), SYSTEM, ask)
    if err:
        raise ApiError(f"The AI model didn't answer: {err}")
    m = re.search(r"```(?:sql)?\s*(.*?)```", text or "", re.S)
    sql = (m[1] if m else text or "").strip().rstrip(";").strip()
    if not sql:
        raise ApiError("The AI model gave no expression: say it in other words.")
    try:
        return g.checked(sql)
    except ApiError as e:
        raise ApiError(f"The AI model's answer can't be used: {e} Say it in other words, or use Advanced.") from None


async def build(user, p: dict, body: dict) -> dict:
    """What the builder asks. how: open (the columns, what's kept now, a suggestion), combine (parts), calc (formula), sql or words;
    all but the first give {"sql", "mode", …, "preview"}. key, src: from the first answer, so the rows needn't be lined up again."""
    g = Gone(p, str(body.get("column") or ""))
    how = str(body.get("how") or "open")
    key = [c for c in body.get("key") or [] if c in g.shared][:2]
    n = body.get("src")
    src = g.old[n] if isinstance(n, int) and 0 <= n < len(g.old) else None
    if how == "open":
        from . import aiconfig
        out = {"column": g.column, "version": g.version["version"], "columns": [{"name": c, "type": t, "new": c in g.fresh} for c, t in g.types.items()],
               "number": bool(NUMBER.match(g.type)), "ai": bool(aiconfig.allowed(user) and aiconfig.default_model()), "suggestion": None, "key": [], "src": None}
        try:
            src, keys = await _keys(user, g)
            out["src"] = g.old.index(src)
            out["suggestion"], out["key"] = await _suggest(user, g, src, keys)
            if not out["key"]:
                out["why"] = "No column lines up the rows of both versions, so old and new values can't be compared here."
        except ApiError as e:
            out["why"] = str(e)
        return out
    if how == "combine":
        sql = combine_sql(body.get("parts") or [], g.types)
    elif how == "calc":
        sql = calc_sql(str(body.get("formula") or ""), g.types, g.type)
    elif how == "words":
        sql = await _words(user, g, str(body.get("words") or ""))
    elif how == "sql":
        sql = str(body.get("sql") or "").strip()
        if not sql:
            raise ApiError("Type an expression over the new version's columns.")
    else:
        raise ApiError("how: open, combine, calc, sql or words.")
    sql = g.checked(sql)
    back = read_back(sql, g.types, g.type) if how in ("sql", "words") else {"mode": how}
    return {"sql": sql, **back, "preview": await _preview(user, g, sql, src, key)}

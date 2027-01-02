"""Semantic models: tables with their relationships, and measures defined once, used by data agents, reports
and as SQL views.

A definition (JSON):
    tables         [{"name": "sales", "table": "lh.gold.fact_sales", "description", "columns": {"region": "what it is"}}]
    relationships  [{"from": "sales.customer_id", "to": "customers.id"}]         many rows to one; "inactive": true = only for measures that use it
    dimensions     [{"name": "month", "table": "sales", "expression": "date_trunc('month', order_date)", "description"}]
    measures       [{"name": "revenue", "table": "sales", "expression": "sum(amount)", "format", "description"},
                    {"name": "avg_order", "expression": "[revenue] / nullif([orders], 0)"},        (a calculated one)
                    {"name": "shipped", "table": "sales", "expression": "sum(amount)", "use": ["sales.ship_key"]}]   (by an inactive relationship)
    time           {"date": "dates.day"}     the field every measure can be asked over time by: revenue@ytd, @qtd, @mtd, @py, @year_before, @yoy
    hierarchies    [{"name": "calendar", "levels": ["dates.year", "dates.quarter", "month"]}]   drill paths, top level first (fields)
    measures and dimensions may have a "folder" ("Revenue/Margins"): where they're listed
    a calculated measure may take another over time: [revenue@ytd] - [revenue@py]   (a reference's own time counts)
    a measure may keep "dax": the DAX it was imported from (ossie.py), given back when it's exported
    draft_measures [{"name", "table", "expression", "dax", "why", …}]   imported, not confirmed yet: no query, view or agent uses them

A query asks measures by fields (table.column, or a dimension's name), with filters. Every measure is
aggregated on its own table, joined to what it needs along many-to-one relationships only, so rows
are never counted twice; measures of different tables meet after they were aggregated. Expressions are
Trino SQL of the people who may write in the workspace; queries run as the person who asks."""
import json
import re
import time

from . import db, lakefiles, listcache, services as svc
from .services import ApiError

SCHEMA = """
create table if not exists semantic_models (id integer primary key autoincrement, project_id text, name text, definition text, types text default '{}',
  lakehouse text default '', schema_name text default '', published text default '[]', updated_by text, updated_at real);
create unique index if not exists ux_semantic_models on semantic_models(project_id, name);
"""

NAME = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
TABLE = re.compile(r"^[a-z][a-z0-9_]{0,62}\.[a-z_][a-z0-9_]{0,62}\.[a-z_][a-z0-9_$]{0,127}$")
FIELD = re.compile(r"^([a-z][a-z0-9_]{0,62})\.([a-z_][a-z0-9_$]{0,127})$")
MAX = {"tables": 30, "relationships": 60, "dimensions": 100, "measures": 200, "views": 30, "hierarchies": 20}
FOLDER = re.compile(r"^[\w(][\w .&()-]{0,40}(/[\w(][\w .&()-]{0,40}){0,2}$")
OPS = ("=", "!=", "<", "<=", ">", ">=", "in", "not in", "like", "between", "is null", "is not null")
KEYWORDS = {"and", "or", "not", "null", "true", "false", "case", "when", "then", "else", "end", "in", "is", "between", "like", "distinct", "filter", "where", "over",
            "partition", "by", "order", "asc", "desc", "as", "cast", "try_cast", "interval", "date", "time", "timestamp", "day", "month", "year", "hour", "minute", "second",
            "week", "quarter", "extract", "from", "at", "zone", "double", "varchar", "bigint", "integer", "decimal", "boolean", "real", "rows", "range", "unbounded", "preceding",
            "following", "current", "row", "nulls", "first", "last", "escape", "if", "coalesce", "nullif"}
# over time: what's asked after the @ of a measure -> what it is. The dates of a question are those of its date fields and filters.
TIMES = {"ytd": "Year to date", "qtd": "Quarter to date", "mtd": "Month to date", "py": "Same period last year", "year_before": "The whole year before", "yoy": "Growth on last year"}
DATED = re.compile(r"^(date|timestamp)", re.I)
TOKEN = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|\[[^\]\[]*\]|[A-Za-z_][A-Za-z0-9_$]*|\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|\s+|.", re.S)


def q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def check_expression(text: str, what: str) -> str:
    """One expression: no statements, comments or sub-queries in it."""
    t = (text or "").strip()
    if not t or len(t) > 2000:
        raise ApiError(f"{what}: an expression (2,000 characters at most).")
    depth = 0
    for m in TOKEN.finditer(t):
        k = m[0]
        if k == "(":
            depth += 1
        elif k == ")":
            depth -= 1
            if depth < 0:
                break
        elif k == ";" or k.lower() in ("select", "with", "table", "union", "insert", "delete", "update", "drop", "create", "values"):
            raise ApiError(f"{what}: {k} can't be in an expression.")
    plain = re.sub(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"", "", t)
    if "--" in plain or "/*" in plain:
        raise ApiError(f"{what}: no comments in an expression.")
    if depth or plain.count("'") or plain.count('"'):
        raise ApiError(f"{what}: its brackets or quotes don't match.")
    return t


def around(toks: list[str]) -> list[tuple[str, str, str]]:
    """Each token with the ones before and after it that aren't space ("" at the ends)."""
    after, nxt = [""] * len(toks), ""
    for i in range(len(toks) - 1, -1, -1):
        after[i] = nxt
        nxt = nxt if toks[i].isspace() else toks[i]
    out, before = [], ""
    for k, a in zip(toks, after):
        out.append((k, before, a))
        before = before if k.isspace() else k
    return out


def _qualified(expr: str, table: str, columns: set[str]) -> tuple[str, set[str]]:
    """The expression with its bare column names given their table; and the tables it uses."""
    toks, out, used = TOKEN.findall(expr), [], set()
    for k, before, after in around(toks):
        ident = k[1:-1].replace('""', '"') if k.startswith('"') else k.lower() if re.match(r"[A-Za-z_]", k) else ""
        if not ident or before == "." or (not k.startswith('"') and ident in KEYWORDS and ident not in columns) or after == "(":
            out.append(k)
        elif after == ".":                                    # table.column
            used.add(ident)
            out.append(q(ident))
        elif ident in columns:
            used.add(table)
            out.append(f"{q(table)}.{q(ident)}")
        else:
            out.append(k)
    return "".join(out), used


def refs(expr: str) -> list[str]:
    """The measures a calculated one is made of: [name] (and [name@ytd]: its name)."""
    return [k[1:-1].strip().lower().partition("@")[0].strip() for k in TOKEN.findall(expr) if k.startswith("[")]


def timed_refs(expr: str) -> list[tuple[str, str]]:
    """[(measure, "" or how over time)] of a calculated one: [revenue@ytd] -> ("revenue", "ytd")."""
    out = []
    for k in TOKEN.findall(expr):
        if k.startswith("["):
            n, _, t = k[1:-1].strip().lower().partition("@")
            out.append((n.strip(), t.strip()))
    return out


LONGEST_MEASURE = 100_000                                  # characters, with the measures it names written out


class Model:
    def __init__(self, definition: dict):
        self.d = definition
        self.tables = {t["name"]: t for t in definition.get("tables") or []}
        self.measures = {m["name"]: m for m in definition.get("measures") or []}
        self.dimensions = {x["name"]: x for x in definition.get("dimensions") or []}
        self.time = str((definition.get("time") or {}).get("date") or "")
        self._kept: dict = {}                                  # what's worked out per measure (_once)
        self.calendar = True                                   # the date's table has one row per day (calendar(): looked up)
        self.links: dict[str, list] = {}                       # table -> [(its column, other table, other column)]: many to one
        self.inactive: dict[str, list] = {}                    # "table.column" -> [(other table, other column)]
        for r in definition.get("relationships") or []:
            (a, ac), (b, bc) = r["from"].split("."), r["to"].split(".")
            if r.get("inactive"):
                self.inactive.setdefault(r["from"], []).append((b, bc))
            else:
                self.links.setdefault(a, []).append((ac, b, bc))

    def using(self, use=()) -> dict[str, list]:
        """The relationships for a measure that uses inactive ones: each in place of the active ones between the same two tables."""
        if not use:
            return self.links
        out = {t: list(ls) for t, ls in self.links.items()}
        for f in use:
            a, ac = f.split(".")
            for b, bc in self.inactive.get(f, []):
                out[a] = [(ac, b, bc)] + [x for x in out.get(a, []) if x[1] != b]
        return out

    # ── joins ──
    def paths(self, start: str, use=()) -> dict[str, list]:
        """The tables reachable from one along many-to-one links: {table: [(from, column, to, column), …]}, the shortest way."""
        out, todo, links = {start: []}, [start], self.using(use)
        while todo:
            t = todo.pop(0)
            for col, other, ocol in links.get(t, []):
                if other not in out:
                    out[other] = out[t] + [(t, col, other, ocol)]
                    todo.append(other)
        return out

    def _from(self, start: str, need: set[str], use=()) -> str:
        paths, joins = self.paths(start, use), []
        for t in sorted(need - {start}):
            if t not in paths:
                raise ApiError(f"{start} has no relationship to {t}, so they can't be in one question.")
            for step in paths[t]:
                if step not in joins:
                    joins.append(step)
        ref = lambda n: ".".join(q(p) for p in self.tables[n]["table"].split(".")) + " AS " + q(n)      # noqa: E731
        return "FROM " + ref(start) + "".join(f" LEFT JOIN {ref(b)} ON {q(a)}.{q(ac)} = {q(b)}.{q(bc)}" for a, ac, b, bc in joins)

    # ── fields ──
    def field(self, name: str, columns: dict[str, dict[str, str]]) -> tuple[str, str, set[str], str]:
        """(label, SQL, tables it uses, type) of a field: a dimension, or table.column."""
        name = name.strip().strip('"').lower()
        if "." in name and name not in self.dimensions:       # a dimension with its table's name before it
            t, _, n = name.partition(".")
            if n in self.dimensions and self.dimensions[n]["table"] == t and n not in columns.get(t, {}):
                name = n
        if name in self.dimensions:
            d = self.dimensions[name]
            sql, used = _qualified(d["expression"], d["table"], set(columns.get(d["table"], {})))
            return name, sql, used | {d["table"]}, d.get("type") or ""
        m = FIELD.match(name)
        if not m or m[1] not in self.tables:
            raise ApiError(f"There's no field {name[:80]} (a dimension, or table.column).")
        if m[2] not in columns.get(m[1], {}):
            raise ApiError(f"{m[1]} has no column {m[2]}.")
        return m[2], f"{q(m[1])}.{q(m[2])}", {m[1]}, columns[m[1]][m[2]]

    def _filter(self, f: dict, columns) -> tuple[str, set[str]]:
        _, sql, used, typ = self.field(str(f.get("field") or ""), columns)
        op = str(f.get("op") or "=").strip().lower()
        if op not in OPS:
            raise ApiError(f"A filter's op is one of {', '.join(OPS)}.")
        if op in ("is null", "is not null"):
            return f"{sql} {op.upper()}", used
        v = f.get("value")
        if op in ("in", "not in", "between"):
            vals = v if isinstance(v, list) else [v]
            if not vals or (op == "between" and len(vals) != 2):
                raise ApiError("A filter with between has two values; in has a list." if op == "between" else "A filter with in has a list of values.")
            lit = [literal(x, typ) for x in vals[:500]]
            return (f"{sql} BETWEEN {lit[0]} AND {lit[1]}" if op == "between" else f"{sql} {op.upper()} ({', '.join(lit)})"), used
        if isinstance(v, list) and len(v) == 1:               # (one value in a list)
            v = v[0]
        return f"{sql} {'<>' if op == '!=' else op.upper()} {literal(v, typ)}", used

    # ── over time ──
    def wanted(self, token: str) -> tuple[str, str]:
        """(measure, "" or how over time) of what's asked: revenue, revenue@ytd."""
        m, _, t = token.strip().lower().partition("@")
        if m not in self.measures:
            raise ApiError(f"There's no measure {m[:80]} (there are: {', '.join(self.measures) or 'none'}).")
        if t and t not in TIMES:
            raise ApiError(f"Over time: {', '.join(f'{m}@{k}' for k in TIMES)}.")
        if t and not self.time:
            raise ApiError("Say first which field of the model is its date (Time): then measures can be asked over time.")
        return m, t

    def _dates(self, columns) -> tuple[str, str, set[str]]:
        """(the date as SQL, its table, the tables its dates are told by)."""
        _, sql, used, typ = self.field(self.time, columns)
        if typ and not DATED.match(typ):
            raise ApiError(f"{self.time} is {typ}: the model's date is a date or a timestamp.")
        if len(used) != 1:
            raise ApiError(f"{self.time}: the model's date is of one table.")
        return f"CAST({sql} AS date)", next(iter(used)), set(self.paths(next(iter(used))))

    def _is_date(self, sql: str, used: set[str], columns, fact: str) -> bool:
        """Does a field say something about the dates only (a year, a month name)? It decides which dates are meant."""
        day, table, reach = self._dates(columns)
        if table != fact and self.calendar:
            return used <= reach
        mine = set(re.findall(r'"[^"]+"\."[^"]+"', day))      # several rows a day (what's counted, or orders): only what's made of the date
        got = set(re.findall(r'"[^"]+"\."[^"]+"', sql))
        return bool(got) and got <= mine

    def _plain(self, label: str, sql: str, columns, fact: str) -> None:
        """Refuse a stored part of a date (a year column) where it can't be told which dates it means: it wouldn't move in time."""
        day, table, _ = self._dates(columns)
        if table != fact and self.calendar:
            return
        own = {w for _, c in re.findall(r'"([^"]+)"\."([^"]+)"', day) for w in re.split(r"[^a-z]+", c.lower()) if w}
        part = re.compile("(?:" + "|".join(["calendar", "fiscal", "iso", *map(re.escape, sorted(own, key=len, reverse=True))]) + ")*(?:year|yr|quarter|qtr|month|week|weekday|day)+"
                          "(?:name|number|num|no|nr|of|in|year|month|week|start|key|short|long|abbr)*")
        for t, c in re.findall(r'"([^"]+)"\."([^"]+)"', sql):
            if f'"{t}"."{c}"' in day or not part.fullmatch(re.sub(r"[^a-z]+", "", c.lower())):
                continue
            if t == table or any(DATED.match(x or "") for x in columns.get(t, {}).values()):
                raise ApiError(f"Over time, {label} can't be used: the model's date ({self.time}) is in a table with several rows a day, so {t}.{c} wouldn't move with it. "
                               f"Use a date table as the model's date, or a dimension made of the date itself, such as year({self.time.split('.')[-1]}).")

    def _days(self, how: str, sel: list[str], where: list[str], need: set[str], columns) -> str:
        """SELECT of the dates a question is about, moved in time: (its date fields, _d), every date once per field's values."""
        day, table, _ = self._dates(columns)
        ks = [f"_k{i}" for i in range(len(sel))]
        ctx = f"SELECT DISTINCT {', '.join([*(f'{x} AS {k}' for x, k in zip(sel, ks)), f'{day} AS _d'])} {self._from(table, need | {table})} WHERE {' AND '.join([*where, f'{day} IS NOT NULL'])}"
        cols = "".join(f"{k}, " for k in ks)
        if how == "py":
            # a year back per day; and a February that's whole up to its 28th takes the 29th of the year before with it
            feb = f"month(_d) = 2 AND day(_d) < 28"
            part = ", ".join([*ks, "year(_d)"])
            leap = f"SELECT {cols}_d, count_if({feb}) OVER (PARTITION BY {part}) AS _n FROM ({ctx})"
            return (f"SELECT {cols}date_add('year', -1, _d) AS _d FROM ({ctx}) UNION SELECT {cols}date_add('day', 1, date_add('year', -1, _d)) AS _d FROM ({leap}) "
                    "WHERE _n > 0 AND month(_d) = 2 AND day(_d) = 28 AND day(date_add('day', 1, date_add('year', -1, _d))) = 29")
        every = f"SELECT DISTINCT {day} AS _d {self._from(table, {table})} WHERE {day} IS NOT NULL"
        group = f" GROUP BY {', '.join(ks)}" if ks else ""
        ends = f"SELECT {cols}max(_d) AS _hi FROM ({ctx}){group}"
        span = {"ytd": "date_trunc('year', c._hi) AND c._hi", "qtd": "date_trunc('quarter', c._hi) AND c._hi", "mtd": "date_trunc('month', c._hi) AND c._hi",
                "year_before": "date_add('year', -1, date_trunc('year', c._hi)) AND date_add('day', -1, date_trunc('year', c._hi))"}[how]
        return f"SELECT {''.join(f'c.{k}, ' for k in ks)}e._d FROM ({ends}) AS c JOIN ({every}) AS e ON e._d BETWEEN {span}"

    # ── the query ──
    def sql(self, measures: list[str], by: list[str], filters: list[dict], columns: dict[str, dict[str, str]], order: str = "", desc: bool = True, limit: int = 1000,
            having: list[dict] | None = None) -> str:
        """having: conditions on measures asked for ({"measure", "op", "value": a number or another measure asked}), after they're added up."""
        asked = list(dict.fromkeys(self.wanted(m) for m in measures))
        want = {(m, t): m + (f"_{t}" if t else "") for m, t in asked}
        if len(set(want.values())) != len(want):
            raise ApiError("Two of the measures asked for would have the same name.")
        fields = [self.field(b, columns) for b in by]
        # every measure with a table that's needed, as it is or moved in time (growth needs both)
        base = list(dict.fromkeys(p for m, t in asked for p in self._bases(m, t)))
        labels, taken = [], {*want.values(), *(b for b, _ in base)}
        for lab, *_ in fields:                                # two columns of one name (or a measure's): the second gets a number
            n, k = lab, 2
            while n in labels or n in taken:
                n, k = f"{lab}_{k}", k + 1
            labels.append(n)
        if not base:
            raise ApiError("Ask for at least one measure.")
        groups: dict[tuple, list[str]] = {}                    # (table, the inactive relationships it uses, over time) -> measures
        for m, h in base:
            groups.setdefault((self.measures[m]["table"], tuple(sorted(self.measures[m].get("use") or ())), h), []).append(m)
        name = lambda m, h: q(m + (f"@{h}" if h else ""))                      # noqa: E731
        parts = []
        for (fact, use, how), ms in groups.items():
            need, sel, where, dsel, dwhere, dneed, join = {fact}, [], [], [], [], set(), ""
            for (_, sql, used, _), lab in zip(fields, labels):
                if how and self._is_date(sql, used, columns, fact):
                    dsel.append(sql)
                    dneed |= used
                    sel.append(f"_p._k{len(dsel) - 1} AS {q(lab)}")
                    continue
                if how:
                    self._plain(lab, sql, columns, fact)
                need |= used
                sel.append(f"{sql} AS {q(lab)}")
            for f in filters:
                w, used = self._filter(f, columns)
                if how and self._is_date(self.field(str(f.get("field") or ""), columns)[1], used, columns, fact):
                    dwhere.append(w)
                    dneed |= used
                    continue
                if how:
                    self._plain(str(f.get("field")), self.field(str(f.get("field") or ""), columns)[1], columns, fact)
                need |= used
                where.append(w)
            if how:
                day, table, _ = self._dates(columns)
                need |= {table}
                join = f" JOIN ({self._days(how, dsel, dwhere, dneed, columns)}) AS _p ON _p._d = {day}"
            for m, h in base:
                if (m, h) in [(x, how) for x in ms]:
                    sql, used = _qualified(self.measures[m]["expression"], fact, set(columns.get(fact, {})))
                    need |= used
                    sel.append(f"{sql} AS {name(m, h)}")
                elif len(groups) > 1:
                    sel.append(f"NULL AS {name(m, h)}")
            # (without fields GROUP BY () still says that everything is added up: a column on its own is refused, not one row of it answered)
            group = f" GROUP BY {', '.join(str(i + 1) for i in range(len(labels)))}" if labels else " GROUP BY ()"
            parts.append(f"SELECT {', '.join(sel)} {self._from(fact, need, use)}{join}" + (f" WHERE {' AND '.join(where)}" if where else "") + group)
        keys = [q(x) for x in labels]
        if len(parts) > 1:                                     # what each table said meets by the fields (an aggregate per table is one value)
            inner = f"SELECT {', '.join([*keys, *(f'max({name(m, h)}) AS {name(m, h)}' for m, h in base)])} FROM ({' UNION ALL '.join(parts)})" + \
                    (f" GROUP BY {', '.join(str(i + 1) for i in range(len(keys)))}" if keys else "")
        else:
            inner = parts[0]

        def value(m, t):
            if t != "yoy":
                return self._calc(m, t)
            now, before = self._calc(m), self._calc(m, "py")
            return f"(CAST({now} AS double) - {before}) / nullif({before}, 0)"
        out = f"SELECT {', '.join([*keys, *(f'{value(m, t)} AS {q(n)}' for (m, t), n in want.items())])} FROM ({inner}) AS _m"
        conds = []
        for h in having or []:
            if not isinstance(h, dict):
                raise ApiError("A condition on a measure is {measure, op, value}.")
            def term(x):
                if isinstance(x, (int, float)) and not isinstance(x, bool):
                    return repr(float(x))
                if isinstance(x, str) and re.fullmatch(r"-?\d+(\.\d+)?", x.strip()):
                    return repr(float(x))
                w = self.wanted(str(x))
                if w not in want:
                    raise ApiError(f"A condition can be on a measure that's asked for (in measures), not {str(x)[:80]}.")
                return value(*w)
            op = str(h.get("op") or "").strip()
            if op not in ("<", "<=", ">", ">=", "=", "!="):
                raise ApiError("A condition on a measure has op < <= > >= = or !=.")
            conds.append(f"{term(h.get('measure'))} {'<>' if op == '!=' else op} {term(h.get('value'))}")
        if conds:
            out += " WHERE " + " AND ".join(conds)
        o = order.strip().lower()
        if m := re.fullmatch(r'["`]?(.+?)["`]?(?:\s+(asc|desc))?["`]?', o[:500]):      # ("total_sales" DESC, as SQL has it)
            o, desc = m[1].strip(' "`'), desc if not m[2] else m[2] == "desc"
        o = o.replace("@", "_")
        if o:
            names, bys = list(want.values()), [b.strip().lower() for b in by]
            if o not in names and o not in labels and o not in bys:
                raise ApiError(f"Order by a measure or field that's asked for, not {o[:80]}.")
            o = labels[bys.index(o)] if o not in names and o not in labels else o
            out += f" ORDER BY {q(o)} {'DESC' if desc else 'ASC'} NULLS LAST"
        return out + f" LIMIT {max(1, min(int(limit or 1000), 10_000))}"

    def _base(self, m: str, seen=()) -> list[str]:
        """The measures with a table that one is made of."""
        if m in seen:
            raise ApiError(f"Measure {m} is made of itself.")
        x = self.measures.get(m)
        if x is None:
            raise ApiError(f"There's no measure {m[:80]}.")
        rs = refs(x["expression"])
        return self._once(("base", m), lambda: list(dict.fromkeys(b for r in rs for b in self._base(r, (*seen, m))))) if rs else [m]

    def _once(self, key, make):
        """What's worked out for a measure, once: measures name each other, and one named twice at every level would double it every time."""
        if key not in self._kept:
            self._kept[key] = make()
        return self._kept[key]

    def length(self, m: str, how: str = "") -> int:
        """How long a measure's SQL is, at most, with those it names written out."""
        e = self.measures[m]["expression"]
        if not refs(e):
            return 2 * len(e) + len(m) + 20
        return self._once(("length", m, how), lambda: len(e) + sum(
            40 + self.length(r) + 2 * self.length(r, "py") if (t or how) == "yoy" else 2 + self.length(r, t or how) for r, t in timed_refs(e)))

    def check_length(self, m: str) -> None:
        if max(self.length(m), self.length(m, "yoy")) > LONGEST_MEASURE:
            raise ApiError(f"Measure {m} is too long with the measures it's made of written out: make it of fewer, or of simpler ones.")

    def _bases(self, m: str, how: str = "") -> list[tuple[str, str]]:
        """(measure with a table, how over time) pairs one is made of, asked over time `how` (a reference's own time counts; growth needs both)."""
        if not refs(self.measures[m]["expression"]):
            return [(m, h) for h in (("", "py") if how == "yoy" else (how,))]
        return self._once(("bases", m, how), lambda: list(dict.fromkeys(
            p for r, t in timed_refs(self.measures[m]["expression"]) for p in self._bases(r, t or how))))

    def over_time(self, m: str) -> bool:
        """Is a measure made of one taken over time ([revenue@ytd])? Then only a question can say which dates (not a view)."""
        return self._once(("over", m), lambda: any(t or self.over_time(r) for r, t in timed_refs(self.measures[m]["expression"])))

    def _calc(self, m: str, how: str = "") -> str:
        x = self.measures[m]
        self.check_length(m)
        if not refs(x["expression"]):
            return q(m + (f"@{how}" if how else ""))

        def one(k):
            n, _, t = k[1:-1].strip().lower().partition("@")
            n, t = n.strip(), t.strip() or how
            if t == "yoy":
                now, before = self._calc(n), self._calc(n, "py")
                return f"((CAST({now} AS double) - {before}) / nullif({before}, 0))"
            return self._calc(n, t)
        return "(" + "".join(one(k) if k.startswith("[") else k for k in TOKEN.findall(x["expression"])) + ")"


def literal(v, typ: str) -> str:
    """A filter's value as SQL of the field's type."""
    t = (typ or "").lower()
    if v is None:
        return "NULL"
    s = str(v).strip()
    if re.match(r"(tinyint|smallint|integer|bigint|real|double|decimal)", t):
        if not re.fullmatch(r"-?\d+(\.\d+)?([eE][+-]?\d+)?", s):
            raise ApiError(f"{s[:40]!r} isn't a number.")
        return s
    if t == "boolean":
        if s.lower() not in ("true", "false"):
            raise ApiError(f"{s[:40]!r} isn't true or false.")
        return s.lower()
    if t == "date" and re.fullmatch(r"\d{4}-\d\d-\d\d", s):
        return f"DATE '{s}'"
    if t.startswith("timestamp") or t == "date":
        m = re.fullmatch(r"(\d{4}-\d\d-\d\d)(?:[T ](\d\d:\d\d(?::\d\d(?:\.\d{1,6})?)?))?(Z| UTC|[+-]\d\d:\d\d)?", s)
        if not m:
            raise ApiError(f"{s[:40]!r} isn't a date or time (2026-01-31 or 2026-01-31 10:00).")
        time = m[2] or "00:00:00"
        zone = "" if not m[3] else " UTC" if m[3].strip() in ("Z", "UTC") else f" {m[3]}"
        return f"TIMESTAMP '{m[1]} {time}{zone}'"
    if not t and isinstance(v, (int, float)) and not isinstance(v, bool):
        return repr(v)
    return "'" + str(v).replace("'", "''") + "'"


def clean(d) -> dict:
    """A definition, checked on its own (its tables and columns: check_tables)."""
    d = d if isinstance(d, dict) else {}
    out = {k: [] for k in MAX}
    for k, n in MAX.items():
        if len(d.get(k) or []) > n:
            raise ApiError(f"At most {n} {k}.")
    text = lambda x, k, n=500: " ".join(str(x.get(k) or "").split())[:n]          # noqa: E731
    names: set[str] = set()

    def name(x, what):
        n = str(x.get("name") or "").strip().lower()
        if not NAME.match(n):
            raise ApiError(f"{what} {n[:80]!r}: lowercase letters, digits and _, starting with a letter" + (" (lakehouse.schema.table goes under Table)." if what.startswith("Table") and "." in n else "."))
        return n
    for t in d.get("tables") or []:
        called, ref = (str(t.get(k) or "").strip().lower() for k in ("name", "table"))
        if TABLE.match(called) and ref in ("", called):        # the table itself where it's called something
            ref, called = called, ""
        n = name({"name": called or (ref.split(".")[-1] if TABLE.match(ref) else "")}, "Table, called")
        if not TABLE.match(ref):
            raise ApiError(f"Table {n}: lakehouse.schema.table.")
        if n in {x["name"] for x in out["tables"]}:
            raise ApiError(f"There are two tables called {n}.")
        cols = {str(k).lower(): " ".join(str(v).split())[:300] for k, v in (t.get("columns") or {}).items() if str(v).strip()}
        out["tables"].append({"name": n, "table": ref, "description": text(t, "description"), "columns": cols})
    if not out["tables"]:
        raise ApiError("Add at least one table.")
    tables = {t["name"] for t in out["tables"]}
    for r in d.get("relationships") or []:
        a, b = str(r.get("from") or "").strip().lower(), str(r.get("to") or "").strip().lower()
        for x in (a, b):
            m = FIELD.match(x)
            if not m or m[1] not in tables:
                raise ApiError(f"Relationship {a[:60]} → {b[:60]}: table.column of the model's tables.")
        if a.split(".")[0] == b.split(".")[0]:
            raise ApiError("A relationship joins two different tables (add a table twice, under another name, for one with itself).")
        if (a, b) not in {(x["from"], x["to"]) for x in out["relationships"]}:
            out["relationships"].append({"from": a, "to": b, **({"inactive": True} if r.get("inactive") in (True, "true", "yes", "on") else {})})
    for kind, what in (("dimensions", "Dimension"), ("measures", "Measure")):
        for x in d.get(kind) or []:
            n = name(x, what)
            if n in names:
                raise ApiError(f"{n}: there's a measure or dimension of that name already.")
            names.add(n)
            e = check_expression(x.get("expression"), f"{what} {n}")
            t = str(x.get("table") or "").strip().lower()
            calc = kind == "measures" and refs(e)
            if not calc and t not in tables:
                raise ApiError(f"{what} {n}: pick the table it's of.")
            if kind == "dimensions" and refs(e):
                raise ApiError(f"Dimension {n}: measures can't be in it.")
            item = {"name": n, "expression": e, "description": text(x, "description"), "table": "" if calc else t}
            folder = "/".join(p.strip() for p in str(x.get("folder") or "").split("/") if p.strip())
            if folder:
                if not FOLDER.match(folder):
                    raise ApiError(f"{what} {n}: a folder is a name, or up to three like Revenue/Margins (letters, digits, spaces, & ( ) . - _).")
                item["folder"] = folder
            if kind == "measures":
                item["format"] = text(x, "format", 30)
                use = x.get("use") or []
                use = list(dict.fromkeys(str(u).strip().lower() for u in (use.split(",") if isinstance(use, str) else use) if str(u).strip()))
                for u in use:
                    if calc:
                        raise ApiError(f"Measure {n}: one made of others uses no relationship of its own.")
                    if u not in {r["from"] for r in out["relationships"] if r.get("inactive")}:
                        raise ApiError(f"Measure {n}: {u[:80]} isn't the many side of an inactive relationship.")
                if use:
                    item["use"] = use
                dax = str(x.get("dax") or "").strip()
                if dax:                                        # (what it was in Power BI: given back on export)
                    item["dax"] = dax[:8000]
            out[kind].append(item)
    date = str(((d.get("time") or {}) if isinstance(d.get("time"), dict) else {}).get("date") or "").strip().lower()
    if date:
        if date not in {x["name"] for x in out["dimensions"]} and not ((f := FIELD.match(date)) and f[1] in tables):
            raise ApiError(f"Time: {date[:80]} isn't a field of the model (a dimension, or table.column).")
        out["time"] = {"date": date}
        offer = (d["time"] or {}).get("offer")
        if offer is not None:                                  # which times are offered to people and agents (all can be asked)
            out["time"]["offer"] = [t for t in TIMES if t in [str(o).strip().lower() for o in (offer if isinstance(offer, list) else str(offer).split(","))]]
    hidden = list(dict.fromkeys(str(h).strip().lower() for h in d.get("hidden") or [] if isinstance(h, str)))[:2000]
    hidden = [h for h in hidden if (f := FIELD.match(h)) and f[1] in tables]
    if hidden:                                                 # columns kept out of the field lists
        out["hidden"] = hidden
    place = {}
    for t, p in (d.get("layout") if isinstance(d.get("layout"), dict) else {}).items():
        try:
            if t in tables:                                    # where its box is in the diagram
                place[t] = [max(0, min(8000, round(float(v)))) for v in p][:2]
        except (TypeError, ValueError, OverflowError):
            continue
    place = {t: p for t, p in place.items() if len(p) == 2}
    if place:
        out["layout"] = place
    for hh in d.get("hierarchies") or []:                     # drill paths: fields of the model, the top level first
        if not isinstance(hh, dict) or not isinstance(hh.get("levels"), list):
            raise ApiError("A hierarchy is a name and a list of levels.")
        n = name(hh, "Hierarchy")
        if n in {x["name"] for x in out["hierarchies"]}:
            raise ApiError(f"There are two hierarchies called {n}.")
        levels = [str(v).strip().lower() for v in (hh.get("levels") or []) if str(v).strip()]
        if not 2 <= len(levels) <= 6 or len(set(levels)) != len(levels):
            raise ApiError(f"Hierarchy {n}: 2 to 6 different levels, the top one first.")
        for v in levels:
            if v not in {x["name"] for x in out["dimensions"]} and not ((f := FIELD.match(v)) and f[1] in tables):
                raise ApiError(f"Hierarchy {n}: {v[:80]} isn't a field of the model (a dimension, or table.column).")
        out["hierarchies"].append({"name": n, "levels": levels})
    for x in out["measures"]:                                  # a reference over time: a time there is, with the model's date
        for r, t in timed_refs(x["expression"]):
            if t and (t not in TIMES or not out.get("time")):
                raise ApiError(f"Measure {x['name']}: [{r}@{t}] is " + (f"one of {', '.join('@' + k for k in TIMES)}." if t not in TIMES else "over time: say first which field is the model's date (Time)."))
    m = Model(out)
    for n in m.measures:
        m._base(n)                                             # (what it's made of is there, and not itself)
        m.check_length(n)
    drafts = d.get("draft_measures") or []
    if not isinstance(drafts, list) or len(drafts) > MAX["measures"]:
        raise ApiError(f"At most {MAX['measures']} draft measures.")
    for x in drafts:                                           # imported, waiting for a person to confirm them: checked loosely, used by nothing
        if not isinstance(x, dict):
            raise ApiError("A draft measure is {name, table, expression, dax, why}.")
        n = name(x, "Draft measure")
        if n in names:
            raise ApiError(f"Draft measure {n}: there's a measure or dimension of that name already.")
        names.add(n)
        e = str(x.get("expression") or "").strip()
        try:
            e = check_expression(e, f"Draft measure {n}") if e else ""
        except ApiError:
            e = ""
        t = str(x.get("table") or "").strip().lower()
        folder = "/".join(p.strip() for p in str(x.get("folder") or "").split("/") if p.strip())
        item = {"name": n, "table": t if t in tables else "", "expression": e, "description": text(x, "description"), "format": text(x, "format", 30),
                **({"folder": folder} if folder and FOLDER.match(folder) else {}), "dax": str(x.get("dax") or "").strip()[:8000], "why": text(x, "why", 300)}
        out.setdefault("draft_measures", []).append(item)
    for v in d.get("views") or []:
        n, ms, by = name(v, "View"), [str(x).strip().lower() for x in v.get("measures") or []], [str(x).strip().lower() for x in v.get("by") or []]
        if n in {x["name"] for x in out["views"]}:
            raise ApiError(f"There are two views called {n}.")
        if not ms:
            raise ApiError(f"View {n}: measures of this model.")
        for x in ms:
            try:
                m.wanted(x)
            except ApiError as e:
                raise ApiError(f"View {n}: {e}") from None
        out["views"].append({"name": n, "measures": ms, "by": by})
    return out


# ── kept in Studio ────────────────────────────────────────────────────────
def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        if "product_sub_id" not in {r[1] for r in c.execute("pragma table_info(semantic_models)")}:
            c.execute("alter table semantic_models add column product_sub_id integer")   # (a data product's copy: productsubs.py)


def _row(r: dict) -> dict:
    return {**r, "definition": json.loads(r["definition"]), "types": json.loads(r["types"] or "{}"), "published": json.loads(r["published"] or "[]")}


def list_for(pid: str, shared: bool = False) -> list[dict]:
    """This workspace's models; with shared, also those other workspaces share with it (read-only here: "shared_from")."""
    out = [_row(r) for r in db.q("select * from semantic_models where project_id=? order by name", pid)]
    if shared:
        from . import itemshares
        ids = itemshares.model_ids_shared_with(pid)
        out += [{**_row(r), "shared_from": r["project_id"]} for r in db.q("select * from semantic_models order by name") if r["id"] in ids]
    return out


def readable(pid: str, mid: int) -> dict:
    """A model of this workspace, or one shared with it (then "shared_from" names its own workspace)."""
    try:
        return get(pid, mid)
    except ApiError:
        from . import itemshares
        r = db.q("select * from semantic_models where id=?", mid) if itemshares.is_shared("model", mid, pid) else []
        if not r:
            raise
        return {**_row(r[0]), "shared_from": r[0]["project_id"]}


def get(pid: str, mid: int) -> dict:
    r = db.q("select * from semantic_models where project_id=? and id=?", pid, mid)
    if not r:
        raise ApiError("Semantic model not found.")
    return _row(r[0])


def model(x: dict) -> Model:
    """With its dimensions' types (found when it was saved)."""
    d = json.loads(json.dumps(x["definition"]))
    for dim in d["dimensions"]:
        dim["type"] = x["types"].get(dim["name"], "")
    m = Model(d)
    m.calendar = x["types"].get("@calendar", "yes") == "yes"
    return m


async def calendar(user, x: dict, cols: dict) -> dict:
    """The model, knowing whether its date's table has one row per day (a date table): then everything in it, and what it's related to, says which
    dates are meant. In another table (orders, say) only the date itself does."""
    m = model(x)
    if not m.time or "@calendar" in x["types"]:
        return x
    day, table, _ = m._dates(cols)
    _, rows = await svc.run_sql(user, f"SELECT count({day}) = count(DISTINCT {day}) {m._from(table, {table})}", catalog=x["definition"]["tables"][0]["table"].split(".")[0])
    return {**x, "types": {**x["types"], "@calendar": "yes" if str(rows[0][0]).lower() == "true" else "no"}}


async def columns_shown(user, d: dict) -> dict[str, dict[str, str]]:
    """columns() for a page: at most listcache.LISTS seconds old, where nothing changed in Studio."""
    return await listcache.kept(("columns", user.sub, json.dumps([[t["name"], t["table"]] for t in d["tables"]])), listcache.LISTS, lambda: columns(user, d))


async def columns(user, d: dict) -> dict[str, dict[str, str]]:
    """{table of the model: {column: type}}, as the person sees them."""
    by_lh: dict[str, dict] = {}
    for t in d["tables"]:
        lh, s, n = t["table"].split(".")
        by_lh.setdefault(lh, {}).setdefault((s, n), []).append(t["name"])
    out = {t["name"]: {} for t in d["tables"]}
    for lh, want in by_lh.items():
        names = ", ".join("'" + s.replace("'", "''") + "'" for s in sorted({s for s, _ in want}))
        _, rows = await svc.run_sql(user, f"SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns WHERE table_schema IN ({names}) "
                                          "ORDER BY 1, 2, ordinal_position", catalog=lh, limit=50_000)
        for s, n, c, typ in rows:
            for name in want.get((s, n), []):
                out[name][c] = typ
    from . import sharing
    for t in d["tables"]:                    # (a table shared with the workspace: its lakehouse's listing may not show it)
        if not out[t["name"]] and sharing.is_shared(t["table"]):
            try:
                _, rows = await svc.run_sql(user, "SHOW COLUMNS FROM " + ".".join('"' + p + '"' for p in t["table"].split(".")), catalog=t["table"].split(".")[0], limit=2_000)
            except ApiError:
                continue
            out[t["name"]] = {r[0]: r[1] for r in rows if len(r) >= 2}
    return out


async def save(user, pid: str, mid: int | None, name: str, definition) -> int:
    """Checked against the tables as they are: every measure and dimension must be valid SQL."""
    name = (name or "").strip().lower()
    if not NAME.match(name):
        raise ApiError("Name: lowercase letters, digits and _, starting with a letter.")
    if mid:
        locked(pid, mid)
    d, types = await checked(user, pid, clean(kept(pid, mid, definition)))
    if [x for x in list_for(pid) if x["name"] == name and x["id"] != mid]:
        raise ApiError(f"There's a semantic model called {name} already.")
    vals = (name, dumps(d), json.dumps(types), user.username, time.time())
    if mid:
        from . import audit
        audit.renamed(get(pid, mid)["name"], name)
        db.x("update semantic_models set name=?, definition=?, types=?, updated_by=?, updated_at=? where project_id=? and id=?", *vals, pid, mid)
        return mid
    return db.x("insert into semantic_models (name, definition, types, updated_by, updated_at, project_id) values (?,?,?,?,?,?)", *vals, pid)


def locked(pid: str, mid: int):
    """A data product's copy of a model (product_sub_id) changes only with the subscription (productsubs.py)."""
    r = db.q("select product_sub_id from semantic_models where project_id=? and id=?", pid, int(mid))
    if r and r[0].get("product_sub_id"):
        raise ApiError("This model comes with a data product's version: it changes when the workspace moves to another version, "
                       "and goes when the subscription ends. Copy it into a model of your own to change it.")


async def checked(user, pid: str, d: dict) -> tuple[dict, dict]:
    """(the definition, its dimensions' types) once every table, relationship, measure, dimension and view is checked against
    the tables as they are, as `user`."""
    from . import sharing
    for t in d["tables"]:
        if not sharing.usable(pid, t["table"]):
            raise ApiError(f"{t['table']} isn't in this workspace, nor shared with it.")
    cols = await columns(user, d)
    for t in d["tables"]:
        if not cols[t["name"]]:
            raise ApiError(f"There's no table {t['table']} (or you can't read it).")
    for r in d["relationships"]:
        for side in (r["from"], r["to"]):
            t, c = side.split(".")
            if c not in cols[t]:
                raise ApiError(f"Relationship: {t} has no column {c}.")
    for hh in d.get("hierarchies") or []:                     # (a level's column is there: drilling fails later otherwise)
        for v in hh["levels"]:
            if "." in v and v.split(".", 1)[1] not in cols.get(v.split(".", 1)[0], {}):
                raise ApiError(f"Hierarchy {hh['name']}: {v.split('.')[0]} has no column {v.split('.', 1)[1]}.")
    if d.get("time"):
        Model(d)._dates(cols) if d["time"]["date"] not in {x["name"] for x in d["dimensions"]} else None
    m, types, lh = Model(d), {}, d["tables"][0]["table"].split(".")[0]
    for x in d["dimensions"]:
        sql, used = _qualified(x["expression"], x["table"], set(cols[x["table"]]))
        try:
            _, rows = await svc.run_sql(user, f"SELECT typeof(max({sql})) {m._from(x['table'], used | {x['table']})} WHERE false", catalog=lh)
            types[x["name"]] = rows[0][0]
        except ApiError as e:
            raise ApiError(f"Dimension {x['name']}: {_why(e)}") from None
    for x in d["measures"]:
        try:
            await svc.run_sql(user, "EXPLAIN (TYPE VALIDATE) " + m.sql([x["name"]], [], [], cols), catalog=lh)
        except ApiError as e:
            raise ApiError(f"Measure {x['name']}: {_why(e)}") from None
    typed = model({"definition": d, "types": types})
    if typed.time and d["measures"]:
        try:
            typed._dates(cols)
            x = await calendar(user, {"definition": d, "types": types}, cols)
            types, typed = x["types"], model(x)
            for one in d["measures"]:                          # the first that's about the dates (a count of products isn't)
                try:
                    sql = typed.sql([f"{one['name']}@ytd"], [], [], cols)
                except ApiError:
                    continue
                await svc.run_sql(user, "EXPLAIN (TYPE VALIDATE) " + sql, catalog=lh)
                break
        except ApiError as e:
            raise ApiError(f"Time: {_why(e)}") from None
    for v in d["views"]:
        try:
            await svc.run_sql(user, "EXPLAIN (TYPE VALIDATE) " + typed.sql(v["measures"], v["by"], [], cols), catalog=lh)
        except ApiError as e:
            raise ApiError(f"View {v['name']}: {_why(e)}") from None
    return d, types


def kept(pid: str, mid: int | None, definition):
    """A definition with what an editor that doesn't know of them leaves out (the YAML, an older page): the draft measures, and the
    DAX of a measure whose expression didn't change."""
    if not mid or not isinstance(definition, dict):
        return definition
    try:
        old = get(pid, mid)["definition"]
    except ApiError:
        return definition
    d = dict(definition)
    ms = [dict(x) if isinstance(x, dict) else x for x in d.get("measures") or []]
    have = {str(x.get("name") or "").strip().lower() for x in ms if isinstance(x, dict)}
    if "draft_measures" not in d and old.get("draft_measures"):
        d["draft_measures"] = [x for x in old["draft_measures"] if x["name"] not in have]
    dax = {x["name"]: x for x in old.get("measures") or [] if x.get("dax")}
    for x in ms:
        if isinstance(x, dict) and "dax" not in x and (o := dax.get(str(x.get("name") or "").strip().lower())) and " ".join(str(x.get("expression") or "").split()) == " ".join(o["expression"].split()):
            x["dax"] = o["dax"]
    d["measures"] = ms
    return d


async def confirm(user, pid: str, mid: int, measure: str, expression: str | None = None, table: str | None = None, discard: bool = False) -> dict:
    """A draft measure made a measure (as it is, or with another expression), checked like every other; or dropped."""
    locked(pid, mid)
    x = get(pid, mid)
    d = json.loads(json.dumps(x["definition"]))
    n = str(measure or "").strip().lower()
    one = next((m for m in d.get("draft_measures") or [] if m["name"] == n), None)
    if one is None:
        raise ApiError(f"There's no draft measure {n[:80]} (there are: {', '.join(m['name'] for m in d.get('draft_measures') or []) or 'none'}).")
    d["draft_measures"] = [m for m in d["draft_measures"] if m["name"] != n]
    if not discard:
        e = str(expression if expression is not None else one["expression"]).strip()
        if not e:
            raise ApiError(f"{n} has no Trino expression yet: give it one.")
        t = str(table if table is not None else one["table"]).strip().lower()
        d["measures"].append({"name": n, "table": "" if refs(e) else t, "expression": e, "description": one["description"], "format": one["format"],
                              **({"folder": one["folder"]} if one.get("folder") else {}), **({"dax": one["dax"]} if one.get("dax") else {})})
    await save(user, pid, mid, x["name"], d)
    return {"measure": n, "confirmed": not discard, "discarded": bool(discard), "draft_measures": [m["name"] for m in d["draft_measures"]]}


def _why(e: Exception) -> str:
    t = re.sub(r"^line \d+:\d+: ", "", str(e))
    if m := re.search(r"""'"?(?:\w+"?\.)?"?([^'"]+)"?' must be an aggregate expression""", t):
        return f"Say how {m[1]} is added up, such as sum({m[1]})."
    if re.search(r"Function '?divide'? not registered", t, re.I):
        return "There's no DIVIDE here: write a / nullif(b, 0)."
    if m := re.search(r"Function '?(\w+)'? not registered", t, re.I):
        return f"There's no function {m[1]} (formulas are Trino SQL)."
    return t[:300]


async def compile(user, x: dict, measures, by=(), filters=(), order: str = "", desc: bool = True, limit: int = 1000, having=()) -> str:
    cols = await columns(user, x["definition"])
    if any("@" in str(m) for m in measures):
        x = await calendar(user, x, cols)
    return model(x).sql(list(measures), list(by), list(filters), cols, order, desc, limit, list(having))


async def ask(user, x: dict, measures, by=(), filters=(), order: str = "", desc: bool = True, limit: int = 1000, having=(), leaving=None) -> dict:
    """leaving: async (sql) -> warning, before it runs (an answer leaving the platform: dlp.check_download_now); raises to refuse."""
    sql = await compile(user, x, measures, by, filters, order, desc, limit, having)
    warned = (await leaving(sql)) if leaving else ""
    cols, rows = await svc.run_sql(user, sql, catalog=x["definition"]["tables"][0]["table"].split(".")[0], limit=max(1, min(int(limit), 10_000)))
    return {"sql": sql, "columns": list(cols), "rows": rows, **({"warning": warned} if warned else {})}


def formats(x: dict) -> dict[str, str]:
    """{answer column: its measure's format} ("$,.0f", ".1%", ...): a measure, and each of its times (growth: a percentage)."""
    fmt = {}
    for m in x["definition"]["measures"]:
        for t in ("", *TIMES):
            fmt[m["name"] + (f"_{t}" if t else "")] = ".1%" if t == "yoy" else m.get("format") or ""
    fmt.update({m["name"]: m.get("format") or "" for m in x["definition"]["measures"]})
    return {k: v for k, v in fmt.items() if v}


def shown(x: dict, columns, rows) -> list[list]:
    """The rows as a person reads them: measures in their format (growth as a percentage), nothing as a dash."""
    fmt = formats(x)

    def one(c, v):
        f = fmt.get(c)
        if v is None or not f or isinstance(v, (str, bool)):
            return "–" if v is None else v
        try:
            if "$" in f:                            # (a currency: -$1,234, not $-1,234)
                f = f.replace("$", "")
                sign = "-" if v < 0 else "+" if f.startswith("+") else ""
                return sign + "$" + format(abs(v), f.lstrip("+-( "))
            return format(v, f)
        except (ValueError, TypeError):            # a format of reports only (d3's)
            return v
    return [[one(c, v) for c, v in zip(columns, r)] for r in rows]


async def coverage(user, x: dict, cols: dict) -> dict[str, tuple[str, str]]:
    """{table with measures: (first date, last date)} of the model's data, as the person sees it (none when there's no date, or it can't be said)."""
    m = model(x)
    if not m.time:
        return {}
    try:
        day, table, _ = m._dates(cols)
    except ApiError:
        return {}
    out, lh = {}, x["definition"]["tables"][0]["table"].split(".")[0]
    for fact in list(dict.fromkeys(v["table"] for v in m.measures.values() if v["table"]))[:4]:
        if table != fact and table not in m.paths(fact):
            continue
        try:
            _, rows = await svc.run_sql(user, f"SELECT min({day}), max({day}) {m._from(fact, {fact, table})}", catalog=lh)
        except ApiError:
            continue
        if rows and rows[0][0] is not None:
            out[fact] = (str(rows[0][0])[:10], str(rows[0][1])[:10])
    return out


async def values(user, x: dict, name: str, cols: dict) -> str:
    """What a field holds: a few of its values, or from what to what."""
    m = model(x)
    _, sql, used, typ = m.field(name, cols)
    t = sorted(used)[0] if len(used) == 1 else next((d["table"] for n, d in m.dimensions.items() if n == name.split(".")[-1]), sorted(used)[0])
    lh, src = x["definition"]["tables"][0]["table"].split(".")[0], m._from(t, used | {t})
    if re.match(r"(tinyint|smallint|integer|bigint|real|double|decimal|date|time)", typ or ""):
        _, r = await svc.run_sql(user, f"SELECT min({sql}), max({sql}) {src}", catalog=lh)
        return f"{name} goes from {r[0][0]} to {r[0][1]}"
    _, r = await svc.run_sql(user, f"SELECT DISTINCT substr(CAST({sql} AS varchar), 1, 60) {src} LIMIT 16", catalog=lh, limit=16)
    return f"{name} holds {', '.join(repr(str(v[0])) for v in r[:15])}" + (", …" if len(r) > 15 else "")


# ── as views, and in reports ──────────────────────────────────────────────
def base_view(x: dict, fact: str, cols: dict[str, dict[str, str]]) -> tuple[str, dict[tuple[str, str], str]]:
    """The SELECT of a table with everything it's related to, one row per row of its own; and what each
    (table, column) is called in it."""
    m = model(x)
    names, sel, taken = {}, [], set()

    def add(expr, name, key=None):
        n, k = name, 2
        while n in taken:
            n, k = f"{name}_{k}", k + 1
        taken.add(n)
        sel.append(f"{expr} AS {q(n)}")
        if key:
            names[key] = n
    reach = m.paths(fact)
    for t in [fact, *sorted(set(reach) - {fact})]:
        for c in cols.get(t, {}):
            add(f"{q(t)}.{q(c)}", c if t == fact else f"{t}_{c}", (t, c))
    for dim in m.dimensions.values():
        sql, used = _qualified(dim["expression"], dim["table"], set(cols.get(dim["table"], {})))
        if (used | {dim["table"]}) <= set(reach):
            add(sql, dim["name"], ("", dim["name"]))
    return f"SELECT {', '.join(sel)} {m._from(fact, set(reach))}", names


def metric(x: dict, name: str, cols, names: dict[tuple[str, str], str], m: Model | None = None) -> str | None:
    """A measure on its base view's columns (None: it needs another table than the view has)."""
    m = m or model(x)
    return m._once(("metric", name), lambda: _metric(x, name, cols, names, m))


def _metric(x: dict, name: str, cols, names, m: Model) -> str | None:
    e = m.measures[name]["expression"]
    if any(t for _, t in timed_refs(e)):                  # (over time: only a question says which dates)
        return None
    if refs(e):
        m.check_length(name)
        parts = []
        for k in TOKEN.findall(e):
            if k.startswith("["):
                inner = metric(x, k[1:-1].strip().lower(), cols, names, m)
                if inner is None:
                    return None
                parts.append(f"({inner})")
            else:
                parts.append(k)
        return "".join(parts)
    t = m.measures[name]["table"]
    if m.measures[name].get("use"):                        # (the view is joined by the active relationships)
        return None
    sql, used = _qualified(e, t, set(cols.get(t, {})))
    if not all((u, next(iter(cols.get(u, {"": ""})))) in names for u in used | {t}):
        return None
    if any(c not in cols.get(u, {}) for u, c in re.findall(r'"([a-z][a-z0-9_]*)"\."([^"]+)"', sql)):
        return None
    return re.sub(r'"([a-z][a-z0-9_]*)"\."([^"]+)"', lambda k: q(names[(k[1], k[2])]) if (k[1], k[2]) in names else k[0], sql)


async def publish(user, pid: str, mid: int, lakehouse: str, schema: str) -> dict:
    """The model as views in a schema: one per table with measures (joined to what it's related to), and the
    model's own views. Reports get the measures with the first kind."""
    from . import reports as rpt
    x = get(pid, mid)
    if lakefiles.project_of(lakehouse) != pid or not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", schema or ""):
        raise ApiError("Pick a lakehouse of this workspace and a schema (lowercase letters, digits and _).")
    cols = await columns(user, x["definition"])
    if any("@" in m for v in x["definition"]["views"] for m in v["measures"]):
        x = await calendar(user, x, cols)
    m = model(x)
    facts = list(dict.fromkeys(v["table"] for v in m.measures.values() if v["table"]))
    todo = {f"{x['name']}_{f}": base_view(x, f, cols) for f in facts}
    sqls = {n: s for n, (s, _) in todo.items()}
    for v in x["definition"]["views"]:
        if v["name"] in sqls:
            raise ApiError(f"View {v['name']}: that's the name of the model's own view.")
        sqls[v["name"]] = re.sub(r" LIMIT \d+$", "", m.sql(v["measures"], v["by"], [], cols))
    await svc.run_sql(user, f"CREATE SCHEMA IF NOT EXISTS {svc._q(lakehouse, schema)}")
    _, rows = await svc.run_sql(user, f"SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = '{schema}'", catalog=lakehouse)
    there, mine = {n: t for n, t in rows}, {p.split(".")[2] for p in x["published"] if p.startswith(f"{lakehouse}.{schema}.")}
    clash = sorted(n for n in sqls if n in there and n not in mine)
    if clash:
        raise ApiError(f"{schema} already has {', '.join(clash)}, which this model didn't make: pick another schema, or rename it.")
    for n, sql in sqls.items():
        await svc.run_sql(user, f"CREATE OR REPLACE VIEW {svc._q(lakehouse, schema, n)} SECURITY INVOKER AS {sql}")
        if (ref := f"{lakehouse}.{schema}.{n}") not in x["published"]:       # (known as the model's, also when a later one fails)
            x["published"].append(ref)
            db.x("update semantic_models set published=? where id=?", json.dumps(x["published"]), mid)
    now = [f"{lakehouse}.{schema}.{n}" for n in sqls]
    db.x("update semantic_models set lakehouse=?, schema_name=?, published=? where id=?", lakehouse, schema, json.dumps(now), mid)
    gone = [p for p in x["published"] if p not in now]
    for p in gone:
        try:
            await svc.run_sql(user, f"DROP VIEW IF EXISTS {svc._q(*p.split('.'))}")
        except ApiError:
            pass
    notes = []
    try:
        async with rpt.Superset(user) as sc:
            for n, (_, names) in todo.items():
                ds = await sc.ensure_dataset(lakehouse, schema, n)
                rpt.remember_dataset(pid, ds, lakehouse, schema, n)
                await rpt.set_metrics(ds, _metrics(x, n, cols, names))
    except Exception:                                     # noqa: BLE001 — the views are there; a chart is given them when it's added (give)
        notes.append("Reports get the measures when a chart on these views is added in Studio.")
    return {"views": now, "dropped": gone, "notes": notes}


def _metrics(x: dict, view: str, cols, names) -> list[dict]:
    fact, m = view[len(x["name"]) + 1:], model(x)          # (a measure of a related table would count its rows once per row here)
    return [{"name": k, "expression": e, "label": v["description"] or k.replace("_", " "), "format": v.get("format") or ""}
            for k, v in m.measures.items() if {m.measures[b]["table"] for b in m._base(k)} == {fact} and (e := metric(x, k, cols, names, m)) is not None]


async def give(user, dataset: int, catalog: str, schema: str, view: str):
    """The measures of a published view to a report's dataset, as they are now: publishing can't when its person
    has never opened the reports service."""
    from . import reports as rpt
    for r in db.q("select * from semantic_models where lakehouse=? and schema_name=?", catalog, schema):
        x = _row(r)
        if f"{catalog}.{schema}.{view}" in x["published"] and view.startswith(x["name"] + "_") and view[len(x["name"]) + 1:] in model(x).tables:
            cols = await columns(user, x["definition"])
            await rpt.set_metrics(dataset, _metrics(x, view, cols, base_view(x, view[len(x["name"]) + 1:], cols)[1]))
            return


def _expand_view_expr(m, fact: str, name: str) -> str:
    """Expand a measure's expression for its published base view (resolving [measure] references recursively)."""
    e = m.measures[name]["expression"]
    if refs(e):
        m.check_length(name)
        parts = []
        for k in TOKEN.findall(e):
            if k.startswith("["):
                inner = _expand_view_expr(m, fact, k[1:-1].strip().lower())
                parts.append(f"({inner})")
            else:
                parts.append(k)
        return "".join(parts)
    # In a published base view, fact columns keep their bare name; joined table cols are prefixed <table_col>
    return re.sub(r'\b([a-z][a-z0-9_]*)\.([a-z][a-z0-9_]*)\b',
                  lambda k: q(k[2]) if k[1] == fact else q(f"{k[1]}_{k[2]}"), e)


def measures_of(catalog: str, schema: str, view: str) -> list[dict]:
    """The measures a report can use on a published view (with compiled SQL expression and format)."""
    ref = f"{catalog}.{schema}.{view}"
    for r in db.q("select * from semantic_models where lakehouse=? and schema_name=?", catalog, schema):
        x = _row(r)
        if ref in x["published"] and view.startswith(x["name"] + "_"):
            m, fact = model(x), view[len(x["name"]) + 1:]
            if fact in m.tables:
                return [{"name": n, "description": v["description"], "format": v.get("format") or "",
                         "expression": _expand_view_expr(m, fact, n)}
                        for n, v in m.measures.items()
                        if set(m.measures[b]["table"] for b in m._base(n)) == {fact} and m.length(n) <= LONGEST_MEASURE
                        and not any(m.measures[b].get("use") for b in m._base(n)) and not m.over_time(n)]
    return []


# ── for a model (the AI kind) ─────────────────────────────────────────────
def described(x: dict, cols: dict[str, dict[str, str]], limit: int = 12_000) -> str:
    m, out, hide = model(x), ["Measures (ask for them by name):"], set(x["definition"].get("hidden") or [])
    for n, v in m.measures.items():
        out.append(f"- {n}: {v['description'] or v['expression']}" + (f" [{v['format']}]" if v.get("format") else ""))
    offer = (x["definition"].get("time") or {}).get("offer")
    times = [k for k in TIMES if offer is None or k in offer]
    if m.time and times:
        out.append(f"Each measure also over time (by {m.time}): " + ", ".join(f"<measure>@{k} ({TIMES[k].lower()})" for k in times) + ".")
    for hh in x["definition"].get("hierarchies") or []:
        if not any(v in hide for v in hh["levels"]):          # (one through a hidden column isn't told)
            out.append(f"Drill path {hh['name']}: " + " > ".join(hh["levels"]) + " (group by a level, then by the next one with a filter on the value)")
    out.append("Fields to group or filter by:")
    for n, v in m.dimensions.items():
        out.append(f"- {n} ({v.get('type') or 'derived'}): {v['description'] or v['expression']}")
    for t in m.tables.values():
        fields = ", ".join(f"{t['name']}.{c} {typ}" + (f" ({t['columns'][c]})" if t["columns"].get(c) else "") for c, typ in cols.get(t["name"], {}).items() if f"{t['name']}.{c}" not in hide)
        out.append(f"- {t['name']}{': ' + t['description'] if t['description'] else ''}: {fields}")
    text = "\n".join(out)
    return text if len(text) <= limit else text[:limit] + " …"


def dumps(d: dict) -> str:
    return json.dumps(d, ensure_ascii=False)

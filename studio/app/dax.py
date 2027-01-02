"""DAX measures as Trino SQL of a semantic model (semantic.py), by rules for the common patterns; what they don't cover is left
to the AI and a person (ossie.py). The rules:

    SUM AVERAGE MIN MAX COUNT COUNTA DISTINCTCOUNT (T[c])    sum(c) avg(c) min(c) max(c) count(c) count(DISTINCT c)
    COUNTROWS(T), COUNTROWS(FILTER(T, cond))                 count(*), count(*) FILTER (WHERE cond)
    SUMX AVERAGEX MINX MAXX COUNTX (T, row expression)        sum(row expression) …
    DIVIDE(a, b[, alt]) and a / b                            CAST(a AS double) / nullif(b, 0)   (coalesce(…, alt))
    CALCULATE(x, T[c] = v, T[c] IN {…}, KEEPFILTERS(…), FILTER(T, cond))   x's aggregates with FILTER (WHERE …)
    [Measure]                                                [measure] (or its formula, where it's mixed with aggregates)
    TOTALYTD TOTALQTD TOTALMTD (x, D[d])                     [x@ytd] [x@qtd] [x@mtd]
    CALCULATE(x, SAMEPERIODLASTYEAR(D[d]) | DATEADD(D[d], -1, YEAR) | DATESYTD(D[d]) | PARALLELPERIOD(D[d], -1, YEAR) | PREVIOUSYEAR(D[d]))
                                                             [x@py] [x@ytd] [x@year_before]
    IF ISBLANK BLANK COALESCE ABS ROUND RELATED DATE TRUE FALSE NOT AND OR, && || & + - * / = <> < <= > >=

(D[d] must be the model's date, its `time`; an aggregate taken over time becomes a measure of its own, "<name>_base".)
Differences that stay: CALCULATE's filter on a column replaces a question's filter on it in DAX; here both count. DAX compares
text without case."""
import re

TOKENS = re.compile(r"""(?P<ws>\s+|//[^\n]*|--[^\n]*|/\*.*?\*/)|(?P<str>"(?:[^"]|"")*")|(?P<tab>'(?:[^']|'')*')|(?P<br>\[(?:[^\]]|\]\])*\])|"""
                    r"""(?P<num>\d+(?:\.\d*)?(?:[eE][+-]?\d+)?|\.\d+)|(?P<id>[A-Za-z_][A-Za-z0-9_.]*)|(?P<op>&&|\|\||<>|<=|>=|==|[-+*/&^=<>(),{}])""", re.S)
AGG = {"SUM": "sum", "AVERAGE": "avg", "MIN": "min", "MAX": "max", "COUNT": "count", "COUNTA": "count", "DISTINCTCOUNT": "count(DISTINCT", "DISTINCTCOUNTNOBLANK": "count(DISTINCT"}
AGGX = {"SUMX": "sum", "AVERAGEX": "avg", "MINX": "min", "MAXX": "max", "COUNTX": "count"}
TOTAL = {"TOTALYTD": "ytd", "TOTALQTD": "qtd", "TOTALMTD": "mtd"}
DATES = {"DATESYTD": "ytd", "DATESQTD": "qtd", "DATESMTD": "mtd", "SAMEPERIODLASTYEAR": "py", "PREVIOUSYEAR": "year_before"}
SCALAR = {"ABS": "abs", "ROUND": "round", "COALESCE": "coalesce", "INT": "floor", "SQRT": "sqrt", "POWER": "power", "UPPER": "upper", "LOWER": "lower", "LEN": "length"}
PLAIN = re.compile(r"^[a-z_][a-z0-9_]*$")
WORDS = {"and", "or", "not", "null", "true", "false", "case", "when", "then", "else", "end", "in", "is", "between", "like", "distinct", "filter", "where", "date",
         "time", "timestamp", "day", "month", "year", "hour", "minute", "second", "week", "quarter", "from", "at", "zone", "row", "rows", "range", "first", "last"}


class NoRule(Exception):
    """A DAX expression the rules don't cover (why)."""


# ── reading DAX ───────────────────────────────────────────────────────────
def tokens(text: str) -> list[tuple[str, str]]:
    out, i = [], 0
    while i < len(text):
        m = TOKENS.match(text, i)
        if not m:
            raise NoRule(f"can't read {text[i:i + 20]!r}")
        i = m.end()
        if m.lastgroup != "ws":
            out.append((m.lastgroup, m[0]))
    return out


class _Parser:
    def __init__(self, text: str):
        self.t, self.i = tokens(text), 0

    def peek(self, k=0):
        return self.t[self.i + k] if self.i + k < len(self.t) else ("end", "")

    def take(self, value=None):
        k = self.peek()
        if value is not None and k[1].upper() != value:
            raise NoRule(f"expected {value}, not {k[1] or 'the end'}")
        self.i += 1
        return k

    def parse(self):
        if self.peek()[1] == "=":                              # (a measure written as "= SUM(…)")
            self.take()
        e = self.expr()
        if self.peek()[0] != "end":
            raise NoRule(f"didn't expect {self.peek()[1]}")
        return e

    def expr(self, level=0):
        ops = [("||",), ("&&",), ("=", "==", "<>", "<", "<=", ">", ">=", "IN"), ("&",), ("+", "-"), ("*", "/"), ("^",)]
        if level == len(ops):
            return self.unary()
        left = self.expr(level + 1)
        while self.peek()[1].upper() in ops[level] and self.peek()[0] in ("op", "id"):
            op = self.take()[1].upper()
            op = "=" if op == "==" else op
            if op == "IN":
                right = self.primary()
                if right[0] != "set":
                    raise NoRule("IN takes a list in { }")
            else:
                right = self.expr(level + 1)
            left = ("bin", op, left, right)
        return left

    def unary(self):
        k = self.peek()
        if k[1] in ("-", "+"):
            self.take()
            x = self.unary()
            return ("neg", x) if k[1] == "-" else x
        if k[0] == "id" and k[1].upper() == "NOT" and self.peek(1)[1] != "(":
            self.take()
            return ("not", self.expr(2))
        return self.primary()

    def primary(self):
        kind, v = self.take()
        if kind == "num":
            return ("num", v)
        if kind == "str":
            return ("str", v[1:-1].replace('""', '"'))
        if kind == "br":
            return ("ref", v[1:-1].replace("]]", "]").strip())
        if kind == "tab" or (kind == "id" and self.peek()[0] == "br"):
            table = v[1:-1].replace("''", "'") if kind == "tab" else v
            if self.peek()[0] == "br":
                return ("col", table, self.take()[1][1:-1].replace("]]", "]").strip())
            return ("table", table)
        if kind == "id":
            name = v.upper()
            if name in ("VAR", "RETURN", "EVALUATE"):
                raise NoRule("VAR / RETURN")
            if self.peek()[1] == "(":
                self.take()
                args = []
                while self.peek()[1] != ")":
                    args.append(self.expr())
                    if self.peek()[1] == ",":
                        self.take()
                    elif self.peek()[1] != ")":
                        raise NoRule(f"didn't expect {self.peek()[1] or 'the end'} in {name}")
                self.take(")")
                return ("call", name, args)
            if name in ("TRUE", "FALSE"):
                return ("bool", name == "TRUE")
            return ("table", v)
        if v == "(":
            e = self.expr()
            self.take(")")
            return ("par", e)
        if v == "{":
            items = []
            while self.peek()[1] != "}":
                items.append(self.expr())
                if self.peek()[1] == ",":
                    self.take()
            self.take("}")
            return ("set", items)
        raise NoRule(f"didn't expect {v or 'the end'}")


def parse(text: str):
    return _Parser(text or "").parse()


def measure_refs(text: str) -> list[str]:
    """The [measures] a DAX expression names (and T[x] where x isn't a column: callers decide)."""
    try:
        return [v[1:-1].replace("]]", "]").strip() for k, v in tokens(text or "") if k == "br"]
    except NoRule:
        return []


# ── as SQL ────────────────────────────────────────────────────────────────
class Names:
    """What the DAX names are in the model. tables {dax table (lower): Poldrix table}; columns {(dax table, dax column) (lower): (Poldrix table,
    column)}; measures {dax name (lower): Poldrix name}; formulas {Poldrix name: E} of measures translated here (they can be written out
    where one is mixed with aggregates); time: the model's date (table.column) or "" (the first date asked over time becomes it)."""

    def __init__(self, tables=None, columns=None, measures=None, formulas=None, time: str = "", reserved=()):
        self.tables, self.columns, self.measures = tables or {}, columns or {}, measures or {}
        self.formulas, self.time = formulas if formulas is not None else {}, time
        self.reserved = set(reserved) | set(self.measures.values())          # (names taken in the model: a new measure gets another)


class E:
    """A part of a measure: SQL once it's known which table the measure is of (render(home, where)); the tables it aggregates, the
    measures it names, whether it's a plain value."""
    MOST, written = 1_000_000, 0                          # characters for one measure, all its parts counted (translate starts at 0)

    def __init__(self, render, tables=frozenset(), refs=frozenset(), const=False):
        self.tables, self.refs, self.const = frozenset(tables), frozenset(refs), const

        def limited(h, w):
            out = render(h, w)
            E.written += len(out)
            if E.written > E.MOST:                        # (measures that name each other twice at every level, written out)
                raise NoRule("too long with the measures it names written out")
            return out
        self.render = limited


def _col_sql(t: str, c: str, home: str) -> str:
    c = c if PLAIN.match(c) and c not in WORDS else '"' + c.replace('"', '""') + '"'
    return c if t == home else f"{t}.{c}"


def _lit(node) -> str:
    if node[0] == "num":
        return node[1]
    if node[0] == "str":
        return "'" + node[1].replace("'", "''") + "'"
    if node[0] == "bool":
        return "true" if node[1] else "false"
    raise NoRule("a list holds plain values")


class _T:
    def __init__(self, names: Names, target: str):
        self.n, self.target, self.helpers, self.inline = names, target, [], False

    # (a column, a table, a date)
    def column(self, node) -> tuple[str, str]:
        key = (node[1].lower(), node[2].lower())
        if key not in self.n.columns:
            raise NoRule(f"there's no column {node[1]}[{node[2]}] in the model")
        return self.n.columns[key]

    def table(self, node) -> str:
        name = node[1] if node[0] == "table" else ""
        if name.lower() not in self.n.tables:
            raise NoRule(f"there's no table {name or 'there'} in the model")
        return self.n.tables[name.lower()]

    def date(self, node) -> None:
        if node[0] != "col":
            raise NoRule("a time function takes the date column")
        t, c = self.column(node)
        if not self.n.time:
            self.n.time = f"{t}.{c}"
        elif self.n.time != f"{t}.{c}":
            raise NoRule(f"over time by {t}.{c}, while the model's date is {self.n.time}")

    # (on rows: what's added up, and conditions)
    def row(self, node):
        """(render(home), tables) of a row expression."""
        k = node[0]
        if k in ("num", "str", "bool"):
            return (lambda h, s=_lit(node): s), set()
        if k == "col":
            t, c = self.column(node)
            return (lambda h: _col_sql(t, c, h)), {t}
        if k == "par":
            r, ts = self.row(node[1])
            return (lambda h: f"({r(h)})"), ts
        if k == "neg":
            r, ts = self.row(node[1])
            return (lambda h: f"-{r(h)}"), ts
        if k == "not":
            r, ts = self.row(node[1])
            return (lambda h: f"NOT ({r(h)})"), ts
        if k == "bin":
            op, a, b = node[1], node[2], node[3]
            if op == "IN":
                ra, ts = self.row(a)
                vals = ", ".join(_lit(v) for v in b[1])
                return (lambda h: f"{ra(h)} IN ({vals})"), ts
            ra, ta = self.row(a)
            rb, tb = self.row(b)
            sql = {"&&": "AND", "||": "OR", "&": "||", "^": "^"}.get(op, op)
            if op == "^":
                return (lambda h: f"power({ra(h)}, {rb(h)})"), ta | tb
            if op == "/":
                return (lambda h: f"CAST({ra(h)} AS double) / {rb(h)}"), ta | tb
            return (lambda h: f"{ra(h)} {sql} {rb(h)}"), ta | tb
        if k == "call":
            fn, args = node[1], node[2]
            if fn == "RELATED" and len(args) == 1:
                return self.row(args[0])
            if fn in ("TRUE", "FALSE") and not args:
                return (lambda h, v=fn.lower(): v), set()
            if fn == "BLANK" and not args:
                return (lambda h: "NULL"), set()
            if fn == "DATE" and len(args) == 3 and all(a[0] == "num" for a in args):
                y, mo, d = (int(float(a[1])) for a in args)
                return (lambda h: f"DATE '{y:04d}-{mo:02d}-{d:02d}'"), set()
            if fn == "ISBLANK" and len(args) == 1:
                r, ts = self.row(args[0])
                return (lambda h: f"{r(h)} IS NULL"), ts
            if fn in ("AND", "OR") and len(args) == 2:
                return self.row(("bin", "&&" if fn == "AND" else "||", ("par", args[0]), ("par", args[1])))
            if fn == "NOT" and len(args) == 1:
                return self.row(("not", ("par", args[0])))
            if fn == "IF" and len(args) in (2, 3):
                parts = [self.row(a) for a in args]
                return (lambda h: f"CASE WHEN {parts[0][0](h)} THEN {parts[1][0](h)}" + (f" ELSE {parts[2][0](h)}" if len(parts) == 3 else "") + " END"), set().union(*(p[1] for p in parts))
            if fn in SCALAR:
                parts = [self.row(a) for a in args]
                return (lambda h: f"{SCALAR[fn]}({', '.join(p[0](h) for p in parts)})"), set().union(set(), *(p[1] for p in parts))
            raise NoRule(f"{fn} on rows has no rule")
        raise NoRule("this part of a row expression has no rule")

    def condition(self, node):
        """(render(home), tables) of one filter of CALCULATE (or None: a time one, returned as (None, how))."""
        if node[0] == "call":
            fn, args = node[1], node[2]
            if fn == "KEEPFILTERS" and len(args) == 1:
                return self.condition(args[0])
            if fn == "FILTER" and len(args) == 2:
                if args[0][0] == "call" and args[0][1] in ("ALL", "VALUES", "ALLSELECTED"):
                    raise NoRule(f"FILTER over {args[0][1]}")
                self.table(args[0])
                return self.row(args[1])
            if fn in DATES and len(args) == 1:
                self.date(args[0])
                return None, DATES[fn]
            if fn in ("DATEADD", "PARALLELPERIOD") and len(args) == 3 and args[2][0] == "table":
                self.date(args[0])
                n, unit = args[1], args[2][1].upper()
                k = int(float(n[1][1])) if n[0] == "neg" and n[1][0] == "num" else None
                back = {"YEAR": 1, "QUARTER": 4, "MONTH": 12}.get(unit)
                if k is not None and back and k == back:
                    return None, "py" if fn == "DATEADD" else "year_before" if unit == "YEAR" else None
                raise NoRule(f"{fn} other than a year back")
            if fn in ("ALL", "REMOVEFILTERS", "ALLEXCEPT", "ALLSELECTED", "USERELATIONSHIP", "CROSSFILTER"):
                raise NoRule(f"CALCULATE with {fn}")
        return self.row(node)

    # (measures)
    def measure(self, node) -> E:
        k = node[0]
        if k in ("num", "str", "bool"):
            return E(lambda h, w, s=_lit(node): s, const=True)
        if k == "par":
            x = self.measure(node[1])
            return E(lambda h, w: f"({x.render(h, w)})", x.tables, x.refs, x.const)
        if k == "neg":
            x = self.measure(node[1])
            return E(lambda h, w: f"-{x.render(h, w)}", x.tables, x.refs, x.const)
        if k == "ref":
            return self.ref(node[1])
        if k == "col":
            key = (node[1].lower(), node[2].lower())
            if key not in self.n.columns and node[2].lower() in self.n.measures:      # ('Sales'[Total]: a measure named with its table)
                return self.ref(node[2])
            raise NoRule(f"a column ({node[1]}[{node[2]}]) outside an aggregation")
        if k == "bin":
            op, a, b = node[1], self.measure(node[2]), self.measure(node[3]) if node[1] != "IN" else None
            if op == "IN":
                raise NoRule("IN on a measure")
            sql = {"&&": "AND", "||": "OR", "&": "||"}.get(op, op)
            both = (a.tables | b.tables, a.refs | b.refs, a.const and b.const)
            if op == "/":
                return E(lambda h, w: f"CAST({a.render(h, w)} AS double) / {b.render(h, w)}", *both)
            if op == "^":
                return E(lambda h, w: f"power({a.render(h, w)}, {b.render(h, w)})", *both)
            return E(lambda h, w: f"{a.render(h, w)} {sql} {b.render(h, w)}", *both)
        if k == "not":
            x = self.measure(node[1])
            return E(lambda h, w: f"NOT ({x.render(h, w)})", x.tables, x.refs, x.const)
        if k == "call":
            return self.call(node[1], node[2])
        raise NoRule("a table where a value goes")

    def ref(self, name: str, how: str = "") -> E:
        n = self.n.measures.get(name.lower())
        if n is None:
            raise NoRule(f"there's no measure [{name}]")
        if n == self.target:
            raise NoRule("a measure made of itself")
        if self.inline and not how and n in self.n.formulas:
            f = self.n.formulas[n]
            return E(lambda h, w: f"({f.render(h, w)})", f.tables, f.refs)
        return E(lambda h, w, s=f"[{n}{'@' + how if how else ''}]": s, refs={n})

    def timed(self, x: E, how: str) -> E:
        """x over time: a measure there is, or a new one of what x adds up."""
        if how is None:
            raise NoRule("this period has no rule")
        if x.refs and not x.tables and len(x.refs) == 1 and x.render("", None) == f"[{next(iter(x.refs))}]":
            return E(lambda h, w, s=f"[{next(iter(x.refs))}@{how}]": s, refs=x.refs)
        if x.tables and not x.refs:
            if len(x.tables) != 1:
                raise NoRule("aggregates of several tables")
            n, i = f"{self.target}_base", 2
            while n in self.n.reserved or n in {hh["name"] for hh in self.helpers}:
                n, i = f"{self.target}_base{i}", i + 1
            home = next(iter(x.tables))
            self.helpers.append({"name": n, "table": home, "expression": x.render(home, None)})
            self.n.formulas[n] = x
            return E(lambda h, w, s=f"[{n}@{how}]": s, refs={n})
        raise NoRule("over time of a mix of measures")

    def call(self, fn: str, args: list) -> E:
        if fn in AGG and len(args) == 1:
            if args[0][0] != "col":
                raise NoRule(f"{fn} of something other than a column")
            t, c = self.column(args[0])
            f = AGG[fn]
            return E(lambda h, w: (f"{f} {_col_sql(t, c, h)})" if f.endswith("DISTINCT") else f"{f}({_col_sql(t, c, h)})") + (f" FILTER (WHERE {w(h)})" if w else ""), {t})
        if fn in ("MIN", "MAX") and len(args) == 2:
            a, b = self.measure(args[0]), self.measure(args[1])
            return E(lambda h, w: f"{'least' if fn == 'MIN' else 'greatest'}({a.render(h, w)}, {b.render(h, w)})", a.tables | b.tables, a.refs | b.refs)
        if fn == "COUNTROWS" and len(args) == 1:
            src, cond = args[0], None
            if src[0] == "call" and src[1] == "FILTER" and len(src[2]) == 2:
                src, cond = src[2][0], self.row(src[2][1])[0]
            t = self.table(src)
            return E(lambda h, w: "count(*)" + _where(h, w, cond), {t})
        if fn in AGGX and len(args) == 2:
            src, cond = args[0], None
            if src[0] == "call" and src[1] == "FILTER" and len(src[2]) == 2:
                src, cond = src[2][0], self.row(src[2][1])[0]
            t = self.table(src)
            r, _ = self.row(args[1])
            return E(lambda h, w: f"{AGGX[fn]}({r(h)})" + _where(h, w, cond), {t})
        if fn == "DIVIDE" and len(args) in (2, 3):
            a, b = self.measure(args[0]), self.measure(args[1])
            alt = self.measure(args[2]) if len(args) == 3 else None
            ts, rs = a.tables | b.tables | (alt.tables if alt else set()), a.refs | b.refs | (alt.refs if alt else set())

            def div(h, w):
                s = f"CAST({a.render(h, w)} AS double) / nullif({b.render(h, w)}, 0)"
                return f"coalesce({s}, {alt.render(h, w)})" if alt else s
            return E(div, ts, rs)
        if fn == "CALCULATE" and args:
            inner, rows, how = self.measure(args[0]), [], None
            for f in args[1:]:
                r = self.condition(f)
                if r[0] is None:
                    if how:
                        raise NoRule("two periods in one CALCULATE")
                    how = r[1] or None
                    if how is None:
                        raise NoRule("this period has no rule")
                else:
                    rows.append(r)
            if how:
                if rows:
                    raise NoRule("CALCULATE over time with filters too")
                return self.timed(inner, how)
            if not rows:
                return inner
            if inner.refs:
                raise NoRule("CALCULATE of a measure whose formula isn't known here")

            def where(h, w, rows=rows):
                parts = [f"({r[0](h)})" if len(rows) > 1 or w else r[0](h) for r in rows]
                return " AND ".join(([f"({w(h)})"] if w else []) + parts)
            return E(lambda h, w: inner.render(h, lambda hh: where(hh, w)), inner.tables, inner.refs)
        if fn in TOTAL and len(args) == 2:
            self.date(args[1])
            return self.timed(self.measure(args[0]), TOTAL[fn])
        if fn == "IF" and len(args) in (2, 3):
            ps = [self.measure(a) for a in args]
            return E(lambda h, w: f"CASE WHEN {ps[0].render(h, w)} THEN {ps[1].render(h, w)}" + (f" ELSE {ps[2].render(h, w)}" if len(ps) == 3 else "") + " END",
                     frozenset().union(*(p.tables for p in ps)), frozenset().union(*(p.refs for p in ps)))
        if fn == "ISBLANK" and len(args) == 1:
            x = self.measure(args[0])
            return E(lambda h, w: f"{x.render(h, w)} IS NULL", x.tables, x.refs)
        if fn == "BLANK" and not args:
            return E(lambda h, w: "NULL", const=True)
        if fn in ("TRUE", "FALSE") and not args:
            return E(lambda h, w, v=fn.lower(): v, const=True)
        if fn in SCALAR:
            ps = [self.measure(a) for a in args]
            return E(lambda h, w: f"{SCALAR[fn]}({', '.join(p.render(h, w) for p in ps)})", frozenset().union(frozenset(), *(p.tables for p in ps)),
                     frozenset().union(frozenset(), *(p.refs for p in ps)), all(p.const for p in ps))
        raise NoRule(f"{fn} has no rule")


def _where(h, w, cond) -> str:
    parts = [p for p in ((w(h) if w else ""), (cond(h) if cond else "")) if p]
    return f" FILTER (WHERE {' AND '.join(f'({p})' if len(parts) > 1 else p for p in parts)})" if parts else ""


def translate(text: str, names: Names, target: str) -> dict:
    """{"expression", "table", "helpers": [measures it needs made], "time"} of a DAX measure called `target` here; NoRule when no rule fits."""
    node, why, time = parse(text), None, names.time
    E.written = 0
    for inline in (False, True):                        # (mixed, or filtered: again, with the formulas of the measures it names written out)
        t = _T(names, target)
        t.inline = inline
        try:
            x = t.measure(node)
            if x.refs and x.tables:
                raise NoRule("mixes aggregates with measures whose formula isn't known here")
            if x.const or (not x.refs and not x.tables):
                raise NoRule("a constant, not a measure")
            if len(x.tables) > 1:
                raise NoRule("aggregates columns of several tables")
        except NoRule as e:
            why, names.time = why or e, time
            continue
        home = next(iter(x.tables)) if x.tables else ""
        if x.tables:
            names.formulas[target] = x
        for hh in t.helpers:
            names.reserved.add(hh["name"])
        names.reserved.add(target)
        return {"expression": x.render(home, None), "table": home, "helpers": t.helpers, "time": names.time}
    raise why or NoRule("no rule")

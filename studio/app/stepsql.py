"""Query Studio, SQL into steps: a visual query edited as SQL read back into a dataflow's steps (dataflow.py), so a query
can be edited both ways. compile() turns steps into a chain of CTEs; from_sql() reads such a chain back: a CTE the person
didn't change is the steps it came from (`known`, keyed by cte_key()), a changed one is read by pattern (filter, select,
rename, add, sort, top, distinct, group, join), and one no pattern reads stays a SQL step reading `input`.

A hand-written SELECT (a table, joins on equal columns, WHERE, GROUP BY, HAVING, the select list, ORDER BY, LIMIT) becomes
a source and steps only when they are provably the same query; anything uncertain (subqueries, window functions, UNION,
a WITH that isn't a chain, columns without their table over a join, SELECT * over a join, functions steps don't take) is
kept as SQL, whole. A wrong conversion is worse than one kept as SQL, so nothing here guesses.
"""
import copy
import re

import sqlglot
from sqlglot import exp
from sqlglot.dialects.trino import Trino

from . import dataflow as df
from .services import ApiError

INPUT = "input"                                            # (what a CTE body calls the step before, in cte_key and SQL steps)
# (Trino's reserved words, and what sqlglot reads as a keyword: such names keep their quotes)
RESERVED = {
    "alter", "and", "as", "between", "by", "case", "cast", "constraint", "create", "cross", "cube", "current_catalog",
    "current_date", "current_path", "current_role", "current_schema", "current_time", "current_timestamp", "current_user",
    "deallocate", "delete", "describe", "distinct", "drop", "else", "end", "escape", "except", "execute", "exists", "extract",
    "false", "for", "from", "full", "group", "grouping", "having", "in", "inner", "insert", "intersect", "into", "is", "join",
    "json_array", "json_exists", "json_object", "json_query", "json_table", "json_value", "left", "like", "listagg",
    "localtime", "localtimestamp", "natural", "normalize", "not", "null", "on", "or", "order", "outer", "prepare",
    "recursive", "right", "rollup", "select", "skip", "table", "then", "trim", "true", "uescape", "union", "unnest", "using",
    "values", "when", "where", "with"} | {k.lower() for k in Trino.Tokenizer.KEYWORDS if re.fullmatch(r"[A-Za-z_]+", k)}
SELECT_PARTS = {"expressions", "from_", "joins", "where", "group", "having", "order", "limit", "distinct"}
JOIN_KINDS = {"": "inner", "LEFT": "left", "RIGHT": "right", "FULL": "full"}
COMPARE = {exp.EQ: "=", exp.NEQ: "!=", exp.GT: ">", exp.GTE: ">=", exp.LT: "<", exp.LTE: "<="}
FLIP = {"=": "=", "!=": "!=", ">": "<", ">=": "<=", "<": ">", "<=": ">="}
NUMBER = re.compile(r"-?\d+(\.\d+)?")
DATE = re.compile(r"\d{4}-\d{2}-\d{2}([ T][0-9:.]+)?")


class Keep(Exception):
    """This part can't be steps (the reason, said to the person)."""


class _AnyCols(df.Cols):
    """Columns not known here: check_expression checks the functions, compile() the columns."""

    def __init__(self):
        super().__init__([])

    def need(self, name, what):
        return ""


def _parse(sql: str):
    return sqlglot.parse_one(sql, read="trino")


def _norm(tree) -> str:
    t = tree.copy()
    for i in list(t.find_all(exp.Identifier)):
        i.set("this", str(i.this).lower())
        i.set("quoted", True)
    return t.sql(dialect="trino")


def normalize(sql_fragment: str) -> str:
    """A canonical form of a SELECT: two spellings of the same query (whitespace, quotes, the case of names) compare equal.
    SQL that doesn't read: its words, lowercase."""
    try:
        return _norm(_parse(sql_fragment))
    except Exception:                                      # noqa: BLE001
        return " ".join(str(sql_fragment or "").split()).lower()


def _point(tree, prev: str, to: str):
    """Reads of the table `prev` (and columns qualified with it) pointed at `to`."""
    p = str(prev or "").lower()
    for tb in list(tree.find_all(exp.Table)):
        if not tb.args.get("db") and not tb.args.get("catalog") and tb.name.lower() == p:
            tb.set("this", exp.to_identifier(to))
    for c in list(tree.find_all(exp.Column)):
        if c.table and c.table.lower() == p and not c.args.get("db"):
            c.set("table", exp.to_identifier(to))
    return tree


def cte_key(body: str, prev_name: str) -> str:
    """The key of a CTE body in `known`: normalize() of the body with the CTE it reads (prev_name) called input, so
    numbering the CTEs differently doesn't matter."""
    try:
        return _norm(_point(_parse(body), prev_name, INPUT))
    except Exception:                                      # noqa: BLE001
        return normalize(re.sub(rf"\b{re.escape(str(prev_name))}\b", INPUT, str(body or "")))


def known_steps(steps: list, stats: dict) -> dict:
    """`known` for from_sql() from compile()'s stats (of these steps, all of them): each CTE body's key -> the steps that
    made it (a sort makes no CTE: it goes with the step that uses its order), and the final SELECT's -> the trailing sorts."""
    ctes = {}
    for c in stats.get("ctes") or []:
        name, body = c.split(" AS (", 1)
        ctes[name] = body[:-1]
    out, pending, prev = {}, [], "s0"
    for i, st in enumerate(steps, 1):
        pending.append(st)
        if f"s{i}" in ctes:
            out[cte_key(ctes[f"s{i}"], prev)] = pending
            pending, prev = [], f"s{i}"
    order = (stats.get("orders") or [[]])[-1]
    final = f"SELECT * FROM {prev}" + (" ORDER BY " + ", ".join(df.q(c) + (" DESC" if d else "") for c, d in order) if order else "")
    out[cte_key(final, prev)] = pending
    return out


def _bare(name: str) -> bool:
    return bool(df.IDENT.match(name)) and name not in RESERVED


def _id(name: str):
    return exp.to_identifier(name, quoted=not _bare(name))


def pretty_sql(sql: str) -> str:
    """Readable Trino SQL (the SQL view of a visual query): laid out, and names that don't need quotes without them.
    The same query as `sql`; SQL that doesn't read comes back as it is."""
    try:
        tree = _parse(sql)
        bare = tree.copy()
        for i in bare.find_all(exp.Identifier):
            if i.args.get("quoted") and _bare(str(i.this)):
                i.set("quoted", False)
        out = bare.sql(dialect="trino", pretty=True)
        if _norm(_parse(out)) == _norm(tree):
            return out
        return tree.sql(dialect="trino", pretty=True)
    except Exception:                                      # noqa: BLE001
        return sql


# -- reading one SELECT ---------------------------------------------------------------------------------------------------

def _unparen(e):
    while isinstance(e, exp.Paren):
        e = e.this
    return e


def _flat(e, cls) -> list:
    e = _unparen(e)
    if isinstance(e, cls):
        return _flat(e.this, cls) + _flat(e.expression, cls)
    return [e]


def _value(e):
    """A literal as a step's value (text), or None when a value of the column's type wouldn't be the same thing."""
    e = _unparen(e)
    if isinstance(e, exp.Neg):
        v = _value(e.this)
        return "-" + v if v is not None and NUMBER.fullmatch(v) and not v.startswith("-") else None
    if isinstance(e, exp.Literal):
        v = str(e.this)
        if not e.is_string:
            return v if NUMBER.fullmatch(v) else None
        # (text that looks like a number would go in as one where the column's type isn't known)
        return v if v == v.strip() and not re.fullmatch(r"-?\d+(\.\d+)?([eE]-?\d+)?", v) else None
    if isinstance(e, exp.Cast) and isinstance(e.this, exp.Literal) and e.this.is_string and DATE.fullmatch(str(e.this.this)):
        t = e.to.this
        if t == exp.DataType.Type.DATE and len(str(e.this.this)) == 10:
            return str(e.this.this)
        if t in (exp.DataType.Type.TIMESTAMP, exp.DataType.Type.DATETIME):
            return str(e.this.this)
    return None


def _like(e):
    """compile()'s contains / starts with / ends with (CAST(col AS varchar) LIKE '%x%' ESCAPE '\\'), or None."""
    esc = False
    if isinstance(e, exp.Escape):
        if not (isinstance(e.expression, exp.Literal) and e.expression.this == "\\"):
            return None
        e, esc = e.this, True
    if not isinstance(e, exp.Like) or not (isinstance(e.expression, exp.Literal) and e.expression.is_string):
        return None
    col = e.this
    if isinstance(col, exp.Cast) and col.to.this == exp.DataType.Type.VARCHAR and not col.to.expressions:
        col = col.this
    if not isinstance(col, exp.Column) or col.table:
        return None
    toks, pat, i = [], str(e.expression.this), 0
    while i < len(pat):
        ch = pat[i]
        if esc and ch == "\\":
            if i + 1 >= len(pat):
                return None
            toks.append(("c", pat[i + 1]))
            i += 2
            continue
        toks.append(("w", ch) if ch in "%_" else ("c", ch))
        i += 1
    lead = bool(toks) and toks[0] == ("w", "%")
    trail = len(toks) > (1 if lead else 0) and toks[-1] == ("w", "%")
    mid = toks[(1 if lead else 0):(len(toks) - 1 if trail else len(toks))]
    if any(k == "w" for k, _ in mid):
        return None
    text = "".join(c for _, c in mid)
    if lead and trail:
        op = "contains"
    elif trail or (lead and not mid):
        op = "starts with"
    elif lead:
        op = "ends with"
    else:
        return None
    return {"column": col.name, "compare": op, "value": text}


def _simple(e):
    """One condition of a filter step for a simple comparison (of plain columns), or None."""
    e = _unparen(e)
    if isinstance(e, exp.Is) and isinstance(e.this, exp.Column) and isinstance(e.expression, exp.Null) and not e.this.table:
        return {"column": e.this.name, "compare": "is empty"}
    if isinstance(e, exp.Not):
        inner = _unparen(e.this)
        if isinstance(inner, exp.Is) and isinstance(inner.this, exp.Column) and isinstance(inner.expression, exp.Null) and not inner.this.table:
            return {"column": inner.this.name, "compare": "is not empty"}
        return None
    if type(e) in COMPARE:
        op, a, b = COMPARE[type(e)], _unparen(e.this), _unparen(e.expression)
        if not isinstance(a, exp.Column) and isinstance(b, exp.Column):
            a, b, op = b, a, FLIP[op]
        v = _value(b)
        if isinstance(a, exp.Column) and not a.table and v is not None:
            return {"column": a.name, "compare": op, "value": v}
        return None
    if isinstance(e, exp.In) and isinstance(e.this, exp.Column) and not e.this.table:
        if any(e.args.get(k) for k in ("query", "unnest", "field")) or not e.expressions or len(e.expressions) > df.MAX_IN:
            return None
        vals = [_value(x) for x in e.expressions]
        if any(v is None for v in vals) or len({bool(NUMBER.fullmatch(v)) for v in vals}) != 1:
            return None
        return {"column": e.this.name, "compare": "in", "value": vals}
    return _like(e)


def _expression(e, aggregates: bool = False) -> str:
    sql = _unparen(e).sql(dialect="trino")
    try:
        return df.check_expression(sql, _AnyCols(), "SQL", aggregates)
    except ApiError as x:
        raise Keep(str(x).removeprefix("SQL: ").rstrip(".")) from None


def _filter(e) -> dict:
    """A filter step for a condition on plain columns: simple comparisons as conditions, the rest as expressions."""
    e = _unparen(e)
    if isinstance(e, exp.Or):
        conds = [_simple(p) for p in _flat(e, exp.Or)]
        if all(conds):
            return {"op": "filter", "conditions": conds, "match": "any"}
        return {"op": "filter", "conditions": [{"expression": _expression(e)}]}
    return {"op": "filter", "conditions": [_simple(p) or {"expression": _expression(p)} for p in _flat(e, exp.And)]}


def _measure(e, name: str) -> dict:
    """A group step's measure for an aggregate (written on plain columns)."""
    e = _unparen(e)
    if isinstance(e, exp.Count) and not e.expressions:
        a = e.this
        if isinstance(a, exp.Star):
            return {"fn": "count", "as": name}
        if isinstance(a, exp.Distinct) and len(a.expressions) == 1 and isinstance(a.expressions[0], exp.Column):
            return {"fn": "count distinct", "column": a.expressions[0].name, "as": name}
        if isinstance(a, exp.Column):
            return {"fn": "count", "column": a.name, "as": name}
    for cls, fn in ((exp.Sum, "sum"), (exp.Avg, "avg"), (exp.Min, "min"), (exp.Max, "max")):
        if type(e) is cls and isinstance(e.this, exp.Column) and not e.expressions:
            return {"fn": fn, "column": e.this.name, "as": name}
    return {"fn": "expression", "expression": _expression(e, aggregates=True), "as": name}


def _name(n: str) -> str:
    if not df.IDENT.match(n or ""):
        raise Keep(f"the name {n!r} isn't a step's column name (lowercase letters, digits, _)")
    return n


def _table(t, lakehouse: str):
    """(lakehouse, schema.table) of a table name with its schema, or None."""
    if not isinstance(t, exp.Table) or not t.args.get("db") or not isinstance(t.this, exp.Identifier):
        return None
    lh = (t.catalog or lakehouse or "").lower()
    s, n = t.db.lower(), t.name.lower()
    if not all(df.IDENT.match(x) for x in (lh, s, n)):
        return None
    return lh, f"{s}.{n}"


def _table_source(t, lakehouse: str) -> dict:
    got = _table(t, lakehouse)
    if got:
        return {"kind": "table", "lakehouse": got[0], "table": got[1]}
    bare = t.copy()
    bare.set("alias", None)
    return {"kind": "sql", "lakehouse": lakehouse, "sql": f"SELECT * FROM {bare.sql(dialect='trino')}"}


def _limit(sel):
    lim = sel.args.get("limit")
    if not lim:
        return None
    if not isinstance(lim, exp.Limit) or any(lim.args.get(k) for k in ("this", "offset", "limit_options", "expressions")):
        raise Keep("its LIMIT isn't a plain number of rows")
    n = lim.expression
    if not (isinstance(n, exp.Literal) and not n.is_string and re.fullmatch(r"\d+", str(n.this)) and 1 <= int(n.this) <= 10_000_000):
        raise Keep("its LIMIT isn't a plain number of rows")
    return int(n.this)


def convert(sel, lakehouse: str, prev: str | None = None, cols: list | None = None) -> tuple[dict | None, list, list | None]:
    """(source, steps, the columns after them when known) of one SELECT. prev: the CTE it reads (a body in a chain: no
    source); None: it reads a table (the source). cols: the columns of prev, when known. Raises Keep when it can't be
    steps that are surely the same."""
    if not isinstance(sel, exp.Select):
        raise Keep("it isn't one plain SELECT (UNION or the like)")
    for k, v in sel.args.items():
        if v and k not in SELECT_PARTS:
            raise Keep(f"it uses {k.rstrip('_').upper()}")
    for n in sel.find_all(exp.Query, exp.Subquery, exp.Window, exp.Unnest, exp.Lateral, exp.Values, exp.Exists,
                          exp.Placeholder, exp.Parameter):
        if n is not sel:
            raise Keep("a window function" if isinstance(n, exp.Window) else "a subquery" if isinstance(n, (exp.Query, exp.Subquery, exp.Exists))
                       else f"{type(n).__name__.upper()}")
    distinct = sel.args.get("distinct")
    if distinct and (distinct.args.get("on") or distinct.expressions):
        raise Keep("DISTINCT ON")
    frm = sel.args.get("from_")
    frm = frm.this if frm else None
    if not isinstance(frm, exp.Table) or not isinstance(frm.this, exp.Identifier) or frm.args.get("joins") or frm.args.get("pivots"):
        raise Keep("it doesn't read one table")
    if prev is None:
        source = _table_source(frm, lakehouse)
    else:
        if frm.args.get("db") or frm.name.lower() != prev.lower():
            raise Keep("it doesn't read the step before")
        source = None
    quals = [(frm.alias or frm.name).lower()]
    joins = []
    for j in sel.args.get("joins") or []:
        side, kind = (j.args.get("side") or "").upper(), (j.args.get("kind") or "").upper()
        if any(v for k, v in j.args.items() if k not in ("this", "side", "kind", "on")) or kind not in ("", "INNER", "OUTER") \
                or (kind == "INNER" and side) or (kind == "OUTER" and not side) or side not in JOIN_KINDS or not j.args.get("on"):
            raise Keep("a join other than [inner | left | right | full] JOIN … ON")
        got = _table(j.this, lakehouse)
        if not got or j.this.args.get("pivots"):
            raise Keep("a join of something else than a lakehouse table with its schema")
        quals.append((j.this.alias or j.this.name).lower())
        joins.append((got, JOIN_KINDS[side], j.args["on"], quals[-1]))
    if len(set(quals)) != len(quals):
        raise Keep("two tables with the same name (give them aliases)")
    projs = list(sel.expressions)
    outs_named = {(p.alias or "").lower() for p in projs if isinstance(p, exp.Alias)} | {p.name.lower() for p in projs if isinstance(p, exp.Column)}
    order = sel.args.get("order")
    order_items = list(order.expressions) if order else []
    steps = []

    # the columns: in a join, each one qualified with its table; they are named as the join steps name them
    name, coalesced, pairs_rf = {}, set(), set()
    if joins:
        clauses = [("p", p) for p in projs] + [(f"on{k}", on) for k, (_, _, on, _) in enumerate(joins)]
        clauses += [("w", sel.args.get("where")), ("g", sel.args.get("group")), ("h", sel.args.get("having"))]
        clauses += [("o", o.this) for o in order_items if not (isinstance(o.this, exp.Column) and not o.this.table and o.this.name.lower() in outs_named)]
        needed = {q: [] for q in quals}
        for where, node in clauses:
            for c in (node.find_all(exp.Column) if node else []):
                q = c.table.lower()
                if c.args.get("db") or isinstance(c.this, exp.Star):
                    raise Keep("a column with more than its table before it, or table.*")
                if not q:
                    if where == "h" and c.name.lower() in outs_named:
                        continue
                    raise Keep(f"the column {c.name} doesn't say which table it is from (over a join, write t.{c.name})")
                if q not in needed:
                    raise Keep(f"there's no table {q} here")
                own = where.startswith("on") and joins[int(where[2:])][3] == q
                if not own and c.name.lower() not in needed[q]:
                    needed[q].append(c.name.lower())
        if cols is not None:
            if not set(needed[quals[0]]) <= set(cols):
                raise Keep("it names columns the step before doesn't have")
            cur = list(cols)
        else:
            if not needed[quals[0]]:
                raise Keep("it takes nothing from the first table")
            cur = list(needed[quals[0]])
            steps.append({"op": "select", "columns": list(cur)})
        for c in cur:
            name[(quals[0], c)] = c
        for k, ((lh, table), kind, on, qk) in enumerate(joins):
            pairs = []
            for eq in _flat(on, exp.And):
                a, b = (_unparen(eq.this), _unparen(eq.expression)) if isinstance(eq, exp.EQ) else (None, None)
                if not (isinstance(a, exp.Column) and isinstance(b, exp.Column)):
                    raise Keep("a join condition other than columns that are equal")
                if a.table.lower() == qk:
                    a, b = b, a
                lk = (a.table.lower(), a.name.lower())
                if b.table.lower() != qk or lk[0] not in quals[:k + 1] or lk not in name:
                    raise Keep("a join condition other than a column of the tables before = a column of the joined one")
                if lk in coalesced:
                    raise Keep("a right or full join's key used again (the steps keep the key of either side there)")
                pairs.append({"left": name[lk], "right": b.name.lower()})
                if kind in ("right", "full"):
                    pairs_rf.add((lk, (qk, b.name.lower())))
            take = needed[qk] or [pairs[0]["right"]]
            used, tname = set(cur), table.split(".")[1]
            for c in take:                                   # (compile()'s rule: a name that's there already gets the table's)
                out, n = (c if c not in used else f"{tname}_{c}"), 2
                while out in used:
                    out, n = f"{tname}_{c}_{n}", n + 1
                used.add(out)
                cur.append(out)
                name[(qk, c)] = out
            steps.append({"op": "join", "source": "table", "lakehouse": lh, "table": table, "kind": kind, "on": pairs, "columns": list(take)})
            if kind in ("right", "full"):
                coalesced |= {lk for lk, _ in pairs_rf}
    else:
        cur = list(cols) if cols is not None else None

    def col_name(c) -> str:
        if c.args.get("db") or isinstance(c.this, exp.Star):
            raise Keep("a column with more than its table before it, or table.*")
        q = c.table.lower()
        if not joins:
            if q and q != quals[0]:
                raise Keep(f"there's no table {q} here")
            return c.name.lower()
        key = (q, c.name.lower())
        if key in coalesced:
            raise Keep("a right or full join's key used again (the steps keep the key of either side there)")
        if key not in name:
            raise Keep(f"the column {c.sql(dialect='trino')} isn't one this reads")
        return name[key]

    referenced = set()

    def fix(node):
        """The expression on the columns as the steps name them (plain names, no tables)."""
        def one(n):
            if isinstance(n, exp.Column) and not n.meta.get("done"):
                nm = col_name(n)
                referenced.add(nm)
                return exp.column(_id(nm))
            return n
        return node.transform(one)

    def done(nm: str):
        c = exp.column(_id(nm))
        c.meta["done"] = True
        return c

    # the select list: (kind, plain column or expression, output name)
    items, star = [], False
    for i, p in enumerate(projs):
        if isinstance(p, exp.Star):
            if joins:
                raise Keep("SELECT * over a join (name the columns)")
            if i != 0:
                raise Keep("* after other columns")
            star = True
            continue
        alias = p.alias.lower() if isinstance(p, exp.Alias) else None
        e = _unparen(p.this if isinstance(p, exp.Alias) else p)
        if isinstance(e, exp.Coalesce) and isinstance(e.this, exp.Column) and len(e.expressions) == 1 and isinstance(e.expressions[0], exp.Column):
            lk, rk = (e.this.table.lower(), e.this.name.lower()), (e.expressions[0].table.lower(), e.expressions[0].name.lower())
            if (lk, rk) in pairs_rf:                         # (a right or full join's key, as compile() writes it)
                items.append(("col", name[lk], alias or name[lk]))
                continue
        if isinstance(e, exp.Column) and not (star and alias):
            if star:
                raise Keep("a column twice (* and it)")
            src = col_name(e)
            referenced.add(src)
            items.append(("col", src, alias or src))
        else:
            if not alias:
                raise Keep(f"{e.sql(dialect='trino')[:60]} has no name (add AS …)")
            items.append(("expr", fix(e), _name(alias)))

    where = sel.args.get("where")
    if where:
        steps.append(_filter(fix(where.this)))
    group, having = sel.args.get("group"), sel.args.get("having")
    aggregate = bool(group) or bool(having) or any(e.find(exp.AggFunc) for k, e, _ in items if k == "expr")
    src_out, expr_out = {}, {}
    if aggregate:
        if star:
            raise Keep("SELECT * with GROUP BY")
        if group and any(group.args.get(k) for k in ("grouping_sets", "cube", "rollup", "totals", "all")):
            raise Keep("GROUP BY ROLLUP, CUBE, GROUPING SETS or ALL")
        gcols = []
        for g in (group.expressions if group else []):
            g = _unparen(g)
            if isinstance(g, exp.Literal) and not g.is_string and str(g.this).isdigit():
                k = int(g.this)
                if not 1 <= k <= len(items) or items[k - 1][0] != "col":
                    raise Keep("GROUP BY a position that isn't a column")
                g = items[k - 1][1]
            elif isinstance(g, exp.Column):
                g = col_name(g)
            else:
                raise Keep("GROUP BY an expression (add it as a column first)")
            if g not in gcols:
                gcols.append(g)
        by, measures = [], []
        for k, v, out in items:
            if k == "col":
                if v not in gcols:
                    raise Keep(f"{v} isn't grouped")
                if v in by:
                    raise Keep(f"{v} twice")
                by.append(v)
            else:
                measures.append(_measure(v, out))
                expr_out[_norm(v)] = out
        by += [g for g in gcols if g not in by]
        made = by + [m["as"] for m in measures]
        if len(set(made)) != len(made):
            raise Keep("two columns with the same name")
        if measures:
            steps.append({"op": "group", "by": by, "measures": measures})
        else:                                                # (grouping without measures: the distinct rows)
            if cur != by:
                steps.append({"op": "select", "columns": by})
            steps.append({"op": "distinct"})
        cur = made
        if having:
            names = {m["as"] for m in measures}

            def sub(n):
                if isinstance(n, exp.Column) and not n.table and n.name.lower() in names:
                    return done(n.name.lower())
                if isinstance(n, (exp.Column, exp.Literal, exp.Identifier)):
                    return n
                try:
                    key = _norm(fix(n))
                except Keep:
                    return n
                return done(expr_out[key]) if key in expr_out else n
            h = fix(having.this.transform(sub))
            if h.find(exp.AggFunc):
                raise Keep("HAVING on an aggregate that isn't in the select list")
            if any(c.name not in cur for c in h.find_all(exp.Column)):
                raise Keep("HAVING on a column that isn't grouped")
            steps.append(_filter(h))
        src_out = {v: out for k, v, out in items if k == "col"}
        keep_cols = [v if k == "col" else out for k, v, out in items]
        if keep_cols != cur:
            steps.append({"op": "select", "columns": keep_cols})
        ren = {v: _name(out) for k, v, out in items if k == "col" and out != v}
        if ren:
            steps.append({"op": "rename", "columns": ren})
        cur = [out for _, _, out in items]
        if distinct and measures:
            steps.append({"op": "distinct"})
    else:
        adds = [(v if k == "expr" else exp.column(_id(v)), out) for k, v, out in items if k == "expr" or star]
        new = [out for _, out in adds]
        if len(set(new)) != len(new) or set(new) & referenced or (cur is not None and set(new) & set(cur)):
            raise Keep("a new column with the name of one that's there (keep it as SQL, or name it differently)")
        for e, out in adds:
            steps.append({"op": "add", "name": out, "expression": _expression(e)})
            expr_out[_norm(e)] = out
        if star:
            cur = cur + new if cur is not None else None
        else:
            keep_cols = [v if k == "col" else out for k, v, out in items]
            if len(set(keep_cols)) != len(keep_cols):
                raise Keep("a column twice")
            if cur is None or keep_cols != cur + new:
                steps.append({"op": "select", "columns": keep_cols})
            outs = [out for _, _, out in items]
            if len(set(outs)) != len(outs):
                raise Keep("two columns with the same name")
            ren = {v: _name(out) for k, v, out in items if k == "col" and out != v}
            if ren:
                steps.append({"op": "rename", "columns": ren})
            src_out = {v: out for k, v, out in items if k == "col"}
            cur = outs
        if distinct:
            steps.append({"op": "distinct"})

    # ORDER BY: on the output's columns (a name of the result, a column it keeps, a position, an expression it has)
    keys = []
    for o in order_items:
        if o.args.get("nulls_first"):
            raise Keep("NULLS FIRST")
        e = _unparen(o.this)
        if isinstance(e, exp.Literal) and not e.is_string and str(e.this).isdigit():
            k = int(e.this)
            if star or not 1 <= k <= len(items):
                raise Keep("ORDER BY a position of SELECT *")
            nm = items[k - 1][2]
        elif isinstance(e, exp.Column) and not e.table and not star and e.name.lower() in [out for _, _, out in items]:
            nm = e.name.lower()
        else:
            fe = fix(e)
            if isinstance(fe, exp.Column):
                nm = fe.name if star else src_out.get(fe.name)
                if nm is None:
                    raise Keep(f"ORDER BY {fe.name}, which isn't in the result")
            elif _norm(fe) in expr_out:
                nm = expr_out[_norm(fe)]
            else:
                raise Keep("ORDER BY an expression that isn't in the result")
        keys.append({"column": nm, "desc": bool(o.args.get("desc"))})
    n = _limit(sel)
    if keys:
        steps.append({"op": "sort", "columns": keys})
    if n is not None:
        steps.append({"op": "top", "n": n})
    return source, steps, cur


def _split_order(sel):
    """(the SELECT without its ORDER BY and LIMIT, the sort / top steps that do them after it), or None: a query kept as
    SQL loses its order inside the next step's FROM, the steps keep it."""
    if not isinstance(sel, exp.Select) or not sel.args.get("order") or sel.args.get("offset"):
        return None                                        # (OFFSET skips rows of the sorted result: it stays SQL)
    try:
        n = _limit(sel)
    except Keep:
        return None
    projs = sel.expressions
    star = len(projs) == 1 and isinstance(projs[0], exp.Star) and not sel.args.get("joins")
    outs = [p.alias_or_name.lower() if isinstance(p, (exp.Alias, exp.Column)) else "" for p in projs]
    keys = []
    for o in sel.args["order"].expressions:
        e = _unparen(o.this)
        if o.args.get("nulls_first"):
            return None
        if isinstance(e, exp.Literal) and not e.is_string and str(e.this).isdigit() and not star and 1 <= int(e.this) <= len(outs) and outs[int(e.this) - 1]:
            nm = outs[int(e.this) - 1]
        elif isinstance(e, exp.Column) and not e.table and (star or e.name.lower() in outs):
            nm = e.name.lower()
        else:
            return None
        keys.append({"column": nm, "desc": bool(o.args.get("desc"))})
    rest = sel.copy()
    rest.set("order", None)
    rest.set("limit", None)
    return rest, [{"op": "sort", "columns": keys}] + ([{"op": "top", "n": n}] if n is not None else [])


# -- the whole query ------------------------------------------------------------------------------------------------------

def _chain(tree) -> list:
    """The CTEs of a WITH in the order they read each other ([(name, body)…], the final SELECT last as (None, …)); Keep
    when it isn't one chain (each reading the one before, the first a table)."""
    w = tree.args["with_"]
    if w.args.get("recursive"):
        raise Keep("a recursive WITH")
    ctes = {}
    for c in w.expressions:
        nm = c.alias_or_name.lower()
        if nm in ctes or c.args["alias"].columns or c.args.get("materialized"):
            raise Keep("the WITH isn't a chain of steps")
        ctes[nm] = c.this
    final = tree.copy()
    final.set("with_", None)

    def reads(q) -> set:
        inner = {c.alias_or_name.lower() for c in q.find_all(exp.CTE)}
        return {t.name.lower() for t in q.find_all(exp.Table)
                if not t.args.get("db") and not t.args.get("catalog") and t.name.lower() in ctes and t.name.lower() not in inner}
    first = [n for n, b in ctes.items() if not reads(b)]
    nxt = {}
    for n, b in ctes.items():
        r = reads(b)
        if n in first:
            continue
        if len(r) != 1 or next(iter(r)) in nxt:
            raise Keep("the WITH isn't a chain of steps (each CTE reading the one before)")
        nxt[next(iter(r))] = n
    if len(first) != 1:
        raise Keep("the WITH isn't a chain of steps (each CTE reading the one before)")
    order = [first[0]]
    while order[-1] in nxt:
        order.append(nxt[order[-1]])
    if len(order) != len(ctes) or reads(final) != {order[-1]}:
        raise Keep("the WITH isn't a chain of steps (each CTE reading the one before)")
    return [(n, ctes[n]) for n in order] + [(None, final)]


def _as_input(body, prev: str) -> str:
    return _point(body.copy(), prev, INPUT).sql(dialect="trino")


def _source(body, lakehouse: str, notes: list) -> tuple[dict, list, list | None]:
    """The source (and steps) of the first CTE: a table, a SELECT kept as SQL, or a SELECT read into steps."""
    if isinstance(body, exp.Select) and len(body.expressions) == 1 and isinstance(body.expressions[0], exp.Star) \
            and not any(v for k, v in body.args.items() if k not in ("expressions", "from_")):
        frm = body.args["from_"].this if body.args.get("from_") else None
        if isinstance(frm, exp.Table) and isinstance(frm.this, exp.Identifier):
            return _table_source(frm, lakehouse), [], None
        if isinstance(frm, exp.Subquery) and isinstance(frm.this, exp.Query):
            return {"kind": "sql", "lakehouse": lakehouse, "sql": frm.this.sql(dialect="trino")}, [], None
    try:
        return convert(body, lakehouse)
    except Keep as e:
        notes.append(f"The first CTE is kept as the SQL source: {e}.")
        return {"kind": "sql", "lakehouse": lakehouse, "sql": body.sql(dialect="trino")}, [], None


def from_sql(sql: str, lakehouse: str, known: dict[str, list[dict]] | None = None) -> dict:
    """A query as a visual query's {"source", "steps", "notes"}. A chain of CTEs (as compile() writes them, renamed or
    edited too) comes back a CTE at a time: one in `known` (by cte_key) as the steps it came from, others by pattern or
    as a SQL step reading input. Any other SELECT becomes steps only when they're surely the same query, else it is the
    source, kept as SQL. notes: what was kept as SQL and why. ApiError: not one SELECT that only reads."""
    text = df.source_query(sql)
    known = known or {}
    notes: list[str] = []

    def whole(why: str, tree=None) -> dict:
        split = _split_order(tree) if tree is not None else None
        if split:
            return {"source": {"kind": "sql", "lakehouse": lakehouse, "sql": split[0].sql(dialect="trino")}, "steps": split[1],
                    "notes": [f"The query is kept as SQL ({why}); its ORDER BY / LIMIT are steps, so the order stays."]}
        return {"source": {"kind": "sql", "lakehouse": lakehouse, "sql": text}, "steps": [], "notes": [f"The query is kept as SQL: {why}."]}
    try:
        tree = _parse(text)
    except Exception:                                      # noqa: BLE001
        return whole("it couldn't be read")
    try:
        if isinstance(tree, exp.Select) and tree.args.get("with_"):
            parts = _chain(tree)
            source, steps, cols = _source(parts[0][1], lakehouse, notes)
            prev = parts[0][0]
            for nm, body in parts[1:]:
                key = cte_key(body.sql(dialect="trino"), prev)
                if key in known:
                    steps += copy.deepcopy(list(known[key]))
                    cols = None
                else:
                    try:
                        _, more, cols = convert(body, lakehouse, prev, cols)
                        steps += more
                    except Keep as e:
                        what = f"CTE {nm}" if nm else "The final SELECT"
                        split = _split_order(body) if nm is None else None
                        if split:
                            steps += [{"op": "sql", "sql": _as_input(split[0], prev)}] + split[1]
                        else:
                            steps.append({"op": "sql", "sql": _as_input(body, prev)})
                        notes.append(f"{what} is kept as a SQL step: {e}.")
                        cols = None
                prev = nm
            return {"source": source, "steps": steps, "notes": notes}
        source, steps, _ = convert(tree, lakehouse)
        return {"source": source, "steps": steps, "notes": notes}
    except Keep as e:
        return whole(str(e), tree)
    except Exception:                                      # noqa: BLE001
        return whole("it couldn't be read into steps", tree)

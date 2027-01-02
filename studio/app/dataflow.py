"""Dataflows (Fabric Dataflow Gen2): data shaped without code. A source (a lakehouse table, a file in Files, or a
database or REST connection), a list of steps (filter, choose / remove / rename columns, change type, add a column, fill or
replace values, sort, keep the top rows, remove duplicates, group, pivot, unpivot, split a column, join, append), and a
destination table. Joins and appends take a lakehouse table, a file in Files or a connection's query (staged like a source).

Every step is checked against the columns it gets (they're followed through the steps, so a step only names columns that
are there) and compiled into one SQL query, a chain of CTEs; values go in as literals of the column's type, never as SQL.
A column made from an expression takes a small set of functions and operators (EXPRESSION_FUNCS), no subqueries.

The query runs in Trino as the workspace's pipeline (dataflow.pipeline_steps): a file or connection is first copied into a
staging table (the ordinary Copy step), then CREATE OR REPLACE / INSERT INTO the destination. Schedules, Run now, Monitor,
and running it from another pipeline (a Run pipeline step) are the pipeline's. Previews show the result after any step:
tables in Trino as the person, files with DuckDB (filesql.py), a connection's first rows in an in-memory SQLite.
"""
import json
import re

import sqlglot
from sqlglot import exp

from .services import ApiError

STAGING_SCHEMA = "dataflow_staging"
IDENT = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
COND_OPS = {"=": "=", "!=": "<>", ">": ">", ">=": ">=", "<": "<", "<=": "<=", "contains": "LIKE", "starts with": "LIKE",
            "ends with": "LIKE", "is empty": "IS NULL", "is not empty": "IS NOT NULL", "in": "IN"}
TYPES = {"text": "varchar", "integer": "bigint", "decimal": "decimal(38, 10)", "double": "double", "date": "date",
         "timestamp": "timestamp(6)", "boolean": "boolean"}
FNS = ("count", "count distinct", "sum", "avg", "min", "max")
MEASURE_FNS = ("expression", "measure")                    # (an aggregate written out, or a semantic model's measure as one)
JOINS = {"inner": "JOIN", "left": "LEFT JOIN", "right": "RIGHT JOIN", "full": "FULL JOIN"}
EXPRESSION_FUNCS = {"upper", "lower", "trim", "ltrim", "rtrim", "concat", "substr", "substring", "length", "replace", "split_part",
                    "lpad", "rpad", "reverse", "round", "floor", "ceil", "ceiling", "abs", "mod", "power", "sqrt", "ln", "log10",
                    "coalesce", "nullif", "greatest", "least", "if", "date_trunc", "date_add", "date_diff", "year", "month",
                    "day", "day_of_week", "quarter", "hour", "minute", "current_date", "current_timestamp", "now",
                    "regexp_like", "regexp_replace", "regexp_extract", "format_datetime", "date_format", "to_char"}
def _func_classes() -> set:
    """The sqlglot node class each allowed function name parses into (lpad -> Pad, date_trunc -> TimestampTrunc, …)."""
    out = set()
    for name in EXPRESSION_FUNCS:
        for args in ("a", "a, b", "a, b, c"):
            try:
                t = sqlglot.parse_one(f"{name}({args})", read="trino")
            except Exception:                              # noqa: BLE001
                continue
            if isinstance(t, exp.Func) and not isinstance(t, exp.Anonymous):
                out.add(type(t))
    return out


NUMERIC = re.compile(r"^(tinyint|smallint|integer|int|bigint|real|double|decimal|numeric|float)", re.I)
TIMEISH = re.compile(r"^(date|timestamp)", re.I)
BOOL = re.compile(r"^bool", re.I)
MAX_STEPS = 60
MAX_PARTS = 5_000                                          # columns, conditions, … of a step
MAX_IN = 500
MAX_PIVOT = 100                                            # (values a pivot makes into columns)
MAX_SPLIT = 50
FUNC_CLASSES: set = set()                                  # (filled once, below)


def q(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def lit(v: str) -> str:
    return "'" + str(v).replace("'", "''") + "'"


def _out(name: str, what: str) -> str:
    n = (name or "").strip().lower()
    if not IDENT.match(n):
        raise ApiError(f"{what}: a lowercase name (letters, digits, _), e.g. total_amount.")
    return n


def _value(v, typ: str) -> str:
    """A literal of the column's type (numbers checked, dates cast), never SQL."""
    v = "" if v is None else str(v)
    if NUMERIC.match(typ or ""):
        if not re.fullmatch(r"-?\d+(\.\d+)?([eE]-?\d+)?", v.strip()):
            raise ApiError(f"{v!r} isn't a number.")
        return v.strip()
    if TIMEISH.match(typ or ""):
        return f"CAST({lit(v.strip())} AS {'date' if typ.lower().startswith('date') else 'timestamp(6)'})"
    if BOOL.match(typ or ""):
        if v.strip().lower() not in ("true", "false"):
            raise ApiError(f"{v!r} isn't true or false.")
        return v.strip().upper()
    if not typ and re.fullmatch(r"-?\d+(\.\d+)?", v.strip()):     # (a column whose type isn't known: a number stays one)
        return v.strip()
    return lit(v)


def _name_of(v, prefix: str) -> str:
    """A column name made from a value (a pivot's): lowercase letters, digits and _."""
    n = re.sub(r"[^a-z0-9_]+", "_", str(v).strip().lower()).strip("_")[:50]
    if not n or not re.match(r"[a-z_]", n):
        n = f"{prefix}_{n}".strip("_")[:62]
    return n


def check_file(path, what: str) -> str:
    p = str(path or "")
    if not p.startswith("Files/") or ".." in p.split("/") or not re.search(r"\.(csv|tsv|parquet|json|jsonl|ndjson|xlsx)$", p, re.I):
        raise ApiError(f"{what}: a data file in the lakehouse's Files (csv, tsv, parquet, json, xlsx).")
    return p


def step_source(st: dict) -> str:
    """What a join or append takes: "table", "file" or "connection"."""
    k = st.get("source") or ("file" if st.get("path") else "connection" if st.get("connection") else "table")
    if k not in ("table", "file", "connection"):
        raise ApiError("A join or append takes a lakehouse table, a file in Files or a connection.")
    return k


class Cols:
    """The columns a step gets: {name: type} in order."""

    def __init__(self, cols):
        self.c = dict(cols)

    def need(self, name, what) -> str:
        if name not in self.c:
            raise ApiError(f"{what}: there's no column {name!r} here (there are: {', '.join(list(self.c)[:30])}).")
        return self.c[name]


def _condition(cond: dict, cols: Cols, what: str) -> str:
    if str(cond.get("expression") or "").strip():           # (a condition written out: checked like a new column's expression)
        return check_expression(cond["expression"], cols, what)
    col = cond.get("column") or ""
    op = cond.get("compare") or (cond.get("op") if cond.get("op") in COND_OPS else "=")    # (a step's own "op" is "filter")
    typ = cols.need(col, what)
    if op not in COND_OPS:
        raise ApiError(f"{what}: {op!r} isn't a comparison ({', '.join(COND_OPS)}).")
    c = q(col)
    if op in ("is empty", "is not empty"):
        return f"{c} {COND_OPS[op]}"
    v = cond.get("value")
    if op in ("contains", "starts with", "ends with"):
        pat = str(v or "").replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        pat = {"contains": f"%{pat}%", "starts with": f"{pat}%", "ends with": f"%{pat}"}[op]
        return f"CAST({c} AS varchar) LIKE {lit(pat)} ESCAPE '\\'"
    if op == "in":
        vals = v if isinstance(v, list) else [x.strip() for x in str(v or "").split(",") if x.strip()]
        if not vals:
            raise ApiError(f"{what}: give the values (comma-separated).")
        if len(vals) > MAX_IN:
            raise ApiError(f"{what}: at most {MAX_IN} values (join a table of them instead).")
        return f"{c} IN ({', '.join(_value(x, typ) for x in vals)})"
    return f"{c} {COND_OPS[op]} {_value(v, typ)}"


def check_expression(text: str, cols: Cols, what: str, aggregates: bool = False) -> str:
    """An expression for a new column: columns of this step, literals, operators, CASE and the functions in
    EXPRESSION_FUNCS; nothing else (no subqueries, no other functions). Returns it as Trino SQL. aggregates: also
    count, sum, avg, min, max, count_if and approx_distinct (a measure of a group step)."""
    try:
        trees = [t for t in sqlglot.parse(text or "", read="trino") if t is not None]
    except sqlglot.errors.ParseError as e:
        raise ApiError(f"{what}: the expression doesn't read ({str(e).splitlines()[0][:150]}).") from None
    if len(trees) != 1:
        raise ApiError(f"{what}: one expression (no ;).")
    tree = trees[0]
    if isinstance(tree, (exp.Select, exp.Subquery, exp.Query)) or tree.find(exp.Select, exp.Subquery, exp.DML, exp.DDL, exp.Command, exp.Block):
        raise ApiError(f"{what}: an expression, not a query or a statement.")
    for node in tree.walk():
        n = node[0] if isinstance(node, tuple) else node
        if isinstance(n, exp.Column):
            if n.table:
                raise ApiError(f"{what}: just the column name ({n.name}), no table before it.")
            cols.need(n.name, what)
        elif isinstance(n, exp.Anonymous):
            if n.name.lower() not in EXPRESSION_FUNCS:
                raise ApiError(f"{what}: {n.name}() isn't one of the functions here ({', '.join(sorted(EXPRESSION_FUNCS))}).")
        elif isinstance(n, exp.Func) and not isinstance(n, (exp.Cast, exp.TryCast, exp.Case, exp.If, exp.Coalesce, exp.Paren, exp.Connector)):
            if aggregates and isinstance(n, AGGREGATES):
                continue
            if type(n) not in FUNC_CLASSES:
                raise ApiError(f"{what}: {(n.sql_name() or type(n).__name__).lower()}() isn't one of the functions here ({', '.join(sorted(EXPRESSION_FUNCS))}).")
    return tree.sql(dialect="trino")


class NeedColumns(Exception):
    """A SQL step's columns aren't known yet: the engine has to look at `query` (what the step gives) first."""

    def __init__(self, key: str, query: str, step: int = 0):
        super().__init__(key)
        self.key, self.query, self.step = key, query, step


def sql_step_key(st: dict, prev_query: str) -> str:
    """What a SQL step's columns depend on: its text and everything before it."""
    import hashlib
    return hashlib.sha1((str(st.get("sql") or "") + "\x00" + prev_query).encode()).hexdigest()


def sql_step(text: str, prev: str, what: str) -> str:
    """A SQL step: one SELECT (or WITH … SELECT) that reads the previous step as `input`, kept as written; the reference
    to input is pointed at the previous step. Nothing that writes or changes anything."""
    t = str(text or "").strip().rstrip(";").strip()
    if not t:
        raise ApiError(f"{what}: the SQL of the step (a SELECT that reads input, the rows of the step before).")
    if len(t) > 20_000:
        raise ApiError(f"{what}: at most 20,000 characters.")
    try:
        trees = [x for x in sqlglot.parse(t, read="trino") if x is not None]
    except sqlglot.errors.ParseError as e:
        raise ApiError(f"{what}: the SQL doesn't read ({str(e).splitlines()[0][:150]}).") from None
    if len(trees) != 1 or not isinstance(trees[0], exp.Query):
        raise ApiError(f"{what}: one SELECT (no ; and nothing that changes data).")
    tree = trees[0]
    if tree.find(exp.DML, exp.DDL, exp.Command, exp.Block, exp.Into):
        raise ApiError(f"{what}: a SELECT only: nothing that changes data.")
    cte_names = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    found = False
    for tb in list(tree.find_all(exp.Table)):
        if tb.name.lower() == "input" and not tb.args.get("db") and not tb.args.get("catalog") and "input" not in cte_names:
            alias = tb.args.get("alias")
            tb.replace(exp.Table(this=exp.to_identifier(prev), alias=alias or exp.TableAlias(this=exp.to_identifier("input"))))
            found = True
    if not found:
        raise ApiError(f"{what}: read the step before as input, e.g. SELECT * FROM input WHERE …")
    return tree.sql(dialect="trino")


def compile(spec: dict, source_cols: list[tuple[str, str]], source_sql: str, other_cols=None, upto: int | None = None,
            staged=None, sql_cols=None, stats: dict | None = None) -> tuple[str, list[tuple[str, str]]]:
    """(the query of the dataflow up to step `upto` (all: None), its columns). source_sql: what the source is in this engine
    (a table name or a subquery). other_cols(lakehouse, table) -> [(name, type)]: a joined or appended table's columns.
    staged(step) -> ([(name, type)], its table in SQL): a joined or appended file or connection (staged by the run).
    sql_cols(key) -> [(name, type)] or None: a SQL step's columns, looked up before (None: NeedColumns is raised, with
    the query to look at). stats: filled with what each step gives: "names" (the CTE after step k, k = 0 the source),
    "cols" (its columns), "orders" (the order sorted so far), "ctes"."""
    steps = list(spec.get("steps") or [])
    if len(steps) > MAX_STEPS:
        raise ApiError(f"At most {MAX_STEPS} steps.")
    if upto is not None:
        steps = steps[:upto]
    cols = Cols(source_cols)
    ctes, prev, order = [f"s0 AS (SELECT * FROM {source_sql})"], "s0", []

    def by(o):
        return ", ".join(q(c) + (" DESC" if d else "") for c, d in o)
    cte_at, snaps, orders = [], [], []
    for i, st in enumerate(steps, 1):
      cte_at.append(prev); snaps.append(list(cols.c.items())); orders.append(list(order))
      try:
        if not isinstance(st, dict):
            raise ApiError(f"Step {i}: not a step.")
        if (k := next((k for k, v in st.items() if isinstance(v, (list, dict)) and len(v) > MAX_PARTS), None)):
            raise ApiError(f"Step {i}: at most {MAX_PARTS:,} {k}.")
        op, what = st.get("op") or "", f"Step {i} ({st.get('op') or '?'})"
        name = f"s{i}"
        if st.get("off"):                                    # (switched off in Query Studio: kept, skipped)
            continue
        if op == "sql":
            body = sql_step(st.get("sql"), prev, what)
            key = sql_step_key(st, ", ".join(ctes))
            found = sql_cols(key) if sql_cols else None
            if found is None:
                raise NeedColumns(key, f"WITH {', '.join(ctes + [f'{name} AS ({body})'])} SELECT * FROM {name}", i)
            cols, order = Cols(found), []
        elif op == "filter":
            conds = st.get("conditions") or [st]
            sep = " OR " if st.get("match") == "any" else " AND "
            body = f"SELECT * FROM {prev} WHERE " + sep.join(f"({_condition(c, cols, what)})" for c in conds)
        elif op in ("select", "remove"):
            names = [c for c in st.get("columns") or [] if c]
            for c in names:
                cols.need(c, what)
            named = set(names)
            keep = list(dict.fromkeys(names)) if op == "select" else [c for c in cols.c if c not in named]
            if not keep:
                raise ApiError(f"{what}: no columns would be left.")
            body = f"SELECT {', '.join(q(c) for c in keep)} FROM {prev}"
            cols = Cols([(c, cols.c[c]) for c in keep])
            kept = set(keep)
            order = [(c, d) for c, d in order if c in kept]
        elif op == "rename":
            m = st.get("columns") or ({st.get("from"): st.get("to")} if st.get("from") else {})
            new = {}
            for a, b in m.items():
                cols.need(a, what)
                new[a] = _out(b, what)
            names = [new.get(c, c) for c in cols.c]
            if len(set(names)) != len(names):
                raise ApiError(f"{what}: two columns would have the same name.")
            body = f"SELECT {', '.join(q(c) + (' AS ' + q(new[c]) if c in new else '') for c in cols.c)} FROM {prev}"
            cols = Cols([(new.get(c, c), t) for c, t in cols.c.items()])
            order = [(new.get(c, c), d) for c, d in order]
        elif op == "type":
            col, to = st.get("column") or "", st.get("to") or ""
            cols.need(col, what)
            if to not in TYPES:
                raise ApiError(f"{what}: one of {', '.join(TYPES)}.")
            body = f"SELECT {', '.join(('TRY_CAST(' + q(c) + ' AS ' + TYPES[to] + ') AS ' + q(c)) if c == col else q(c) for c in cols.c)} FROM {prev}"
            cols.c[col] = TYPES[to]
        elif op == "add":
            new = _out(st.get("name") or "", what)
            if new in cols.c:
                raise ApiError(f"{what}: there's a column {new} already.")
            e = check_expression(st.get("expression") or "", cols, what)
            body = f"SELECT *, {e} AS {q(new)} FROM {prev}"
            cols.c[new] = ""
        elif op == "fill":
            col = st.get("column") or ""
            typ = cols.need(col, what)
            body = f"SELECT {', '.join(('COALESCE(' + q(c) + ', ' + _value(st.get('value'), typ) + ') AS ' + q(c)) if c == col else q(c) for c in cols.c)} FROM {prev}"
        elif op == "replace":
            col = st.get("column") or ""
            typ = cols.need(col, what)
            f_, w_ = _value(st.get("find"), typ), _value(st.get("with"), typ)
            body = f"SELECT {', '.join(('CASE WHEN ' + q(c) + ' = ' + f_ + ' THEN ' + w_ + ' ELSE ' + q(c) + ' END AS ' + q(c)) if c == col else q(c) for c in cols.c)} FROM {prev}"
        elif op == "sort":
            keys = st.get("columns") or [{"column": st.get("column"), "desc": st.get("desc")}]
            order = []
            for k in keys:
                if not isinstance(k, dict):
                    raise ApiError(f"{what}: columns as [{{\"column\": …, \"desc\": true|false}}].")
                cols.need(k.get("column") or "", what)
                order.append((k["column"], bool(k.get("desc"))))
            continue                                         # (an order: kept for the top rows or the end, not a CTE of its own)
        elif op == "top":
            try:
                n = int(st.get("n") or 0)
            except (TypeError, ValueError):
                n = 0
            if not 1 <= n <= 10_000_000:
                raise ApiError(f"{what}: how many rows, 1 or more.")
            body = f"SELECT * FROM {prev}" + (f" ORDER BY {by(order)}" if order else "") + f" LIMIT {n}"
            order = []
        elif op == "distinct":
            names = [c for c in st.get("columns") or [] if c]
            for c in names:
                cols.need(c, what)
            if names:                                        # (the first row of each, by these columns)
                body = (f"SELECT {', '.join(q(c) for c in cols.c)} FROM (SELECT *, row_number() OVER (PARTITION BY "
                        f"{', '.join(q(c) for c in names)}{' ORDER BY ' + by(order) if order else ''}) AS __n FROM {prev}) AS d WHERE __n = 1")
                # (the first row of each in the order sorted so far, as Power Query keeps it)
            else:
                body = f"SELECT DISTINCT * FROM {prev}"
        elif op == "group":
            by_cols = [c for c in st.get("by") or [] if c]
            for c in by_cols:
                cols.need(c, what)
            measures, new = [], [(c, cols.c[c]) for c in by_cols]
            for m in st.get("measures") or [{"fn": "count"}]:
                fn = m.get("fn") or "count"
                if fn not in FNS + MEASURE_FNS:
                    raise ApiError(f"{what}: {fn!r} isn't one of {', '.join(FNS)}.")
                if fn in MEASURE_FNS:
                    if not str(m.get("expression") or "").strip():
                        raise ApiError(f"{what}: the measure {m.get('measure') or ''} has no expression here.".replace("  ", " "))
                    e_, typ = check_expression(m["expression"], cols, what, aggregates=True), m.get("type") or ""
                    default = _name_of(str(m.get("measure") or "value").rsplit("/", 1)[-1], "measure")
                elif fn == "count" and not m.get("column"):
                    e_, default, typ = "count(*)", "rows", "bigint"
                else:
                    typ = cols.need(m.get("column") or "", what)
                    if fn in ("sum", "avg") and typ and not NUMERIC.match(typ):
                        raise ApiError(f"{what}: {fn} of {m['column']}: it isn't a number.")
                    e_ = f"count(DISTINCT {q(m['column'])})" if fn == "count distinct" else f"{fn}({q(m['column'])})"
                    default = f"{fn.replace(' ', '_')}_{m['column']}"
                    typ = "bigint" if fn.startswith("count") else ("double" if fn == "avg" else typ)
                out = _out(m.get("as") or default, what)
                measures.append(f"{e_} AS {q(out)}")
                new.append((out, typ))
            if len({n for n, _ in new}) != len(new):
                raise ApiError(f"{what}: two columns would have the same name.")
            body = f"SELECT {', '.join([q(c) for c in by_cols] + measures)} FROM {prev}" + (f" GROUP BY {', '.join(q(c) for c in by_cols)}" if by_cols else "")
            cols, order = Cols(new), []
        elif op in ("join", "append"):
            kind_of = step_source(st)
            if kind_of == "table":
                if other_cols is None:
                    raise ApiError(f"{what}: joins and appends take lakehouse tables here.")
                lh, table = st.get("lakehouse") or "", (st.get("table") or "").lower()
                parts = table.split(".")
                if not IDENT.match(lh or "") or len(parts) != 2 or not all(IDENT.match(p) for p in parts):
                    raise ApiError(f"{what}: a lakehouse table, as <schema>.<table>.")
                right = Cols(other_cols(lh, table))
                ref = f"{q(lh)}.{q(parts[0])}.{q(parts[1])}"
            else:
                if kind_of == "file":
                    check_file(st.get("path"), what)
                    if not IDENT.match(st.get("lakehouse") or ""):
                        raise ApiError(f"{what}: which lakehouse's Files.")
                elif not st.get("connection") or not str(st.get("sql") or "").strip():
                    raise ApiError(f"{what}: a connection and the query to read from it.")
                if staged is None:
                    raise ApiError(f"{what}: joins and appends of a file or connection need the dataflow's run (it stages them).")
                rc, ref = staged(st)
                right = Cols(rc)
                table = st.get("path") or st.get("connection") or "other"
                parts = ["", _name_of(table.rsplit("/", 1)[-1].rsplit(".", 1)[0], "other")]
            if op == "append":
                body = (f"SELECT * FROM {prev} UNION ALL SELECT {', '.join(q(c) if c in right.c else 'NULL AS ' + q(c) for c in cols.c)} FROM {ref}")
            else:
                kind = st.get("kind") or "inner"
                if kind not in JOINS:
                    raise ApiError(f"{what}: {', '.join(JOINS)}.")
                on = st.get("on") or []
                if not on:
                    raise ApiError(f"{what}: match on at least one column of each.")
                conds = []
                for pair in on:
                    cols.need(pair.get("left") or "", what)
                    right.need(pair.get("right") or "", f"{what}, in {table}")
                    conds.append(f"l.{q(pair['left'])} = r.{q(pair['right'])}")
                if st.get("dedupe"):                             # (one row per key of the other side: no row counted twice)
                    ref = (f"(SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY {', '.join(q(p['right']) for p in on)}) AS __rn "
                           f"FROM {ref}) AS d WHERE __rn = 1)")
                take = [c for c in (st.get("columns") or [c for c in right.c if c not in {p['right'] for p in on}]) if c]
                keyed = {p["left"]: p["right"] for p in on}
                # (a right or full join: a row only on the right still has its key, from the right)
                sel = [f"COALESCE(l.{q(c)}, r.{q(keyed[c])}) AS {q(c)}" if kind in ("right", "full") and c in keyed else f"l.{q(c)}" for c in cols.c]
                added, used = [], set(cols.c)
                for c in take:
                    typ = right.need(c, f"{what}, in {table}")
                    out, k = (c if c not in used else f"{parts[1]}_{c}"), 2
                    while out in used:
                        out, k = f"{parts[1]}_{c}_{k}", k + 1
                    used.add(out)
                    sel.append(f"r.{q(c)} AS {q(out)}")
                    added.append((out, typ))
                body = f"SELECT {', '.join(sel)} FROM {prev} AS l {JOINS[kind]} {ref} AS r ON {' AND '.join(conds)}"
                cols = Cols(list(cols.c.items()) + added)
        elif op == "pivot":
            col, vcol, fn = st.get("column") or "", st.get("value") or "", st.get("fn") or "sum"
            ctyp = cols.need(col, what)
            if fn not in FNS:
                raise ApiError(f"{what}: {fn!r} isn't one of {', '.join(FNS)}.")
            vals = st.get("values")
            vals = [str(x) for x in vals] if isinstance(vals, list) else [x.strip() for x in str(vals or "").split(",")]
            vals = list(dict.fromkeys(v for v in vals if v != ""))
            if not vals:
                raise ApiError(f"{what}: the values of {col} that become columns (comma-separated).")
            if len(vals) > MAX_PIVOT:
                raise ApiError(f"{what}: at most {MAX_PIVOT} values become columns.")
            if vcol:
                vtyp = cols.need(vcol, what)
                if vcol == col:
                    raise ApiError(f"{what}: the values come from another column than {col}.")
                if fn in ("sum", "avg") and vtyp and not NUMERIC.match(vtyp):
                    raise ApiError(f"{what}: {fn} of {vcol}: it isn't a number.")
            elif fn != "count":
                raise ApiError(f"{what}: the column whose values are {fn}'d.")
            keys = [c for c in cols.c if c not in (col, vcol)]
            set_of_keys = set(keys)
            names = st.get("names") if isinstance(st.get("names"), dict) else {}
            typ = "bigint" if fn.startswith("count") else ("double" if fn == "avg" else cols.c.get(vcol, ""))
            measures, new = [], [(c, cols.c[c]) for c in keys]
            for v in vals:
                out = _out(names.get(v) or _name_of(v, col), what)
                case = f"CASE WHEN {q(col)} = {_value(v, ctyp)} THEN {q(vcol) if vcol else '1'} END"
                measures.append(f"{'count(DISTINCT ' + case + ')' if fn == 'count distinct' else fn + '(' + case + ')'} AS {q(out)}")
                new.append((out, typ))
            if len({n for n, _ in new}) != len(new):
                raise ApiError(f"{what}: two columns would have the same name (give the values names).")
            body = f"SELECT {', '.join([q(c) for c in keys] + measures)} FROM {prev}" + (f" GROUP BY {', '.join(q(c) for c in keys)}" if keys else "")
            cols, order = Cols(new), [(c, d) for c, d in order if c in set_of_keys]
        elif op == "unpivot":
            if st.get("columns"):
                turn = [c for c in st["columns"] if c]
                for c in turn:
                    cols.need(c, what)
                turned = set(turn)
                keep = [c for c in cols.c if c not in turned]
            else:                                            # (Power Query's "unpivot other columns")
                keep = [c for c in st.get("keep") or [] if c]
                for c in keep:
                    cols.need(c, what)
                kept = set(keep)
                turn = [c for c in cols.c if c not in kept]
            if not turn:
                raise ApiError(f"{what}: which columns become rows.")
            attr, val = _out(st.get("name") or "attribute", what), _out(st.get("value_name") or "value", what)
            if attr == val or attr in keep or val in keep:
                raise ApiError(f"{what}: two columns would have the same name.")
            types = {cols.c[c] for c in turn}
            same = len(types) == 1 and "" not in types        # (one type: kept; mixed or unknown: all as text)
            vt = types.pop() if same else "varchar"

            def ve(c):                                       # (a double as text: Trino's CAST says 1.0E1, format says 10.0)
                if same:
                    return q(c)
                return f"format('%s', {q(c)})" if str(cols.c[c]).lower() in ("double", "real", "float") else f"CAST({q(c)} AS varchar)"
            body = " UNION ALL ".join(
                f"SELECT {', '.join([q(k) for k in keep] + [f'CAST({lit(c)} AS varchar) AS {q(attr)}', f'{ve(c)} AS {q(val)}'])} FROM {prev} WHERE {q(c)} IS NOT NULL"
                for c in turn)
            cols = Cols([(k, cols.c[k]) for k in keep] + [(attr, "varchar"), (val, vt)])
            kept = set(keep)
            order = [(c, d) for c, d in order if c in kept]
        elif op == "split":
            col, delim, into = st.get("column") or "", str(st.get("delimiter") or ""), st.get("into") or "columns"
            cols.need(col, what)
            if not delim or len(delim) > 10:
                raise ApiError(f"{what}: the delimiter (1 to 10 characters, e.g. , or ; or a space).")
            piece = (lambda e: f"trim({e})") if st.get("trim") else (lambda e: e)
            src = f"CAST({q(col)} AS varchar)"
            if into == "rows":
                body = (f"SELECT {', '.join((piece('__x.__v') + ' AS ' + q(c)) if c == col else 'p.' + q(c) for c in cols.c)} "
                        f"FROM {prev} AS p CROSS JOIN UNNEST(COALESCE(split(CAST(p.{q(col)} AS varchar), {lit(delim)}), ARRAY[CAST(NULL AS varchar)])) AS __x(__v)")
                cols.c[col] = "varchar"
            elif into == "columns":
                try:
                    n = int(st.get("n") or 2)
                except (TypeError, ValueError):
                    n = 0
                if not 2 <= n <= MAX_SPLIT:
                    raise ApiError(f"{what}: into how many columns, 2 to {MAX_SPLIT}.")
                given = [x for x in st.get("names") or [] if x]
                names = [_out(given[k] if k < len(given) else f"{col}_{k + 1}", what) for k in range(n)]
                rest = [c for c in cols.c if c != col]
                if len(set(names)) != n or set(names) & set(rest):
                    raise ApiError(f"{what}: two columns would have the same name.")
                sel, new = [], []
                for c, t in cols.c.items():
                    if c == col:
                        sel += [f"{piece(f'split_part({src}, {lit(delim)}, {k + 1})')} AS {q(nm)}" for k, nm in enumerate(names)]
                        new += [(nm, "varchar") for nm in names]
                    else:
                        sel.append(q(c))
                        new.append((c, t))
                body = f"SELECT {', '.join(sel)} FROM {prev}"
                cols, order = Cols(new), [(c, d) for c, d in order if c != col]
            else:
                raise ApiError(f"{what}: into columns or into rows.")
        else:
            raise ApiError(f"{what}: not a step (filter, select, remove, rename, type, add, fill, replace, sort, top, distinct, group, pivot, unpivot, split, join, append, sql).")
        ctes.append(f"{name} AS ({body})")
        prev = name
      except (TypeError, AttributeError, KeyError, ValueError) as e:     # (a step of the wrong shape: said, not a 500)
        raise ApiError(f"Step {i}: not the right shape ({type(e).__name__}: {str(e)[:120]}).") from None
      except ApiError as e:                                              # (every problem says which step it is)
        if str(e).startswith("Step "):
            raise
        raise ApiError(f"{what}: {e}") from None
    cte_at.append(prev); snaps.append(list(cols.c.items())); orders.append(list(order))
    if stats is not None:
        stats.update(names=cte_at, cols=snaps, orders=orders, ctes=list(ctes))
    query = f"WITH {', '.join(ctes)} SELECT * FROM {prev}" + (f" ORDER BY {by(order)}" if order else "")
    return query, list(cols.c.items())


def query_upto(stats: dict, k: int, limit: int | None = None) -> str:
    """The rows after step k (0: the source), in the order sorted so far, from compile()'s stats."""
    o = stats["orders"][k]
    ctes = [c for c in stats["ctes"] if int(c.split(" ", 1)[0][1:]) <= int(stats["names"][k][1:])]
    return (f"WITH {', '.join(ctes)} SELECT * FROM {stats['names'][k]}" + (" ORDER BY " + ", ".join(q(c) + (" DESC" if d else "") for c, d in o) if o else "")
            + (f" LIMIT {int(limit)}" if limit else ""))


def validate(spec: dict, destination: bool = True) -> dict:
    """The parts of a spec that don't need the data: source, destination (a visual query has none: destination=False)."""
    src, dst = spec.get("source") or {}, spec.get("destination") or {}
    kind = src.get("kind")
    if kind == "sql":                                       # (a SELECT on a lakehouse, kept as written: a query made visual)
        if not IDENT.match(src.get("lakehouse") or ""):
            raise ApiError("Source: which lakehouse the SQL runs on.")
        source_query(src.get("sql"))
        kind = "checked"
    if kind == "table":
        parts = str(src.get("table") or "").lower().split(".")
        if not IDENT.match(src.get("lakehouse") or "") or len(parts) != 2 or not all(IDENT.match(p) for p in parts):
            raise ApiError("Source: a lakehouse table, as <schema>.<table>.")
    elif kind == "file":
        check_file(src.get("path"), "Source")
        if not IDENT.match(src.get("lakehouse") or ""):
            raise ApiError("Source: which lakehouse's Files.")
    elif kind == "connection":
        if not src.get("connection") or not str(src.get("sql") or "").strip():
            raise ApiError("Source: a connection and the query to read from it.")
    elif kind != "checked":
        raise ApiError("Source: a lakehouse table, a file, a connection or SQL.")
    if not destination:
        return spec
    parts = str(dst.get("table") or "").lower().split(".")
    if not IDENT.match(dst.get("lakehouse") or "") or len(parts) != 2 or not all(IDENT.match(p) for p in parts):
        raise ApiError("Destination: a lakehouse table, as <schema>.<table>.")
    if parts[0] == STAGING_SCHEMA:
        raise ApiError(f"Destination: not in {STAGING_SCHEMA} (Studio's own).")
    if (dst.get("mode") or "overwrite") not in ("overwrite", "append"):
        raise ApiError("Destination: replace it (overwrite) or add to it (append).")
    return spec


def source_query(text) -> str:
    """A SQL source: one SELECT (or WITH … SELECT), nothing that changes data; returned as written (no ;)."""
    t = str(text or "").strip().rstrip(";").strip()
    if not t or len(t) > 100_000:
        raise ApiError("Source: the SQL (one SELECT), at most 100,000 characters.")
    try:
        trees = [x for x in sqlglot.parse(t, read="trino") if x is not None]
    except sqlglot.errors.ParseError as e:
        raise ApiError(f"Source: the SQL doesn't read ({str(e).splitlines()[0][:150]}).") from None
    if len(trees) != 1 or not isinstance(trees[0], exp.Query) or trees[0].find(exp.DML, exp.DDL, exp.Command, exp.Block, exp.Into):
        raise ApiError("Source: one SELECT (no ; and nothing that changes data).")
    return t


def staging(df_id: int) -> str:
    return f"{STAGING_SCHEMA}.df_{int(df_id)}"


def write_sql(spec: dict, query: str, columns: list[str] | None = None) -> str:
    """The statements that write the destination. Appending names its columns (by name, not by position)."""
    dst = spec["destination"]
    lh, (sch, t) = dst["lakehouse"], dst["table"].lower().split(".")
    ref = f"{q(lh)}.{q(sch)}.{q(t)}"
    pre = f"CREATE SCHEMA IF NOT EXISTS {q(lh)}.{q(sch)}"
    if (dst.get("mode") or "overwrite") == "append":
        names = ", ".join(q(c) for c in columns) if columns else ""
        insert = f"INSERT INTO {ref} ({names}) SELECT {names} FROM ({query}) AS r" if names else f"INSERT INTO {ref} {query}"
        return f"{pre};\nCREATE TABLE IF NOT EXISTS {ref} AS {query} WITH NO DATA;\n{insert}"
    return f"{pre};\nCREATE OR REPLACE TABLE {ref} AS {query}"


def to_json(spec: dict) -> str:
    return json.dumps(spec, ensure_ascii=False)


FUNC_CLASSES |= _func_classes()
AGGREGATES = (exp.Sum, exp.Count, exp.Avg, exp.Min, exp.Max, exp.CountIf, exp.ApproxDistinct)

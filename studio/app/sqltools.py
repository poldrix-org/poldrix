"""The SQL editors' helpers (Query Studio): SQL formatted, a result's columns profiled (how many values are empty or
distinct, the range, the most frequent values and a histogram), a filter or sort from a click on a profile written into
the SQL, and the query plan (EXPLAIN) as a tree with what it reads.

Profiles run as the person, on the same query as the result: what they may not see stays hidden or masked there too.
Over PROFILE_EXACT rows they're worked out on a sample (and say so), unless the person asks for them exactly."""
import json
import math
import re

import sqlglot
from sqlglot import exp

from .sqlguard import TooComplex

from . import dataflow as df
from .services import ApiError

PROFILE_EXACT = 1_000_000         # rows up to which a profile is exact; past it, a sample of about this many rows
BUCKETS = 12
TOP = 5
NUMERIC = df.NUMERIC
TIMEISH = df.TIMEISH
COMPLEX = re.compile(r"^(array|map|row|json|varbinary|hyperloglog|qdigest|tdigest|setdigest|geometry|sphericalgeography|ipprefix)", re.I)


# ── formatting ─────────────────────────────────────────────────────────────
def format_sql(text: str, dialect: str = "trino") -> str:
    """Each statement laid out (keywords on their lines, indented); one that doesn't parse, or that is Poldrix's own
    (EXEC, materialized lake views, {{ parameters }}), stays as it was."""
    from . import lakeviews, procedures, services as svc
    d = "postgres" if dialect in ("postgres", "eventhouse") else "trino"
    parts = svc.split_sql(text or "")
    if not parts:
        return text
    out = []
    for st in parts:
        keep = "{{" in st or procedures.is_exec(st) or lakeviews.is_statement(st)
        if not keep:
            try:
                trees = sqlglot.parse(st, read=d)
                if len(trees) == 1 and trees[0] is not None and not isinstance(trees[0], exp.Command):
                    st = trees[0].sql(dialect=d, pretty=True, comments=True)
            except TooComplex:                                # (said, and the rest isn't tried)
                raise
            except (sqlglot.errors.SqlglotError, ValueError, RecursionError):
                pass
        out.append(st.strip())
    return ";\n\n".join(out) + (";" if (text or "").rstrip().endswith(";") or len(out) > 1 else "")


# ── profiles ───────────────────────────────────────────────────────────────
def kind(typ: str) -> str:
    t = str(typ or "").lower()
    if COMPLEX.match(t):
        return "complex"
    if NUMERIC.match(t):
        return "number"
    if TIMEISH.match(t):
        return "time"
    if t.startswith("bool"):
        return "boolean"
    return "text"


def _src(query: str, sample: float | None) -> str:
    q = query.strip().rstrip(";")
    return f"({q}) AS p" + (f" TABLESAMPLE BERNOULLI ({sample:.6f})" if sample else "")


def count_sql(query: str) -> str:
    return f"SELECT count(*) FROM {_src(query, None)}"


def sample_for(rows: int, exact: bool) -> float | None:
    """The sample's percentage for a result of `rows` rows, or None (all of them)."""
    if exact or rows <= PROFILE_EXACT:
        return None
    return max(0.0001, min(100.0, 100.0 * PROFILE_EXACT / rows))


def profile_sql(query: str, columns: list[tuple[str, str]], sample: float | None = None) -> str:
    """One query: the rows, and for each column five values: not empty, distinct, min, max, most frequent."""
    parts = ["count(*)"]
    for c, t in columns:
        k, qc = kind(t), df.q(c)
        parts.append(f"count({qc})")
        parts.append(f"approx_distinct({qc})" if k != "complex" else "NULL")
        parts += [f"min({qc})", f"max({qc})"] if k in ("number", "time") else ["NULL", "NULL"]
        parts.append(f"approx_most_frequent({TOP}, CAST({qc} AS varchar), 10000)" if k in ("text", "boolean", "time") else "NULL")
    return f"SELECT {', '.join(parts)} FROM {_src(query, sample)}"


def _num(v):
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) or math.isinf(f) else f


def _show(v):
    """A value as JSON shows it: dates and times as text, decimals as numbers."""
    import datetime as dt
    import decimal
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, dt.datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, (dt.date, dt.time)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return int(v) if v == v.to_integral_value() else float(v)
    return str(v)


def parse_profile(columns: list[tuple[str, str]], row: list, sample: float | None = None) -> dict:
    """{"rows", "sample", "columns": [{name, type, kind, valid, empty, distinct, min, max, top: [[value, n]]}]}."""
    total = int(row[0] or 0)
    out = []
    for i, (c, t) in enumerate(columns):
        nn, distinct, lo, hi, top = row[1 + 5 * i: 6 + 5 * i]
        top = sorted(((str(k) if k is not None else None, int(n)) for k, n in (top or {}).items()), key=lambda x: -x[1])[:TOP]
        out.append({"name": c, "type": t, "kind": kind(t), "valid": int(nn or 0), "empty": total - int(nn or 0),
                    "distinct": int(distinct) if distinct is not None else None, "min": _show(lo), "max": _show(hi), "top": [list(x) for x in top]})
    return {"rows": total, "sample": sample, "columns": out}


def histogram_sql(query: str, ranges: list[tuple[str, float, float]], sample: float | None = None) -> str | None:
    """Per number column with a range: how many values fall in each of BUCKETS equal parts of it."""
    parts = []
    for c, lo, hi in ranges:
        top = hi + (hi - lo) * 1e-9 if hi > lo else hi + 1
        parts.append(f"histogram(width_bucket(CAST({df.q(c)} AS double), {lo!r}, {top!r}, {BUCKETS}))")
    return f"SELECT {', '.join(parts)} FROM {_src(query, sample)}" if parts else None


def parse_histograms(ranges: list[tuple[str, float, float]], row: list) -> dict[str, list]:
    """{column: [[from, to, n], …]} (BUCKETS of them; the last one includes its upper bound)."""
    out = {}
    for (c, lo, hi), m in zip(ranges, row):
        step = (hi - lo) / BUCKETS if hi > lo else 1
        counts = {int(k): int(v) for k, v in (m or {}).items() if k is not None}
        out[c] = [[lo + k * step, lo + (k + 1) * step, counts.get(k + 1, 0) + (counts.get(BUCKETS + 1, 0) if k == BUCKETS - 1 else 0)]
                  for k in range(BUCKETS)]
    return out


def numbers_of(profile: dict) -> list[tuple[str, float, float]]:
    return [(c["name"], float(c["min"]), float(c["max"])) for c in profile["columns"]
            if c["kind"] == "number" and _num(c["min"]) is not None and _num(c["max"]) is not None]


# ── a click on a profile, written into the SQL ─────────────────────────────
WRAP = re.compile(r"^SELECT \* FROM \(\n(?P<inner>.*)\n\) AS r(?:\nWHERE (?P<where>.*?))?(?:\nORDER BY (?P<order>[^\n]*))?$", re.S)
OPS = ("=", "!=", ">", ">=", "<", "<=", "between", "is empty", "is not empty")


def condition(column: str, op: str, typ: str, value=None, low=None, high=None, last: bool = False) -> str:
    """A condition on a result's column; values as literals of its type, never SQL."""
    c = df.q(column)
    if op == "is empty":
        return f"{c} IS NULL"
    if op == "is not empty":
        return f"{c} IS NOT NULL"
    if op == "between":
        return f"{c} >= {df._value(low, typ)} AND {c} {'<=' if last else '<'} {df._value(high, typ)}"
    if op not in OPS:
        raise ApiError(f"Not a comparison: {op}.")
    if kind(typ) == "time" and value is not None and len(str(value)) > 10:
        return f"CAST({c} AS varchar) {'<>' if op == '!=' else op} {df.lit(value)}"   # (a timestamp as it's shown)
    if kind(typ) == "boolean":
        return f"{c} {'<>' if op == '!=' else op} {str(value).lower() == 'true' and 'TRUE' or 'FALSE'}"
    v = df._value(value, typ if kind(typ) != "text" else "varchar")
    return f"{c} {'<>' if op == '!=' else op} {v}"


def _outer_order(text: str) -> str | None:
    """The query's own ORDER BY, when it can go outside it (Trino forgets an order inside a subquery without LIMIT):
    names of its columns, or their positions."""
    try:
        t = sqlglot.parse_one(text, read="trino")
    except Exception:                                      # noqa: BLE001
        return None
    if not isinstance(t, exp.Query) or not t.args.get("order") or t.args.get("limit") or t.args.get("offset"):
        return None
    out = []
    for o in t.args["order"].expressions:
        e = o.this
        if isinstance(e, exp.Column) and not e.table:
            k = df.q(e.name)
        elif isinstance(e, exp.Literal) and not e.is_string and str(e.this).isdigit():
            k = str(e.this)
        else:
            return None
        out.append(k + (" DESC" if o.args.get("desc") else ""))
    return ", ".join(out)


def refine(sql: str, action: dict, typ: str = "") -> str:
    """The SQL with a result's filter or sort added: the query is kept as written, inside SELECT * FROM (…) AS r WHERE …;
    filters add up (AND), a sort replaces the one before. action: {"filter": column, "op", "value" | "low", "high", "last"}
    or {"sort": column, "desc": bool}."""
    text = (sql or "").strip().rstrip(";").strip()
    if not text:
        raise ApiError("There's no query to change.")
    m = WRAP.match(text)
    inner, where, order = (m["inner"], m["where"], m["order"]) if m else (text, None, _outer_order(text))
    if action.get("filter"):
        cond = condition(action["filter"], action.get("op") or "=", typ, action.get("value"), action.get("low"), action.get("high"), bool(action.get("last")))
        where = f"{where} AND {cond}" if where else cond
    elif action.get("sort"):
        order = df.q(action["sort"]) + (" DESC" if action.get("desc") else "")
    else:
        raise ApiError("Filter or sort.")
    return f"SELECT * FROM (\n{inner}\n) AS r" + (f"\nWHERE {where}" if where else "") + (f"\nORDER BY {order}" if order else "")


# ── the plan ───────────────────────────────────────────────────────────────
def explain_sql(query: str) -> str:
    return f"EXPLAIN (TYPE DISTRIBUTED, FORMAT JSON) {query.strip().rstrip(';')}"


def io_sql(query: str) -> str:
    return f"EXPLAIN (TYPE IO, FORMAT JSON) {query.strip().rstrip(';')}"


def _load(text) -> dict:
    if isinstance(text, dict):
        return text
    try:
        return json.loads(text or "{}")
    except (TypeError, ValueError):
        return {}


def _estimate(e: dict) -> dict:
    return {"rows": _num((e or {}).get("outputRowCount")), "bytes": _num((e or {}).get("outputSizeInBytes")),
            "cpu": _num((e or {}).get("cpuCost"))}


NODE_NAMES = {"TableScan": "Read a table", "ScanFilter": "Read a table (filtered)", "ScanFilterProject": "Read a table (filtered)",
              "ScanProject": "Read a table", "Filter": "Filter", "FilterProject": "Filter", "Project": "Compute columns",
              "Aggregate": "Group", "Aggregate(FINAL)": "Group (final)", "Aggregate(PARTIAL)": "Group (partial)",
              "InnerJoin": "Join (inner)", "LeftJoin": "Join (left)", "RightJoin": "Join (right)", "FullJoin": "Join (full)",
              "CrossJoin": "Join (every row with every row)", "SemiJoin": "Match (IN / EXISTS)", "TopN": "Sort, keep the top rows",
              "TopNPartial": "Sort, keep the top rows (partial)", "Sort": "Sort", "Limit": "Keep the first rows", "Output": "Result",
              "Exchange": "Move rows between workers", "RemoteSource": "Rows from other workers", "Window": "Window function",
              "Values": "Fixed rows", "Union": "Union", "MarkDistinct": "Distinct values", "LocalExchange": "Redistribute rows",
              "TableWriter": "Write", "TableCommit": "Commit"}


def plan_tree(text, limit: int = 400) -> dict | None:
    """Trino's plan (EXPLAIN FORMAT JSON) as {name, what, details, rows, bytes, cpu, children} nodes. A distributed plan
    comes as fragments: each "rows from other workers" gets the fragments it reads as its children, so the tree goes
    down to the tables."""
    root = _load(text)
    if not root:
        return None
    fragments = {}
    if "name" not in root and len(root) and all(isinstance(v, dict) for v in root.values()):   # (by fragment)
        fragments = root
        root = root.get("0") or next(iter(root.values()))
    seen = [0]

    def sources(n) -> list:
        ids = re.findall(r"\d+", str((n.get("descriptor") or {}).get("sourceFragmentIds") or ""))
        return [fragments[i] for i in ids if i in fragments]

    def node(n) -> dict:
        seen[0] += 1
        name = str(n.get("name") or "?")
        est = [_estimate(e) for e in n.get("estimates") or []]
        e = est[-1] if est else {"rows": None, "bytes": None, "cpu": None}
        desc = n.get("descriptor") or {}
        details = [str(d) for d in n.get("details") or []][:12]
        if desc.get("table"):
            details.insert(0, "table " + re.sub(r"\$data@\d+$", "", str(desc["table"])).replace(":", ".", 1))
        below = [c for c in n.get("children") or [] if isinstance(c, dict)] + (sources(n) if name.startswith("RemoteSource") or name.startswith("RemoteMerge") else [])
        kids = [node(c) for c in below] if seen[0] < limit else []
        return {"name": name, "what": NODE_NAMES.get(name, NODE_NAMES.get(name.split("[", 1)[0], name)), "details": details, **e, "children": kids}
    return node(root)


def io_summary(text) -> dict:
    """What a query reads (EXPLAIN TYPE IO): {"tables": [{table, rows, bytes, constraints}], "rows", "bytes"}."""
    d = _load(text)
    tables = []
    for t in d.get("inputTableColumnInfos") or []:
        tb = t.get("table") or {}
        st = tb.get("schemaTable") or {}
        name = ".".join(x for x in (tb.get("catalog"), st.get("schema"), st.get("table")) if x)
        cons = []
        for cc in t.get("columnConstraints") or []:
            dom = cc.get("domain") or {}
            ranges = dom.get("ranges") or []
            shown = []
            for r in ranges[:5]:
                lo, hi = r.get("low") or {}, r.get("high") or {}
                lv, hv = lo.get("value"), hi.get("value")
                if lv is not None and lv == hv:
                    shown.append(f"= {lv}")
                else:
                    shown.append(" and ".join(x for x in (
                        f"{'>=' if lo.get('bound') == 'EXACTLY' else '>'} {lv}" if lv is not None else "",
                        f"{'<=' if hi.get('bound') == 'EXACTLY' else '<'} {hv}" if hv is not None else "") if x) or "any")
            if shown:
                cons.append(f"{cc.get('columnName')}: {' or '.join(shown)}" + (" or empty" if dom.get("nullsAllowed") else ""))
        tables.append({"table": name, **_estimate(t.get("estimate") or {}), "constraints": cons[:10]})
    return {"tables": tables, **_estimate(d.get("estimate") or {})}


def size(n) -> str:
    if n is None:
        return "?"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024 or unit == "TB":
            return f"{n:,.0f} {unit}" if unit == "B" else f"{n:,.1f} {unit}"
        n /= 1024
    return str(n)

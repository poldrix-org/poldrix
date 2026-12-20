"""No-code stream transformations (Fabric eventstreams: union, expand, join, filter, manage fields, aggregate, group by):
a materialized view of the eventhouse built from choices instead of SQL. It stays up to date as events arrive, like every
view there.

A spec:
    {"source": "orders", "name": "big_orders_per_minute",
     "union": ["orders_us", ...],                                               more tables or views; their common fields
     "expand": {"column": "lines", "as": "line",                                a JSON array (or array) field: a row per element
                "fields": [{"key": "sku", "as": "sku", "type": "text"}]},       and keys of each element as fields
     "join": {"with": "customers", "kind": "inner" | "left",                    a lookup table or view, or another stream:
              "on": [{"left": "customer_id", "right": "id"}], "columns": [..],
              "within": "5 minutes", "time": "ts", "other_time": "paid_at"},  with within: its events that close in time
     "filters": [{"column": "amount", "op": ">", "value": "100"}, ...],         every one must hold
     "fields": [{"column": "item", "as": "product"}, ...],                      none: all of them
     "aggregate": {"time": "ts", "window": "1 minute", "group_by": ["item"],     optional: per time window
                   "measures": [{"fn": "count"}, {"fn": "sum", "column": "amount", "as": "total"}]}}
They apply in that order (union, expand, join), then the filters, fields and aggregate, which see the fields they make.
Every column is checked against the source's; values are literals of the column's type; the SQL it makes is shown,
and can be taken further in the SQL editor.
"""
import re

from . import realtime as rt
from .services import ApiError

OPS = {"=": "=", "!=": "<>", ">": ">", ">=": ">=", "<": "<", "<=": "<=", "contains": "LIKE", "starts with": "LIKE", "is empty": "IS NULL", "is not empty": "IS NOT NULL"}
FNS = ("count", "sum", "avg", "min", "max", "count distinct")
WINDOWS = {"10 seconds": "10 SECONDS", "1 minute": "1 MINUTE", "5 minutes": "5 MINUTES", "15 minutes": "15 MINUTES", "1 hour": "1 HOUR", "1 day": "1 DAY"}
NUMERIC = re.compile(r"^(smallint|integer|int|bigint|real|double|numeric|decimal)", re.I)
TIMEISH = re.compile(r"^(timestamp|date)", re.I)
MAX_ROWS = 10
MAX_UNION = 10
JOINS = {"inner": "JOIN", "left": "LEFT JOIN"}
KEY_TYPES = {"text": ("varchar", "character varying"), "integer": ("bigint", "bigint"), "decimal": ("numeric", "numeric"),
             "double": ("double precision", "double precision"), "boolean": ("boolean", "boolean"),
             "timestamp": ("timestamptz", "timestamp with time zone")}


def _id(name: str, have: dict, what: str) -> str:
    if name not in have:
        raise ApiError(f"{what}: no column {name!r} (there are: {', '.join(list(have)[:30])}).")
    return '"' + name.replace('"', '""') + '"'


def _out_name(name: str, what: str) -> str:
    n = (name or "").strip().lower()
    if not rt.IDENT.match(n):
        raise ApiError(f"{what}: a lowercase name (letters, digits, _), e.g. total_amount.")
    return n


def _value(v: str, typ: str) -> str:
    v = str(v if v is not None else "")
    if NUMERIC.match(typ):
        if not re.fullmatch(r"-?\d+(\.\d+)?", v.strip()):
            raise ApiError(f"{v!r} isn't a number.")
        return v.strip()
    if TIMEISH.match(typ):
        return f"{rt._q(v.strip())}::{'date' if typ.lower().startswith('date') else 'timestamptz'}"
    return rt._q(v)


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def combine(spec: dict, cols: list[dict], others: dict | None = None) -> tuple[list[str], str, dict]:
    """(CTEs, what the filters and aggregate read from, its fields {name: type}): the source after its union, expand and
    join. others: {table or view: its columns} for the ones those name."""
    have = {c["name"]: c["type"] for c in cols}
    src = spec.get("source") or ""
    others = others or {}
    frm, ctes = _q(src), []

    def other(name, what):
        if not rt.IDENT.match(name or "") or name not in others:
            raise ApiError(f"{what}: there's no table or materialized view {str(name)[:80]} in the eventhouse.")
        return {c["name"]: c["type"] for c in others[name]}
    union = [u for u in spec.get("union") or [] if u]
    if union:
        if len(union) > MAX_UNION:
            raise ApiError(f"Union: at most {MAX_UNION} more tables or views.")
        if src in union or len(set(union)) != len(union):
            raise ApiError("Union: each table or view once.")
        sides = [(u, other(u, "Union")) for u in union]
        common = {}
        for c, t in have.items():
            if all(c in o for _, o in sides):
                for u, o in sides:
                    if o[c] != t:
                        raise ApiError(f"Union: {c} is {t} in {src} but {o[c]} in {u}; the fields that match are put together.")
                common[c] = t
        if not common:
            raise ApiError(f"Union: {src} and {', '.join(union)} have no field in common.")
        have = common
        sel = ", ".join(_q(c) for c in have)
        ctes.append('"__union" AS (' + " UNION ALL ".join(f"SELECT {sel} FROM {_q(n)}" for n in [src] + union) + ")")
        frm = '"__union"'
    ex = spec.get("expand") or {}
    if (ex.get("column") or "").strip():
        col = ex["column"]
        _id(col, have, "Expand")
        typ = have[col]
        if typ == "jsonb":
            elem, etype = f"jsonb_array_elements({_q(col)})", "jsonb"
        elif typ.endswith("[]"):
            elem, etype = f"unnest({_q(col)})", typ[:-2]
        elif typ in ("character varying", "varchar", "text"):
            elem, etype = f"jsonb_array_elements({_q(col)}::jsonb)", "jsonb"
        else:
            raise ApiError(f"Expand: {col} is {typ}, not a list (a JSON array, or an array).")
        out = _out_name(ex.get("as") or col, "Expand: the element's name")
        if out != col and out in have:
            raise ApiError(f"Expand: there's a field {out} already.")
        sel = [f"{elem} AS {_q(out)}" if c == col else _q(c) for c in have]
        have = {(out if c == col else c): (etype if c == col else t) for c, t in have.items()}
        ctes.append(f'"__expand" AS (SELECT {", ".join(sel)} FROM {frm})')
        frm = '"__expand"'
        keys = [k for k in ex.get("fields") or [] if (k.get("key") or "").strip()]
        if keys:
            if etype != "jsonb":
                raise ApiError("Expand: keys are taken from JSON elements; these are plain values.")
            more = []
            for k in keys:
                key = str(k["key"])[:100]
                kt = k.get("type") or "text"
                if kt not in KEY_TYPES:
                    raise ApiError(f"Expand: a key's type is one of {', '.join(KEY_TYPES)}.")
                name = _out_name(k.get("as") or key, f"Expand: the name for {key}")
                if name in have:
                    raise ApiError(f"Expand: there's a field {name} already.")
                more.append(f"({_q(out)} ->> {rt._q(key)})::{KEY_TYPES[kt][0]} AS {_q(name)}")
                have[name] = KEY_TYPES[kt][1]
            ctes.append(f'"__fields" AS (SELECT *, {", ".join(more)} FROM {frm})')
            frm = '"__fields"'
    jn = spec.get("join") or {}
    if (jn.get("with") or "").strip():
        right = other(jn["with"], "Join")
        kind = jn.get("kind") or "inner"
        if kind not in JOINS:
            raise ApiError(f"Join: {', '.join(JOINS)}.")
        on = [p for p in jn.get("on") or [] if (p.get("left") or "").strip() or (p.get("right") or "").strip()]
        if not on:
            raise ApiError("Join: match at least one field of each.")
        conds = []
        for p in on:
            _id(p.get("left") or "", have, "Join")
            _id(p.get("right") or "", right, f"Join, in {jn['with']}")
            conds.append(f"l.{_q(p['left'])} = r.{_q(p['right'])}")
        within = jn.get("within") or ""
        if within:
            if within not in WINDOWS:
                raise ApiError(f"Join within: one of {', '.join(WINDOWS)}.")
            t, ot = jn.get("time") or "", jn.get("other_time") or ""
            if t not in have or not TIMEISH.match(have[t]):
                raise ApiError("Join within a time: the time field (a timestamp) of these events.")
            if ot not in right or not TIMEISH.match(right[ot]):
                raise ApiError(f"Join within a time: the time field (a timestamp) of {jn['with']}'s events.")
            iv = f"INTERVAL '{WINDOWS[within]}'"
            conds.append(f"r.{_q(ot)} BETWEEN l.{_q(t)} - {iv} AND l.{_q(t)} + {iv}")
        keys = {p["right"] for p in on}
        take = [c for c in (jn.get("columns") or [c for c in right if c not in keys]) if c]
        sel, used = [f"l.{_q(c)}" for c in have], set(have)
        for c in take:
            _id(c, right, f"Join, in {jn['with']}")
            out = c if c not in used else _out_name(f"{jn['with']}_{c}"[:63], "Join")
            if out in used:
                raise ApiError(f"Join: there's a field {out} already.")
            used.add(out)
            sel.append(f"r.{_q(c)} AS {_q(out)}" if out != c else f"r.{_q(c)}")
            have[out] = right[c]
        ctes.append(f'"__join" AS (SELECT {", ".join(sel)} FROM {frm} AS l {JOINS[kind]} {_q(jn["with"])} AS r ON {" AND ".join(conds)})')
        frm = '"__join"'
    return ctes, frm, have


def names_used(spec: dict) -> list[str]:
    """The other tables and views a spec reads (its union and join)."""
    return [u for u in spec.get("union") or [] if u] + ([spec["join"]["with"]] if (spec.get("join") or {}).get("with") else [])


def build(spec: dict, cols: list[dict], others: dict | None = None) -> str:
    """The SELECT a spec stands for, on the source's columns (others: those of its union and join)."""
    ctes, frm, have = combine(spec, cols, others)
    with_ = f"WITH {', '.join(ctes)} " if ctes else ""
    where = []
    for f in spec.get("filters") or []:
        if not (f.get("column") or "").strip():
            continue
        col, op = _id(f["column"], have, "Filter"), f.get("op") or "="
        if op not in OPS:
            raise ApiError(f"Filter: {op!r} isn't a comparison ({', '.join(OPS)}).")
        if op in ("is empty", "is not empty"):
            where.append(f"{col} {OPS[op]}")
        elif op in ("contains", "starts with"):
            pat = str(f.get("value") or "").replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            where.append(f"{col}::varchar LIKE {rt._q(('%' if op == 'contains' else '') + pat + '%')}")
        else:
            where.append(f"{col} {OPS[op]} {_value(f.get('value'), have[f['column']])}")
    agg = spec.get("aggregate") or {}
    cond = (" WHERE " + " AND ".join(where)) if where else ""
    if not agg:
        fields = [f for f in spec.get("fields") or [] if (f.get("column") or "").strip()]
        sel = ", ".join(_id(f["column"], have, "Field") + (f" AS {_out_name(f['as'], 'Field name')}" if (f.get("as") or "").strip() and f["as"].strip() != f["column"] else "")
                        for f in fields) or "*"
        return f"{with_}SELECT {sel} FROM {frm}{cond}"
    window = agg.get("window") or ""
    groups = [_id(g, have, "Group by") for g in agg.get("group_by") or [] if g]
    measures = []
    for i, m in enumerate(agg.get("measures") or [{"fn": "count"}]):
        fn = m.get("fn") or "count"
        if fn not in FNS:
            raise ApiError(f"Aggregate: {fn!r} isn't one of {', '.join(FNS)}.")
        if fn == "count" and not (m.get("column") or "").strip():
            expr, default = "count(*)", "events"
        else:
            c = _id(m.get("column") or "", have, "Aggregate")
            if fn in ("sum", "avg") and not NUMERIC.match(have[m["column"]]):
                raise ApiError(f"{fn} of {m['column']}: it isn't a number.")
            expr = f"count(DISTINCT {c})" if fn == "count distinct" else f"{fn}({c})"
            default = f"{fn.replace(' ', '_')}_{m['column']}"
        measures.append(f"{expr} AS {_out_name(m.get('as') or default, 'Measure name')}")
    if window:
        if window not in WINDOWS:
            raise ApiError(f"Window: one of {', '.join(WINDOWS)}.")
        t = agg.get("time") or ""
        if t not in have or not TIMEISH.match(have[t]):
            raise ApiError("Per time window: pick the time column (a timestamp) the window goes by.")
        keys = ["window_start", "window_end"] + groups
        return (f"{with_}SELECT {', '.join(keys + measures)} FROM TUMBLE({frm}, {_id(t, have, 'Time')}, INTERVAL '{WINDOWS[window]}'){cond} "
                f"GROUP BY {', '.join(keys)}")
    return f"{with_}SELECT {', '.join(groups + measures)} FROM {frm}{cond}" + (f" GROUP BY {', '.join(groups)}" if groups else "")


async def _source_cols(pid: str, spec: dict) -> tuple[list[dict], dict]:
    """(the source's columns, {other table or view: its columns}) for build()."""
    source, rels = spec.get("source") or "", await rt.relations(pid)
    if not rt.IDENT.match(source or "") or source not in rels:
        raise ApiError(f"There's no table or materialized view {str(source)[:80]} in the eventhouse.")
    others = {n: await rt.columns(pid, n) for n in dict.fromkeys(names_used(spec)) if rt.IDENT.match(n or "") and n in rels}
    return await rt.columns(pid, source), others


async def combined_columns(pid: str, spec: dict) -> list[dict]:
    """The fields after the union, expand and join: what the filters, fields and aggregate can use."""
    cols, others = await _source_cols(pid, spec)
    return [{"name": n, "type": t} for n, t in combine(spec, cols, others)[2].items()]


async def preview(pid: str, spec: dict) -> dict:
    """The SQL, and the first rows it gives now."""
    q = build(spec, *await _source_cols(pid, spec))
    cols, rows = await rt.sql(pid, False, f"SELECT * FROM ({q}) AS t LIMIT {MAX_ROWS}", MAX_ROWS)
    return {"sql": q, "columns": cols, "rows": [list(r) for r in rows]}


async def create(pid: str, spec: dict) -> dict:
    """The materialized view, up to date as events arrive."""
    name = _out_name(spec.get("name") or "", "The result's name")
    if name in await rt.relations(pid):
        raise ApiError(f"There's a table or view called {name} already.")
    q = build(spec, *await _source_cols(pid, spec))
    await rt.sql(pid, True, f"CREATE MATERIALIZED VIEW {name} AS {q}")
    return {"name": name, "sql": q}

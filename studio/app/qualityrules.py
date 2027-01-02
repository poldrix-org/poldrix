"""Data quality checks: what each kind of check means, and the SQL it runs (docs/data-quality.md).

Every check is a population and a test. The population is what's counted (the denominator: rows of the table, of a
query over several tables, groups, keys of two datasets); the test says which of them are right (the numerator).
So every check, however complex, comes out as "passed of in scope", a % correct, compared with its target.

Rows the test can't say anything about (a NULL in a range check's column, say) are left out of the population: a
"not empty" check counts those. A population with nothing in it is "no data", never 100% or 0%.

Kinds:
  on the table's rows   not_null, unique, range, pattern, in_list, rule (any condition on a row)
  on groups of rows     group_rule (a condition per group: "an order's lines add up to its total")
  over other tables     reference (every key is in another table), reconcile (two datasets hold the same rows),
                        aggregate (totals per group match another dataset), query_rule (any SELECT over the
                        lakehouses with a condition per row of it)
  of time and size      fresh (the newest value, or the last change, is recent), volume (row count, or rows added)
  of your own           sql (a SELECT whose rows are the failures; with a population query it has a %), ratio (a
                        SELECT that returns total and passed itself)
The other dataset of reconcile and aggregate may be a table of this workspace's lakehouses or a query on one of its
connections (Postgres, MySQL, SQL Server): "did the copy get everything from the ERP".

Each check also has a target (% that must pass), a dimension (completeness, validity, uniqueness, consistency,
accuracy, timeliness), a weight (1 low, 2 medium, 3 high) for the table's score, a severity (fail or warn), and
optionally a filter (which rows it's about) and a slice column (the % per region, source, …)."""
import datetime as dt
import decimal
import re

from .services import ApiError

KINDS = {
    "not_null": "No empty values", "unique": "Unique", "range": "In range", "pattern": "Matches a pattern",
    "in_list": "One of a list", "drift": "Picklist / value drift", "rule": "A rule on each row", "group_rule": "A rule on each group",
    "reference": "Found in another table", "reconcile": "Matches another dataset", "aggregate": "Totals match",
    "query_rule": "A rule over a query", "fresh": "Fresh", "volume": "Row count", "sql": "SQL: rows that fail",
    "ratio": "SQL: total and passed",
}
DIMENSIONS = {
    "completeness": "Completeness", "validity": "Validity", "uniqueness": "Uniqueness",
    "consistency": "Consistency", "accuracy": "Accuracy", "timeliness": "Timeliness",
}
DEFAULT_DIMENSION = {
    "not_null": "completeness", "unique": "uniqueness", "range": "validity", "pattern": "validity", "in_list": "validity",
    "drift": "consistency", "rule": "validity", "group_rule": "consistency", "reference": "consistency", "reconcile": "accuracy",
    "aggregate": "accuracy", "query_rule": "consistency", "fresh": "timeliness", "volume": "completeness",
    "sql": "validity", "ratio": "validity",
}
WEIGHTS = {1: "low", 2: "medium", 3: "high"}
ROW_KINDS = ("not_null", "range", "pattern", "in_list", "rule")          # one pass over the table measures them all
TABLE_KINDS = ROW_KINDS + ("unique", "group_rule")                       # their failing rows are this table's
OTHER_KINDS = ("reference", "reconcile", "aggregate")                    # another dataset
NUMERIC = re.compile(r"^(tinyint|smallint|integer|bigint|real|double|decimal)\b", re.I)
TEXT = re.compile(r"^(varchar|char)\b", re.I)
WHEN = re.compile(r"^(date|timestamp)\b", re.I)
NUMBER = re.compile(r"^-?\d{1,30}(\.\d{1,30})?$")
TABLE_REF = re.compile(r'^("[^"]+"|[A-Za-z_][\w$-]*)\.("[^"]+"|[A-Za-z_][\w$-]*)\.("[^"]+"|[A-Za-z_][\w$-]*)$')
MAX_EXPR, MAX_SQL, MAX_LIST = 2000, 8000, 500


# ── small helpers ─────────────────────────────────────────────────────────
def col(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def lit(s: str) -> str:
    return "'" + str(s).replace("'", "''") + "'"


def _limit(v, what: str) -> str:
    v = str(v if v is not None else "").strip()
    if not v or NUMBER.match(v):
        return v
    try:
        return dt.datetime.fromisoformat(v).isoformat(sep=" ") if len(v) > 10 else dt.date.fromisoformat(v).isoformat()
    except ValueError:
        raise ApiError(f"{what}: a number, or a date like 2026-01-31 (with a time: 2026-01-31 08:00), not {v[:60]!r}.") from None


def literal(v: str) -> str:
    if NUMBER.match(v):
        return f"DECIMAL '{v}'" if len(v.replace("-", "").replace(".", "")) <= 38 else v
    return f"TIMESTAMP '{v}'" if len(v) > 10 else f"DATE '{v}'"


def _expr(v, what: str, most: int = MAX_EXPR) -> str:
    v = str(v or "").strip()
    if len(v) > most or re.search(r";|--|/\*", v) or any(ord(x) < 32 and x not in "\n\t\r" for x in v):
        raise ApiError(f"{what}: one SQL expression ({most} characters at most, no comments or semicolons).")
    return v


def _select(v, what: str) -> str:
    q = str(v or "").strip().rstrip(";").strip()
    if not q or len(q) > MAX_SQL:
        raise ApiError(f"{what}: a SELECT ({MAX_SQL} characters at most).")
    if not re.match(r"^\s*(select|with|values)\b", q, re.I):
        raise ApiError(f"{what}: a SELECT (or WITH … SELECT).")
    return q


def _cols(v, what: str = "Columns", most: int = 10) -> list[str]:
    cols = v if isinstance(v, list) else (v.split(",") if isinstance(v, str) else [])
    cols = [str(c).strip() for c in cols if str(c).strip()]
    if len(cols) > most or len(set(cols)) != len(cols) or any(len(c) > 200 or any(ord(x) < 32 for x in c) for c in cols):
        raise ApiError(f"{what}: at most {most}, each once.")
    return cols


def _num(v, what: str, lo: float, hi: float, default=None) -> float | None:
    if v in (None, ""):
        return default
    try:
        x = float(str(v).rstrip("%"))
    except ValueError:
        raise ApiError(f"{what}: a number.") from None
    if not lo <= x <= hi:
        raise ApiError(f"{what}: between {lo:g} and {hi:g}.")
    return x


def table_ref(v, what: str = "Other table") -> str:
    """lakehouse.schema.table, as written in SQL (quoted parts allowed)."""
    v = str(v or "").strip()
    if not TABLE_REF.match(v):
        raise ApiError(f"{what}: lakehouse.schema.table.")
    return v


def quoted_ref(v: str) -> str:
    return ".".join(p if p.startswith('"') else col(p) for p in re.findall(r'"[^"]+"|[^.]+', v))


def _other(p: dict, kind: str) -> dict:
    """The other dataset: {"table": lakehouse.schema.table} or {"connection": name, "sql": a SELECT in its own dialect}."""
    o = p.get("other") if isinstance(p.get("other"), dict) else {k: p[k] for k in ("table", "connection", "sql") if p.get(k)}
    if o.get("connection"):
        name = str(o["connection"]).strip()
        if not re.match(r"^[\w .-]{1,100}$", name):
            raise ApiError("Connection: its name.")
        return {"connection": name, "sql": _select(o.get("sql") or (f"SELECT * FROM {o['table']}" if o.get("table") else ""),
                                                   f"{KINDS[kind]}: the query on {name}")}
    if o.get("table"):
        return {"table": table_ref(o["table"])}
    raise ApiError(f"{KINDS[kind]}: the other dataset, a lakehouse table (lakehouse.schema.table) or a connection and a query on it.")


# ── a check as stored ─────────────────────────────────────────────────────
def clean(raw: dict) -> dict:
    """One check as stored: {kind, columns, params, severity, dimension, weight, target}."""
    if not isinstance(raw, dict):
        raise ApiError("A check is {kind, columns, …}.")
    kind = str(raw.get("kind") or "")
    if kind not in KINDS:
        raise ApiError(f"A check is one of {', '.join(KINDS)}.")
    p = raw.get("params") if isinstance(raw.get("params"), dict) else raw
    cols = _cols(raw.get("columns") or ([raw["column"]] if raw.get("column") else []))
    params: dict = {}
    need = {"not_null": "1", "range": "1", "pattern": "1", "in_list": "1", "drift": "1", "unique": "1+", "reference": "1+", "reconcile": "1+",
            "fresh": "0-1", "group_rule": "1+", "aggregate": "0+", "volume": "0", "rule": "0", "query_rule": "0", "sql": "0", "ratio": "0"}[kind]
    expr = str(p.get("expression") or "").strip() if kind in ("not_null", "unique") else ""
    if expr:
        if cols:
            raise ApiError(f"{KINDS[kind]}: columns or an expression, not both.")
        params["expression"] = _expr(expr, "An expression", 500)
    elif need == "1" and len(cols) != 1 or need == "1+" and not cols or need == "0-1" and len(cols) > 1 or need == "0" and cols:
        raise ApiError(f"{KINDS[kind]}: " + {"1": "one column.", "1+": "one or more columns.", "0-1": "at most one column.",
                                              "0": "no columns (its query or condition says what it looks at)."}[need])
    if kind == "range":
        lo, hi = _limit(p.get("min"), "Minimum"), _limit(p.get("max"), "Maximum")
        if not lo and not hi:
            raise ApiError("In range: give a minimum, a maximum, or both.")
        if lo and hi and bool(NUMBER.match(lo)) != bool(NUMBER.match(hi)):
            raise ApiError("Minimum and maximum: both numbers, or both dates.")
        if lo and hi and (decimal.Decimal(lo) > decimal.Decimal(hi) if NUMBER.match(lo) else lo > hi):
            raise ApiError("The minimum is above the maximum.")
        params.update({k: v for k, v in (("min", lo), ("max", hi)) if v})
    elif kind == "pattern":
        pat = str(p.get("pattern") or "")
        if not pat or len(pat) > 500:
            raise ApiError("Matches a pattern: a regular expression, e.g. ^[A-Z]{2}[0-9]{8,12}$.")
        try:
            re.compile(pat)
        except re.error as e:
            raise ApiError(f"The pattern doesn't read as a regular expression: {e}.") from None
        params["pattern"] = pat
    elif kind == "in_list":
        vals = p.get("values")
        vals = [str(v).strip() for v in (vals if isinstance(vals, list) else str(vals or "").split(",")) if str(v).strip()]
        if not vals or len(vals) > MAX_LIST or any(len(v) > 200 for v in vals):
            raise ApiError(f"One of a list: the allowed values (1 to {MAX_LIST}).")
        params["values"] = list(dict.fromkeys(vals))
    elif kind == "drift":
        raw_exp = p.get("expected")
        if raw_exp not in (None, "", []):
            vals = [str(v).strip() for v in (raw_exp if isinstance(raw_exp, list) else str(raw_exp).split(",")) if str(v).strip()]
            if len(vals) > MAX_LIST or any(len(v) > 200 for v in vals):
                raise ApiError(f"Picklist drift: at most {MAX_LIST} expected values.")
            params["expected"] = list(dict.fromkeys(vals))
        drop = _num(p.get("max_drop_pct"), "Max segment drop (%)", 1, 100, 50.0)
        params["max_drop_pct"] = round(float(drop), 2)
        mv = _num(p.get("max_values"), "Max distinct values", 1, MAX_LIST, 200)
        params["max_values"] = int(mv)
    elif kind == "rule":
        params["condition"] = _expr(p.get("condition"), "A rule: the condition each row must meet, e.g. ship_date >= order_date")
        if not params["condition"]:
            raise ApiError("A rule: the condition each row must meet, e.g. ship_date >= order_date.")
    elif kind == "group_rule":
        params["condition"] = _expr(p.get("condition"), "A rule on each group: a condition with sums and counts, e.g. sum(line_total) = max(order_total)")
        if not params["condition"]:
            raise ApiError("A rule on each group: the condition, e.g. sum(line_total) = max(order_total).")
    elif kind == "query_rule":
        params["sql"] = _select(p.get("sql"), "A rule over a query: the query (the population)")
        params["condition"] = _expr(p.get("condition"), "A rule over a query: the condition each of its rows must meet")
        if not params["condition"]:
            raise ApiError("A rule over a query: the condition each of its rows must meet, e.g. ok or a.total = b.total.")
    elif kind == "reference":
        params["table"] = table_ref(p.get("table"), "Found in another table: the other table")
        params["ref_columns"] = _cols(p.get("ref_columns") or cols, "Its columns")
        if len(params["ref_columns"]) != len(cols):
            raise ApiError("Found in another table: as many of its columns as of this table's.")
    elif kind in ("reconcile", "aggregate"):
        params["other"] = _other(p, kind)
        params["compare"] = _cols(p.get("compare") or [], "Columns to compare", 30)
        if kind == "aggregate":
            params["measures"] = _measures(p.get("measures"))
        params["tolerance"] = _num(p.get("tolerance"), "Tolerance", 0, 1e15, 0) or 0
        if p.get("tolerance_pct"):
            params["tolerance_pct"] = _num(p.get("tolerance_pct"), "Tolerance (%)", 0, 100)
    elif kind == "fresh":
        params["hours"] = _num(p.get("hours"), "Fresh: at most how many hours old (0.1 or more)", 0.1, 24 * 366)
        if params["hours"] is None:
            raise ApiError("Fresh: at most how many hours old (0.1 or more).")
    elif kind == "volume":
        params["what"] = "added" if p.get("what") == "added" else "rows"
        for k in ("min", "max"):
            v = _num(p.get(k), f"Row count: {'at least' if k == 'min' else 'at most'}", 0, 1e18)
            if v is not None:
                params[k] = int(v)
        if p.get("learned") or (p.get("min") in (None, "") and p.get("max") in (None, "")):
            params["learned"] = True
        if "min" in params and "max" in params and params["min"] > params["max"]:
            raise ApiError("Row count: the minimum is above the maximum.")
    elif kind == "sql":
        params["sql"] = _select(p.get("sql"), "A SQL check: a SELECT whose rows are the failures")
        if p.get("population"):
            params["population"] = _select(p.get("population"), "The population (what's counted, for a %)")
    elif kind == "ratio":
        params["sql"] = _select(p.get("sql"), "A SQL check: a SELECT returning the columns total and passed (or failed)")
    if kind in TABLE_KINDS + ("drift", "reference", "reconcile", "aggregate", "volume") and p.get("where"):
        params["where"] = _expr(p.get("where"), "Filter (which rows the check is about)")
    if p.get("slice") and kind in TABLE_KINDS + ("reference", "query_rule"):
        params["slice"] = _cols([p["slice"]], "Slice by", 1)[0]
    # the target: % that must pass (older checks said max_bad, the % that may fail)
    target = p.get("target")
    if target in (None, "") and p.get("max_bad") not in (None, "", 0, "0"):
        target = 100 - (_num(p.get("max_bad"), "Tolerance: the percentage of rows that may break it (0 to 99)", 0, 99.999) or 0)
    if kind not in ("fresh", "volume") and str(target).strip().lower() in ("learned", "auto", "usual"):
        params["target"] = "learned"                     # (what's usual for this check, from its history: quality.learned)
    elif kind not in ("fresh", "volume"):
        t = _num(target, "Target: the % that must pass", 0, 100, 100.0)
        if t != 100:
            params["target"] = round(t, 4)
    sev = str(raw.get("severity") or "fail")
    if sev not in ("fail", "warn"):
        raise ApiError("Severity is fail or warn.")
    dim = str(raw.get("dimension") or p.get("dimension") or DEFAULT_DIMENSION[kind])
    if dim not in DIMENSIONS:
        raise ApiError(f"Dimension: one of {', '.join(DIMENSIONS)}.")
    try:
        weight = int(raw.get("weight") or p.get("weight") or 2) if str(raw.get("weight") or p.get("weight") or 2) not in WEIGHTS.values() else \
            {v: k for k, v in WEIGHTS.items()}[str(raw.get("weight") or p.get("weight"))]
    except ValueError:
        raise ApiError("Weight: 1 (low), 2 (medium) or 3 (high).") from None
    if weight not in WEIGHTS:
        raise ApiError("Weight: 1 (low), 2 (medium) or 3 (high).")
    name = str(raw.get("name") or p.get("name") or "").strip()[:120]
    out = {"kind": kind, "columns": cols, "params": params, "severity": sev, "dimension": dim, "weight": weight}
    if name:
        out["name"] = name
    return out


def _measures(v) -> list[dict]:
    ms = v if isinstance(v, list) else ([v] if isinstance(v, (dict, str)) and v else [])
    out = []
    for m in ms:
        if isinstance(m, str):                               # "sum(amount)", "count(*)"
            x = re.match(r"^\s*(sum|count|min|max|avg)\s*\(\s*(\*|[^()]+?)\s*\)\s*$", m, re.I)
            if not x:
                raise ApiError(f"A total: sum(column), count(*), min, max or avg, not {m[:60]!r}.")
            m = {"agg": x.group(1).lower(), "column": x.group(2).strip().strip('"')}
        agg, c = str(m.get("agg") or "").lower(), str(m.get("column") or "*").strip()
        if agg not in ("sum", "count", "min", "max", "avg") or (c == "*" and agg != "count") or len(c) > 200:
            raise ApiError("A total: sum, count, min, max or avg of a column (count(*) too).")
        out.append({"agg": agg, "column": c})
    if not out:
        out = [{"agg": "count", "column": "*"}]
    if len(out) > 10:
        raise ApiError("At most 10 totals.")
    return out


def target(c: dict) -> float:
    """The % that must pass. "learned": the lower edge of what's usual for the check (quality.learned puts it in the check
    as "learned_target"); while it's learning (fewer than 5 runs), 0: it passes and says so."""
    t = c["params"].get("target", 100.0)
    if t == "learned":
        lt = c.get("learned_target")
        return 0.0 if lt is None else float(lt)
    return float(t)


def describe(c: dict) -> str:
    """The check in a sentence."""
    if c.get("name"):
        return c["name"]
    p, kind = c["params"], c["kind"]
    cols = p.get("expression") or ", ".join(c["columns"])
    where = f" (where {p['where']})" if p.get("where") else ""
    if kind == "not_null":
        s = f"{cols} has no empty values"
    elif kind == "unique":
        s = f"{cols} {'are together' if len(c['columns']) > 1 else 'is'} unique"
    elif kind == "range":
        span = f"between {p['min']} and {p['max']}" if "min" in p and "max" in p else f"at least {p['min']}" if "min" in p else f"at most {p['max']}"
        s = f"{cols} is {span}"
    elif kind == "pattern":
        s = f"{cols} matches {p['pattern']}"
    elif kind == "in_list":
        v = p["values"]
        s = f"{cols} is one of {', '.join(v[:6])}" + (f" (and {len(v) - 6} more)" if len(v) > 6 else "")
    elif kind == "drift":
        exp = p.get("expected") or []
        base = f"baseline: {', '.join(exp[:5])}" + (f" (+{len(exp) - 5} more)" if len(exp) > 5 else "") if exp else "learned baseline"
        s = f"{cols} has no unseen values or >{p.get('max_drop_pct', 50):g}% share drop ({base})"
    elif kind == "rule":
        s = f"every row: {p['condition']}"
    elif kind == "group_rule":
        s = f"per {cols}: {p['condition']}"
    elif kind == "query_rule":
        s = f"every row of a query: {p['condition']}"
    elif kind == "reference":
        s = f"{cols} is found in {p['table']} ({', '.join(p['ref_columns'])})"
    elif kind == "reconcile":
        o = p["other"]
        s = f"the rows match {o.get('table') or o['connection']} by {cols}" + (f", comparing {', '.join(p['compare'])}" if p["compare"] else "")
    elif kind == "aggregate":
        o = p["other"]
        tot = ", ".join(f"{m['agg']}({m['column']})" for m in p["measures"])
        s = f"{tot} matches {o.get('table') or o['connection']}" + (f" per {cols}" if cols else "")
    elif kind == "fresh":
        return (f"the newest {cols}" if cols else "the last change") + f" is at most {p['hours']:g} hour{'' if p['hours'] == 1 else 's'} old"
    elif kind == "volume":
        what = "rows added each load" if p["what"] == "added" else "the row count"
        if p.get("learned") and "min" not in p and "max" not in p:
            return f"{what} is as usual (learned from earlier runs)"
        span = f"between {p['min']:,} and {p['max']:,}" if "min" in p and "max" in p else f"at least {p['min']:,}" if "min" in p else f"at most {p['max']:,}"
        return f"{what} is {span}" + where
    elif kind == "sql":
        s = "the query finds no rows: " + (p["sql"] if len(p["sql"]) <= 120 else p["sql"][:117] + "…")
    else:
        s = "a query's own count: " + (p["sql"] if len(p["sql"]) <= 120 else p["sql"][:117] + "…")
    if c["params"].get("target") == "learned":
        return s + where + " (target: as usual)"
    t = target(c)
    return s + where + (f" (target {t:g}%)" if t < 100 else "")


def _reads(sql: str) -> str:
    """The first table a query reads, without its lakehouse ("raw.purchase_orders"; "" when there's none to see)."""
    m = re.search(r'\bfrom\s+((?:"[^"]+"|\w+)(?:\s*\.\s*(?:"[^"]+"|\w+))*)', sql or "", re.I)
    return ".".join([x.strip().strip('"') for x in m.group(1).split(".")][-2:]) if m else ""


def title(c: dict) -> str:
    """A check's name on a page: what it does. As describe(), but a query of one's own without its SQL (the page has that behind Details)."""
    if c.get("name") or c["kind"] not in ("sql", "ratio"):
        return describe(c)
    of = _reads(c["params"].get("sql", ""))
    return ("a query" if c["kind"] == "sql" else "a count of its own") + (f" on {of}" if of else "") + (" finds no rows" if c["kind"] == "sql" else "")


def own_sql(c: dict) -> list[tuple[str, str]]:
    """What a check has written in it that reads something: [(its parameter, the text)]: its SQL, conditions, the other table."""
    p = c["params"]
    out = [(k, p[k]) for k in ("sql", "population", "condition", "expression", "where", "table") if p.get(k)]
    return out + ([("other_table", p["other"]["table"])] if (p.get("other") or {}).get("table") else [])


def age(hours: float) -> str:
    return f"{hours * 60:.0f} minutes" if hours < 2 else f"{hours:.1f} hours" if hours < 48 else f"{hours / 24:.1f} days"


def span(hours: float) -> str:
    """A number of hours in words: "hour", "60 hours", "day", "3 days"."""
    n, unit = (hours / 24, "day") if hours >= 24 and hours % 24 == 0 else (hours, "hour")
    return unit if n == 1 else f"{n:g} {unit}s"


def why_broken(text: str) -> str:
    """Why a check can't run, in words, from the message the query engine (or the check itself) gave."""
    t = " ".join(str(text or "").split())
    for what in ("schema", "table", "view", "catalog"):
        if m := re.search(rf"{what} '?([^\s']+)'? does(?: not|n't) exist", t, re.I):
            return f"the {'lakehouse' if what == 'catalog' else what} {m.group(1).strip('.')} doesn't exist any more"
    if m := (re.search(r"Column '?([^\s']+)'? cannot be resolved", t, re.I) or re.search(r"^the table has no column (\S+?)\.?$", t)):
        return f"the column {m.group(1)} doesn't exist any more"
    t = re.sub(r"^(line \d+:\d+: )", "", t).rstrip(".")
    return (t[:1].lower() + t[1:] if t[1:2].islower() else t)[:200] or "it gave no reason"


def finding(c: dict, last: dict) -> str:
    """What a check found wrong, as one plain line (alerts, the line above a report): no SQL, no codes."""
    untold = c["kind"] == "rule" and not c["params"].get("condition")     # (somebody else's rule: dataline._published)
    if last.get("broken"):
        return "A check can't run" if untold else f"{title(c)} can't run: {why_broken(last['text'])}"
    p, kind, cols = c["params"], c["kind"], c["params"].get("expression") or ", ".join(c["columns"])
    if kind == "fresh" and not c.get("name"):
        if last.get("value") is None:
            return "There's nothing in it" if cols else "It never changed"
        old = age(max(0.0, (last["at"] - last["value"]) / 3600))
        most = span(p["hours"])
        return f"Newest {cols} is {old} old; at most {most if most[0].isdigit() else '1 ' + most}" if cols else f"Nothing new for {old}; it should change every {most}"
    n, m = last.get("in_scope"), last.get("passed")
    words = {"not_null": f"{cols} is empty", "range": f"{cols} is out of range", "pattern": f"{cols} doesn't match its pattern",
             "in_list": f"{cols} has a value that isn't allowed", "unique": f"{cols} is there more than once",
             "reference": f"{cols} isn't found in {p.get('table')}", "rule": "a rule is broken", "group_rule": f"a rule per {cols} is broken"}.get(kind)
    if words and not c.get("name") and n is not None and m is not None and n > m:
        return f"{words} {'in' if kind == 'group_rule' else 'on'} {int(n) - int(m):,} of {int(n):,} {'groups' if kind == 'group_rule' else 'rows'}"
    return "a rule is broken" if untold else f"{title(c)}: {last['text']}"


# ── what the columns allow ────────────────────────────────────────────────
def problem(c: dict, types: dict[str, str]) -> str:
    for n in c["columns"] + ([c["params"]["slice"]] if c["params"].get("slice") else []):
        t = types.get(n)
        if t is None:
            return f"the table has no column {n}."
        if c["kind"] == "range" and not (NUMERIC.match(t) if NUMBER.match(c["params"].get("min") or c["params"].get("max")) else WHEN.match(t)):
            return f"{n} is {t}: the minimum and maximum don't fit."
        if c["kind"] == "fresh" and not WHEN.match(t):
            return f"{n} is {t}: a date or timestamp column is needed."
        if c["kind"] in ("unique", "drift", "reference", "reconcile", "group_rule", "aggregate") and re.match(r"^(row|array|map)\b", t, re.I):
            return f"{n} is {t}: it can't be compared."
    return ""


# ── the SQL ───────────────────────────────────────────────────────────────
def scope_and_test(c: dict, types: dict[str, str]) -> tuple[str, str]:
    """For the row kinds: (in scope, passes), two conditions on a row of the table. The filter is part of the scope."""
    p, kind = c["params"], c["kind"]
    if kind == "not_null":
        if p.get("expression"):
            scope, test = "TRUE", f"({p['expression']}) IS NOT NULL"
        else:
            n = c["columns"][0]
            x, t = col(n), types[n]
            scope, test = "TRUE", f"{x} IS NOT NULL" + (f" AND trim({x}) <> ''" if TEXT.match(t) else "")
    elif kind == "rule":
        scope, test = f"({p['condition']}) IS NOT NULL", f"({p['condition']})"
    else:
        n = c["columns"][0]
        x, t = col(n), types[n]
        scope = f"{x} IS NOT NULL"
        if kind == "range":
            v = f"try_cast({x} AS timestamp(6))" if WHEN.match(t) and any(len(p[k]) > 10 for k in ("min", "max") if k in p) else \
                f"cast({x} AS date)" if WHEN.match(t) else x
            ok = [f"{v} {op} {literal(p[k])}" for k, op in (("min", ">="), ("max", "<=")) if k in p]
            if re.match(r"^(real|double)", t, re.I):
                ok.insert(0, f"NOT is_nan({x})")
            test = " AND ".join(ok)
        elif kind == "pattern":
            test = f"regexp_like(cast({x} AS varchar), {lit(p['pattern'])})"
        else:                                                    # in_list
            test = f"cast({x} AS varchar) IN ({', '.join(lit(v) for v in p['values'])})"
    if p.get("where"):
        scope = f"({p['where']}) AND {scope}" if scope != "TRUE" else f"({p['where']})"
    return scope, test


def scan(checks: list[dict], types: dict[str, str], ref: str) -> str:
    """One pass over the table for all its row checks: count(*), then in scope and passed for each."""
    parts = []
    for c in checks:
        s, t = scope_and_test(c, types)
        parts.append(f"count_if({s})")
        parts.append(f"count_if(({s}) AND ({t}))")
    return f"SELECT count(*), {', '.join(parts)} FROM {ref}"


def _keys(c: dict) -> list[str]:
    return [c["params"]["expression"]] if c["params"].get("expression") else [col(x) for x in c["columns"]]


def _where(c: dict, extra: list[str] | None = None) -> str:
    conds = ([f"({c['params']['where']})"] if c["params"].get("where") else []) + (extra or [])
    return f" WHERE {' AND '.join(conds)}" if conds else ""


def _ref_join(c: dict, ref: str) -> tuple[str, str]:
    """FROM … LEFT JOIN the other table's distinct keys (a marker column says it was found), and the keys' condition."""
    p = c["params"]
    on = " AND ".join(f"t.{col(a)} = r.{col(b)}" for a, b in zip(c["columns"], p["ref_columns"]))
    distinct = ", ".join(col(b) for b in p["ref_columns"])
    nn = [f"t.{col(a)} IS NOT NULL" for a in c["columns"]]
    if p.get("where"):
        nn.insert(0, f"({p['where']})")
    return (f"{ref} t LEFT JOIN (SELECT DISTINCT {distinct}, 1 AS __found FROM {quoted_ref(p['table'])}) r ON {on}", " AND ".join(nn))


def _eq(a: str, b: str, p: dict) -> str:
    tol, pct = p.get("tolerance") or 0, p.get("tolerance_pct")
    if tol or pct:
        allowed = " + ".join(x for x in ([str(tol)] if tol else []) + ([f"abs({b}) * {pct / 100}"] if pct else []))
        return f"(({a} IS NULL AND {b} IS NULL) OR (try(abs(cast({a} AS double) - cast({b} AS double))) <= {allowed}) " \
               f"OR (try_cast({a} AS double) IS NULL AND {a} IS NOT DISTINCT FROM {b}))"
    return f"({a} IS NOT DISTINCT FROM {b})"


def _agg(m: dict, x: str = "") -> str:
    return "count(*)" if m["column"] == "*" else f"{m['agg']}({x}{col(m['column'])})"


def measure(c: dict, ref: str) -> str:
    """The query that returns (in scope, passed) for the kinds that aren't in the scan, on this lakehouse."""
    p, kind = c["params"], c["kind"]
    if kind == "unique":
        keys = _keys(c)
        nn = [f"({k}) IS NOT NULL" for k in keys]
        return (f"SELECT coalesce(sum(n), 0), coalesce(sum(n), 0) - coalesce(sum(n - 1) FILTER (WHERE n > 1), 0) FROM "
                f"(SELECT count(*) AS n FROM {ref}{_where(c, nn)} GROUP BY {', '.join(keys)})")
    if kind == "drift":
        x = col(c["columns"][0])
        mv = int(p.get("max_values") or 200) + 1
        return f"SELECT cast({x} AS varchar), count(*) FROM {ref}{_where(c, [f'{x} IS NOT NULL'])} GROUP BY 1 ORDER BY 2 DESC LIMIT {mv}"
    if kind == "group_rule":
        g = ", ".join(col(x) for x in c["columns"])
        return f"SELECT count_if(ok IS NOT NULL), count_if(ok) FROM (SELECT ({p['condition']}) AS ok FROM {ref}{_where(c)} GROUP BY {g})"
    if kind == "query_rule":
        return f"SELECT count_if(({p['condition']}) IS NOT NULL), count_if({p['condition']}) FROM ({p['sql']}) AS population"
    if kind == "reference":
        frm, cond = _ref_join(c, ref)
        return f"SELECT count(*), count(r.__found) FROM {frm} WHERE {cond}"
    if kind == "sql":
        if p.get("population"):
            return f"SELECT (SELECT count(*) FROM ({p['population']}) AS population), (SELECT count(*) FROM ({p['sql']}) AS failures)"
        return f"SELECT NULL, (SELECT count(*) FROM ({p['sql']}) AS failures)"
    if kind == "ratio":
        return f"SELECT * FROM ({p['sql']}) AS result"
    if kind in ("reconcile", "aggregate") and p["other"].get("table"):
        return compare_sql(c, ref, quoted_ref(p["other"]["table"]))
    raise ValueError(kind)


def compare_sql(c: dict, ref: str, other: str) -> str:
    """Reconcile or aggregate two lakehouse datasets in one query: in scope, passed, only here, only there, different."""
    p = c["params"]
    keys = [col(x) for x in c["columns"]]
    if c["kind"] == "reconcile":
        vals = [col(x) for x in p["compare"]]
        sel_a = ", ".join([f"{k} AS k{i}" for i, k in enumerate(keys)] + [f"{v} AS v{i}" for i, v in enumerate(vals)])
        a = f"SELECT {sel_a}, 1 AS here FROM {ref}{_where(c)}"
        b = f"SELECT {sel_a}, 1 AS there FROM {other}"
        diff = [_eq(f"a.v{i}", f"b.v{i}", p) for i in range(len(vals))] or ["TRUE"]
    else:
        ms = p["measures"]
        grp = (", ".join(f"{k} AS k{i}" for i, k in enumerate(keys)) + ", ") if keys else ""
        by = f" GROUP BY {', '.join(keys)}" if keys else ""
        a = f"SELECT {grp}{', '.join(f'{_agg(m)} AS v{i}' for i, m in enumerate(ms))}, 1 AS here FROM {ref}{_where(c)}{by}"
        b = f"SELECT {grp}{', '.join(f'{_agg(m)} AS v{i}' for i, m in enumerate(ms))}, 1 AS there FROM {other}{by}"
        diff = [_eq(f"a.v{i}", f"b.v{i}", p) for i in range(len(ms))]
    on = " AND ".join(f"a.k{i} = b.k{i}" for i in range(len(keys))) or "TRUE"
    same = " AND ".join(diff)
    return (f"SELECT count(*), count_if(here = 1 AND there = 1 AND {same}), count_if(there IS NULL), count_if(here IS NULL), "
            f"count_if(here = 1 AND there = 1 AND NOT ({same})) FROM ({a}) a FULL OUTER JOIN ({b}) b ON {on}")


def _nv(c: dict) -> int:
    return len(c["params"]["compare"]) if c["kind"] == "reconcile" else len(c["params"]["measures"])


def failures(c: dict, ref: str, types: dict[str, str], limit: int = 100) -> str:
    """The rows (or groups, or keys) that fail, as a query; "" when there's no such thing (fresh, volume, ratio)."""
    p, kind = c["params"], c["kind"]
    if kind in ROW_KINDS:
        s, t = scope_and_test(c, types)
        return f"SELECT * FROM {ref} WHERE ({s}) AND NOT coalesce(({t}), FALSE) LIMIT {limit}"
    if kind == "unique":
        keys = _keys(c)
        nn = [f"({k}) IS NOT NULL" for k in keys]
        names = ", ".join(f"{k} AS key{i}" if p.get("expression") else k for i, k in enumerate(keys))
        return f"SELECT {names}, count(*) AS rows FROM {ref}{_where(c, nn)} GROUP BY {', '.join(keys)} HAVING count(*) > 1 ORDER BY count(*) DESC LIMIT {limit}"
    if kind == "drift" and p.get("expected"):
        x = col(c["columns"][0])
        vals = ", ".join(lit(v) for v in p["expected"])
        return f"SELECT * FROM {ref}{_where(c, [f'{x} IS NOT NULL', f'cast({x} AS varchar) NOT IN ({vals})'])} LIMIT {limit}"
    if kind == "group_rule":
        g = ", ".join(col(x) for x in c["columns"])
        return f"SELECT {g}, count(*) AS rows FROM {ref}{_where(c)} GROUP BY {g} HAVING NOT coalesce(({p['condition']}), TRUE) LIMIT {limit}"
    if kind == "query_rule":
        return f"SELECT * FROM ({p['sql']}) AS population WHERE NOT coalesce(({p['condition']}), TRUE) LIMIT {limit}"
    if kind == "reference":
        frm, cond = _ref_join(c, ref)
        return f"SELECT t.* FROM {frm} WHERE {cond} AND r.__found IS NULL LIMIT {limit}"
    if kind == "sql":
        return f"SELECT * FROM ({p['sql']}) AS failures LIMIT {limit}"
    if kind in ("reconcile", "aggregate") and p["other"].get("table"):
        return compare_failures_sql(c, ref, quoted_ref(p["other"]["table"]), limit)
    return ""


def compare_failures_sql(c: dict, ref: str, other: str, limit: int) -> str:
    p = c["params"]
    keys = [col(x) for x in c["columns"]]
    if c["kind"] == "reconcile":
        vals = [col(x) for x in p["compare"]]
        names = c["columns"] + p["compare"]
        sel = ", ".join([f"{k} AS k{i}" for i, k in enumerate(keys)] + [f"{v} AS v{i}" for i, v in enumerate(vals)])
        a, b = f"SELECT {sel}, 1 AS here FROM {ref}{_where(c)}", f"SELECT {sel}, 1 AS there FROM {other}"
        nv = len(vals)
        diff = [_eq(f"a.v{i}", f"b.v{i}", p) for i in range(nv)] or ["TRUE"]
    else:
        ms = p["measures"]
        names = c["columns"] + [f"{m['agg']}_{m['column']}".replace("*", "rows") for m in ms]
        grp = (", ".join(f"{k} AS k{i}" for i, k in enumerate(keys)) + ", ") if keys else ""
        by = f" GROUP BY {', '.join(keys)}" if keys else ""
        a = f"SELECT {grp}{', '.join(f'{_agg(m)} AS v{i}' for i, m in enumerate(ms))}, 1 AS here FROM {ref}{_where(c)}{by}"
        b = f"SELECT {grp}{', '.join(f'{_agg(m)} AS v{i}' for i, m in enumerate(ms))}, 1 AS there FROM {other}{by}"
        nv = len(ms)
        diff = [_eq(f"a.v{i}", f"b.v{i}", p) for i in range(nv)]
    on = " AND ".join(f"a.k{i} = b.k{i}" for i in range(len(keys))) or "TRUE"
    same = " AND ".join(diff)
    ks = [f"coalesce(a.k{i}, b.k{i}) AS {col(c['columns'][i])}" for i in range(len(keys))]
    vs = [f"a.v{i} AS {col(names[len(keys) + i] + ' here')}, b.v{i} AS {col(names[len(keys) + i] + ' there')}" for i in range(nv)]
    what = "CASE WHEN b.there IS NULL THEN 'only here' WHEN a.here IS NULL THEN 'only there' ELSE 'different' END AS problem"
    return (f"SELECT {', '.join(ks + [what] + vs)} FROM ({a}) a FULL OUTER JOIN ({b}) b ON {on} "
            f"WHERE a.here IS NULL OR b.there IS NULL OR NOT ({same}) LIMIT {limit}")


def slices(c: dict, ref: str, types: dict[str, str]) -> str:
    """(slice, in scope, passed) per value of the check's slice column; "" when it has none."""
    p, kind = c["params"], c["kind"]
    if not p.get("slice"):
        return ""
    s_col = col(p["slice"])
    if kind in ROW_KINDS:
        s, t = scope_and_test(c, types)
        return f"SELECT cast({s_col} AS varchar), count_if({s}), count_if(({s}) AND ({t})) FROM {ref} GROUP BY 1"
    if kind == "reference":
        frm, cond = _ref_join(c, ref)
        return f"SELECT cast(t.{s_col} AS varchar), count(*), count(r.__found) FROM {frm} WHERE {cond} GROUP BY 1"
    if kind == "unique":
        keys = _keys(c)
        nn = [f"({k}) IS NOT NULL" for k in keys]
        return (f"SELECT s, sum(n), sum(n) - coalesce(sum(n - 1) FILTER (WHERE n > 1), 0) FROM (SELECT cast({s_col} AS varchar) AS s, count(*) AS n "
                f"FROM {ref}{_where(c, nn)} GROUP BY 1, {', '.join(keys)}) GROUP BY 1")
    if kind == "group_rule":
        g = ", ".join(col(x) for x in c["columns"])
        return (f"SELECT s, count_if(ok IS NOT NULL), count_if(ok) FROM (SELECT cast(arbitrary({s_col}) AS varchar) AS s, ({p['condition']}) AS ok "
                f"FROM {ref}{_where(c)} GROUP BY {g}) GROUP BY 1")
    if kind == "query_rule":
        return (f"SELECT cast({s_col} AS varchar), count_if(({p['condition']}) IS NOT NULL), count_if({p['condition']}) "
                f"FROM ({p['sql']}) AS population GROUP BY 1")
    return ""


def pct(in_scope, passed) -> float | None:
    if not in_scope:
        return None
    return max(0.0, min(100.0, 100.0 * float(passed) / float(in_scope)))


def fmt_pct(x: float | None) -> str:
    if x is None:
        return "no data"
    if x >= 100:
        return "100%"
    if x > 99.99:
        return ">99.99%"
    if 0 < x < 0.01:
        return "<0.01%"
    return f"{x:.2f}".rstrip("0").rstrip(".") + "%"

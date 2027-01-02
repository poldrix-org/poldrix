"""A table's quality checks as the quality section of an Open Data Contract Standard (ODCS v3) document, and back
(docs/data-quality.md).

Export: one ODCS contract for the table (schema: the table with its columns), each check where ODCS puts it: on a column
(properties[].quality) or on the table (schema[].quality). Checks ODCS has words for become its library metrics
(nullValues, duplicateValues, invalidValues with validValues or pattern, rowCount) or SQL ("type: sql", a count that must be
0); every check also carries ours as "type: custom, engine: poldrix", so a round trip through Poldrix loses nothing and other
tools read what they understand. Dimensions map to ODCS's (validity is its conformity).

Import: the custom poldrix ones as they are; library metrics, and SQL that must be 0, translated; anything else (text
rules, other engines) is listed as skipped."""
import yaml

from . import datagov, qualityrules as qr
from .services import ApiError

ODCS_DIM = {"completeness": "completeness", "validity": "conformity", "uniqueness": "uniqueness", "consistency": "consistency",
            "accuracy": "accuracy", "timeliness": "timeliness"}
OUR_DIM = {v: k for k, v in ODCS_DIM.items()} | {"coverage": "completeness"}


def _rule(c: dict) -> dict:
    """One check as an ODCS quality item."""
    p, kind = c["params"], c["kind"]
    t = p.get("target", 100)
    item: dict = {"name": c.get("name") or None, "description": qr.describe(c), "dimension": ODCS_DIM.get(c["dimension"]),
                  "severity": "error" if c["severity"] == "fail" else "warning"}
    tol = None if t == "learned" else round(100 - float(t), 4)
    must = {"mustBe": 0} if not tol else {"unit": "percent", "mustBeLessOrEqualTo": tol}
    if p.get("where"):
        item["description"] += f" (where {p['where']})"
    lib = None
    if not p.get("where") and not p.get("expression"):
        if kind == "not_null":
            lib = {"metric": "nullValues", **must}
        elif kind == "unique":
            lib = {"metric": "duplicateValues", **must} if len(c["columns"]) == 1 else \
                {"metric": "duplicateValues", "arguments": {"properties": c["columns"]}, **must}
        elif kind == "in_list":
            lib = {"metric": "invalidValues", "arguments": {"validValues": p["values"]}, **must}
        elif kind == "pattern":
            lib = {"metric": "invalidValues", "arguments": {"pattern": p["pattern"]}, **must}
        elif kind == "volume" and not p.get("learned") and p.get("what", "rows") in ("rows", None):
            lo, hi = p.get("min"), p.get("max")
            lib = {"metric": "rowCount", **({"mustBeBetween": [lo, hi]} if lo is not None and hi is not None else
                                            {"mustBeGreaterOrEqualTo": lo} if lo is not None else {"mustBeLessOrEqualTo": hi})}
    if lib:
        item.update({"type": "library", **lib})
    elif kind == "rule" and not tol:
        s, test = qr.scope_and_test(c, {})
        item.update({"type": "sql", "query": f"SELECT count(*) FROM ${{object}} WHERE ({s}) AND NOT coalesce(({test}), FALSE)", "mustBe": 0})
    item["implementation"] = {"engine": "poldrix", "check": {k: v for k, v in {"kind": kind, "columns": c["columns"], **p, "severity": c["severity"],
                                                                                "dimension": c["dimension"], "weight": c["weight"], "name": c.get("name")}.items() if v is not None}}
    if "type" not in item:
        item["type"] = "custom"
        item["engine"] = "poldrix"
    return {k: v for k, v in item.items() if v is not None}


def export(q: dict | None, catalog: str, schema: str, table: str) -> str:
    cols = datagov.known_columns(catalog, schema, table) or []
    checks = (q or {}).get("checks", [])
    on_col: dict[str, list] = {}
    on_table = []
    for c in checks:
        if len(c["columns"]) == 1 and c["kind"] in ("not_null", "range", "pattern", "in_list", "unique") and not c["params"].get("expression"):
            on_col.setdefault(c["columns"][0], []).append(_rule(c))
        else:
            on_table.append(_rule(c))
    props = [{"name": n, "physicalType": t, **({"quality": on_col[n]} if n in on_col else {})} for n, t in cols]
    props += [{"name": n, "quality": r} for n, r in on_col.items() if n not in {x[0] for x in cols}]
    doc = {"apiVersion": "v3.0.2", "kind": "DataContract", "id": f"{catalog}.{schema}.{table}", "version": "1.0.0", "status": "active",
           "name": table, "schema": [{"name": table, "physicalName": f"{catalog}.{schema}.{table}", "physicalType": "table", "properties": props,
                                     **({"quality": on_table} if on_table else {})}]}
    return yaml.safe_dump(doc, sort_keys=False, allow_unicode=True, width=120)


def _from_item(item: dict, column: str | None) -> dict:
    """An ODCS quality item as a check (raw, for qualityrules.clean), or raises ApiError with why it can't be one."""
    impl = item.get("implementation")
    if isinstance(impl, dict) and impl.get("engine") == "poldrix" and isinstance(impl.get("check"), dict):
        return impl["check"]
    if item.get("type") == "custom" and item.get("engine") == "poldrix" and isinstance(impl, dict):
        return impl.get("check") or impl
    sev = "warn" if str(item.get("severity", "")).lower() in ("warning", "warn", "info", "minor") else "fail"
    base = {"severity": sev, "dimension": OUR_DIM.get(str(item.get("dimension") or "").lower()), "name": item.get("name")}
    unit_pct = str(item.get("unit", "rows")).lower() == "percent"
    allowed = item.get("mustBeLessOrEqualTo", item.get("mustBeLessThan", item.get("mustBe", 0)))
    try:
        allowed = float(allowed or 0)
    except (TypeError, ValueError):
        raise ApiError("a threshold that isn't a number") from None
    if allowed and not unit_pct:
        raise ApiError("a number of rows allowed to fail (Poldrix keeps a % that must pass: give the unit percent)")
    target = 100 - allowed if unit_pct else 100
    metric = str(item.get("metric") or item.get("rule") or "")
    args = item.get("arguments") or {}
    if item.get("type", "library") == "library" and metric:
        if metric in ("nullValues", "missingValues", "nullCheck"):
            if not column:
                raise ApiError(f"{metric} on the table: it belongs on a column")
            return {**base, "kind": "not_null", "columns": [column], "target": target}
        if metric in ("duplicateValues", "duplicateCount"):
            cols = args.get("properties") or ([column] if column else [])
            if not cols:
                raise ApiError("duplicateValues without a column")
            return {**base, "kind": "unique", "columns": cols, "target": target}
        if metric in ("invalidValues", "validValues"):
            if not column:
                raise ApiError("invalidValues on the table: it belongs on a column")
            if args.get("validValues"):
                return {**base, "kind": "in_list", "columns": [column], "values": [str(v) for v in args["validValues"]], "target": target}
            if args.get("pattern"):
                return {**base, "kind": "pattern", "columns": [column], "pattern": str(args["pattern"]), "target": target}
            raise ApiError("invalidValues without validValues or a pattern")
        if metric == "rowCount":
            lo, hi = (item.get("mustBeBetween") or [None, None])[:2]
            lo = item.get("mustBeGreaterOrEqualTo", item.get("mustBeGreaterThan", lo))
            hi = item.get("mustBeLessOrEqualTo", item.get("mustBeLessThan", hi))
            return {**base, "kind": "volume", "min": lo, "max": hi}
        raise ApiError(f"the library metric {metric!r}")
    if item.get("type") == "sql" and item.get("query"):
        if item.get("mustBe", None) not in (0, "0"):
            raise ApiError("SQL whose result must be something other than 0")
        return {**base, "kind": "sql", "sql": str(item["query"]).replace("${object}", "{table}"), "_count": True}
    raise ApiError(f"a {item.get('type') or 'text'} rule" + (f" for {item.get('engine')}" if item.get("engine") else ""))


LONGEST = 300_000                                        # characters of a contract as it comes (reading it takes 12 s per MB)
MOST = 5_000_000                                         # characters of a contract, written out


def _written_out(x, known: dict, above: frozenset = frozenset()) -> int:
    """How long it is with its references (&a … *a) written out, without doing so: a list of itself twice, thirty times over, is gigabytes."""
    if not isinstance(x, (dict, list, tuple, set)):
        return len(x) if isinstance(x, (str, bytes)) else 8
    if id(x) in above:
        raise ApiError("The contract's YAML refers to itself.")
    if id(x) not in known:
        up = above | {id(x)}
        known[id(x)] = 2 + sum(_written_out(y, known, up) for y in ([*x, *x.values()] if isinstance(x, dict) else x))
    return known[id(x)]


def parse(text: str, catalog: str, schema: str, table: str) -> tuple[list[dict], list[str]]:
    """(checks, skipped) from an ODCS document's quality, for this table (the schema object named like it, or the only one)."""
    if len(text or "") > LONGEST:
        raise ApiError(f"The contract is too long: {LONGEST:,} characters at most.")
    try:
        doc = yaml.safe_load(text)
        size = _written_out(doc, {})
    except RecursionError:
        raise ApiError("The contract's YAML is nested too deeply.") from None
    except yaml.YAMLError as e:
        raise ApiError(f"Not YAML: {str(e)[:200]}") from None
    if size > MOST:
        raise ApiError("The contract's YAML is too long with its references written out.")
    if not isinstance(doc, dict) or not isinstance(doc.get("schema"), list):
        raise ApiError("Not an ODCS contract: it has no schema list.")
    objs = [o for o in doc["schema"] if isinstance(o, dict)]
    mine = [o for o in objs if str(o.get("name", "")).lower() == table.lower() or str(o.get("physicalName", "")).lower().endswith(table.lower())] or \
        (objs if len(objs) == 1 else [])
    if not mine:
        raise ApiError(f"The contract has no object {table}.")
    o = mine[0]
    checks, skipped = [], []
    ref = f"{qr.col(catalog)}.{qr.col(schema)}.{qr.col(table)}"
    items = [(None, x) for x in o.get("quality") or []] + [(p.get("name"), x) for p in o.get("properties") or [] if isinstance(p, dict) for x in p.get("quality") or []]
    for column, item in items:
        if not isinstance(item, dict):
            continue
        try:
            c = _from_item(item, column)
            if c.pop("_count", False):
                c["sql"] = _count_to_rows(c["sql"], ref)
            qr.clean(c)
            checks.append(c)
        except ApiError as e:
            skipped.append(f"{item.get('name') or item.get('description') or item.get('metric') or 'a rule'}"
                           + (f" on {column}" if column else "") + f": {e}")
    return checks, skipped


def _count_to_rows(sql: str, ref: str) -> str:
    """ODCS SQL counts what's wrong ("SELECT count(*) FROM ${object} WHERE …" must be 0); our sql check wants the wrong rows."""
    s = sql.replace("{table}", ref).strip().rstrip(";")
    low = s.lower()
    if low.startswith("select count(*)"):
        return "SELECT *" + s[len("select count(*)"):]
    raise ApiError("SQL that isn't SELECT count(*) … (Poldrix's SQL checks return the failing rows)")

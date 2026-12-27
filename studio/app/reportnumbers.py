"""The numbers of a report: what each means, the table it comes from and who answers for it ("About these numbers").

A chart's metric gets its meaning from what people wrote, the first of: the measure of a semantic model it is (a published
model's saved metric, or the same aggregate of the same table), the glossary term of that name or of its column, the
column's description. Nothing is made up: a number without any says so to those who can describe it, and isn't listed for others.
Only what the person may see: tables of workspaces they are in, or shared with the report's workspace."""
import re

from . import columnlineage, datagov, db, lakefiles, semantic, sharing
from .services import ApiError

COLUMN_KEYS = ("x_axis", "groupby", "groupbyRows", "groupbyColumns", "columns", "all_columns", "all_columns_x", "all_columns_y", "series", "entity", "column", "granularity_sqla", "source", "target",
               "timeseries_limit_metric", "size", "x", "y")
METRIC_KEYS = ("metric", "metrics", "metrics_b", "percent_metrics", "metric_2", "secondary_metric", "size", "x", "y")


def dataset_of(form: dict) -> int | None:
    """The dataset a chart reads (form_data's datasource, "12__table")."""
    head = str(form.get("datasource") or "").partition("__")[0]
    return int(head) if head.isdigit() else None


def metrics(form: dict) -> list:
    """A chart's metrics as Superset keeps them: a saved metric's name, or {column, aggregate} / {sqlExpression} with its label."""
    if form.get("query_mode") == "raw":
        return []
    out = []
    for k in METRIC_KEYS:
        v = form.get(k)
        for m in v if isinstance(v, list) else [v]:
            if m and (isinstance(m, dict) or (isinstance(m, str) and k not in ("size", "x", "y"))) and m not in out:
                out.append(m)
    return out


def _of_metric(m) -> set[str]:
    if not isinstance(m, dict):
        return set()
    if m.get("expressionType") == "SQL" or m.get("sqlExpression"):
        return {c.rpartition(".")[2] for c in columnlineage._expr_columns(str(m.get("sqlExpression") or ""))}
    name = (m.get("column") or {}).get("column_name")
    return {str(name).lower()} if name else set()


def columns(form: dict) -> set[str]:
    """The columns a chart uses: shown, grouped, aggregated or filtered by."""
    out = set()
    for k in COLUMN_KEYS:
        v = form.get(k)
        for c in v if isinstance(v, list) else [v]:
            if isinstance(c, str):
                out.add(c.lower())
            elif isinstance(c, dict):
                out |= _of_metric(c)
    for m in metrics(form):
        out |= _of_metric(m)
    for f in form.get("adhoc_filters") or []:
        if isinstance(f, dict):
            if f.get("expressionType") == "SQL":
                out |= _of_metric({"sqlExpression": f.get("sqlExpression") or ""})
            elif isinstance(f.get("subject"), str):
                out.add(f["subject"].lower())
    return out


def _plain(expr: str) -> str:
    out = re.sub(r"[\s\"`]+", "", str(expr or "")).lower()
    return re.sub(r"^count_distinct\((\w+)\)$", r"count(distinct\1)", out)


def _words(name: str) -> str:
    text = str(name or "").replace("_", " ").strip()
    return text[:1].upper() + text[1:]


def _measure(models: list[dict], parts: tuple[str, str, str], name: str, expr: str) -> dict | None:
    """The semantic model's measure this is: of a view the model published, or the same expression over the same table."""
    for m in semantic.measures_of(*parts):
        if m["name"].lower() == name.lower() and m["description"]:
            return m
    if not expr:
        return None
    for x in models:
        named = {t["name"]: t["table"].lower() for t in x["definition"].get("tables") or []}
        for m in x["definition"].get("measures") or []:
            if m.get("description") and named.get(m.get("table")) == ".".join(parts).lower() and _plain(m["expression"]) == _plain(expr):
                return m
    return None


def of(pid: str, charts: list[dict], tables: dict[int, str], visible: set[str], editor: bool) -> dict:
    """{"numbers": [{name, means, table, url}], "people": [(name, its tables)], "untold": how many are left out for not being described}.
    charts: [{name, form}]; tables: {dataset id: lakehouse.schema.table}."""
    shared = {r.lower() for r in sharing.refs_shared_with(pid)}
    models = semantic.list_for(pid, shared=True) + [
        semantic._row(r) for r in db.q("select * from semantic_models where project_id<>? order by name", pid) if r["project_id"] in visible]
    known: dict[str, tuple] = {}
    out, untold, seen = [], 0, set()
    for c in charts:
        full = tables.get(dataset_of(c["form"]) or 0, "")
        if full.count(".") != 2:                               # (live data of an eventhouse: no descriptions there)
            continue
        parts = tuple(full.split("."))
        owner_pid = lakefiles.project_of(parts[0])
        may = owner_pid in visible or full.lower() in shared
        if may and full not in known:                          # (a data product's view is described by the table it shows)
            src = datagov.product_view_source(*parts) or list(parts)
            info, cols, _ = datagov.with_source(lakefiles.project_of(src[0]), src)
            known[full] = (info, {k.lower(): v for k, v in cols.items()}, ".".join(src))
        for m in metrics(c["form"]):
            used = sorted(_of_metric(m))
            col = used[0] if len(used) == 1 else ""
            if isinstance(m, str):
                saved, expr, name = m, "", "" if m.lower() in ("count", "count(*)") else _words(m)
            else:
                sql = m.get("sqlExpression") if m.get("expressionType") == "SQL" else None
                saved, expr = "", sql or f"{m.get('aggregate') or ''}({col})"
                own = str(m.get("label") or "") if m.get("hasCustomLabel") or (sql and m.get("label") != sql) else ""
                name = own or (_words((known[full][1].get(col) or {}).get("label") or col) if may and col else "")
            name = name or str(c["name"] or "").strip() or "A number"
            if (name.lower(), full) in seen:
                continue
            seen.add((name.lower(), full))
            means = ""
            if may:
                hit = _measure(models, parts, saved, expr)
                about = known[full][1].get(col) or {}
                means = (hit or {}).get("description") or _term(known[full][2], name) or (about.get("term") or {}).get("definition") or about.get("description") or ""
            if not means and not editor:
                untold += 1
                continue
            link = f"/w/{owner_pid}/lh/{parts[0]}?schema={parts[1]}&table={parts[2]}" if owner_pid in visible else ""
            out.append({"name": name, "means": means, "table": known[full][2].split(".")[2] if may else "", "url": link})
    people: dict[str, list[str]] = {}
    for info, _, src in known.values():
        who, name = info["owner_name"] or info["steward_name"], src.split(".")[2]
        if who and any(n["table"] == name for n in out) and name not in people.get(who, []):
            people.setdefault(who, []).append(name)
    return {"numbers": out, "people": sorted(people.items()), "untold": untold}


def _term(full: str, name: str) -> str:
    """The glossary's definition of a number by this name, where the table's domain (or everybody) uses the term."""
    try:
        t = datagov.linkable_by_name(lakefiles.project_of(full.split(".")[0]), f"table:{full}", name)
    except ApiError:                                           # (several domains have one: which isn't known)
        return ""
    return t["definition"] if t and t.get("definition") and t.get("status") == "approved" else ""

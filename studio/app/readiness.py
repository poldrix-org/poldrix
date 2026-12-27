"""Readiness: what a table should have before it's shared outside its team or put in a data product (docs/best-practices.md,
"Sharing and data products"): a description, an owner, a data steward, and its private data handled (masked by a column
rule, or marked not private). Warned about, never blocking: at publishing and reviewing a product (Studio and MCP), on a
share across domains, and recorded on the product's scorecard; the domain's reviewer decides."""
import logging

from . import datagov, privatedata, tablesecurity

log = logging.getLogger("studio.readiness")

WHAT = {"description": "a description", "owner": "an owner", "steward": "a data steward", "private": "its private data handled (masked, or marked not private)"}


def gaps(pid: str, catalog: str, schema: str, table: str, _cache: dict | None = None) -> list[str]:
    """The keys of WHAT this table lacks ([] when ready)."""
    c = _cache if _cache is not None else {}
    if pid not in c:
        c[pid] = (datagov.all_info(pid), privatedata.tables_with(pid),
                  {f"{x['catalog']}.{x['schema_name']}.{x['table_name']}" for x in tablesecurity.list_for(pid)})
    infos, private, secured = c[pid]
    i = infos.get(datagov.table_ref(catalog, schema, table), datagov.EMPTY)
    name = f"{catalog}.{schema}.{table}"
    out = [k for k, ok in (("description", i["description"]), ("owner", i["owner_sub"]), ("steward", i["steward_sub"])) if not ok]
    if private.get(name) and name not in secured:
        out.append("private")
    return out


def evidence(pid: str, name: tuple[str, str, str], info: dict, columns: list[str], described: set[str], checks: str, contract: dict, owner_left: bool = False) -> list[dict]:
    """What speaks for and against certifying a table, what's missing first: [{"ok", "label", "text", "fix": what to do about it, "to": which
    part of the page or tab does it}]. checks: the state of its quality checks ("" = it has none). What isn't known is left out."""
    bad, good = [], []

    def lacks(text, fix="", to="", label="missing"):
        bad.append({"ok": False, "label": label, "text": text, "fix": fix, "to": to})
    if owner_left:
        lacks("The owner left the workspace.", "Name a new owner", "people")
    elif not info["owner_sub"]:
        lacks("Nobody owns it.", "Name an owner", "people")
    if not info["steward_sub"]:
        lacks("It has no data steward.", "Name a steward", "people")
    if info["owner_sub"] and info["steward_sub"] and not owner_left:
        good.append("It has an owner and a steward")
    if not info["description"]:
        lacks("It has no description.", "Describe it", "about")
    n = sum(1 for c in columns if c not in described)
    if n:
        lacks(f"{n} of {len(columns)} column{'s' if len(columns) != 1 else ''} {'has' if n == 1 else 'have'} no description.", "Describe them", "columns")
    if not checks:
        lacks("No quality checks on it.", "Suggest checks", "quality")
    elif checks == "ok":
        good.append("Its quality checks pass")
    else:
        lacks({"failing": "Its quality checks fail.", "broken": "Some of its quality checks can't run.", "warning": "Its quality checks give warnings."}.get(checks, "Its quality checks haven't run yet."),
              "See the checks", "quality", {"failing": "failing", "broken": "can't run", "warning": "warning"}.get(checks, "not run"))
    kept = contract["contract"] and not contract["broken"]
    if contract["broken"]:
        lacks("Its contract is broken.", "See the contract", "contract", "broken")
    if info["description"]:
        all_of_it = " with its columns" if columns and not n else ""
        good.append(f"Described{all_of_it}, and its contract is kept" if kept else f"Described{all_of_it}")
    elif kept:
        good.append("Its contract is kept")
    rule = (tablesecurity.get(pid, *name) or {}).get("definition") or {}
    masked = {c["column"] for part in (rule, *(v for x in rule.values() for v in (x if isinstance(x, list) else [x]) if isinstance(v, dict))) for c in part.get("columns") or []}
    if open_ := [c["column_name"] for c in privatedata.columns_of(*name) if c["column_name"] not in masked]:
        lacks(f"Private data without a mask: {', '.join(open_[:5])}{f' and {len(open_) - 5} more' if len(open_) > 5 else ''}.", "Mask it", "security", "not masked")
    elif privatedata.looked_at(*name):
        good.append("No unmasked private data found")
    return bad + [{"ok": True, "label": "", "text": t, "fix": "", "to": ""} for t in good]


def of_tables(pid: str, tables: list[tuple[str, str, str]]) -> list[dict]:
    """[{"table": "lakehouse.schema.table", "missing": [what, …]}] of the tables that aren't ready. Never raises: a warning
    that can't be worked out mustn't stop what it warns about."""
    cache: dict = {}
    out = []
    try:
        for catalog, schema, table in tables:
            if g := gaps(pid, catalog, schema, table, cache):
                out.append({"table": f"{catalog}.{schema}.{table}", "missing": [WHAT[k] for k in g]})
    except Exception as e:                                         # noqa: BLE001
        log.warning("readiness of %s: %s", pid, e)
    return out


def of_product(p: dict, tables: list[dict] | None = None) -> list[dict]:
    """Of a product's tables (the draft's, or those given: a version's)."""
    return of_tables(p["project_id"], [(p["catalog"], t["schema"], t["table"]) for t in (p["tables"] if tables is None else tables)])


def said(found: list[dict]) -> str:
    """One sentence for a flash or an answer."""
    if not found:
        return ""
    return "Not ready to share yet: " + "; ".join(f"{x['table']} lacks {', '.join(x['missing'])}" for x in found[:5]) \
        + (f"; and {len(found) - 5} more tables" if len(found) > 5 else "") + " (document_table, the table's About tab; private data: its Security tab)."

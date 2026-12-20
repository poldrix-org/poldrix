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

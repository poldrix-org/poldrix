"""Lakehouse tables in the eventhouse (Fabric: eventhouse shortcuts to OneLake): a lakehouse table of the workspace read by
the eventhouse as a source, so a query there joins what's arriving now with the history kept in the lakehouse.

    SELECT o.item, count(*) AS today, max(h.avg_per_day) AS usual
    FROM orders o JOIN lake_daily_items h ON h.item = o.item GROUP BY o.item

It's read as the workspace identity, at query time (the table as it is then), by everybody who reads the eventhouse, so a
table with row or column security can't be one (its viewers would see it unfiltered), and such security can't be added to
a table while the eventhouse reads it. A materialized view over it doesn't see the rows the table had already: use it in
queries (a view, or the SQL editor), not in a materialized view.
"""
import re

from . import config, lakefiles, realtime as rt, services as svc
from .services import ApiError


def _opt(definition: str, key: str) -> str:
    m = re.search(rf"\b{re.escape(key)}\s*=\s*'([^']*)'", definition or "")
    return m.group(1) if m else ""


async def list_for(pid: str, strict: bool = False) -> list[dict]:
    """[{name, lakehouse, schema, table}] of the eventhouse's lakehouse tables. strict: the eventhouse not answering is an
    error, not "none" (for checks that let something through when there are none)."""
    r = rt.info(pid)
    if r is None:
        return []
    try:
        res = await rt.rw(r["rw_user"], r["rw_password"], r["database"], ["SELECT name, definition FROM rw_catalog.rw_sources"], True)
    except ApiError as e:
        if strict:
            raise ApiError(f"The eventhouse didn't say which lakehouse tables it reads ({e}): try again when it's up.") from e
        return []
    out = []
    for name, d in (res or ([], []))[1]:
        if _opt(d, "connector") != "iceberg":
            continue
        out.append({"name": name, "lakehouse": _opt(d, "warehouse.path").partition("/")[2],
                    "schema": _opt(d, "database.name"), "table": _opt(d, "table.name")})
    return sorted(out, key=lambda x: x["name"])


async def reads(pid: str, catalog: str, schema: str, table: str) -> list[str]:
    """The eventhouse's names for this lakehouse table (none: it doesn't read it)."""
    return [s["name"] for s in await list_for(pid, strict=True) if (s["lakehouse"], s["schema"], s["table"]) == (catalog, schema.lower(), table.lower())]


async def create(user, pid: str, lakehouse: str, table: str, name: str = "") -> dict:
    """The lakehouse table `schema.table` of `lakehouse` as `name` in the eventhouse (default lake_<table>)."""
    from . import tablesecurity
    r = rt.info(pid)
    if r is None:
        raise ApiError("Real-time isn't enabled in this workspace.")
    if lakefiles.project_of(lakehouse) != pid:
        raise ApiError(f"Lakehouse {lakehouse!r} isn't part of this workspace.")
    parts = (table or "").strip().lower().split(".")
    if len(parts) != 2 or not all(rt.IDENT.match(p) for p in parts):
        raise ApiError("The table as <schema>.<table>, e.g. dbo.orders.")
    schema, tbl = parts
    name = (name or f"lake_{tbl}").strip().lower()
    if not rt.IDENT.match(name):
        raise ApiError("Its name in the eventhouse: lowercase letters, digits and _.")
    try:
        await svc.describe(user, lakehouse, schema, tbl)               # (it's there, and the person may read it)
    except Exception as e:                                             # noqa: BLE001
        raise ApiError(f"{lakehouse}.{schema}.{tbl} can't be read: {e}") from e
    if tablesecurity.get(pid, lakehouse, schema, tbl):
        raise ApiError(f"{schema}.{tbl} has row or column security: everybody who reads the eventhouse would see all of it, so it can't be read there.")
    if name in await rt.relations(pid) or any(s["name"] == name for s in await list_for(pid)):
        raise ApiError(f"There's a table, view or source called {name} in the eventhouse already.")
    opts = {"connector": "iceberg", "catalog.type": "rest", "catalog.uri": f"https://catalog.{config.DOMAIN}/catalog",
            "warehouse.path": f"{pid}/{lakehouse}", "catalog.oauth2_server_uri": f"{config.REALM}/token", "catalog.scope": "openid",
            "vended_credentials": "true", "s3.region": "us-east-1", "database.name": schema, "table.name": tbl}
    with_ = ", ".join(f"{k} = {rt._q(v)}" for k, v in opts.items())
    await rt.rw(r["rw_user"], r["rw_password"], r["database"], [f"CREATE SOURCE {name} WITH ({with_}, catalog.credential = secret workspace_identity)"])
    await rt._grant_readers(r)
    return {"name": name, "lakehouse": lakehouse, "table": f"{schema}.{tbl}"}


async def remove(pid: str, name: str) -> None:
    r = rt.info(pid)
    if r is None or not any(s["name"] == name for s in await list_for(pid)):
        raise ApiError(f"The eventhouse doesn't read a lakehouse table called {str(name)[:80]}.")
    await rt.rw(r["rw_user"], r["rw_password"], r["database"], [f"DROP SOURCE {name}"])

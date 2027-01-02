"""Dropped tables and views, restorable for KEEP_DAYS however they were dropped (Studio, SQL, Spark,
MCP): Lakekeeper's soft delete, set on every lakehouse. The space is freed when they expire or are
deleted for good. Upserts' temporary tables are deleted for good within the hour."""
import logging
import re

from . import config, db
from .services import ApiError

log = logging.getLogger("studio.dropped")
KEEP_DAYS = 7
PROFILE = {"type": "soft", "expiration-seconds": KEEP_DAYS * 86400}
STAGING = "_upsert_"
# exactly the names pipeline runs give them (images/pipelines/poldrix_pipelines _staging: _upsert_<pipeline>_<time>_<8 hex>):
# a person's own table called _upsert_something keeps its days in the bin like any other
STAGING_RE = re.compile(r"_upsert_\d+_\d+_[0-9a-f]{8}")


def is_staging(name: str) -> bool:
    return bool(STAGING_RE.fullmatch(name or ""))
BATCH = 100                           # task ids per request


async def set_profile(user, warehouse_id: str, profile: dict):
    from . import services as svc
    await svc.lk(user, "POST", f"/warehouse/{warehouse_id}/delete-profile", json={"delete-profile": profile})


async def enable_all() -> int:
    """Soft delete on the lakehouses that don't have it yet (made before it, or by other means)."""
    from . import services as svc
    n, ops = 0, await svc._ops()
    for r in db.q("select catalog, project_id, warehouse_id from lakehouses"):
        try:
            await svc.ensure_grants(ops, r["project_id"], f"oidc~{config.OPS_SUB}", svc.ROLE_GRANTS["admin"])
            w = await svc.lk(ops, "GET", f"/warehouse/{r['warehouse_id']}")
            if w.get("delete-profile") != PROFILE:
                await set_profile(ops, r["warehouse_id"], PROFILE)
                n += 1
        except ApiError as e:
            log.warning("soft delete on %s: %s", r["catalog"], e)
    return n


async def _all(user, warehouse_id: str) -> list[dict]:
    from . import services as svc
    out, token = [], None
    for _ in range(50):
        d = await svc.lk(user, "GET", f"/warehouse/{warehouse_id}/deleted-tabulars", params={"pageSize": 500, **({"pageToken": token} if token else {})})
        out += d.get("tabulars") or []
        token = d.get("next-page-token")
        if not token or not d.get("tabulars"):
            break
    return out


def _time(s: str) -> float:
    from datetime import datetime
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


async def list_for(user, pid: str, catalog: str = "", strict: bool = False) -> list[dict]:
    """The dropped tables and views of a workspace's lakehouses the person can see, newest first."""
    out = []
    for r in db.q("select catalog, warehouse_id from lakehouses where project_id=? order by catalog", pid):
        if catalog and r["catalog"] != catalog:
            continue
        try:
            got = await _all(user, r["warehouse_id"])
        except ApiError as e:
            if strict:                                        # (a caller that must know: not "nothing")
                raise
            log.info("dropped tables of %s: %s", r["catalog"], e)
            continue
        out += [{"id": t["id"], "lakehouse": r["catalog"], "schema": ".".join(t["namespace"]), "name": t["name"], "kind": t["typ"],
                 "at": _time(t["deleted-at"]), "expires": _time(t["expiration-date"])} for t in got if not is_staging(t["name"])]
    return sorted(out, key=lambda t: -t["at"])


async def _get(user, pid: str, tid: str) -> dict:
    t = next((t for t in await list_for(user, pid) if t["id"] == tid), None)
    if t is None:
        raise ApiError("That table isn't in the recycle bin (any more).")
    return t


def _warehouse(pid: str, catalog: str) -> str:
    return db.q("select warehouse_id from lakehouses where project_id=? and catalog=?", pid, catalog)[0]["warehouse_id"]


async def restore(user, pid: str, tid: str) -> str:
    """As the person: Lakekeeper decides whether they may."""
    from . import services as svc
    t = await _get(user, pid, tid)
    name = f"{t['lakehouse']}.{t['schema']}.{t['name']}"
    try:
        await svc.lk(user, "POST", f"/warehouse/{_warehouse(pid, t['lakehouse'])}/deleted-tabulars/undrop",
                     json={"targets": [{"type": t["kind"], "id": tid}]})
    except ApiError as e:
        if "same name already exists" in str(e):
            raise ApiError(f"There's a {name} now: rename or drop that one first.") from None
        raise
    return name


async def _tasks(user, warehouse_id: str, project: str) -> list[dict]:
    from . import services as svc
    out, token = [], None
    for _ in range(50):
        d = await svc.lk(user, "POST", f"/warehouse/{warehouse_id}/task/list", project,
                         json={"queue-name": ["soft_deletion"], "status": ["SCHEDULED"], "page-size": 500, **({"page-token": token} if token else {})})
        out += d.get("tasks") or []
        token = d.get("next-page-token")
        if not token or not d.get("tasks"):
            break
    return out


async def _run_now(user, warehouse_id: str, project: str, tasks: list[dict]):
    from . import services as svc
    ids = [t["task-id"] for t in tasks]
    for i in range(0, len(ids), BATCH):
        await svc.lk(user, "POST", f"/warehouse/{warehouse_id}/task/control", project,
                     json={"action": {"action-type": "run-now"}, "task-ids": ids[i:i + BATCH]})


async def purge(user, pid: str, tid: str) -> str:
    """Delete one for good now (a workspace admin; a background task of Lakekeeper does it in seconds)."""
    t = await _get(user, pid, tid)
    wid = _warehouse(pid, t["lakehouse"])
    tasks = [x for x in await _tasks(user, wid, pid) if tid in (x.get("entity") or {}).values()]
    if not tasks:
        raise ApiError("It's being deleted already.")
    await _run_now(user, wid, pid, tasks)
    from . import datagov                       # (gone for good: its governance information too, datagov.dropped)
    if not db.q("select 1 from table_columns where catalog=? and schema_name=? and table_name=?", t["lakehouse"], t["schema"], t["name"]):
        datagov.forget(pid, datagov.table_ref(t["lakehouse"], t["schema"], t["name"]))
        from . import tablebranch
        tablebranch.forget_table(t["lakehouse"], t["schema"], t["name"])
    return f"{t['lakehouse']}.{t['schema']}.{t['name']}"


async def purge_many(user, pid: str, catalog: str, ids: set[str]) -> set[str]:
    """Several of a lakehouse for good now; those that still wait after a few seconds."""
    wid = _warehouse(pid, catalog)
    await _run_now(user, wid, pid, [x for x in await _tasks(user, wid, pid) if ids & {str(v) for v in (x.get("entity") or {}).values()}])
    return await settled(user, pid, catalog, ids)


async def settled(user, pid: str, catalog: str, ids: set[str], seconds: float = 12) -> set[str]:
    """Wait until they're gone (Lakekeeper's background task does it); what's left when the time is up."""
    import asyncio
    import time
    until = time.monotonic() + seconds
    while True:
        try:
            left = ids & {t["id"] for t in await list_for(user, pid, catalog, strict=True)}
        except ApiError:
            left = set(ids)                                   # (can't tell: not reported as gone)
        if not left or time.monotonic() > until:
            return left
        await asyncio.sleep(.7)


async def purge_all(user, pid: str, warehouse_id: str):
    """Before a lakehouse goes for good: nothing dropped waits, and what's dropped from now on goes at once."""
    await set_profile(user, warehouse_id, {"type": "hard"})
    await _run_now(user, warehouse_id, pid, await _tasks(user, warehouse_id, pid))


async def sweep() -> int:
    """Delete the temporary tables of upserts for good."""
    from . import services as svc
    n, ops = 0, await svc._ops()
    for r in db.q("select catalog, project_id, warehouse_id from lakehouses"):
        try:
            tasks = [t for t in await _tasks(ops, r["warehouse_id"], r["project_id"]) if is_staging((t.get("entity-name") or [""])[-1])]
            await _run_now(ops, r["warehouse_id"], r["project_id"], tasks)
            n += len(tasks)
        except ApiError as e:
            log.info("temporary tables of %s: %s", r["catalog"], e)
    return n

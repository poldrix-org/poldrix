"""Admin APIs (Fabric: the admin REST APIs — workspaces, items, and the scanner, WorkspaceInfo getInfo): what the platform holds,
for platform admins, read-only, as the platform (a platform admin needn't be a member of a workspace to see what it holds).

  workspaces(offset, limit, …)   every workspace: domain, owner, members (how many, admins), contents counted
  items(pid | None, …)            every item of one workspace or all of them, page by page
  scan(pids, …)                   per workspace (at most MAX_SCAN in one go): items with their governance (description, owner, steward,
                                  endorsement, tags), tables with theirs (private columns, row and column rules, shares, domain), data
                                  sources (connections, never their secrets), members, and the lineage Studio knows of (lake views,
                                  writes heard of, shortcuts, shares, semantic models, data agents)

Nothing here reads rows of data. Callers check the platform admin and write the audit record (mcp_server.py)."""
import asyncio
import json

from . import datagov, db, items as itm, marks, nbstore, recycle, services as svc
from .services import ApiError

MAX_PAGE = 200
MAX_SCAN = 100


async def _all() -> list[dict]:
    """Every workspace (not the deleted ones), by name."""
    gone = recycle.workspaces()
    wss = [w for w in (await svc.lk(await svc._ops(), "GET", "/project-list"))["projects"] if w["project-id"] not in gone]
    return sorted(wss, key=lambda w: (w["project-name"].lower(), w["project-id"]))


async def _people() -> dict[str, dict]:
    """{"oidc~<sub>": {"email", "name"}} of the platform's people."""
    from . import people
    try:
        return {f"oidc~{p['sub']}": {"email": p.get("email") or p.get("username") or "", "name": p.get("name") or ""} for p in await people.people()}
    except Exception:                                      # noqa: BLE001 — (without names: the ids)
        return {}


def _page(offset: int, limit: int) -> tuple[int, int]:
    return max(0, int(offset or 0)), max(1, min(int(limit or MAX_PAGE), MAX_PAGE))


def _owners() -> dict[str, dict]:
    return {r["project_id"]: r for r in db.q("select * from workspace_owners")}


async def _roles(ops, pid: str) -> dict[str, str]:
    try:
        return await svc.roles(ops, pid)
    except Exception:                                      # noqa: BLE001 — (one workspace doesn't hide the others)
        return {}


async def workspaces(offset: int = 0, limit: int = 100, search: str = "", domain: str = "") -> dict:
    offset, limit = _page(offset, limit)
    wss = await _all()
    if search.strip():
        s = search.strip().lower()
        wss = [w for w in wss if s in w["project-name"].lower() or s == w["project-id"]]
    doms = {pid: d for pid in (w["project-id"] for w in wss) if (d := datagov.domain_of(pid))}
    if domain.strip():
        wss = [w for w in wss if (doms.get(w["project-id"]) or {}).get("name", "").lower() == domain.strip().lower()]
    part = wss[offset:offset + limit]
    ops, owners, names = await svc._ops(), _owners(), await _people()
    gate = asyncio.Semaphore(8)

    async def one(w):
        pid = w["project-id"]
        async with gate:
            roles = await _roles(ops, pid)
            try:
                nbs = sum(f["name"].endswith(".ipynb") for f in await nbstore.list_files(pid))
            except Exception:                              # noqa: BLE001
                nbs = None
        o = owners.get(pid)
        return {"id": pid, "name": w["project-name"], "domain": (doms.get(pid) or {}).get("name"),
                "owner": (names.get(f"oidc~{o['sub']}") or {}).get("email") or o["sub"] if o else None, "created_at": o and o.get("created_at"),
                "members": len(roles), "admins": sum(r == "admin" for r in roles.values()),
                "lakehouses": [r["catalog"] for r in db.q("select catalog from lakehouses where project_id=? order by catalog", pid)],
                "contents": itm.counts(pid, nbs)}
    out = await asyncio.gather(*(one(w) for w in part))
    return {"workspaces": list(out), "total": len(wss), "offset": offset, "next_offset": offset + limit if offset + limit < len(wss) else None}


async def _items_of(ops, pid: str, name: str) -> list[dict]:
    return [{"workspace_id": pid, "workspace": name, "type": i["type"], "name": i["name"], "ref": i.get("ref"), "url": i.get("url"),
             "detail": i.get("detail"), "modified": i.get("modified")} for i in itm.listed(await itm.workspace_items(ops, pid, name))]


async def items(pid: str | None = None, kind: str = "", offset: int = 0, limit: int = 100) -> dict:
    """Items page by page: of one workspace, or of every workspace in name order (read one workspace at a time until the page is full)."""
    offset, limit = _page(offset, limit)
    wss = await _all()
    if pid:
        wss = [w for w in wss if w["project-id"] == pid]
        if not wss:
            raise ApiError("No such workspace.")
    ops, seen, out = await svc._ops(), 0, []
    for w in wss:
        try:
            got = await _items_of(ops, w["project-id"], w["project-name"])
        except Exception as e:                             # noqa: BLE001
            print(f"studio: admin items of {w['project-id']}: {e!r}", flush=True)
            continue
        got = [i for i in got if not kind or i["type"] == kind]
        if seen + len(got) <= offset:
            seen += len(got)
            continue
        out += got[max(0, offset - seen):]
        seen += len(got)
        if len(out) > limit:
            break
    more = len(out) > limit
    return {"items": out[:limit], "offset": offset, "next_offset": offset + limit if more else None}


def _gov(info: dict, mark: dict | None) -> dict:
    mark = mark or {}
    return {k: v for k, v in {"description": (info.get("description") or "")[:1000], "owner": info.get("owner_name") or None,
                              "steward": info.get("steward_name") or None, "contact": info.get("contact") or None,
                              "endorsement": mark.get("state") or None, "certified_until": mark.get("until") or None,
                              "tags": mark.get("tags") or None}.items() if v}


def _lineage(pid: str, catalogs: list[str]) -> list[dict]:
    """Edges {"from", "to", "via"} Studio knows of in a workspace (tables as lakehouse.schema.table, items as kind:id)."""
    from . import agents, semantic
    mine, edges = set(catalogs), []

    def add(a, b, via):
        e = {"from": a, "to": b, "via": via}
        if e not in edges:
            edges.append(e)
    for v in db.q("select catalog, schema_name, name, deps from lake_views"):
        if v["catalog"] in mine:
            for d in json.loads(v["deps"] or "[]"):
                add(".".join(d), f"{v['catalog']}.{v['schema_name']}.{v['name']}", "lake view")
    for w in db.q("select * from lineage_writes"):
        if w["out_catalog"] in mine:
            add(w["src"] if w["src_kind"] != "files" else w["src"], f"{w['out_catalog']}.{w['out_schema']}.{w['out_table']}" if w["out_schema"] else w["out_catalog"],
                f"{w['via_kind']} {w['via']}".strip())
    for r in db.q("select catalog, kind, path, source from shortcuts"):
        if r["catalog"] in mine:
            src = json.loads(r["source"] or "{}")
            add(src.get("table") or src.get("lakehouse") or src.get("connection") or "", f"{r['catalog']}.{r['path']}" if r["kind"] == "table" else f"{r['catalog']}/Files/{r['path']}",
                "shortcut")
    for s in db.q("select * from table_shares where project_id=?", pid):
        add(f"{s['catalog']}.{s['schema_name']}.{s['table_name']}", f"workspace:{s['to_pid']}", "shared" + ("" if s["table_id"] else " (suspended)"))
    for s in db.q("select * from item_shares where project_id=?", pid):
        add(f"{s['kind']}:{s['ref']}", f"workspace:{s['to_pid']}", "shared")
    for m in semantic.list_for(pid):
        for t in m["definition"].get("tables", []):
            add(t.get("table", ""), f"semantic:{m['id']}", "semantic model")
    for a in agents.list_for(pid):
        for t in a["tables"]:
            add(t, f"agent:{a['id']}", "data agent")
        if a.get("model_id"):
            add(f"semantic:{a['model_id']}", f"agent:{a['id']}", "data agent")
    return edges


async def _scan_one(ops, w: dict, users: bool, lineage: bool, schema: bool, names: dict) -> dict:
    from . import connections as cn
    pid, name = w["project-id"], w["project-name"]
    infos, mks = datagov.all_info(pid), marks.all_for(pid)
    try:
        its = await _items_of(ops, pid, name)
        problem = None
    except Exception as e:                                 # noqa: BLE001 — (what Studio itself keeps is still given)
        its, problem = [], f"items: {str(e)[:200]}"
    for i in its:
        if i.get("ref") and (g := _gov(infos.get(i["ref"], {}), mks.get(i["ref"]))):
            i["governance"] = g
        i.pop("workspace_id", None), i.pop("workspace", None)
    catalogs = [r["catalog"] for r in db.q("select catalog from lakehouses where project_id=? order by catalog", pid)]
    tables = []
    for c in catalogs:
        for t in db.q("select * from table_maintenance where catalog=? order by schema_name, table_name", c):
            ref = f"{c}.{t['schema_name']}.{t['table_name']}"
            key = (c, t["schema_name"], t["table_name"])
            x = {"table": ref, "rows": t["rows"], "bytes": t["bytes"], "changed": t["changed"]}
            if g := _gov(infos.get(f"table:{ref}", {}), mks.get(f"table:{ref}")):
                x["governance"] = g
            if (dom := infos.get(f"table:{ref}", {}).get("domain_id")):
                try:
                    x["domain"] = datagov.domain(dom)["name"]
                except ApiError:
                    pass
            priv = [r["column_name"] for r in db.q("select column_name from private_columns where catalog=? and schema_name=? and table_name=? and coalesce(dismissed_by,'')=''", *key)]
            if priv:
                x["private_columns"] = priv
            if db.q("select 1 from table_security where catalog=? and schema_name=? and table_name=?", *key):
                x["row_or_column_rules"] = True
            if sh := [s["to_pid"] for s in db.q("select to_pid from table_shares where catalog=? and schema_name=? and table_name=? and table_id is not null", *key)]:
                x["shared_with"] = sh
            if schema:
                cols = db.q("select columns from table_columns where catalog=? and schema_name=? and table_name=?", *key)
                if cols:
                    x["columns"] = json.loads(cols[0]["columns"] or "[]")
            tables.append(x)
    out = {"id": pid, "name": name, "domain": (datagov.domain_of(pid) or {}).get("name"), "items": its, "tables": tables,
           "datasources": [{"name": c["name"], "kind": c["kind"], "host": c["host"], "port": c["port"], "database": c["database"]} for c in cn.list_for(pid)]}
    if users:
        out["members"] = [{"id": u, "email": (names.get(u) or {}).get("email") or None, "role": r} for u, r in sorted((await _roles(ops, pid)).items())]
    if lineage:
        out["lineage"] = _lineage(pid, catalogs)
    if problem:
        out["problem"] = problem
    return out


async def scan(pids: list[str], users: bool = True, lineage: bool = True, schema: bool = False) -> dict:
    pids = list(dict.fromkeys(str(p).strip() for p in pids or [] if str(p).strip()))
    if not 1 <= len(pids) <= MAX_SCAN:
        raise ApiError(f"Scan 1 to {MAX_SCAN} workspaces at a time (admin_list_workspaces pages them).")
    wss = {w["project-id"]: w for w in await _all()}
    by_name = {}
    for w in wss.values():
        by_name.setdefault(w["project-name"].lower(), []).append(w["project-id"])
    todo, unknown = [], []
    for p in pids:
        ids = [p] if p in wss else by_name.get(p.lower(), [])
        (todo.append(wss[ids[0]]) if len(ids) == 1 else unknown.append(p))
    ops, names = await svc._ops(), await _people() if users else {}
    gate = asyncio.Semaphore(4)

    async def one(w):
        async with gate:
            return await _scan_one(ops, w, users, lineage, schema, names)
    got = await asyncio.gather(*(one(w) for w in todo))
    return {"workspaces": list(got), **({"not_found": unknown} if unknown else {})}

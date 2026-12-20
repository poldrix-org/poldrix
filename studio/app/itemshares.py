"""Semantic models and reports shared with other workspaces (Fabric: sharing items), read-only.

A workspace admin shares a model or a report with workspaces they're in. There, everyone sees it in the item
list ("shared from …"), opens it read-only, asks the model (Studio, data agents, MCP) and views the report.
What the data shows still depends on each person's own access: a model's and a report's tables are read as the
person who looks, so their tables must be readable there too (shared tables, sharing.py); the share page says
which aren't. Nobody there can change, publish or delete the item. A share ends when it's stopped, or when
either workspace or the item goes.
"""
import time

from . import db, services as svc
from .services import ApiError

SCHEMA = """
create table if not exists item_shares (id integer primary key autoincrement, project_id text, kind text, ref text, to_pid text,
  by text, at real, unique (kind, ref, to_pid));
"""
KINDS = ("model", "report")


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def _ref(ref) -> str:
    try:
        return str(int(ref))
    except (TypeError, ValueError):
        raise ApiError("Which item?") from None


def _live(rows: list[dict]) -> list[dict]:
    """Shares whose item is still its workspace's, and whose workspaces aren't in the recycle bin."""
    from . import recycle
    binned = recycle.workspaces()
    out = []
    for r in rows:
        if r["project_id"] in binned or r["to_pid"] in binned:
            continue
        if _owner(r["kind"], r["ref"]) != r["project_id"]:
            continue                              # (unlinked, moved or deleted since)
        out.append(r)
    return out


def of_item(kind: str, ref) -> list[dict]:
    return db.q("select * from item_shares where kind=? and ref=? order by at", kind, _ref(ref))


def shared_with(to_pid: str, kind: str) -> list[dict]:
    return _live(db.q("select * from item_shares where to_pid=? and kind=? order by at", to_pid, kind))


def is_shared(kind: str, ref, to_pid: str) -> dict | None:
    try:
        r = db.q("select * from item_shares where kind=? and ref=? and to_pid=?", kind, _ref(ref), to_pid)
    except ApiError:
        return None
    r = _live(r)
    return r[0] if r else None


def model_ids_shared_with(to_pid: str) -> set[int]:
    return {int(r["ref"]) for r in shared_with(to_pid, "model")}


def _owner(kind: str, ref) -> str | None:
    if kind == "model":
        r = db.q("select project_id from semantic_models where id=?", int(ref))
    else:
        r = db.q("select project_id from reports where dashboard_id=?", int(ref))
    return r[0]["project_id"] if r else None


async def share(user, pid: str, kind: str, ref, to_pid: str) -> dict:
    """As a workspace admin of the item's workspace: share it with another workspace the person is in."""
    if kind not in KINDS:
        raise ApiError("A semantic model or a report.")
    from . import tenant
    tenant.require("sharing")
    ref = _ref(ref)
    if _owner(kind, ref) != pid:
        raise ApiError("That isn't an item of this workspace.")
    await svc.require(user, pid, "read_grants", "share items with other workspaces")
    names = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    if to_pid == pid:
        raise ApiError("Everyone in this workspace sees it already.")
    if to_pid not in names or not await svc.in_workspace(user, to_pid):          # (a role there: not only a table shared from it)
        raise ApiError("Pick a workspace you're in.")
    db.x("insert or replace into item_shares (project_id, kind, ref, to_pid, by, at) values (?,?,?,?,?,?)",
         pid, kind, str(ref), to_pid, user.username, time.time())
    await _changed(kind, pid)
    return {**is_shared(kind, ref, to_pid), "with": names[to_pid]}


async def unshare(user, pid: str, share_id: int) -> dict:
    s = db.q("select * from item_shares where id=? and project_id=?", share_id, pid)
    if not s:
        raise ApiError("That isn't shared (any more).")
    await svc.require(user, pid, "read_grants", "stop sharing items")
    db.x("delete from item_shares where id=?", share_id)
    await _changed(s[0]["kind"], pid)
    return s[0]


async def _changed(kind: str, pid: str):
    if kind == "report":                  # Superset: the dashboard's roles are its workspace's and those it's shared with
        from . import reports
        await reports.sync_workspaces({pid})


def dashboard_roles(pid: str) -> dict[str, list[str]]:
    """{dashboard id: [workspaces it's shared with]} of this workspace's reports (reports._workspace_entry)."""
    out: dict[str, list[str]] = {}
    for r in _live(db.q("select * from item_shares where project_id=? and kind='report'", pid)):
        out.setdefault(r["ref"], []).append(r["to_pid"])
    return out


def forget_item(kind: str, ref):
    db.x("delete from item_shares where kind=? and ref=?", kind, str(ref))


def forget_workspace(pid: str):
    owners = {r["project_id"] for r in db.q("select project_id from item_shares where to_pid=? and kind='report'", pid)}
    db.x("delete from item_shares where project_id=? or to_pid=?", pid, pid)
    if owners:                                    # (their dashboards lose the gone workspace's role)
        from . import reports
        reports._soon(reports.sync_workspaces(owners))


async def unreadable_details(user, tables: list[str], to_pid: str) -> list[dict]:
    """unreadable_tables, each with what can be done about it. A table of this workspace is this workspace's to share. A
    table shortcut points at another workspace's table, which isn't: its owner decides who reads it ("source", "owner_pid"),
    and the model or report then reads it there, not through the shortcut ("source_readable": they may read it already)."""
    from . import lakefiles, sharing, shortcuts
    shared = {(s["catalog"], s["schema_name"], s["table_name"]) for s in sharing.shared_with(to_pid)}
    out = []
    for t in await unreadable_tables(user, tables, to_pid):
        cat, schema, table = t.split(".")
        sc = shortcuts.get(cat, "table", f"{schema.lower()}.{table.lower()}")
        src = ((sc or {}).get("source") or {}).get("table", "")
        if src.count(".") != 2:
            out.append({"table": t})
            continue
        s_cat, s_schema, s_table = src.split(".")
        owner = lakefiles.project_of(s_cat)
        out.append({"table": t, "source": src, "owner_pid": owner,
                    "source_readable": owner == to_pid or (s_cat, s_schema.lower(), s_table.lower()) in shared})
    return out


async def unreadable_tables(user, tables: list[str], to_pid: str) -> list[str]:
    """Of these lakehouse tables (catalog.schema.table), the ones people of to_pid can't read: neither their own
    workspace's nor shared with it (so a shared model or report shows nothing from them there)."""
    from . import lakefiles, sharing
    shared = {(s["catalog"], s["schema_name"], s["table_name"]) for s in sharing.shared_with(to_pid)}
    from . import reports
    out = []
    for t in tables:
        p = t.split(".")
        if len(p) != 3 or p[0] == reports.LIVE or p[0] in ("eventhouse", "live"):
            continue                              # (live charts read the workspace's eventhouse as the workspace: nothing to share)
        if lakefiles.project_of(p[0]) == to_pid or (p[0], p[1].lower(), p[2].lower()) in shared:
            continue
        out.append(t)
    return out

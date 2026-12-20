"""Folders inside a workspace (Fabric: workspace folders): only for keeping items organized. They
live in Studio alone: an item's place is a row keyed by its ref ("notebook:x.ipynb",
"lakehouse:sales", ...); nothing moves in Lakekeeper, storage, Superset or MLflow, and a
notebook's file path doesn't change (pipelines keep finding it). Folders carry no permissions.
Up to 10 levels, names unique among siblings; items not filed anywhere are at the top."""
import re
import threading
import time

from . import db
from .services import ApiError

SCHEMA = """
create table if not exists folders (
  id integer primary key autoincrement, project_id text, parent_id integer, name text, created_at real);
create unique index if not exists ux_folders_name on folders(project_id, ifnull(parent_id, 0), lower(name));
create table if not exists item_folders (
  project_id text, ref text, folder_id integer, primary key (project_id, ref));
"""
MAX_DEPTH = 10
MAX_PLACED = 5000                  # filed items per workspace
_moving = threading.Lock()         # check-then-move of a folder is one step (no cycle from two moves)
NAME = re.compile(r"^[^/\\\x00-\x1f\x7f]{1,100}$")


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def _clean(name: str) -> str:
    name = " ".join((name or "").split())
    if not NAME.match(name):
        raise ApiError("Folder names: 1–100 characters, no slashes.")
    return name


def all_for(pid: str) -> dict[int, dict]:
    return {r["id"]: r for r in db.q("select * from folders where project_id=? order by lower(name)", pid)}


def get(pid: str, fid: int) -> dict:
    rows = db.q("select * from folders where project_id=? and id=?", pid, fid)
    if not rows:
        raise ApiError("No such folder in this workspace.")
    return rows[0]


def path(pid: str, fid: int | None) -> list[dict]:
    """Root-to-folder chain (empty at the top)."""
    out, fs = [], all_for(pid)
    while fid and fid in fs and len(out) <= MAX_DEPTH:
        out.insert(0, fs[fid])
        fid = fs[fid]["parent_id"]
    return out


def children(pid: str, fid: int | None) -> list[dict]:
    return [f for f in all_for(pid).values() if f["parent_id"] == (fid or None)]


def create(pid: str, parent: int | None, name: str) -> int:
    name = _clean(name)
    if parent:
        get(pid, parent)
        if len(path(pid, parent)) >= MAX_DEPTH:
            raise ApiError(f"Folders go {MAX_DEPTH} levels deep at most.")
    if any(f["name"].lower() == name.lower() for f in children(pid, parent)):
        raise ApiError(f"There's already a folder called {name!r} here.")
    return db.x("insert into folders (project_id, parent_id, name, created_at) values (?,?,?,?)",
                pid, parent or None, name, time.time())


def rename(pid: str, fid: int, name: str) -> str:
    f = get(pid, fid)
    name = _clean(name)
    if any(x["name"].lower() == name.lower() and x["id"] != fid for x in children(pid, f["parent_id"])):
        raise ApiError(f"There's already a folder called {name!r} here.")
    db.x("update folders set name=? where project_id=? and id=?", name, pid, fid)
    from . import audit
    audit.renamed(f["name"], name)
    return f["name"]


def delete(pid: str, fid: int) -> str:
    """Delete a folder; what's in it (items and folders) moves up one level, nothing is deleted."""
    f = get(pid, fid)
    for c in children(pid, fid):                 # sibling names must stay unique one level up
        if any(x["name"].lower() == c["name"].lower() for x in children(pid, f["parent_id"]) if x["id"] != fid):
            raise ApiError(f"A folder called {c['name']!r} already exists one level up: rename one of them first.")
    db.x("update folders set parent_id=? where project_id=? and parent_id=?", f["parent_id"], pid, fid)
    if f["parent_id"]:
        db.x("update item_folders set folder_id=? where project_id=? and folder_id=?", f["parent_id"], pid, fid)
    else:
        db.x("delete from item_folders where project_id=? and folder_id=?", pid, fid)
    db.x("delete from folders where project_id=? and id=?", pid, fid)
    return f["name"]


def move_folder(pid: str, fid: int, parent: int | None):
    with _moving:
        f = get(pid, fid)
        if parent:
            get(pid, parent)
            if fid in [x["id"] for x in path(pid, parent)]:
                raise ApiError("A folder can't go inside itself.")
            if len(path(pid, parent)) + _height(pid, fid) > MAX_DEPTH:
                raise ApiError(f"Folders go {MAX_DEPTH} levels deep at most.")
        if any(x["name"].lower() == f["name"].lower() and x["id"] != fid for x in children(pid, parent)):
            raise ApiError(f"There's already a folder called {f['name']!r} there.")
        db.x("update folders set parent_id=? where project_id=? and id=?", parent or None, pid, fid)


def _height(pid, fid, depth=0) -> int:
    """Levels from fid down (bounded: a cycle, should one ever exist, can't recurse forever)."""
    if depth > MAX_DEPTH:
        return MAX_DEPTH + 1
    kids = children(pid, fid)
    return 1 + max((_height(pid, k["id"], depth + 1) for k in kids), default=0)


def placement(pid: str) -> dict[str, int]:
    """ref -> folder id, for the items filed in a folder."""
    return {r["ref"]: r["folder_id"] for r in db.q("select ref, folder_id from item_folders where project_id=?", pid)}


def place(pid: str, ref: str, fid: int | None):
    """File an item in a folder (None: the top)."""
    if not ref:
        return
    if len(ref) > 300:
        raise ApiError("That isn't an item of this workspace.")
    if fid:
        get(pid, fid)
        n = db.q("select count(*) n from item_folders where project_id=?", pid)[0]["n"]
        if n >= MAX_PLACED and ref not in placement(pid):
            raise ApiError(f"At most {MAX_PLACED} items can be filed in folders.")
        db.x("insert or replace into item_folders values (?,?,?)", pid, ref, fid)
    else:
        db.x("delete from item_folders where project_id=? and ref=?", pid, ref)


def renamed(pid: str, old_ref: str, new_ref: str):
    if old_ref != new_ref:
        db.x("update or replace item_folders set ref=? where project_id=? and ref=?", new_ref, pid, old_ref)
        from . import marks
        marks.renamed(pid, old_ref, new_ref)
        from . import datagov
        datagov.renamed(pid, old_ref, new_ref)
        from . import finder
        finder.renamed(pid, old_ref, new_ref)


def forget(pid: str, ref: str):
    from . import datagov, marks
    marks.forget(pid, ref)
    datagov.forget(pid, ref)
    db.x("delete from item_folders where project_id=? and ref=?", pid, ref)


def forget_workspace(pid: str):
    from . import datagov, marks
    marks.forget_workspace(pid)
    datagov.forget_workspace(pid)
    db.x("delete from item_folders where project_id=?", pid)
    db.x("delete from folders where project_id=?", pid)


def tree(pid: str) -> list[tuple[int, str]]:
    """(id, "A / B / C") for every folder, for a Move to… list."""
    out = []
    for f in all_for(pid).values():
        out.append((f["id"], " / ".join(x["name"] for x in path(pid, f["id"]))))
    return sorted(out, key=lambda x: x[1].lower())

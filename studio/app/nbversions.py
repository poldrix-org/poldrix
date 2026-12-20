"""Version history of workspace notebooks (Fabric: notebook version history).

Every save of a notebook (JupyterLab through the files API, MCP, Studio, a bundle import) keeps
a snapshot in object storage under _studio/versions/<project-id>/<notebook>/<id>.ipynb, indexed
here. Rapid saves by the same person (JupyterLab autosaves) within COALESCE seconds become one
version (the latest); unchanged content adds none; the newest KEEP unnamed versions are kept,
named ones ("Save version…") always. Restoring writes the old content as a new save, so restoring
is itself undoable."""
import hashlib
import time

from . import db, objstore

ROOT = "_studio/versions"
COALESCE = 300
KEEP = 50

SCHEMA = """
create table if not exists nb_versions (
  id integer primary key autoincrement, project_id text, name text, at real, by text,
  hash text, size integer, label text);
create index if not exists ix_nb_versions on nb_versions(project_id, name, at);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def _key(pid: str, name: str, vid: int) -> str:
    return f"{ROOT}/{pid}/{name}/{vid}.ipynb"


def list_for(pid: str, name: str) -> list[dict]:
    return db.q("select id, at, by, size, label from nb_versions where project_id=? and name=? order by at desc, id desc",
                pid, name)


async def record(pid: str, name: str, data: bytes, by: str = "", label: str = "") -> int | None:
    """Keep this content as a version (see the module doc for coalescing and pruning)."""
    if not name.endswith(".ipynb"):
        return None
    h = hashlib.sha256(data).hexdigest()
    rows = db.q("select * from nb_versions where project_id=? and name=? order by at desc, id desc limit 1", pid, name)
    last = rows[0] if rows else None
    now = time.time()
    if last and last["hash"] == h:
        if label and not last["label"]:            # naming the current content: name that version
            db.x("update nb_versions set label=? where id=?", label[:100], last["id"])
            return last["id"]
        return None
    if last and not label and not last["label"] and last["by"] == by and now - last["at"] < COALESCE:
        vid = last["id"]                            # same person, minutes apart: one version
        await objstore.put(_key(pid, name, vid), data)
        db.x("update nb_versions set at=?, hash=?, size=? where id=?", now, h, len(data), vid)
    else:
        vid = db.x("insert into nb_versions (project_id, name, at, by, hash, size, label) values (?,?,?,?,?,?,?)",
                   pid, name, now, by, h, len(data), label[:100])
        await objstore.put(_key(pid, name, vid), data)
    for old in db.q("select id from nb_versions where project_id=? and name=? and label='' "
                    "order by at desc, id desc limit -1 offset ?", pid, name, KEEP):
        await objstore.delete(_key(pid, name, old["id"]))
        db.x("delete from nb_versions where id=?", old["id"])
    return vid


async def read(pid: str, name: str, vid: int) -> bytes:
    from .services import ApiError
    if not db.q("select 1 from nb_versions where project_id=? and name=? and id=?", pid, name, vid):
        raise ApiError("No such version of this notebook.")
    got = await objstore.get(_key(pid, name, vid))
    if got is None:
        raise ApiError("That version's content is gone.")
    return got[0]


async def forget(pid: str, name: str | None = None):
    """A notebook (or a whole workspace) was deleted: its versions go too."""
    await objstore.delete_prefix(f"{ROOT}/{pid}/" + (f"{name}/" if name else ""))
    if name:
        db.x("delete from nb_versions where project_id=? and name=?", pid, name)
    else:
        db.x("delete from nb_versions where project_id=?", pid)


async def renamed(pid: str, old: str, new: str):
    if old == new:                                      # (copy-then-delete onto itself would delete every version)
        return
    for v in db.q("select id from nb_versions where project_id=? and name=?", pid, old):
        await objstore.copy(_key(pid, old, v["id"]), _key(pid, new, v["id"]))
        await objstore.delete(_key(pid, old, v["id"]))
    db.x("update nb_versions set name=? where project_id=? and name=?", new, pid, old)

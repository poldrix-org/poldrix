"""Comments on notebook cells (Fabric: notebook comments): a thread on a cell, for the workspace's members.

A comment belongs to a cell by its nbformat id (cells keep it when they move, and the notebook's other changes don't
touch it), with a few words of the cell's code as it was, so a thread whose cell was deleted still says where it was.
Members who can open the notebook comment and reply (viewers too); a comment is edited or deleted by whoever wrote it
(admins may delete any); a thread is resolved by its author or anyone who can write in the workspace, and can be
opened again. @username in a comment mails that member (once per comment), if they can open the notebook.
Shown on Studio's notebook page (a badge on each cell with comments, and the Comments tab) and over MCP.
"""
import re
import time

from . import db
from .services import ApiError, Forbidden

SCHEMA = """
create table if not exists nb_comments (id integer primary key autoincrement, project_id text not null, notebook text not null,
  cell_id text not null, parent_id integer, sub text not null, author text not null, body text not null, excerpt text default '',
  created real not null, edited real, resolved_by text, resolved_at real);
create index if not exists ix_nb_comments on nb_comments(project_id, notebook);
"""
MAX_BODY = 4000
CELL_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
MENTION = re.compile(r"(?<![\w.@])@([A-Za-z0-9][A-Za-z0-9._-]{0,63})")


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def threads(pid: str, notebook: str, resolved: bool = True) -> list[dict]:
    """The notebook's threads, oldest first, each {id, cell_id, excerpt, author, sub, body, created, edited, resolved_by,
    resolved_at, replies: [...]}."""
    rows = db.q("select * from nb_comments where project_id=? and notebook=? order by id", pid, notebook)
    out, by_id = [], {}
    for r in rows:
        c = dict(r)
        if c["parent_id"] is None:
            c["replies"] = []
            by_id[c["id"]] = c
            out.append(c)
        elif c["parent_id"] in by_id:
            by_id[c["parent_id"]]["replies"].append(c)
    return [t for t in out if resolved or not t["resolved_at"]]


def marks(pid: str, notebook: str) -> dict[str, int]:
    """{cell_id: comments in its open threads}: the badges on the cells."""
    out: dict[str, int] = {}
    for t in threads(pid, notebook, resolved=False):
        out[t["cell_id"]] = out.get(t["cell_id"], 0) + 1 + len(t["replies"])
    return out


def _clean(body: str) -> str:
    body = (body or "").strip()
    if not body:
        raise ApiError("Write something first.")
    if len(body) > MAX_BODY:
        raise ApiError(f"At most {MAX_BODY} characters.")
    return body


def _get(pid: str, cid: int) -> dict:
    r = db.q("select * from nb_comments where project_id=? and id=?", pid, cid)
    if not r:
        raise ApiError("No such comment.")
    return dict(r[0])


def add(pid: str, notebook: str, user, body: str, cell_id: str = "", excerpt: str = "", reply_to: int | None = None) -> dict:
    body = _clean(body)
    if reply_to:
        root = _get(pid, int(reply_to))
        if root["notebook"] != notebook:
            raise ApiError("That comment is on another notebook.")
        if root["parent_id"] is not None:                  # (a reply to a reply: the same thread)
            root = _get(pid, root["parent_id"])
        cell_id, excerpt, parent = root["cell_id"], root["excerpt"], root["id"]
        if root["resolved_at"]:                           # (answering a resolved thread opens it again)
            db.x("update nb_comments set resolved_by=null, resolved_at=null where id=?", root["id"])
    else:
        if not CELL_ID.match(cell_id or ""):
            raise ApiError("Which cell? Select one in the notebook (save it first if it's new).")
        parent = None
    with db.conn() as c:
        cur = c.execute("insert into nb_comments (project_id, notebook, cell_id, parent_id, sub, author, body, excerpt, created) values (?,?,?,?,?,?,?,?,?)",
                        (pid, notebook, cell_id, parent, user.sub, user.name or user.username, body, (excerpt or "")[:120], time.time()))
        cid = cur.lastrowid
    return _get(pid, cid)


def edit(pid: str, cid: int, user, body: str) -> dict:
    c = _get(pid, cid)
    if c["sub"] != user.sub:
        raise Forbidden("Only whoever wrote a comment can change it.")
    db.x("update nb_comments set body=?, edited=? where id=?", _clean(body), time.time(), cid)
    return _get(pid, cid)


def delete(pid: str, cid: int, user, is_admin: bool):
    c = _get(pid, cid)
    if c["sub"] != user.sub and not is_admin:
        raise Forbidden("Only whoever wrote a comment (or a workspace admin) can delete it.")
    db.x("delete from nb_comments where project_id=? and (id=? or parent_id=?)", pid, cid, cid)   # (a thread: its replies too)


def resolve(pid: str, cid: int, user, can_write: bool, resolved: bool = True) -> dict:
    c = _get(pid, cid)
    if c["parent_id"] is not None:
        c = _get(pid, c["parent_id"])
    if c["sub"] != user.sub and not can_write:
        raise ApiError("A thread is resolved by whoever started it, or by a contributor or admin of the workspace.")
    if resolved:
        db.x("update nb_comments set resolved_by=?, resolved_at=? where id=?", user.name or user.username, time.time(), c["id"])
    else:
        db.x("update nb_comments set resolved_by=null, resolved_at=null where id=?", c["id"])
    return _get(pid, c["id"])


def mentioned(body: str) -> list[str]:
    return sorted({m.lower() for m in MENTION.findall(body or "")})


async def notify(pid: str, notebook: str, comment: dict, author) -> list[str]:
    """Mail the members a comment mentions (@username) who can open the notebook (not the author); who got it."""
    names = mentioned(comment["body"])
    if not names:
        return []
    from . import config, dataroles, mailer, people
    try:
        roles = await dataroles.workspace_roles(pid)
        everyone = {p["sub"]: p for p in await people.people()}
    except Exception:                                      # noqa: BLE001 — (the comment stands; no mail)
        return []
    to = []
    for k, role in roles.items():
        p = everyone.get(k.removeprefix("oidc~"))
        if p and role in ("admin", "member", "contributor", "viewer") and (p.get("username") or "").lower() in names and p["sub"] != author.sub and p.get("email"):
            to.append(p["email"])
    if not to or not mailer.enabled():
        return []
    from urllib.parse import quote
    link = f"{config.PUBLIC_URL}/w/{pid}/nb/{quote(notebook)}?comment={comment['id']}"
    try:
        await mailer.send(pid, to, f"{author.name or author.username} mentioned you on {notebook}",
                          f"{author.name or author.username} wrote on a cell of {notebook}:\n\n{comment['body']}\n\n{link}\n")
    except ApiError:
        return []
    return to


def renamed(pid: str, old: str, new: str):
    db.x("update nb_comments set notebook=? where project_id=? and notebook=?", new, pid, old)


def forget(pid: str, notebook: str | None = None):
    """A notebook (or the whole workspace) gone for good."""
    if notebook is None:
        db.x("delete from nb_comments where project_id=?", pid)
    else:
        db.x("delete from nb_comments where project_id=? and notebook=?", pid, notebook)

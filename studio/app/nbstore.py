"""Workspace notebooks, stored in object storage under _studio/workspaces/<project-id>/
(objstore, decision 0002).

Only Studio holds the storage keys (notebook containers can't read this prefix). Access is
decided per request by asking Lakekeeper *as the caller*: a workspace is readable if the
caller can see the project, writable if the caller may create warehouses in it
(contributor or admin)."""
import asyncio
import hashlib
import json
import re
import weakref

from . import limits, objstore
from .auth import User
from .services import ApiError, workspaces

ROOT = "_studio/workspaces"
NAME_RE = re.compile(r"^[^/\\\x00%?#]{1,200}$")


def folder_names(wss: list[dict]) -> dict[str, str]:
    """project-id -> folder name shown in JupyterLab (unique, filesystem-safe)."""
    out, seen = {}, set()
    for w in sorted(wss, key=lambda w: w["project-id"]):
        base = re.sub(r"[^A-Za-z0-9 _.-]+", "-", w["project-name"]).strip(" .-") or "workspace"
        name = base if base not in seen else f"{base} ({w['project-id'][:8]})"
        seen.add(name)
        out[w["project-id"]] = name
    return out


async def access(user: User, pid: str) -> tuple[bool, bool]:
    """(can_read, can_write) for this workspace. Reading needs a role in it (or being its identity): Lakekeeper's list
    also holds workspaces a person reaches one shared table or shortcut source of, and that table is all they get
    (its data, through SQL), not the workspace's notebooks, runs, files or history."""
    from .services import allowed, in_workspace
    if not any(w["project-id"] == pid for w in await workspaces(user)) or not await in_workspace(user, pid):
        return False, False
    return True, "create_warehouse" in await allowed(user, pid)


def without_outputs(data: bytes) -> bytes:
    """A stored notebook without what its cells printed (outputs, execution counts, widget state): the cells as written."""
    try:
        nb = json.loads(limits.light(data))
        cells = nb.get("cells") or []
    except (ValueError, AttributeError):
        raise ApiError("This notebook can't be read (it isn't a notebook file).") from None
    for c in cells:
        if isinstance(c, dict) and c.get("cell_type") == "code":
            c["outputs"], c["execution_count"] = [], None
    if isinstance(nb.get("metadata"), dict):
        nb["metadata"].pop("widgets", None)
    return json.dumps(nb, indent=1).encode()


async def for_reader(user: User, pid: str, name: str, data: bytes) -> bytes:
    """A stored file as this person may read it. Notebooks are saved with what their cells printed, which may hold rows
    the row and column rules hide from viewers, or that a reader may not see at all: like a run's outputs, they're for
    contributors, members and admins (pipelines.sees_outputs). Everyone else gets the cells without their outputs."""
    if not name.endswith(".ipynb"):
        return data
    from .pipelines import sees_outputs
    return data if await sees_outputs(user, pid) else without_outputs(data)


def _check_name(name: str):
    if not NAME_RE.match(name) or name in (".", ".."):
        raise ApiError(f"invalid file name {name!r}")


def _key(pid: str, name: str = "") -> str:
    return f"{ROOT}/{pid}/{name}"


async def list_files(pid: str) -> list[dict]:
    _, files = await objstore.list_dir(_key(pid))           # sub-folders are not supported (yet)
    return sorted(({"name": f["name"], "size": f["size"], "last_modified": f["modified"].isoformat(),
                    "created": f["modified"].isoformat()} for f in files), key=lambda f: f["name"].lower())


async def read(pid: str, name: str) -> tuple[bytes, str]:
    _check_name(name)
    got = await objstore.get(_key(pid, name))
    if got is None:
        raise FileNotFoundError(name)
    return got


class Conflict(Exception):
    """The file changed since the writer read it (If-Match didn't match)."""


class NameTaken(ApiError):
    """A rename onto a file that already exists."""


def etag(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# One lock per file being written: held only while someone uses it (weakly kept, so a file's lock goes when nobody
# holds or waits for it, instead of one per file ever written for the life of the process).
_locks: "weakref.WeakValueDictionary[tuple[str, str], asyncio.Lock]" = weakref.WeakValueDictionary()


async def write(pid: str, name: str, data, by: str = "", if_match: str | None = None) -> dict:
    """Store a file; a notebook's content is also kept as a version (nbversions), by `by`.
    With `if_match` (the etag of the content the writer started from), the write happens only if
    the file is still that content ("*": any existing file), else Conflict: nobody's newer save
    is overwritten unseen."""
    from . import nbversions
    _check_name(name)
    lock = _locks.setdefault((pid, name), asyncio.Lock())
    async with lock:                      # check and write as one step (one Studio process)
        if if_match is not None:
            cur = await objstore.get(_key(pid, name))
            want = if_match.strip().strip('"')
            if want != "*" and (cur is None or etag(cur[0]) != want):
                raise Conflict(name)
        await objstore.put(_key(pid, name), data)
    return await _after_write(pid, name, data, by, nbversions)


async def _after_write(pid, name, data, by, nbversions) -> dict:
    if name.endswith(".ipynb"):
        if not isinstance(data, (bytes, bytearray)):        # streamed in: read what was stored
            data = (await objstore.get(_key(pid, name)))[0]
        await nbversions.record(pid, name, bytes(data), by)
    return next(f for f in await list_files(pid) if f["name"] == name)


async def rename(pid: str, old: str, new: str):
    """Rename a file, with its notebook versions. Never onto itself (the copy-then-delete would delete it) and never onto
    another file (it would be overwritten unseen): both names are held while it's checked and moved."""
    from . import nbversions
    _check_name(old), _check_name(new)
    if old == new:
        if not await objstore.exists(_key(pid, old)):
            raise FileNotFoundError(old)
        return
    first, second = sorted((old, new))                  # (taken in one order: two renames never wait on each other forever)
    async with _locks.setdefault((pid, first), asyncio.Lock()), _locks.setdefault((pid, second), asyncio.Lock()):
        if not await objstore.exists(_key(pid, old)):
            raise FileNotFoundError(old)
        if await objstore.exists(_key(pid, new)):
            raise NameTaken(f"There's already a file called {new!r}.")
        await objstore.copy(_key(pid, old), _key(pid, new))
        await objstore.delete(_key(pid, old))
    await nbversions.renamed(pid, old, new)
    from . import audit
    audit.renamed(old, new)


async def delete_workspace(pid: str):
    from . import nbversions
    await objstore.delete_prefix(_key(pid))
    await nbversions.forget(pid)
    from . import environments
    await environments.forget_workspace(pid)

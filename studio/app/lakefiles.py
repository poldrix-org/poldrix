"""Lakehouse "Files" (Fabric: the unmanaged area next to Tables) and "Load to table".

Files live in the lakehouse bucket under `ws/<project>/<lakehouse>/Files/` (the same S3
location as its tables; written through the SeaweedFS filer, which only Studio can reach).
Readable by anyone who can see the workspace, writable by contributors and admins.
Load to table reads a CSV / Parquet / JSON file and writes an Iceberg table *as the user*
(PyIceberg with their token and vended credentials), so lakehouse permissions apply.
"""
import asyncio
import os
import re


from . import boxes, config, db, objstore
from .auth import User
from .services import ApiError

BUCKET_ROOT = f"/buckets/{config.S3_BUCKET}"
PART = re.compile(r"^[^/\\\x00-\x1f\x7f%?#]{1,200}$")   # no URL syntax, no control characters (line breaks)
IDENT = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
MAX_UPLOAD = 500 * 1024 * 1024


DEFAULT_PROJECT = "00000000-0000-0000-0000-000000000000"


def lakehouse_key(pid: str, catalog: str) -> str:
    """Storage key prefix of a lakehouse *of workspace `pid*` (no trailing /). Callers check the
    person's access to `pid`; this makes sure the lakehouse really belongs to it (lakehouse names
    are global, so a name alone must never reach another workspace's files)."""
    rows = db.q("select warehouse_name, project_id from lakehouses where catalog=?", catalog)
    if rows:
        if rows[0]["project_id"] != pid:
            raise ApiError(f"Lakehouse {catalog!r} isn't part of this workspace.")
        return f"ws/{rows[0]['project_id']}/{rows[0]['warehouse_name']}"
    if catalog in config.STATIC_CATALOGS and pid == DEFAULT_PROJECT:
        return catalog                         # the static default lakehouse
    raise ApiError(f"No lakehouse {catalog!r} in this workspace.")


def lakehouse_prefix(pid: str, catalog: str) -> str:
    """The same folder as a SeaweedFS filer path (only for SeaweedFS's own tools: remote mounts)."""
    return f"{BUCKET_ROOT}/{lakehouse_key(pid, catalog)}"


def warehouse_spec(catalog: str) -> str:
    """The Iceberg REST `warehouse` value for a lakehouse."""
    rows = db.q("select warehouse_name, project_id from lakehouses where catalog=?", catalog)
    if rows:
        return f"{rows[0]['project_id']}/{rows[0]['warehouse_name']}"
    return config.STATIC_CATALOGS.get(catalog, catalog)


def _clean(path: str) -> str:
    parts = [p for p in path.strip("/").split("/") if p]
    for p in parts:
        if not PART.match(p) or p in (".", ".."):
            raise ApiError(f"invalid path segment {p!r}")
    return "/".join(parts)


def _files_key(pid, catalog, path=""):
    return f"{lakehouse_key(pid, catalog)}/Files/{path}"


async def listing(pid, catalog, folder="") -> list[dict]:
    folder = _clean(folder)
    dirs, files = await objstore.list_dir(_files_key(pid, catalog, folder + "/" if folder else ""))
    out = [{"name": d, "path": f"{folder}/{d}".strip("/"), "dir": True, "size": 0, "modified": None} for d in dirs]
    out += [{"name": f["name"], "path": f"{folder}/{f['name']}".strip("/"), "dir": False, "size": f["size"],
             "modified": f["modified"]} for f in files]
    return sorted(out, key=lambda f: (not f["dir"], f["name"].lower()))


async def read(pid, catalog, path) -> bytes:
    got = await objstore.get(_files_key(pid, catalog, _clean(path)))
    if got is None:
        raise ApiError("file not found")
    return got[0]


async def size_of(pid, catalog, path) -> int:
    """Bytes in a file, or in the loadable files directly in a folder."""
    got = await objstore.get_head(_files_key(pid, catalog, _clean(path)), 1)
    if got is not None:
        return got[1]
    return sum(e["size"] for e in await listing(pid, catalog, path) if not e["dir"])


async def read_head(pid, catalog, path, n: int) -> tuple[bytes, int]:
    """(first n bytes, full size) of a file."""
    got = await objstore.get_head(_files_key(pid, catalog, _clean(path)), n)
    if got is None:
        raise ApiError("file not found")
    return got


async def write(pid, catalog, path, data):
    """Write a file: bytes, or an async stream of chunks (uploads stream through, never held
    in memory). Over MAX_UPLOAD the partial file is removed again."""
    from .limits import capped
    key = _files_key(pid, catalog, _clean(path))
    if isinstance(data, (bytes, bytearray)):
        if len(data) > MAX_UPLOAD:
            raise ApiError("file too large (max 500 MB)")
        await objstore.put(key, bytes(data))
        return
    await objstore.put_stream(key, capped(data, MAX_UPLOAD))     # an over-size stream aborts the upload


async def stream(pid, catalog, path):
    """(async chunk iterator, close) for a file."""
    return await objstore.stream(_files_key(pid, catalog, _clean(path)))


async def delete(pid, catalog, path):
    """A file, or a folder with everything in it."""
    p = _clean(path)
    if not p:
        raise ApiError("refusing to delete the whole Files/ area")
    await objstore.delete(_files_key(pid, catalog, p))
    await objstore.delete_prefix(_files_key(pid, catalog, p + "/"))


MAX_DELETE = 10_000


def delete_target(what: str) -> tuple[str, str]:
    """What a pipeline's Delete step names: ("table", "schema.table"), ("file", path), ("folder", path) or ("match", folder/pattern).
    Every part has to be there: what an empty variable leaves open (Files//, Files/a//b) is refused, never read as the folder above."""
    w = (what or "").strip()
    if re.fullmatch(r"[a-z_][a-z0-9_]{0,62}\.[a-z_][a-z0-9_]{0,62}", w):
        if w.partition(".")[0] in ("information_schema", "system"):
            raise ApiError("Delete: not a system schema.")
        return "table", w
    if not w.startswith("Files/"):
        raise ApiError("Delete: <schema>.<table> (emptied), Files/<file>, Files/<folder>/ or Files/<folder>/*.csv.")
    folder, rest = w.endswith("/"), w[6:].removesuffix("/")
    parts = rest.split("/")
    for i, p in enumerate(parts):
        last = i == len(parts) - 1 and not folder
        plain = re.sub(r"[*?]", "x", p) if last else p
        if not PART.match(plain) or (not last and re.search(r"[*?]", p)) or p in (".", "..") or (last and not p.strip("*?")):
            raise ApiError(f"Delete: {what[:200]!r} isn't a file or folder (an empty variable?).")
    return ("folder" if folder else "match" if re.search(r"[*?]", parts[-1]) else "file"), rest


async def delete_step(user, pid: str, catalog: str, what: str, days: int = 0) -> int:
    """Delete files or empty a table, for a pipeline; how many (a table: its rows). The caller checked the person may write."""
    import fnmatch
    from . import services as svc, shortcuts
    kind, target = delete_target(what)
    if kind == "table" and days:
        raise ApiError("Delete, older than some days: for Files only. Nothing is deleted.")
    if kind == "table":
        s, t = target.split(".")
        cols, rows = await svc.run_sql(user, f'DELETE FROM "{s}"."{t}"', catalog=catalog)
        return int(rows[0][0] or 0) if rows and rows[0] else 0
    for x in shortcuts.list_for(catalog, "files"):
        p = x["path"].strip("/")
        if f"{target}/".startswith(p + "/") or f"{p}/".startswith(target + "/") or (kind == "match" and p.startswith(target.rpartition("/")[0] + "/")):
            raise ApiError(f"Delete: {p} is a shortcut to other data; this step deletes only the lakehouse's own files.")
    before = None
    if days:
        import datetime as dt
        before = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=days)
    # what's listed is what may match (a pattern's start), and every one of them is looked at before anything is deleted
    root = _files_key(pid, catalog, "")
    start = {"folder": target + "/", "file": target, "match": re.split(r"[*?]", target)[0]}[kind]
    keys = []
    async for f in objstore.each(root + start, "" if kind == "folder" else "/"):
        name = f["key"][len(root):]
        if kind == "file" and name != target:
            if name > target + "\uffff":
                break
            continue
        if kind == "match" and not (name.rpartition("/")[0] == target.rpartition("/")[0] and fnmatch.fnmatchcase(name.rpartition("/")[2], _pattern(target.rpartition("/")[2]))):
            continue
        if before and not (f["modified"] and _when(f["modified"]) < before):
            continue
        keys.append(f["key"])
        if len(keys) > MAX_DELETE:
            raise ApiError(f"Delete: more than {MAX_DELETE:,} files. Nothing is deleted: name a smaller folder.")
    gate = asyncio.Semaphore(8)

    async def one(f):
        async with gate:
            await objstore.delete(f)
    await asyncio.gather(*(one(k) for k in keys))
    return len(keys)


def _pattern(p: str) -> str:
    """(only * and ? mean something: [ is a letter like any other)"""
    return p.replace("[", "[[]")


def _when(v):
    import datetime as dt
    d = dt.datetime.fromisoformat(v.replace("Z", "+00:00")) if isinstance(v, str) else v
    return d if d.tzinfo else d.replace(tzinfo=dt.timezone.utc)


async def mkdir(pid, catalog, path):
    # object storage has no folders: a placeholder keeps an empty folder visible
    await write(pid, catalog, f"{_clean(path)}/.keep", b"")


# ── Load to table ───────────────────────────────────────────────────────
CSV = (".csv", ".tsv", ".txt")
READ_SECONDS, READS_AT_ONCE = 3600, 2
_reading = 0


def _col(name: str) -> str:
    """A file's column name as the table has it."""
    return re.sub(r"[^a-z0-9_]+", "_", name.strip().lower()).strip("_") or "col"


def _read(folder: str, files: list[tuple[str, str]], **job):
    """What filetables.py makes of files in a folder: a table (that stays on disk: read as it's used), or with padded=True the columns
    written with leading zeros. ApiError; Unreadable when a file (its name) isn't what it says, or ("-") they don't fit together."""
    import json
    import subprocess
    import sys
    import pyarrow as pa
    with open(os.path.join(folder, "job.json"), "w") as f:
        json.dump({"files": files, **job}, f)
    try:
        p = subprocess.run([sys.executable, "-I", os.path.join(os.path.dirname(os.path.abspath(__file__)), "filetables.py"), folder, str(boxes.memory(0.8))], timeout=READ_SECONDS,
                           stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd="/",
                           env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "HOME": "/nonexistent", "ARROW_DEFAULT_MEMORY_POOL": "system"})
    except subprocess.TimeoutExpired:
        raise ApiError(f"Reading it took longer than {READ_SECONDS // 60} minutes: load it with a notebook (Spark) or a pipeline's Copy step.") from None
    if p.returncode:
        raise ApiError("This can't be loaded: it takes too much memory once it's read. Load it with a notebook (Spark) or a pipeline's Copy step.")
    with open(os.path.join(folder, "answer.json")) as f:
        got = json.load(f)
    if "unreadable" in got:
        raise Unreadable(got["unreadable"], got["problem"])
    if "problem" in got:
        raise ApiError(got["problem"])
    if "padded" in got:
        return set(got["padded"])
    return pa.ipc.open_stream(pa.memory_map(os.path.join(folder, "table.arrow"))).read_all()


class Unreadable(ApiError):
    def __init__(self, name: str, why: str):
        self.name = name.rsplit("/", 1)[-1]
        super().__init__(f"{self.name} can't be read: {why}" if name != "-" else f"The files in the folder don't share a schema: {why}")


def _one(data: bytes, name: str, **job):
    import tempfile
    with tempfile.TemporaryDirectory(prefix="poldrix-load-") as d:
        with open(os.path.join(d, "0"), "wb") as f:
            f.write(data)
        return _read(d, [("0", name)], **job)              # (a file that's open stays readable once the folder is gone)


def _padded(data: bytes, name: str) -> set[str]:
    return _one(data, name, padded=True)


def _to_arrow(data: bytes, name: str, text=()):
    return _one(data, name, text=sorted(text))


def _catalog(token, catalog):
    from pyiceberg.catalog import load_catalog
    return load_catalog(catalog, type="rest", uri=f"{config.LAKEKEEPER}/catalog",
                        warehouse=warehouse_spec(catalog), token=token,
                        **{"header.X-Iceberg-Access-Delegation": "vended-credentials"})


def _types(token, catalog, schema, table) -> dict[str, str] | None:
    """The table's columns and types (None: there's no such table yet)."""
    from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError
    try:
        return {f.name: str(f.field_type) for f in _catalog(token, catalog).load_table((schema, table)).schema().fields}
    except (NoSuchTableError, NoSuchNamespaceError):
        return None


def _load(token, catalog, schema, table, arrow, mode):
    from pyiceberg.exceptions import NoSuchTableError
    cat = _catalog(token, catalog)
    if (schema,) not in cat.list_namespaces():
        cat.create_namespace(schema)
    ident = (schema, table)
    try:
        t = cat.load_table(ident)
        if mode == "overwrite":
            t.overwrite(arrow)
        else:
            t.append(arrow)
    except NoSuchTableError:
        t = cat.create_table(ident, schema=arrow.schema)
        t.append(arrow)
    return t.scan().count() if hasattr(t.scan(), "count") else arrow.num_rows


def _put(path: str, data: bytes):
    with open(path, "wb") as f:
        f.write(data)


async def _load_apart(user, *what):
    """(with the place load_to_table took for it)"""
    global _reading
    import shutil
    import tempfile
    folder = ""
    try:
        folder = tempfile.mkdtemp(prefix="poldrix-load-")
        return await _load_files(user, *what[:3], folder, *what[3:])
    finally:
        _reading -= 1
        if folder:
            await asyncio.to_thread(shutil.rmtree, folder, True)


async def _load_files(user, rpid, rcat, paths, folder, catalog, schema, table, mode, leading_zeros):
    """load_to_table's files, read from a folder of their own."""
    files = []
    for i, p in enumerate(paths):
        await asyncio.to_thread(_put, os.path.join(folder, str(i)), await read(rpid, rcat, p))
        files.append((str(i), p))
    text: set[str] = set()
    if paths[0].lower().endswith(CSV):          # codes keep their leading zeros, in every file of the folder
        try:
            have = await asyncio.to_thread(_types, user.token, catalog, schema, table)
        except Exception as e:
            raise ApiError(f"Load to table failed: {e}") from e
        if have is not None:
            text = {c for c, t in have.items() if t == "string"}
            if leading_zeros == "number" and text:      # an earlier load kept zero-padded numbers as text: a table's types stay
                if stuck := sorted(await asyncio.to_thread(_read, folder, files, padded=True) & text):
                    raise ApiError(f"{schema}.{table} holds {', '.join(stuck)} as text, from an earlier load, and a table keeps its "
                                   "types: delete the table first, or load into a new one, to read them as numbers.")
        elif leading_zeros == "text":
            text = await asyncio.to_thread(_read, folder, files, padded=True)
    arrow = await asyncio.to_thread(_read, folder, files, text=sorted(text))
    try:
        await asyncio.to_thread(_load, user.token, catalog, schema, table, arrow, mode)
    except Exception as e:      # PyIceberg / catalog errors -> readable message
        raise ApiError(f"Load to table failed: {e}") from e
    return arrow


async def load_to_table(user: User, pid, catalog, path, schema, table, mode="append", src=None, leading_zeros="text") -> int:
    """Load a file or folder into `catalog`.schema.table; `src` = (pid, lakehouse, path) where the
    files really are (a Files shortcut), default the same lakehouse. leading_zeros (CSV): "text" keeps a
    column whose values are written with leading zeros (01234: codes) as text; "number" reads it as the
    number it holds (zero-padded numbers, as Spark and Fabric read them). A table that exists keeps its types."""
    global _reading
    rpid, rcat, path = src or (pid, catalog, path)
    if not IDENT.match(schema) or not IDENT.match(table):
        raise ApiError("Schema and table names: lowercase letters, digits and _.")
    if mode not in ("append", "overwrite"):
        raise ApiError("mode must be append or overwrite")
    if leading_zeros not in ("text", "number"):
        raise ApiError("leading_zeros must be text or number")
    exts = (".csv", ".tsv", ".json", ".jsonl", ".ndjson", ".parquet", ".xlsx")
    files = [e for e in await listing(rpid, rcat, path) if not e["dir"] and e["name"].lower().endswith(exts)]
    if len({f["name"].rsplit(".", 1)[1].lower() for f in files}) > 1:
        raise ApiError("The folder mixes file types: load one type at a time.")
    if not files and await size_of(rpid, rcat, path) > MAX_UPLOAD:
        raise ApiError("file too large to load at once (max 500 MB): use a pipeline Copy step")
    if sum(f["size"] for f in files) > MAX_UPLOAD:
        raise ApiError("folder too large to load at once (max 500 MB): use a pipeline Copy step")
    # a folder (Fabric: Load to Tables on a folder): every file in it, one table
    paths = [f["path"] for f in files] or [path]
    for _ in range(7200):                                   # (each may take a good part of the server's memory)
        if _reading < READS_AT_ONCE:
            break
        await asyncio.sleep(0.5)
    else:
        raise ApiError("Other files are being loaded: try again in a few minutes.")
    _reading += 1                                          # (here, where nothing comes between: the job starts later)
    job = asyncio.ensure_future(_load_apart(user, rpid, rcat, paths, catalog, schema, table, mode, leading_zeros))
    job.add_done_callback(lambda j: j.cancelled() or j.exception())
    arrow = await asyncio.shield(job)                      # (when nobody waits any more it ends by itself, with its place and its folder)
    from . import openlineage
    openlineage.record(catalog, schema, table, "files", f"{rcat}/Files/{path.strip('/')}", "studio",
                       "Load to table", user.username, "studio")
    return arrow.num_rows


# ── scoped S3 credentials for Files (notebooks, pipelines) ──────────────────────────
FILES_CRED_SECONDS = 6 * 3600


def project_of(catalog: str) -> str | None:
    rows = db.q("select project_id from lakehouses where catalog=?", catalog)
    return rows[0]["project_id"] if rows else None


def files_policy(prefix: str, write: bool, read_also: list[str] = (), write_also: list[str] = ()) -> dict:
    """Session policy: this lakehouse's Files/ only (read, or read + write), plus read access to
    `read_also` (the sources of its Files shortcuts, other lakehouses attached to a notebook, that
    the person may read) and read + write to `write_also` (attached ones the person may write)."""
    b = config.S3_BUCKET
    writes = ["s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
    actions = ["s3:GetObject"] + (writes if write else [])
    stmts = [{"Effect": "Allow", "Action": actions, "Resource": [f"arn:aws:s3:::{b}/{prefix}*"]}]
    if read_also:
        stmts.append({"Effect": "Allow", "Action": ["s3:GetObject"],
                      "Resource": [f"arn:aws:s3:::{b}/{p}*" for p in read_also]})
    if write_also:
        stmts.append({"Effect": "Allow", "Action": ["s3:GetObject"] + writes,
                      "Resource": [f"arn:aws:s3:::{b}/{p}*" for p in write_also]})
    listable = [f"{prefix}*", prefix.rstrip("/")] + [x for p in [*read_also, *write_also] for x in (f"{p}*", p.rstrip("/"))]
    stmts.append({"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": [f"arn:aws:s3:::{b}"],
                  "Condition": {"StringLike": {"s3:prefix": listable}}})
    return {"Version": "2012-10-17", "Statement": stmts}


def _assume(policy: dict, session: str, seconds: int = FILES_CRED_SECONDS) -> dict:
    import json
    import botocore.session
    sts = botocore.session.get_session().create_client(
        "sts", endpoint_url=config.S3_ENDPOINT, region_name="us-east-1",
        aws_access_key_id=config.LAKEKEEPER_S3_ACCESS_KEY,
        aws_secret_access_key=config.LAKEKEEPER_S3_SECRET_KEY)
    return sts.assume_role(RoleArn="arn:aws:iam::000000000000:role/LakekeeperVending",
                           RoleSessionName=session[:64], Policy=json.dumps(policy),
                           DurationSeconds=seconds)["Credentials"]


async def files_credentials(pid: str, catalog: str, write: bool, who: str, shortcuts: list[dict] = (),
                            attached: list[dict] = (), only: list[str] | None = None) -> dict:
    """`shortcuts`: [{"path": shortcut folder, "prefix": its source's bucket prefix}] the person may read.
    `attached`: [{"lakehouse", "prefix", "write"}], other lakehouses a notebook attached, as the
    person may use them (one credential for Spark, which holds one per bucket)."""
    prefix = lakehouse_key(pid, catalog) + "/Files/"
    session = "files-" + re.sub(r"[^\w+=,.@-]", "-", who)
    reads = [s["prefix"] for s in shortcuts] + [a["prefix"] for a in attached if not a["write"]]
    if only is not None:                              # (a reader: their data access roles' folders, read-only: dataroles.py)
        folders = [lakehouse_key(pid, catalog) + "/" + f for f in only]
        policy = files_policy(folders[0], False, folders[1:] + reads, [])
        write = False
    else:
        policy = files_policy(prefix, write, reads, [a["prefix"] for a in attached if a["write"]])
    c = await asyncio.to_thread(_assume, policy, session, FILES_CRED_SECONDS if only is None else 900)
    return {"endpoint": config.S3_ENDPOINT, "region": "us-east-1", "bucket": config.S3_BUCKET,
            "prefix": prefix, "url": f"s3://{config.S3_BUCKET}/{prefix}", "write": write,
            "access_key_id": c["AccessKeyId"], "secret_access_key": c["SecretAccessKey"],
            "session_token": c["SessionToken"], "expiration": c["Expiration"].isoformat(),
            "shortcuts": list(shortcuts), "attached": list(attached)}

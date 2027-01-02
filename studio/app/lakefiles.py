"""Lakehouse "Files" (Fabric: the unmanaged area next to Tables) and "Load to table".

Files live in the lakehouse bucket under `ws/<project>/<lakehouse>/Files/` (the same S3
location as its tables; written through the SeaweedFS filer, which only Studio can reach).
Readable by anyone who can see the workspace, writable by contributors and admins.
Load to table reads a CSV / Parquet / JSON file and writes an Iceberg table *as the user*
(PyIceberg with their token and vended credentials), so lakehouse permissions apply.
"""
import asyncio
import io
import re
import zipfile


from . import config, db, objstore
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


def _col(name: str) -> str:
    """A file's column name as the table has it."""
    return re.sub(r"[^a-z0-9_]+", "_", name.strip().lower()).strip("_") or "col"


def _read_csv(data: bytes, name: str, text=()):
    """`text`: table columns kept as written, instead of the type the reader guesses. Reading a
    column with a fixed type needs its name as the file has it, so the header is read first."""
    import pyarrow as pa
    import pyarrow.csv as pcsv
    po = pcsv.ParseOptions(delimiter="\t" if name.lower().endswith(".tsv") else ",")
    types = {}
    if text:
        with pcsv.open_csv(io.BytesIO(data), parse_options=po) as head:
            types = {n: pa.string() for n in head.schema.names if _col(n) in text}
    return pcsv.read_csv(io.BytesIO(data), parse_options=po,
                         convert_options=pcsv.ConvertOptions(column_types=types))


def _padded(data: bytes, name: str) -> set[str]:
    """Columns with values written with leading zeros (01234: codes, not numbers) that the reader
    takes for numbers."""
    import pyarrow.compute as pc
    import pyarrow.types as pt
    guess = _read_csv(data, name).schema
    nums = {_col(f.name) for f in guess if pt.is_integer(f.type) or pt.is_floating(f.type)}
    if not nums:
        return set()
    t = _read_csv(data, name, nums)
    return {_col(f.name) for f, c in zip(t.schema, t.columns) if _col(f.name) in nums
            and pc.any(pc.match_substring_regex(c, r"^\s*[+-]?0[0-9]"), skip_nulls=True).as_py()}


def excel_table(source, max_rows: int = 2_000_000):
    """An Excel workbook's first sheet as an arrow table (.xlsx): its first row names the columns; a column whose values
    are of mixed kinds becomes text; empty rows are skipped; formulas count as their last computed value."""
    import datetime as dt
    import pyarrow as pa
    from openpyxl import load_workbook
    opened = None
    if isinstance(source, (str, bytes)) or hasattr(source, "__fspath__"):
        source = opened = open(source, "rb")               # (a path without .xlsx in its name: openpyxl goes by the name, not the bytes)
    try:
        wb = load_workbook(source, read_only=True, data_only=True)
    except Exception:
        if opened:
            opened.close()
        raise
    try:
        ws = wb.worksheets[0]
        rows = ws.iter_rows(values_only=True)
        header = None
        for r in rows:
            if r and any(v is not None and str(v).strip() for v in r):
                header = [str(v).strip() if v is not None and str(v).strip() else f"column_{i + 1}" for i, v in enumerate(r)]
                break
        if header is None:
            raise ValueError("the sheet is empty")
        seen, names = {}, []
        for h in header:                                   # (two columns called the same: the second gets _2)
            seen[h] = seen.get(h, 0) + 1
            names.append(h if seen[h] == 1 else f"{h}_{seen[h]}")
        cols = [[] for _ in names]
        n = size = 0
        for r in rows:
            if not r or not any(v is not None and str(v).strip() != "" for v in r):
                continue
            n += 1
            if n > max_rows:
                raise ValueError(f"more than {max_rows:,} rows: use a CSV or Parquet file")
            size += sum(len(v) for v in r if isinstance(v, str))
            if size > 1_000_000_000:
                raise ValueError("more than 1 GB of text: use a CSV or Parquet file")
            for i in range(len(names)):
                cols[i].append(r[i] if i < len(r) else None)
    finally:
        wb.close()
        if opened:
            opened.close()

    def kind(v):
        if isinstance(v, bool):
            return "bool"
        if isinstance(v, int):
            return "int"
        if isinstance(v, float):
            return "float"
        if isinstance(v, dt.datetime):
            return "datetime"
        if isinstance(v, dt.date):
            return "date"
        return "str"
    arrays = []
    for vals in cols:
        kinds = {kind(v) for v in vals if v is not None}
        if kinds == {"int", "float"}:
            vals = [float(v) if v is not None else None for v in vals]
        elif len(kinds) > 1 or kinds - {"bool", "int", "float", "datetime", "date"}:
            vals = [None if v is None else v.isoformat() if isinstance(v, (dt.date, dt.datetime)) else str(v) for v in vals]
        arrays.append(pa.array(vals))
    return pa.table(arrays, names=names)


UNPACKED = 1_000_000_000              # bytes a file may take once it's read
TOO_MUCH = "it takes over 1 GB once it's unpacked: load it with a notebook (Spark) or a pipeline's Copy step"


def _parquet(data: bytes):
    """A Parquet file as an arrow table. A small one can hold a great many of the same value: measured before it's unpacked."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    md = pq.read_metadata(io.BytesIO(data))
    chunks = [md.row_group(g).column(c) for g in range(md.num_row_groups) for c in range(md.num_columns)]
    if sum(x.total_uncompressed_size for x in chunks) > UNPACKED or sum(x.num_values for x in chunks) * 4 > UNPACKED:
        raise ApiError(f"This file can't be loaded: {TOO_MUCH}.")
    schema = pq.read_schema(io.BytesIO(data))
    texts = [f.name for f in schema if pa.types.is_string(f.type) or pa.types.is_binary(f.type) or pa.types.is_large_string(f.type)
             or pa.types.is_large_binary(f.type)]
    t, size = pq.read_table(io.BytesIO(data), read_dictionary=texts), 0
    cols = []
    for f, col in zip(t.schema, t.columns):
        if pa.types.is_dictionary(f.type) and f.name in texts:
            for c in col.chunks:
                size += pc.sum(pc.take(pc.binary_length(c.dictionary), c.indices)).as_py() or 0
            if size > UNPACKED:
                raise ApiError(f"This file can't be loaded: {TOO_MUCH}.")
            col = col.cast(f.type.value_type)
        cols.append(col)
    return pa.table(cols, names=t.column_names)


def _to_arrow(data: bytes, name: str, text=()):
    import pyarrow as pa
    import pyarrow.json as pjson
    low = name.lower()
    if low.endswith(".parquet"):
        t = _parquet(data)
    elif low.endswith((".json", ".jsonl", ".ndjson")):
        t = pjson.read_json(io.BytesIO(data))
    elif low.endswith(CSV):
        t = _read_csv(data, name, text)
    elif low.endswith(".xlsx"):
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as z:
                if sum(i.file_size for i in z.infolist()) > UNPACKED or any(i.file_size > UNPACKED // 4 for i in z.infolist() if "sharedStrings" in i.filename):
                    raise ValueError(TOO_MUCH)
            t = excel_table(io.BytesIO(data))
        except Exception as e:                             # noqa: BLE001 — not a workbook it can read
            raise ApiError(f"{name.rsplit('/', 1)[-1]} can't be read as an Excel workbook: {e}") from e
    else:
        raise ApiError("Load to table supports .csv, .tsv, .json/.jsonl, .parquet and .xlsx (Excel)")
    # Iceberg-friendly column names; nanosecond timestamps -> microseconds
    cols, fields = [], []
    for f, col in zip(t.schema, t.columns):
        n = _col(f.name)
        if pa.types.is_timestamp(f.type) and f.type.unit == "ns":
            col = col.cast(pa.timestamp("us", tz=f.type.tz))
        cols.append(col)
        fields.append(pa.field(n, col.type))
    return pa.Table.from_arrays(cols, schema=pa.schema(fields))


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


async def load_to_table(user: User, pid, catalog, path, schema, table, mode="append", src=None, leading_zeros="text") -> int:
    """Load a file or folder into `catalog`.schema.table; `src` = (pid, lakehouse, path) where the
    files really are (a Files shortcut), default the same lakehouse. leading_zeros (CSV): "text" keeps a
    column whose values are written with leading zeros (01234: codes) as text; "number" reads it as the
    number it holds (zero-padded numbers, as Spark and Fabric read them). A table that exists keeps its types."""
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
    if sum(f["size"] for f in files) > MAX_UPLOAD:
        raise ApiError("folder too large to load at once (max 500 MB): use a pipeline Copy step")
    # a folder (Fabric: Load to Tables on a folder): every file in it, one table
    paths = [f["path"] for f in files] or [path]
    text: set[str] = set()
    if paths[0].lower().endswith(CSV):          # codes keep their leading zeros, in every file of the folder
        try:
            have = await asyncio.to_thread(_types, user.token, catalog, schema, table)
        except Exception as e:
            raise ApiError(f"Load to table failed: {e}") from e
        if have is not None:
            text = {c for c, t in have.items() if t == "string"}
            if leading_zeros == "number" and text:      # an earlier load kept zero-padded numbers as text: a table's types stay
                import pyarrow as pa
                padded: set[str] = set()
                for p in paths:
                    try:
                        padded |= await asyncio.to_thread(_padded, await read(rpid, rcat, p), p)
                    except pa.ArrowInvalid as e:
                        raise ApiError(f"{p.rsplit('/', 1)[-1]} can't be read: {e}") from e
                if stuck := sorted(padded & text):
                    raise ApiError(f"{schema}.{table} holds {', '.join(stuck)} as text, from an earlier load, and a table keeps its "
                                   "types: delete the table first, or load into a new one, to read them as numbers.")
        elif leading_zeros == "text":
            import pyarrow as pa
            for p in paths:
                try:
                    text |= await asyncio.to_thread(_padded, await read(rpid, rcat, p), p)
                except pa.ArrowInvalid as e:
                    raise ApiError(f"{p.rsplit('/', 1)[-1]} can't be read: {e}") from e
    import pyarrow as pa
    try:
        parts = [await asyncio.to_thread(_to_arrow, await read(rpid, rcat, p), p, text) for p in paths]
        arrow = pa.concat_tables(parts, promote_options="permissive") if files else parts[0]
    except (pa.ArrowInvalid, pa.ArrowTypeError) as e:
        raise ApiError(f"The files in the folder don't share a schema: {e}" if files else f"The file can't be read: {e}") from e
    try:
        await asyncio.to_thread(_load, user.token, catalog, schema, table, arrow, mode)
    except Exception as e:      # PyIceberg / catalog errors -> readable message
        raise ApiError(f"Load to table failed: {e}") from e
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

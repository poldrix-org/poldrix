"""SQL over a lakehouse's Files: CSV, Parquet, JSON and Excel files queried where they are, without loading
them into a table first (Fabric: OPENROWSET on a lakehouse's Files).

DuckDB runs it in the filesql container (images/filesql/runner.py), which has no network: a relay
gives it the S3 gateway's port and nothing else. It gets credentials made for this one query: reading, this lakehouse's Files (and the sources of the Files
shortcuts the query names, if the person may read those), for 15 minutes. So a query reads what the person may
read, and tables aren't part of it: Files here and tables in Trino don't join, but a result can be saved as a
table (as the person, like Load to table).

Paths are written 'Files/folder/*.csv'. They become storage paths where a path is expected: after FROM and
JOIN, and in the arguments of the functions that read files. Text elsewhere in the query is left alone."""
import asyncio
import io
import json
import re
import struct

from . import config, lakefiles, nbstore, services as svc, shortcuts
from .services import ApiError, Forbidden

SOCKET = "/run/poldrix-sql/runner.sock"
TIMEOUT, MAX_SQL, MAX_SAVE, SAVE_ROWS = 120, 100_000, 256 * 1024 * 1024, 20_000_000
READERS = {"read_csv", "read_csv_auto", "read_parquet", "parquet_scan", "read_json", "read_json_auto", "read_json_objects", "read_json_objects_auto",
           "read_ndjson", "read_ndjson_auto", "read_ndjson_objects", "read_text", "read_blob", "read_xlsx", "glob", "sniff_csv", "parquet_metadata",
           "parquet_schema", "parquet_file_metadata", "parquet_kv_metadata", "parquet_bloom_probe"}
WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")
NUMBER = re.compile(r"[0-9][0-9A-Za-z_.]*")
CLAUSES = {"from", "select", "where", "group", "having", "order", "limit", "offset", "window", "qualify", "union", "except", "intersect", "values"}
_busy: dict[str, int] = {}


def _tokens(sql: str):
    """(kind, text) of a query: word, str ('…'), name ("…"), space (also comments), or a single character."""
    i, n = 0, len(sql)
    while i < n:
        c = sql[i]
        if c in "'\"":
            # E'…' escapes with backslashes, unlike '…'
            esc = c == "'" and i and sql[i - 1] in "eE" and (i < 2 or not (sql[i - 2].isalnum() or sql[i - 2] in "_$"))
            j = i + 1
            while j < n:
                if esc and sql[j] == "\\":
                    j += 2
                    continue
                if sql[j] == c:
                    if sql[j + 1:j + 2] == c:
                        j += 2
                        continue
                    break
                j += 1
            else:
                raise ApiError("A quote isn't closed.")
            if j >= n:
                raise ApiError("A quote isn't closed.")
            yield ("esc" if esc else "str" if c == "'" else "name"), sql[i:j + 1]
            i = j + 1
        elif sql.startswith("--", i):
            j = sql.find("\n", i)
            j = n if j < 0 else j
            yield "space", sql[i:j]
            i = j
        elif sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            if j < 0:
                raise ApiError("A comment isn't closed.")
            yield "space", sql[i:j + 2]
            i = j + 2
        elif c == "$" and (m := re.compile(r"\$([A-Za-z_][A-Za-z0-9_]*)?\$").match(sql, i)):
            j = sql.find(m.group(0), m.end())
            if j < 0:
                raise ApiError("A quote isn't closed.")
            yield "dollar", sql[i:j + len(m.group(0))]
            i = j + len(m.group(0))
        elif c.isspace():
            j = i
            while j < n and sql[j].isspace():
                j += 1
            yield "space", sql[i:j]
            i = j
        elif m := WORD.match(sql, i) or NUMBER.match(sql, i):
            yield "word", m.group(0)
            i = m.end()
        else:
            yield "char", c
            i += 1


def _is_path(text: str) -> bool:
    return text[1:7].lower() == "files/"


def rewrite(sql: str, where) -> str:
    """The query with its Files paths as storage paths; `where(path)` gives one ('a/*.csv' → 's3://…')."""
    toks = list(_tokens(sql))
    out, stack, last, i = [], [], "", 0
    tables = [False]                                     # per depth of brackets: in a FROM list (tables, and after a comma)

    def quoted(text: str) -> str:
        return "'" + where(text[1:-1].replace("''", "'")[6:]).replace("'", "''") + "'"
    while i < len(toks):
        kind, text = toks[i]
        if kind == "space":
            out.append(text)
            i += 1
            continue
        low = text.lower()
        if kind == "word" and low == "openrowset":
            done, i = _openrowset(toks, i, quoted)
            out.append(done)
            last = ")"
            continue
        if kind == "char" and text in "([{":
            stack.append(last in READERS if text == "(" else bool(stack and stack[-1]))
            tables.append(False)
        elif kind == "char" and text in ")]}" and stack:
            stack.pop()
            tables.pop()
        elif kind == "word" and low in CLAUSES:
            tables[-1] = low == "from"
        elif kind == "str" and _is_path(text) and (last in ("from", "join") or (last == "," and tables[-1]) or (stack and stack[-1])):
            text = quoted(text)
        out.append(text)
        last = low if kind in ("word", "char") else low[1:-1] if kind == "name" else kind
        i += 1
    return "".join(out)


OPTIONS = {"HEADER_ROW": "header", "HEADER": "header", "FIELDTERMINATOR": "delim", "FIELDQUOTE": "quote", "ESCAPECHAR": "escape", "FIRSTROW": "skip"}


def _openrowset(toks, i, quoted) -> tuple[str, int]:
    """Fabric's OPENROWSET(BULK 'Files/…', FORMAT = 'CSV', HEADER_ROW = TRUE, …) as the function that reads it."""
    rest = [k for k in range(i + 1, len(toks)) if toks[k][0] != "space"]
    if not rest or toks[rest[0]][1] != "(":
        raise ApiError("OPENROWSET needs (BULK 'Files/…', FORMAT = 'CSV' | 'PARQUET' | 'JSONL').")
    args, cur, end = [], [], None
    for k in rest[1:]:
        kind, text = toks[k]
        if text == ")" and kind == "char":
            end = k
            break
        if text == "," and kind == "char":
            args.append(cur)
            cur = []
        else:
            cur.append((kind, text))
    if end is None:
        raise ApiError("OPENROWSET isn't closed.")
    args.append(cur)
    path, opts = None, {}
    for a in args:
        if len(a) == 2 and a[0][1].upper() == "BULK" and a[1][0] == "str":
            path = a[1][1]
        elif len(a) == 1 and a[0][0] == "str" and path is None:
            path = a[0][1]
        elif len(a) == 3 and a[1][1] == "=":
            opts[a[0][1].upper()] = a[2][1]
        elif a:
            raise ApiError("OPENROWSET: " + " ".join(t for _, t in a)[:80] + " isn't understood.")
    if path is None or not _is_path(path):
        raise ApiError("OPENROWSET reads this lakehouse's Files: BULK 'Files/folder/file.csv'.")
    fmt = opts.pop("FORMAT", "").strip("'").upper()
    low = path[1:-1].lower()
    if not fmt:
        fmt = "PARQUET" if low.endswith(".parquet") else "JSONL" if low.endswith((".jsonl", ".ndjson", ".json")) else "EXCEL" if low.endswith(".xlsx") else "CSV"
    fn, ext = {"CSV": ("read_csv", "*.csv"), "PARQUET": ("read_parquet", "*.parquet"), "JSONL": ("read_json", "*.json*"), "JSON": ("read_json", "*.json*"),
               "EXCEL": ("read_xlsx", "*.xlsx")}.get(fmt, (None, None))
    if fn is None:
        raise ApiError("OPENROWSET: FORMAT is CSV, PARQUET, JSONL or EXCEL.")
    if low.endswith("/"):
        path = path[:-1] + ext + "'"
    given = []
    for k, v in opts.items():
        if k in ("PARSER_VERSION", "CODEPAGE", "DATAFILETYPE"):
            continue                                     # (nothing to choose here)
        if k not in OPTIONS or fn not in ("read_csv", "read_xlsx") or (fn == "read_xlsx" and OPTIONS[k] != "header"):
            raise ApiError(f"OPENROWSET: {k} isn't an option for {fmt} (for CSV: HEADER_ROW, FIELDTERMINATOR, FIELDQUOTE, ESCAPECHAR, FIRSTROW).")
        if k == "FIRSTROW":
            if not v.isdigit() or not 1 <= int(v) < 10 ** 9:
                raise ApiError("OPENROWSET: FIRSTROW is a number (2 skips one row).")
            v = str(int(v) - 1)
        elif OPTIONS[k] == "header":
            if v.lower() not in ("true", "false"):
                raise ApiError("OPENROWSET: HEADER_ROW is TRUE or FALSE.")
        elif not re.fullmatch(r"'([^']|'')*'", v):
            raise ApiError(f"OPENROWSET: {k} is text, like ';'.")
        given.append(f"{OPTIONS[k]} = {v}")
    return f"{fn}({', '.join([quoted(path), *given])})", end + 1


async def _prepared(user, pid: str, catalog: str, sql: str) -> tuple[str, list[str]]:
    """(the query on storage paths, the storage folders it may read)."""
    found: list[str] = []
    rewrite(sql, lambda p: (found.append(p), "s3://x")[1])
    if not found:
        raise ApiError("Name the files to read: FROM 'Files/folder/*.csv', or read_csv('Files/…', …), read_parquet, read_json, read_xlsx. "
                       "Tables are for the SQL endpoint (Trino).")
    own, places = lakefiles.lakehouse_key(pid, catalog) + "/Files/", {}
    allowed = [own]
    for p in dict.fromkeys(found):
        if any(x in ("..", ".") for x in p.split("/")) or "\\" in p or any(ord(c) < 32 for c in p):
            raise ApiError(f"Not a path in Files: {p[:200]}")
        places[p] = own + p.lstrip("/")
        # the part before the first pattern says which shortcut it's in, and which folder of it is read
        fixed = re.split(r"[*?\[{]", p, maxsplit=1)[0]
        folder = fixed.rpartition("/")[0].strip("/")
        hit = shortcuts.files_shortcut_at(catalog, folder) if folder else None
        if hit and "lakehouse" in hit[0]["source"]:
            spid, scat, spath = await shortcuts.resolve(user, pid, catalog, hit[0]["path"])
            root = "Files/" + (spath + "/" if spath else "")
            base = lakefiles.lakehouse_key(spid, scat) + "/" + root
            # (a reader of the source sees only their data access roles' folders: the storage credentials then cover
            #  just the folder read, and only when it lies in one of them, never the shortcut's whole source)
            from . import dataroles
            scope = await dataroles.files_scope(user, spid, scat)
            if scope is not None:
                inner = folder[len(hit[0]["path"]):].strip("/")
                want = root + (inner + "/" if inner else "")
                if not dataroles.in_scope(want, scope):
                    raise Forbidden(f"Files/{hit[0]['path']} reads {scat}: you see only its Files folders your data access roles "
                                    f"give you, and Files/{folder} isn't in one. Name a folder that is.")
                allowed.append(lakefiles.lakehouse_key(spid, scat) + "/" + dataroles.clean_folder(want))
            else:
                allowed.append(base)
            places[p] = base + p.strip("/")[len(hit[0]["path"]):].lstrip("/")
    return rewrite(sql, lambda p: f"s3://{config.S3_BUCKET}/{places[p]}"), list(dict.fromkeys(allowed))


async def _arrow(user, pid: str, catalog: str, sql: str, limit: int, max_bytes: int):
    import pyarrow as pa
    if not (await nbstore.access(user, pid))[0]:
        raise ApiError("You can't read this lakehouse's Files.")
    if lakefiles.project_of(catalog) != pid:
        raise ApiError("Not a lakehouse of this workspace.")
    from . import dataroles                            # (DuckDB reads any of Files: a reader needs a role with all of it)
    scope = await dataroles.files_scope(user, pid, catalog)
    if scope is not None and "Files/" not in scope:
        raise Forbidden("SQL on Files reads all of a lakehouse's Files: readers need a data access role with all of Files.")
    parts = svc.split_sql(sql) if len(sql) <= MAX_SQL else []
    if len(parts) != 1:
        raise ApiError("Files are queried one statement at a time (a SELECT).")
    query, allowed = await _prepared(user, pid, catalog, parts[0])
    if _busy.get(user.sub, 0) >= 2:
        raise ApiError("Two queries of yours over Files are running: wait for one to end.")
    _busy[user.sub] = _busy.get(user.sub, 0) + 1
    try:
        cred = await asyncio.to_thread(lakefiles._assume, lakefiles.files_policy(allowed[0], False, allowed[1:]),
                                       "filesql-" + re.sub(r"[^\w+=,.@-]", "-", user.username or user.sub), 900)
        b = config.S3_BUCKET
        data = await asyncio.wait_for(_ask({
            "sql": query, "limit": limit, "timeout": TIMEOUT, "max_bytes": max_bytes, "allowed": [f"s3://{b}/{a}" for a in allowed],
            "s3": {"key": cred["AccessKeyId"], "secret": cred["SecretAccessKey"], "token": cred["SessionToken"], "scope": f"s3://{b}/",
                   "endpoint": "127.0.0.1:8333"}}, max_bytes), TIMEOUT + 40)
    except asyncio.TimeoutError:
        raise ApiError(f"It took longer than {TIMEOUT} seconds.") from None
    except (OSError, asyncio.IncompleteReadError):
        raise ApiError("The engine for queries over Files isn't available: try again in a minute.") from None
    except ApiError as e:
        raise ApiError(explain(str(e), catalog, allowed)) from None
    finally:
        _busy[user.sub] -= 1
        if _busy[user.sub] <= 0:
            _busy.pop(user.sub, None)

    def read():
        with pa.ipc.open_stream(io.BytesIO(data)) as r:
            t = r.read_all()
        t.validate(full=True)
        return t
    try:
        return await asyncio.to_thread(read)
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError, OSError) as e:
        raise ApiError(f"The result can't be read: {e}") from None


async def _ask(req: dict, cap: int) -> bytearray:
    reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(SOCKET), 10)
    data = bytearray()
    try:
        writer.write(json.dumps(req).encode() + b"\n")
        await writer.drain()
        while True:
            head = await reader.readexactly(5)
            kind, n = head[:1], struct.unpack(">I", head[1:])[0]
            if n > 4 << 20 or len(data) + n > cap + (8 << 20):
                raise ApiError("The result is too large.")
            part = await reader.readexactly(n)
            if kind == b"A":
                data += part
            elif kind == b"E":
                raise ApiError(str(json.loads(part).get("error"))[:3000])
            else:
                return data
    finally:
        writer.close()


def explain(text: str, catalog: str, allowed: list[str]) -> str:
    """DuckDB's message in terms of Files."""
    b = config.S3_BUCKET
    for a in sorted(allowed, key=len, reverse=True):
        text = text.replace(f"s3://{b}/{a}", "Files/").replace(f"{b}/{a}", "Files/")
    text = re.sub(rf"s3://{re.escape(b)}/[^\s'\"]{{0,1000}}\.\.\.", "Files/...", text)     # (a path its message cut off)
    text = re.sub(r"https?://(?:(?!https?://)[^\s\"'])+?/Files/", "Files/", text)
    if "file system operations are disabled" in text:
        return "Only this lakehouse's Files can be read here (paths start with 'Files/')."
    return text


def _value(v):
    """(a value as results show it)"""
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).hex()
    return v


def _heavy(t, most: int) -> bool:
    """Would a result take more than `most` bytes as Python values? (in Arrow's form a boolean is a bit, and a text that comes back
    often is there once)"""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.types as pt
    size = 0
    todo = [c for col in t.columns for c in col.chunks]
    while todo and size <= most:
        a = todo.pop()
        size += 40 * len(a)
        if isinstance(a, pa.ExtensionArray):
            todo.append(a.storage)
        elif pt.is_dictionary(a.type):
            d = a.dictionary
            size += len(a) * (max((len(str(x)) for x in d.to_pylist()), default=0) if d.nbytes < 50_000_000 else most)
        elif pt.is_run_end_encoded(a.type):
            size += len(a) * (a.values.nbytes + 40)
        elif pt.is_struct(a.type):
            todo += a.flatten()
        elif pt.is_union(a.type):
            todo += [a.field(i) for i in range(a.type.num_fields)]
        elif pt.is_nested(a.type):
            n = len(a) * a.type.list_size if pt.is_fixed_size_list(a.type) else \
                len(a.keys) if pt.is_map(a.type) else pc.sum(pc.list_value_length(a)).as_py() or 0
            size += 40 * n
            if size <= most:
                todo += [a.keys, a.items] if pt.is_map(a.type) else [a.flatten()]
        else:
            size += a.nbytes
            if "view" in str(a.type):
                size += pc.sum(pc.binary_length(a.cast(pa.large_binary()))).as_py() or 0
    return size > most


async def run(user, pid: str, catalog: str, sql: str, limit: int = 500):
    """(columns, rows) of a query over this lakehouse's Files, as the person."""
    t = await _arrow(user, pid, catalog, sql, limit, svc.MAX_RESULT)

    def rows():
        if _heavy(t, 6 * svc.MAX_RESULT):
            raise ValueError("it holds too much (select fewer rows, or parts of its lists)")
        return list(zip(*([_value(v) for v in c.to_pylist()] for c in t.columns))) if t.num_columns else []
    try:
        return list(t.column_names), await asyncio.to_thread(rows)
    except (ValueError, OverflowError, NotImplementedError) as e:
        raise ApiError(f"The result can't be shown: {e}") from None


def tidy(t):
    """A result as an Iceberg table takes it: column names, and types Iceberg doesn't have."""
    import pyarrow as pa
    import pyarrow.types as pt

    def typ(x):
        if pt.is_timestamp(x):
            return pa.timestamp("us", tz="UTC" if x.tz else None)
        if pt.is_uint8(x) or pt.is_uint16(x) or pt.is_int8(x) or pt.is_int16(x):
            return pa.int32()
        if pt.is_uint32(x):
            return pa.int64()
        if pt.is_uint64(x):
            return pa.decimal128(20, 0)
        if pt.is_null(x):
            return pa.string()
        if pt.is_dictionary(x):
            return typ(x.value_type)
        if pt.is_float16(x):
            return pa.float32()
        if pt.is_time32(x) or pt.is_time64(x):
            return pa.time64("us")
        if pt.is_struct(x):
            return pa.struct([pa.field(f.name, typ(f.type)) for f in x])
        if pt.is_list(x) or pt.is_large_list(x):
            return pa.list_(typ(x.value_type))
        if pt.is_interval(x) or pt.is_duration(x) or pt.is_fixed_size_list(x) or pt.is_union(x):
            raise ApiError(f"A column of type {x} can't be saved in a table: cast it (CAST(x AS VARCHAR)).")
        return x
    names = [lakefiles._col(n) for n in t.column_names]
    twice = sorted({n for n in names if names.count(n) > 1})
    if twice:
        raise ApiError(f"Two columns would be called {twice[0]}: give them different names (AS …).")
    try:
        cols = [c.cast(typ(c.type)) for c in t.columns]
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as e:
        raise ApiError(f"The result can't be saved in a table: {e}") from None
    return pa.Table.from_arrays(cols, schema=pa.schema([pa.field(n, c.type) for n, c in zip(names, cols)]))


async def save(user, pid: str, catalog: str, sql: str, schema: str, table: str, mode: str = "overwrite") -> int:
    """A query's result as a table of this lakehouse (as the person); its rows."""
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("You're a viewer in this workspace; ask an admin or contributor.")
    schema, table = schema.strip().lower(), table.strip().lower()
    if not lakefiles.IDENT.match(schema) or not lakefiles.IDENT.match(table):
        raise ApiError("Schema and table names: lowercase letters, digits and _.")
    if mode not in ("append", "overwrite"):
        raise ApiError("mode must be append or overwrite")
    t = await _arrow(user, pid, catalog, sql, SAVE_ROWS, MAX_SAVE)
    if t.num_rows >= SAVE_ROWS:
        raise ApiError(f"More than {SAVE_ROWS:,} rows: use a notebook or a pipeline for this.")
    t = await asyncio.to_thread(tidy, t)
    try:
        await asyncio.to_thread(lakefiles._load, user.token, catalog, schema, table, t, mode)
    except Exception as e:      # PyIceberg / catalog errors -> readable message
        raise ApiError(f"Saving the table failed: {e}") from e
    from . import openlineage
    for p in dict.fromkeys(paths(sql)):
        openlineage.record(catalog, schema, table, "files", f"{catalog}/Files/{p.strip('/')}", "studio", "SQL over Files", user.username, "studio")
    return t.num_rows


def paths(sql: str) -> list[str]:
    found: list[str] = []
    rewrite(sql, lambda p: (found.append(p), "s3://x")[1])
    return found


def example(path: str) -> str:
    """A first query for a file or folder."""
    q = "'Files/" + path.replace("'", "''")
    low = path.lower()
    if not path or path.endswith("/"):
        return f"SELECT *\nFROM read_csv({q}*.csv', header = true)\nLIMIT 100"
    if low.endswith((".csv", ".tsv", ".txt")):
        return f"SELECT *\nFROM read_csv({q}', header = true)\nLIMIT 100"
    if low.endswith(".xlsx"):
        return f"SELECT *\nFROM read_xlsx({q}')\nLIMIT 100"
    if low.endswith((".json", ".jsonl", ".ndjson")):
        return f"SELECT *\nFROM read_json({q}')\nLIMIT 100"
    return f"SELECT *\nFROM {q}'\nLIMIT 100"

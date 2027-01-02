"""Files read as tables (Load to table, AI on files), in a process of its own that lakefiles.py starts for it: a small file can take
gigabytes once it's read. Run as a program with a folder: job.json says which of its files and what to do with them, the answer comes as
answer.json and table.arrow. Only the readers, nothing of Studio's."""
import io
import json
import os
import re
import sys
import zipfile

MEMORY = 1_200_000_000                # bytes this process may hold (the files themselves aside)
CSV = (".csv", ".tsv", ".txt")
MOST_COLUMNS = 10_000


class Said(Exception):
    """What's wrong with a file, for the person."""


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
        with pcsv.open_csv(pa.BufferReader(data), parse_options=po) as head:
            types = {n: pa.string() for n in head.schema.names if _col(n) in text}
    return pcsv.read_csv(pa.BufferReader(data), parse_options=po,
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
    md = pq.read_metadata(pa.BufferReader(data))
    chunks = [md.row_group(g).column(c) for g in range(md.num_row_groups) for c in range(md.num_columns)]
    if sum(x.total_uncompressed_size for x in chunks) > UNPACKED or sum(x.num_values for x in chunks) * 4 > UNPACKED:
        raise Said(f"This file can't be loaded: {TOO_MUCH}.")
    schema = pq.read_schema(pa.BufferReader(data))
    texts = [f.name for f in schema if pa.types.is_string(f.type) or pa.types.is_binary(f.type) or pa.types.is_large_string(f.type)
             or pa.types.is_large_binary(f.type)]
    t, size = pq.read_table(pa.BufferReader(data), read_dictionary=texts), 0
    cols = []
    for f, col in zip(t.schema, t.columns):
        if pa.types.is_dictionary(f.type) and f.name in texts:
            for c in col.chunks:
                size += pc.sum(pc.take(pc.binary_length(c.dictionary), c.indices)).as_py() or 0
            if size > UNPACKED:
                raise Said(f"This file can't be loaded: {TOO_MUCH}.")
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
        t = pjson.read_json(pa.BufferReader(data))
    elif low.endswith(CSV):
        t = _read_csv(data, name, text)
    elif low.endswith(".xlsx"):
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as z:
                if sum(i.file_size for i in z.infolist()) > UNPACKED or any(i.file_size > UNPACKED // 4 for i in z.infolist() if "sharedStrings" in i.filename):
                    raise ValueError(TOO_MUCH)
            t = excel_table(io.BytesIO(data))
        except MemoryError:
            raise
        except Exception as e:                             # noqa: BLE001 — not a workbook it can read
            raise Said(f"{name.rsplit('/', 1)[-1]} can't be read as an Excel workbook: {e}") from e
    else:
        raise Said("Load to table supports .csv, .tsv, .json/.jsonl, .parquet and .xlsx (Excel)")
    # Iceberg-friendly column names; nanosecond timestamps -> microseconds
    cols, fields = [], []
    for f, col in zip(t.schema, t.columns):
        n = _col(f.name)
        if pa.types.is_timestamp(f.type) and f.type.unit == "ns":
            col = col.cast(pa.timestamp("us", tz=f.type.tz))
        cols.append(col)
        fields.append(pa.field(n, col.type))
    return pa.Table.from_arrays(cols, schema=pa.schema(fields))


def work(folder: str) -> dict:
    """job.json: {files: [[file in the folder, its name]], text: [columns], padded} -> {padded: [columns]}, or {} with table.arrow;
    {problem, unreadable: (the reader's own words)}"""
    import pyarrow as pa
    with open(os.path.join(folder, "job.json")) as f:
        job = json.load(f)
    parts, padded, name = [], set(), ""
    try:
        for file, name in job["files"]:
            data = pa.memory_map(os.path.join(folder, file)).read_buffer()
            if job.get("padded"):
                padded |= _padded(data, name)
            else:
                parts.append(_to_arrow(data, name, set(job.get("text") or ())))
        if job.get("padded"):
            return {"padded": sorted(padded)}
        name = "" if len(parts) > 1 else name
        t = parts[0] if len(parts) == 1 else pa.concat_tables(parts, promote_options="permissive")
        if t.nbytes > UNPACKED:
            raise Said(f"This can't be loaded: {TOO_MUCH}.")
        if t.num_columns > MOST_COLUMNS:
            raise Said(f"This can't be loaded: it has {t.num_columns:,} columns, and a table gets at most {MOST_COLUMNS:,} here.")
        with pa.OSFile(os.path.join(folder, "table.arrow"), "wb") as out, pa.ipc.new_stream(out, t.schema) as w:      # (a stream's dictionaries may differ)
            w.write_table(t)
        return {}
    except Said as e:
        return {"problem": str(e)}
    except (pa.ArrowInvalid, pa.ArrowTypeError, pa.ArrowNotImplementedError) as e:
        return {"problem": str(e), "unreadable": name or "-"}
    except MemoryError:
        raise
    except UnicodeDecodeError:
        return {"problem": "its text isn't UTF-8 (save it as UTF-8 first)", "unreadable": name or "-"}
    except Exception as e:                                 # noqa: BLE001 — (said, or it would pass for too large)
        return {"problem": f"{type(e).__name__}: {str(e)[:300]}", "unreadable": name or "-"}


if __name__ == "__main__":
    import resource
    resource.setrlimit(resource.RLIMIT_DATA, (MEMORY, MEMORY))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    try:                                                   # (if the container's memory runs out: this one, not Studio)
        with open("/proc/self/oom_score_adj", "w") as f:
            f.write("1000")
    except OSError:
        pass
    try:
        said = work(sys.argv[1])
    except MemoryError:
        sys.exit(3)
    with open(os.path.join(sys.argv[1], "answer.json"), "w") as f:
        json.dump(said, f)

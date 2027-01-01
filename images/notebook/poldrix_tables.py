# SPDX-License-Identifier: AGPL-3.0-only
"""Writing rows to Iceberg tables without Spark: what the pipelines' copy steps and a notebook's lh.write_table share.

Arrow tables in, one commit out: names and types made fit for Iceberg (normalize), small batches put together into
files of a sensible size (coalesce), values cast to an existing table's types (fit)."""


def normalize(t):
    """Iceberg-friendly arrow table: lowercase names, us timestamps, decimals kept. A column without a
    value keeps no type: fit gives it the table's. Decimals guessed from the rows get one precision for every batch;
    declared ones (a database's types, dbtypes.apply) stay as declared."""
    import re
    import pyarrow as pa
    declared = bool(t.schema.metadata and t.schema.metadata.get(b"poldrix.declared"))
    cols, fields = [], []
    for f, col in zip(t.schema, t.columns):
        n = re.sub(r"[^a-z0-9_]+", "_", f.name.strip().lower()).strip("_") or "col"
        typ = f.type
        if pa.types.is_timestamp(typ) and typ.unit == "ns":
            typ = pa.timestamp("us", tz=typ.tz and "UTC")
            try:
                col = col.cast(typ)
            except pa.ArrowInvalid:                 # sub-microsecond digits: truncate
                col = col.cast(typ, safe=False)
        elif pa.types.is_timestamp(typ) and typ.tz not in (None, "UTC"):      # (an offset: the same moment in UTC)
            typ = pa.timestamp("us", tz="UTC")
            col = col.cast(typ)
        elif pa.types.is_decimal(typ) and not declared:     # batch-independent precision, so appends line up
            typ = pa.decimal128(38, 10)
            col = col.cast(typ)
        elif pa.types.is_time(typ) or pa.types.is_duration(typ):
            col, typ = col.cast(pa.string()), pa.string()
        cols.append(col)
        fields.append(pa.field(n, typ))
    return pa.Table.from_arrays(cols, schema=pa.schema(fields))


def coalesce(batches, target_bytes=256 * 1024 * 1024):
    """Group small arrow tables into ~target_bytes chunks (one data file each)."""
    import pyarrow as pa
    buf, size = [], 0
    for b in batches:
        buf.append(b)
        size += b.nbytes
        if size >= target_bytes:
            yield pa.concat_tables(buf, promote_options="permissive")
            buf, size = [], 0
    if buf:
        yield pa.concat_tables(buf, promote_options="permissive")


def fit(t, types: dict | None, texts: set):
    """Columns without a value as the table's type (a new table: text, noted in `texts`); a later batch's
    values of such a column become text too. Into an existing table, a column whose type differs from the table's
    (an int into a table made with bigint, decimal(18,2) into decimal(38,10)) is cast to the table's."""
    import pyarrow as pa
    cols, fields = [], []
    for f, col in zip(t.schema, t.columns):
        typ = f.type
        if pa.types.is_null(typ):
            typ = (types or {}).get(f.name) or pa.string()
            if types is None:
                texts.add(f.name)
            col = pa.chunked_array([pa.nulls(t.num_rows, typ)], type=typ)
        elif f.name in texts and not pa.types.is_string(typ):
            col, typ = col.cast(pa.string()), pa.string()
        elif types and f.name in types and types[f.name] != typ:
            try:
                col, typ = col.cast(types[f.name]), types[f.name]
            except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError):
                pass                                # (left as it is: the write says what doesn't fit)
        cols.append(col)
        fields.append(pa.field(f.name, typ))
    return pa.Table.from_arrays(cols, schema=pa.schema(fields))


def write_batches(lh, schema, table, batches, overwrite=True, add_columns=False):
    """Write a stream of arrow tables to an Iceberg table in ONE commit (a single transaction). add_columns: an existing
    table gets the columns it doesn't have yet, in that same commit (none is ever removed)."""
    import pyarrow as pa
    from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError, TableAlreadyExistsError
    cat = lh.catalog
    if (schema,) not in cat.list_namespaces():
        try:
            cat.create_namespace(schema)
        except NamespaceAlreadyExistsError:          # (another step made it just now)
            pass
    it, tx, n, types, texts = None, None, 0, None, set()
    for b in coalesce(normalize(x) for x in batches):
        if tx is None:
            try:
                it = cat.load_table((schema, table))
                types = {f.name: f.type for f in it.schema().as_arrow()}
            except NoSuchTableError:
                b = fit(b, None, texts)
                try:
                    it = cat.create_table((schema, table), schema=b.schema)
                    overwrite = False
                except TableAlreadyExistsError:
                    it = cat.load_table((schema, table))
                types = {f.name: f.type for f in it.schema().as_arrow()}
            b = fit(b, types, texts)
            tx = it.transaction()
            new = [f for f in b.schema if f.name not in types]
            if add_columns and new:
                with tx.update_schema() as change:
                    change.union_by_name(pa.schema(new))
                types.update({f.name: f.type for f in new})
            if overwrite:
                tx.overwrite(b)
            else:
                tx.append(b)
        else:
            b = fit(b, types, texts)
            tx.append(b)
        n += b.num_rows
    if tx is not None:
        tx.commit_transaction()
    elif overwrite:                              # empty result: empty the table if it exists
        try:
            cat.load_table((schema, table)).delete()
        except NoSuchTableError:
            pass
    return n


ROWS = 100_000             # rows per batch read from a DuckDB query


def batches_of(data):
    """(a function giving the data's arrow tables, whether it can be called again) for what lh.write_table takes:
    pandas, polars, pyarrow (Table, RecordBatch, RecordBatchReader), a DuckDB query, or a list of dicts."""
    import pyarrow as pa
    if isinstance(data, pa.Table):
        return lambda: iter([data]), True
    if isinstance(data, pa.RecordBatch):
        return lambda: iter([pa.Table.from_batches([data])]), True
    if isinstance(data, pa.RecordBatchReader):
        return lambda: _read(data), False
    kind = type(data).__module__.split(".")[0]
    if kind in ("duckdb", "_duckdb") and hasattr(data, "to_arrow_reader"):        # (read in batches: larger than memory is fine)
        return lambda: _read(data.to_arrow_reader(ROWS)), True
    if kind == "pyspark":
        raise TypeError("a Spark DataFrame: df.writeTo('<lakehouse>.<schema>.<table>').createOrReplace() writes it")
    if kind == "pandas" and hasattr(data, "columns"):
        t = pa.Table.from_pandas(data, preserve_index=False).replace_schema_metadata(None)
        return lambda: iter([t]), True
    if kind == "polars" and hasattr(data, "collect") and not hasattr(data, "to_arrow"):        # (a LazyFrame)
        data = data.collect()
    if kind == "polars" and hasattr(data, "to_arrow"):
        t = data.to_arrow()
        return lambda: iter([t]), True
    if isinstance(data, (list, tuple)) and data and all(isinstance(x, dict) for x in data):
        names = list(dict.fromkeys(k for x in data for k in x))
        t = pa.table({n: pa.array([x.get(n) for x in data]) for n in names})
        return lambda: iter([t]), True
    raise TypeError(f"{type(data).__module__}.{type(data).__name__}: write_table takes a pandas or polars DataFrame, a "
                    "pyarrow table or reader, a DuckDB query, or a list of dicts")


def _read(reader):
    """A reader's batches as tables; one without rows gives its columns once, so the table is made all the same."""
    import pyarrow as pa
    some = False
    for b in reader:
        some = True
        yield pa.Table.from_batches([b])
    if not some:
        yield reader.schema.empty_table()


def checked(batches, known: set | None, where: str):
    """The batches, with an answer in plain words for names that can't be written: two columns that become one name, or
    (known: an existing table's columns, for an append) columns the table doesn't have."""
    for t in batches:
        names = [c.name for c in normalize(t.slice(0, 0)).schema]
        twice = sorted({n for n in names if names.count(n) > 1})
        if twice:
            raise ValueError(f"{where}: two columns would both be named {', '.join(twice)}: rename one")
        extra = sorted(set(names) - known) if known is not None else []
        if extra:
            raise ValueError(f"{where} has no column {', '.join(extra)}: leave it out, or write with mode='overwrite' to add it")
        yield t

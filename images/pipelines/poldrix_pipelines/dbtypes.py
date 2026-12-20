"""Arrow types for a database query's columns, from what the database declares rather than from the rows.

Guessing from the rows (pa.Table.from_pylist) turns a column that is empty in the first batch into text, and gives
decimals a precision that depends on the batch. With the declared types a SQL Server int stays an int, decimal(18,2)
stays decimal(18,2) and an all-NULL column keeps its type. Types we can't tell (MySQL blobs, ...) are left to the
guess; SQL Server's spatial and CLR types are read as something a table can hold (mssql_readable). Kept free of heavy imports so the Studio unit tests can load it."""
import re

import pyarrow as pa

SMALL_INT = pa.int32()                    # Iceberg has no 8/16-bit integers


def mssql(type_name: str) -> pa.DataType | None:
    """A SQL Server type as sys.dm_exec_describe_first_result_set names it ('decimal(18,2)', 'nvarchar(50)', ...)."""
    t = (type_name or "").strip().lower()
    m = re.match(r"[a-z0-9_]+", t)
    if not m:
        return None
    base, args = m.group(0), [int(x) for x in re.findall(r"\d+", t[m.end():])]
    if base == "bit":
        return pa.bool_()
    if base in ("tinyint", "smallint", "int"):
        return SMALL_INT if base != "int" else pa.int32()
    if base == "bigint":
        return pa.int64()
    if base in ("decimal", "numeric"):
        p, s = (args + [18, 0])[:2] if args else (18, 0)
        return pa.decimal128(min(p, 38), s)
    if base == "money":
        return pa.decimal128(19, 4)
    if base == "smallmoney":
        return pa.decimal128(10, 4)
    if base == "real" or (base == "float" and args and args[0] <= 24):
        return pa.float32()
    if base == "float":
        return pa.float64()
    if base == "date":
        return pa.date32()
    if base in ("datetime", "datetime2", "smalldatetime"):
        return pa.timestamp("us")
    if base == "datetimeoffset":
        return pa.timestamp("us", tz="UTC")
    if base in ("char", "varchar", "nchar", "nvarchar", "text", "ntext", "uniqueidentifier", "xml", "sysname", "time"):
        return pa.string()
    if base in ("binary", "varbinary", "image", "rowversion", "timestamp"):
        return pa.binary()
    return None


PG = {16: pa.bool_(), 20: pa.int64(), 21: SMALL_INT, 23: pa.int32(), 26: pa.int64(), 700: pa.float32(), 701: pa.float64(),
      25: pa.string(), 1042: pa.string(), 1043: pa.string(), 19: pa.string(), 1082: pa.date32(), 1114: pa.timestamp("us"),
      1184: pa.timestamp("us", tz="UTC"), 1083: pa.string(), 2950: pa.string(), 114: pa.string(), 3802: pa.string(), 17: pa.binary()}


def postgres(type_code: int, precision: int | None = None, scale: int | None = None) -> pa.DataType | None:
    """A Postgres column from psycopg's cursor.description (type OID, and precision/scale for numeric)."""
    if type_code == 1700:                                   # numeric: only when it has a declared precision
        return pa.decimal128(precision, scale or 0) if precision and precision <= 38 else None
    return PG.get(type_code)


MY = {1: SMALL_INT, 2: SMALL_INT, 9: pa.int32(), 3: pa.int64(), 8: pa.int64(), 13: SMALL_INT, 4: pa.float32(), 5: pa.float64(),
      10: pa.date32(), 12: pa.timestamp("us"), 7: pa.timestamp("us"), 11: pa.string(), 15: pa.string(), 253: pa.string(), 254: pa.string()}


def mysql(type_code: int) -> pa.DataType | None:
    """A MySQL/MariaDB column from pymysql's cursor.description (FIELD_TYPE). INT is 64-bit here: it may be unsigned.
    Decimals and blobs are left to the guess (pymysql doesn't say their precision or whether a blob is text)."""
    return MY.get(type_code)


def apply(t: pa.Table, declared: dict[str, pa.DataType]) -> pa.Table:
    """The batch with its columns in their declared types: an all-NULL column gets its type, values are cast
    (a value that doesn't fit keeps the guessed type, so nothing is lost)."""
    if not declared:
        return t
    cols, fields = [], []
    for f, col in zip(t.schema, t.columns):
        typ = declared.get(f.name)
        if typ is not None and f.type != typ:
            if pa.types.is_null(f.type):
                col = pa.chunked_array([pa.nulls(t.num_rows, typ)], type=typ)
            else:
                try:
                    col = col.cast(typ)
                except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError):
                    typ = f.type
            f = pa.field(f.name, typ)
        cols.append(col)
        fields.append(f)
    return pa.Table.from_arrays(cols, schema=pa.schema(fields, metadata={b"poldrix.declared": b"1"}))


SPATIAL = {"geography": ("Lat", "Long", "latitude", "longitude"), "geometry": ("STX", "STY", "x", "y")}


def mssql_readable(sql: str, types: dict[str, str]) -> tuple[str, list[str]]:
    """A SQL Server query whose columns a lakehouse table can hold, and notes on what was changed. geography/geometry
    arrive as SQL Server's own bytes, of no use in a table: a point becomes <col>_latitude/<col>_longitude (geometry
    <col>_x/<col>_y); other shapes give NULL there (a query with <col>.STAsText() copies them as text).
    hierarchyid becomes its path ('/1/3/'), sql_variant text. Other queries are left as they are."""
    def base(t):
        return re.match(r"[a-z_]*", (t or "").strip().lower()).group(0)
    if not types or not any(base(t) in SPATIAL or base(t) in ("hierarchyid", "sql_variant") for t in types.values()) or not all(types):
        return sql, []
    parts, notes = [], []
    for n, t in types.items():
        q, b = "[" + n.replace("]", "]]") + "]", base(t)
        name = lambda suffix: "[" + (n + "_" + suffix).replace("]", "]]") + "]"        # noqa: E731
        if b in SPATIAL:
            a, o, sa, so = SPATIAL[b]
            parts += [f"_src.{q}.{a} AS {name(sa)}", f"_src.{q}.{o} AS {name(so)}"]
            notes.append(f"{n} ({b}): points as {n}_{sa}/{n}_{so}; other shapes are left out (a query with {n}.STAsText() copies them as text)")
        elif b == "hierarchyid":
            parts.append(f"_src.{q}.ToString() AS {q}")
            notes.append(f"{n} (hierarchyid): as its path, e.g. /1/3/")
        elif b == "sql_variant":
            parts.append(f"CAST(_src.{q} AS nvarchar(4000)) AS {q}")
            notes.append(f"{n} (sql_variant): as text")
        else:
            parts.append(f"_src.{q}")
    return f"SELECT {', '.join(parts)} FROM ({sql.strip().rstrip(';')}\n) AS _src", notes

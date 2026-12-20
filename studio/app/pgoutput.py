"""Decoding pgoutput (Postgres logical replication) messages: which rows changed. The same decoder as the mirror's
(images/pipelines/poldrix_pipelines/cdc.py: decode); Studio uses it for SQL databases, whose slots it keeps (sqldb.changes)."""
import struct


def decode(messages, relations: dict):
    """yields ("row", (schema, table), {column: text}) | ("truncate", (schema, table), None) | ("commit", lsn as int, None)."""
    for b in messages:
        kind = b[:1]
        if kind == b"R":
            oid = struct.unpack(">I", b[1:5])[0]
            schema, i = _str(b, 5)
            name, i = _str(b, i)
            n = struct.unpack(">H", b[i + 1:i + 3])[0]
            i += 3
            cols = []
            for _ in range(n):
                i += 1
                col, i = _str(b, i)
                i += 8
                cols.append(col)
            relations[oid] = ((schema, name), cols)
        elif kind in (b"I", b"U", b"D"):
            table, cols = relations[struct.unpack(">I", b[1:5])[0]]
            i = 5
            while i < len(b):
                part = b[i:i + 1]
                vals, i = _tuple(b, i + 1)
                yield "row", table, {c: v for c, v in zip(cols, vals) if v is not None}
                if part == b"N":
                    break
        elif kind == b"T":
            n = struct.unpack(">I", b[1:5])[0]
            for k in range(n):
                oid = struct.unpack(">I", b[6 + 4 * k:10 + 4 * k])[0]
                if oid in relations:
                    yield "truncate", relations[oid][0], None
        elif kind == b"C":
            yield "commit", struct.unpack(">Q", b[10:18])[0], None


def _str(b, i):
    j = b.index(b"\0", i)
    return b[i:j].decode(), j + 1


def _tuple(b, i):
    n = struct.unpack(">H", b[i:i + 2])[0]
    i += 2
    out = []
    for _ in range(n):
        k = b[i:i + 1]
        i += 1
        if k in (b"t", b"b"):
            ln = struct.unpack(">I", b[i:i + 4])[0]
            out.append(b[i + 4:i + 4 + ln].decode(errors="replace"))
            i += 4 + ln
        else:
            out.append(None)
    return out, i


def lsn(n: int) -> str:
    return f"{n >> 32:X}/{n & 0xFFFFFFFF:X}"

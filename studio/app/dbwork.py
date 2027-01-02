"""The process dbapart.py keeps for people's SQL on the eventhouse and SQL databases: run as a program, with a limit on its memory and
nothing of Studio's in its environment. It reads a result row by row and keeps only as much as is asked for."""
import os
import pickle
import re
import struct
import sys

_READS = re.compile(r"\s*(select|show|describe|explain|values|table)\b", re.I)


def plain(sql: str) -> bool:
    """One statement that only reads on the eventhouse (where a function can't write): a long result of it may be cut short."""
    return bool(_READS.match(sql)) and ";" not in sql.rstrip().rstrip(";")


def answer(job: dict) -> dict:
    """job: {connect, before: [statements first], sql, limit, most (bytes), commit, cut (may a long result be cut short by hanging up? then nothing it did
    is kept)}
    -> {cols, rows} of the first statement with an answer, {problem}, {large} or {login}."""
    import psycopg
    from app.dbread import weight
    from psycopg import pq
    from psycopg.adapt import Transformer
    try:
        c = psycopg.connect(**job["connect"])
    except psycopg.Error as e:
        return {"login": str(e)}
    try:
        for s in job["before"]:
            c.execute(s)
        pg, cols, rows, size, first, done = c.pgconn, None, [], 0, True, ""
        tx = Transformer(c)
        if b"\0" in (sql := job["sql"].encode()):
            return {"problem": "SQL can't hold a NUL character."}
        pg.send_query(sql)
        pg.set_single_row_mode()                           # (the whole text's statements)
        bad = None
        while (res := pg.get_result()) is not None:
            if res.status in (pq.ExecStatus.SINGLE_TUPLE, pq.ExecStatus.TUPLES_OK):
                if cols is None and first:
                    cols = [(res.fname(i) or b"").decode("utf-8", "replace") for i in range(res.nfields)]
                    tx.set_pgresult(res)
                elif first and res.ntuples:
                    tx.set_pgresult(res, set_loaders=False)
                if first and res.ntuples and len(rows) < job["limit"]:
                    row = tx.load_row(0, tuple)
                    size += weight(row)
                    if size > job["most"]:
                        return {"large": True}
                    rows.append(row)
                if res.status == pq.ExecStatus.TUPLES_OK:
                    first, done = False, done or (res.command_status or b"").decode()
                elif job["cut"] and len(rows) >= job["limit"]:
                    return {"cols": cols, "rows": rows}    # (closing ends it)
            elif res.status in (pq.ExecStatus.COMMAND_OK, pq.ExecStatus.EMPTY_QUERY):
                first, done = False, done or (res.command_status or b"").decode()
            elif res.status in (pq.ExecStatus.COPY_IN, pq.ExecStatus.COPY_OUT, pq.ExecStatus.COPY_BOTH):
                return {"problem": "COPY from or to the client isn't possible here."}
            else:
                bad = bad or psycopg.errors.error_from_result(res)
        if bad:
            if not bad.sqlstate and "memory" in str(bad):
                return {"large": True}
            return {"problem": str(bad), "code": bad.sqlstate}
        if job["commit"]:
            c.commit()
        return {"cols": cols or [], "rows": rows, "done": done}
    except psycopg.Error as e:
        if not e.sqlstate and ("out of memory" in str(e) or "allocate memory" in str(e)):    # (this process's)
            return {"large": True}
        return {"problem": str(e), "code": e.sqlstate}
    finally:
        c.close()


def connection(job: dict) -> dict:
    from app import dbread
    try:
        return dbread.read(job)
    except dbread.Said as e:
        return {"large": True} if "allocate memory" in str(e) or "out of memory for query" in str(e) else {"problem": str(e)}


DOES = {"sql": answer, "connection": connection}


def _serve(memory: int):
    import resource
    resource.setrlimit(resource.RLIMIT_AS, (memory, memory))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    try:                                                   # (if the container's memory runs out: this one, not Studio)
        with open("/proc/self/oom_score_adj", "w") as f:
            f.write("1000")
    except OSError:
        pass
    sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    came, out = sys.stdin.buffer, os.fdopen(os.dup(1), "wb")
    os.dup2(2, 1)
    import psycopg                                         # noqa: F401 — (before the first query waits for it)
    out.write(b"here")
    out.flush()
    while len(head := came.read(8)) == 8:
        try:
            what, job = pickle.loads(came.read(struct.unpack(">Q", head)[0]))                 # noqa: S301 — (from Studio)
            said = pickle.dumps(DOES[what](job))
        except MemoryError:                                # (what it holds goes with it)
            return
        except Exception as e:                             # noqa: BLE001
            said = pickle.dumps({"problem": f"{type(e).__name__}: {str(e)[:300]}"})
        out.write(struct.pack(">Q", len(said)) + said)
        out.flush()
        del said


if __name__ == "__main__":
    _serve(int(sys.argv[1]))                                # (bytes of address space: boxes.memory)

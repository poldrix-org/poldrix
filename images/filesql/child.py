"""One query over lakehouse Files: its own process and user (runner.py). The request is the first line on
stdin; the answer goes out as frames on the original stdout (kind, length, data): A = Arrow IPC stream
bytes, E = an error, Z = the end. What the query may reach is in three layers: the network (none but
the S3 gateway's port, relay.py), the credentials (the person's, reading these Files only) and DuckDB's own settings."""
import os
import resource
import struct
import sys

CHUNK = 1 << 20


def memory_mb(limit="/sys/fs/cgroup/memory.max", slots=None) -> int:
    """What one query may use: its share of the container's memory, beside ~200 MB for the runner and Python."""
    try:
        with open(limit) as f:
            total = int(f.read()) >> 20
    except (OSError, ValueError):                        # ("max": no limit)
        total = 2048
    return max(512, (total - 200) // (slots or int(os.environ.get("SQL_SLOTS", "2"))) - 24)


def connect(req):
    import duckdb
    c = duckdb.connect(":memory:", config={"extension_directory": "/opt/sql/ext", "autoinstall_known_extensions": False, "autoload_known_extensions": False})
    for e in ("httpfs", "icu", "excel"):
        c.execute(f"load {e}")

    def q(v):
        return "'" + str(v).replace("'", "''") + "'"
    s = req["s3"]
    c.execute(f"create secret poldrix (type s3, key_id {q(s['key'])}, secret {q(s['secret'])}, session_token {q(s['token'])}, region 'us-east-1', "
              f"endpoint {q(s['endpoint'])}, use_ssl false, url_style 'path', scope {q(s['scope'])})")
    for k, v in (("TimeZone", "'UTC'"), ("threads", "2"), ("memory_limit", f"'{memory_mb()}MB'"), ("temp_directory", "''"), ("http_timeout", "30"),
                 ("preserve_insertion_order", "true"), ("allowed_directories", "[" + ", ".join(q(d) for d in req["allowed"]) + "]"),
                 ("enable_external_access", "false"), ("allow_community_extensions", "false"), ("lock_configuration", "true")):
        c.execute(f"set {k} = {v}")
    return c


def main():
    timeout = int(sys.argv[1])
    for what, n in ((resource.RLIMIT_CPU, timeout * 2 + 10), (resource.RLIMIT_FSIZE, 0), (resource.RLIMIT_NPROC, 64),
                    (resource.RLIMIT_NOFILE, 256), (resource.RLIMIT_CORE, 0)):
        resource.setrlimit(what, (n, n))
    try:                                                 # out of memory: this process, not the runner
        with open("/proc/self/oom_score_adj", "w") as f:
            f.write("1000")
    except OSError:
        pass
    import json
    say, hear = os.fdopen(os.dup(1), "wb"), os.fdopen(os.dup(0), "rb")
    null = os.open(os.devnull, os.O_RDWR)
    for fd in (0, 1, 2):
        os.dup2(null, fd)
    req = json.loads(hear.readline())

    def frame(kind: bytes, data: bytes):
        say.write(kind + struct.pack(">I", len(data)) + data)
        say.flush()

    class Out:
        closed = False

        def write(self, b):
            b = bytes(b)
            for i in range(0, len(b), CHUNK):
                frame(b"A", b[i:i + CHUNK])
            return len(b)

        def flush(self):
            pass

        def writable(self):
            return True

        def close(self):
            pass
    import duckdb
    try:
        import pyarrow as pa
        c = connect(req)
        st = c.extract_statements(req["sql"])
        if len(st) != 1 or st[0].type != duckdb.StatementType.SELECT:
            raise ValueError("One SELECT (or WITH, FROM, DESCRIBE, SUMMARIZE) at a time: files are only read here.")
        limit, sent = int(req["limit"]), 0
        with c.execute(st[0]).to_arrow_reader(min(limit, 10_000)) as r, pa.ipc.new_stream(Out(), r.schema) as w:
            for batch in r:
                batch = batch.slice(0, limit - sent)
                w.write_batch(batch)
                sent += batch.num_rows
                if sent >= limit:
                    break
        frame(b"Z", b"{}")
    except BaseException as e:                           # noqa: BLE001 — whatever it is, say so
        text = "Out of memory (900 MB per query): filter earlier, or use fewer columns." if isinstance(e, (MemoryError, duckdb.OutOfMemoryException)) else str(e) or type(e).__name__
        frame(b"E", json.dumps({"error": text[:3000]}).encode())
    os._exit(0)


if __name__ == "__main__":
    main()

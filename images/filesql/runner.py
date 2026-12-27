"""Runs SQL over lakehouse Files for Studio: one process per query, over a Unix socket.

Studio sends one line: {"sql", "limit", "timeout", "max_bytes", "s3", "allowed"}, and gets child.py's frames.
Each query has a user of its own for its time (uid 2000 and up); when it ends every process of it is killed."""
import asyncio
import json
import os
import signal
import socket
import struct
import sys
import time

sys.path.insert(0, "/opt/sql")
import relay  # noqa: E402

DIR, SOCK = "/run/poldrix-sql", "/run/poldrix-sql/runner.sock"
SLOTS, FIRST_UID, MAX_LINE, MAX_FRAME = int(os.environ.get("SQL_SLOTS", "2")), 2000, 1 << 20, 2 << 20
ENV = {"PATH": "/usr/local/bin:/usr/bin:/bin", "LANG": "C.UTF-8", "HOME": "/nonexistent", "PYTHONDONTWRITEBYTECODE": "1", "OMP_NUM_THREADS": "2", "SQL_SLOTS": os.environ.get("SQL_SLOTS", "2")}


def kill_all(uid: int):
    """Every process of a uid, until there are none."""
    for _ in range(50):
        found = False
        for p in os.listdir("/proc"):
            if not p.isdigit():
                continue
            try:
                with open(f"/proc/{p}/status") as f:
                    st = f.read()
                if int(next(x for x in st.splitlines() if x.startswith("Uid:")).split()[1]) == uid and "\nState:\tZ" not in st:
                    found = True
                    os.kill(int(p), signal.SIGKILL)
            except (OSError, StopIteration, ValueError):
                continue
        if not found:
            return
        time.sleep(0.02)
    raise RuntimeError(f"processes of {uid} are left")


async def call(reader, writer, free: asyncio.Queue):
    uid, p, jobs = None, None, []

    async def out(kind: bytes, data):
        data = data if isinstance(data, bytes) else json.dumps(data).encode()
        writer.write(kind + struct.pack(">I", len(data)) + data)
        await writer.drain()
    try:
        line = await asyncio.wait_for(reader.readline(), 10)
        req = json.loads(line)
        if req.get("ping"):
            return await out(b"Z", {"ok": True})
        timeout, cap = max(1, min(int(req["timeout"]), 300)), int(req["max_bytes"])
        try:
            uid = await asyncio.wait_for(free.get(), 20)
        except asyncio.TimeoutError:
            return await out(b"E", {"error": "Too many queries over Files are running: try again in a moment."})
        p = await asyncio.create_subprocess_exec(
            sys.executable, "-I", "/opt/sql/child.py", str(timeout), stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
            cwd="/", env=ENV, user=uid, group=uid, extra_groups=[], start_new_session=True, limit=4 << 20)
        p.stdin.write(line)
        await p.stdin.drain()

        async def talk():
            total = 0
            while True:
                try:
                    head = await p.stdout.readexactly(5)
                    kind, n = head[:1], struct.unpack(">I", head[1:])[0]
                    if kind not in (b"A", b"E", b"Z") or n > MAX_FRAME:
                        raise ValueError(kind)
                    data = await p.stdout.readexactly(n)
                except asyncio.IncompleteReadError:
                    code = await p.wait()
                    return {"error": "Out of memory." if code == -9 else "It used too much processor time." if code == -signal.SIGXCPU
                            else f"The query's process ended unexpectedly ({code})."}
                total += n
                if total > cap:
                    return {"error": f"The result is too large (over {cap // (1 << 20)} MB): select fewer columns or rows."}
                await out(kind, data)
                if kind != b"A":
                    return None
        # (Studio gives nothing more: if its side closes, the query is of no use any more)
        talking, gone = asyncio.ensure_future(talk()), asyncio.ensure_future(reader.read(1))
        jobs = [talking, gone]
        await asyncio.wait(jobs, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        if talking.done():
            err = talking.result()
        elif gone.done():
            err = None
        else:
            talking.cancel()
            err = {"error": f"It took longer than {timeout} seconds."}
        if err is not None:
            await out(b"E", err)
    except (ConnectionError, ValueError, KeyError, OSError, asyncio.TimeoutError) as e:
        print("filesql:", repr(e)[:300], flush=True)
        try:
            await out(b"E", {"error": "The query couldn't be run."})
        except OSError:
            pass
    finally:
        for j in jobs:
            j.cancel()
        if uid is not None:
            try:
                await asyncio.to_thread(kill_all, uid)
                if p is not None:
                    await p.wait()
            except BaseException as e:                   # noqa: BLE001 — a place that isn't clean isn't given out: start anew
                print("filesql: couldn't clean up", repr(e), flush=True)
                os._exit(1)
            free.put_nowait(uid)
        writer.close()


async def main():
    os.chmod(DIR, 0o700)
    if os.path.exists(SOCK):
        os.unlink(SOCK)
    free: asyncio.Queue = asyncio.Queue()
    for k in range(SLOTS):
        free.put_nowait(FIRST_UID + k)
    server = await asyncio.start_unix_server(lambda r, w: call(r, w, free), SOCK, limit=MAX_LINE)
    os.chmod(SOCK, 0o600)
    s3 = await asyncio.start_server(lambda r, w: relay.splice(r, w, lambda: asyncio.open_unix_connection(relay.SOCK)), "127.0.0.1", relay.PORT)
    print("filesql: ready", flush=True)
    async with server, s3:
        await server.serve_forever()


if __name__ == "__main__":
    if sys.argv[1:] == ["check"]:
        s = socket.socket(socket.AF_UNIX)
        s.settimeout(5)
        s.connect(SOCK)
        s.sendall(b'{"ping": true}\n')
        sys.exit(0 if b"ok" in s.recv(100) else 1)
    asyncio.run(main())

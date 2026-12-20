"""Runs user data functions for Studio, one process per call, over a Unix socket.

Studio sends {"source", "function", "args", "context", "timeout", "connections"} as a line and then answers the call's
queries ({"sql", "lakehouse"} lines) until {"result" | "error", "log"} ends it. The code never gets a token
and the container has no network: everything it does goes through Studio's answers.

Each call gets a user of its own for its time (uid 2000 and up), a directory of its own, limits (child.py),
and when it ends every process of that user is killed and the directory removed."""
import asyncio
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time

DIR, SOCK = "/run/poldrix-fn", "/run/poldrix-fn/runner.sock"
SLOTS, FIRST_UID, MAX_LINE = int(os.environ.get("FN_SLOTS", "3")), 2000, 16 * 1024 * 1024
ENV = {"PATH": "/usr/local/bin:/usr/bin:/bin", "LANG": "C.UTF-8", "TZ": os.environ.get("TZ") or "UTC", "PYTHONDONTWRITEBYTECODE": "1",
       "OPENBLAS_NUM_THREADS": "1", "OMP_NUM_THREADS": "1"}


def kill_all(uid: int):
    """Every process of a uid, until there are none (a fork may be under way)."""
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



def relayed(m: dict) -> dict:
    """What a function asks, as passed on to Studio: a query on a lakehouse, or a statement on a database connection with
    its values (Studio checks the connection is one the workspace lets functions use)."""
    out = {"sql": str(m["sql"]), "lakehouse": str(m.get("lakehouse") or "")}
    if m.get("connection"):
        out["connection"] = str(m["connection"])[:200]
        p = m.get("params")
        if isinstance(p, list):
            out["params"] = p
    return out

async def call(reader, writer, free: asyncio.Queue):
    uid, d, p = None, None, None

    async def out(x: dict):
        writer.write(json.dumps(x).encode() + b"\n")
        await writer.drain()
    try:
        req = json.loads(await reader.readline())
        if req.get("ping"):
            return await out({"ok": True})
        timeout = max(1, min(int(req.get("timeout") or 60), 300))
        try:
            uid = await asyncio.wait_for(free.get(), 20)
        except asyncio.TimeoutError:
            return await out({"error": "Too many functions are running: try again in a moment.", "log": "", "busy": True})
        t0 = time.monotonic()
        d = f"/tmp/fn-{uid}"
        os.mkdir(d, 0o700)
        os.chown(d, uid, uid)
        p = await asyncio.create_subprocess_exec(
            sys.executable, "-I", "/opt/fn/child.py", str(timeout), stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
            cwd="/", env={**ENV, "HOME": d, "TMPDIR": d}, user=uid, group=uid, extra_groups=[], start_new_session=True, limit=MAX_LINE)

        async def give(line: bytes):
            try:
                p.stdin.write(line)
                await p.stdin.drain()
            except OSError:                              # it ended meanwhile
                pass

        async def talk():
            await give(json.dumps(req).encode() + b"\n")
            while True:
                try:
                    line = await p.stdout.readline()
                except ValueError:
                    return {"error": "It said more than it may.", "log": ""}
                if not line:
                    code = await p.wait()
                    return {"error": "Out of memory." if code == -9 else "It used too much processor time." if code == -signal.SIGXCPU
                            else f"The function's process ended unexpectedly ({code}).", "log": ""}
                try:
                    m = json.loads(line)
                except (ValueError, RecursionError):
                    m = None
                if not isinstance(m, dict):
                    return {"error": "It ended in an unexpected way.", "log": ""}
                if "sql" not in m:
                    return {k: m[k] for k in ("result", "error", "properties", "log") if k in m}
                await out(relayed(m))
                answer = await reader.readline()
                if not answer:
                    return None                          # Studio went away
                await give(answer)
        talking = asyncio.ensure_future(talk())
        try:
            end = await asyncio.wait_for(talking, timeout)
        except asyncio.TimeoutError:
            end = {"error": f"It took longer than {timeout} seconds.", "log": ""}
        if end is not None:
            await out({**end, "ms": int((time.monotonic() - t0) * 1000)})
    except (ConnectionError, ValueError, OSError) as e:
        print("functions:", repr(e)[:300], flush=True)
        try:
            await out({"error": "The function couldn't be started.", "log": ""})
        except OSError:
            pass
    finally:
        if uid is not None:
            try:
                await asyncio.to_thread(clean, uid, d)
                if p is not None:
                    await p.wait()
            except BaseException as e:                   # noqa: BLE001 — a place that isn't clean isn't given out: start anew
                print("functions: couldn't clean up", repr(e), flush=True)
                os._exit(1)
            free.put_nowait(uid)
        writer.close()


def clean(uid: int, d: str | None):
    kill_all(uid)
    if d:                                                # (as that user: root here may not enter others' directories)
        try:
            subprocess.run([sys.executable, "-I", "/opt/fn/runner.py", "clean", d], user=uid, group=uid, extra_groups=[], env=ENV, cwd="/", timeout=60, check=False)
        except (subprocess.SubprocessError, OSError) as e:
            print("functions: cleaning", d, repr(e), flush=True)
        kill_all(uid)
        try:
            os.rmdir(d)
        except OSError as e:                             # what can't be removed goes nowhere near the next call
            print("functions: couldn't clean", d, repr(e), flush=True)
            os._exit(1)


def empty(d: str):
    os.chmod(d, 0o700)
    for root, dirs, _ in os.walk(d):
        for x in dirs:
            if not os.path.islink(os.path.join(root, x)):
                os.chmod(os.path.join(root, x), 0o700)
    for x in os.listdir(d):
        q = os.path.join(d, x)
        shutil.rmtree(q, ignore_errors=True) if os.path.isdir(q) and not os.path.islink(q) else os.unlink(q)


def describe_base():
    """What the image has, for Studio (apppackages.py): its packages with versions, the modules they give, the stdlib's."""
    import importlib.metadata as md
    import pkgutil
    pk = {d.metadata["Name"]: d.version for d in md.distributions() if d.metadata["Name"]}
    mods = sorted({m.name for m in pkgutil.iter_modules([p for p in sys.path if p and not p.startswith("/opt/fn")]) if not m.name.startswith("_")}
                  | {"fabric"})                  # (/opt/fn/lib: the functions' own module)
    out = {"python": sys.version.split()[0], "packages": pk, "modules": mods, "stdlib": sorted(sys.stdlib_module_names)}
    tmp = f"{DIR}/base.json.tmp"
    with open(tmp, "w") as f:
        json.dump(out, f)
    os.chmod(tmp, 0o600)
    os.replace(tmp, f"{DIR}/base.json")


async def main():
    os.chmod(DIR, 0o700)
    describe_base()
    for shared in ("/dev/shm", "/tmp"):                  # nowhere to leave something for the next call
        os.chmod(shared, 0o755)
    for x in os.listdir("/tmp"):
        shutil.rmtree(os.path.join("/tmp", x), ignore_errors=True)
    if os.path.exists(SOCK):
        os.unlink(SOCK)
    free: asyncio.Queue = asyncio.Queue()
    for k in range(SLOTS):
        free.put_nowait(FIRST_UID + k)
    server = await asyncio.start_unix_server(lambda r, w: call(r, w, free), SOCK, limit=MAX_LINE)
    os.chmod(SOCK, 0o600)
    print("functions: ready", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    if sys.argv[1:] == ["check"]:
        s = socket.socket(socket.AF_UNIX)
        s.settimeout(5)
        s.connect(SOCK)
        s.sendall(b'{"ping": true}\n')
        sys.exit(0 if b"ok" in s.recv(100) else 1)
    if sys.argv[1:2] == ["clean"]:
        empty(sys.argv[2])
        sys.exit()
    asyncio.run(main())

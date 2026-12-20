"""Real-time model endpoints for Studio (studio/app/endpoints.py), over a Unix socket.

Requests are JSON lines, one answer each:
  {"ping": true}                                       -> {"ok": true, "loaded": [keys]}
  {"load": key, "dir": "<path in the volume>"}         -> {"loaded": true, "inputs": [...]} | {"error"}
  {"predict": key, "rows": [{...}]}                    -> {"predictions": [...]} | {"error"} | {"not_loaded": true}
  {"unload": key}                                      -> {"ok": true}

Each loaded model is a process of its own (child.py) under a user of its own (uid 2100 and up), in a directory of its own
copied from what Studio put in the volume (only that user can read it), with a memory limit. At most SLOTS at once: loading
another unloads the one used longest ago; one unused for IDLE seconds is unloaded. Loading a model runs its code (pickle):
the container has no network and holds no credentials."""
import asyncio
import json
import os
import shutil
import signal
import socket
import sys
import time

DIR, SOCK = "/run/poldrix-models", "/run/poldrix-models/runner.sock"
SLOTS = int(os.environ.get("MODEL_SLOTS", "2"))
IDLE = int(os.environ.get("MODEL_IDLE_SECONDS", "1800"))
MEM = int(os.environ.get("MODEL_MEM_BYTES", str(1536 * 2**20)))
FIRST_UID, MAX_LINE = 2100, 32 * 1024 * 1024
ENV = {"PATH": "/opt/conda/bin:/usr/local/bin:/usr/bin:/bin", "LANG": "C.UTF-8", "PYTHONDONTWRITEBYTECODE": "1", "HOME": "/tmp",
       "OPENBLAS_NUM_THREADS": "1", "OMP_NUM_THREADS": "1", "MLFLOW_TRACKING_URI": "file:///tmp/none"}
MODELS_TMP = "/tmp/models"            # root's, 0711: a model reaches its own folder in it, never lists or adds to it
loaded: dict[str, dict] = {}          # key -> {"proc", "uid", "dir", "used", "lock", "inputs"}
quarantine: set[int] = set()          # uids that still had processes after being killed: never handed out again
lock = asyncio.Lock()
LOAD_SECONDS = 60


def _of_uid(uid: int) -> list[int]:
    out = []
    for p in os.listdir("/proc"):
        if not p.isdigit():
            continue
        try:
            with open(f"/proc/{p}/status") as f:
                st = f.read()
            if int(next(x for x in st.splitlines() if x.startswith("Uid:")).split()[1]) == uid and "\nState:\tZ" not in st:
                out.append(int(p))
        except (OSError, StopIteration, ValueError):
            continue
    return out


def kill_all(uid: int) -> bool:
    """Every process of a uid gone: kill(-1) as that uid (a forking loop can't outrun it), then a look. False: some are left."""
    import subprocess
    for _ in range(10):
        if not _of_uid(uid):
            return True
        try:
            subprocess.run([sys.executable, "-c", "import os, signal; os.kill(-1, signal.SIGKILL)"], user=uid, group=uid, extra_groups=[],
                           cwd="/", env=ENV, timeout=10, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except (subprocess.SubprocessError, OSError):
            pass
        for p in _of_uid(uid):
            try:
                os.kill(p, signal.SIGKILL)
            except OSError:
                pass
        time.sleep(0.05)
    return not _of_uid(uid)


def remove(d: str, uid: int):
    """A model's folder, and anything else of its user (/dev/shm), gone: as that user (root here can't enter what it gave away)."""
    import subprocess
    for target in (d, "/dev/shm"):
        try:
            subprocess.run(["find", target, "-xdev", "-mindepth", "0" if target == d else "1", "-user", str(uid), "-delete"], user=uid, group=uid,
                           extra_groups=[], cwd="/", env=ENV, timeout=30, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except (subprocess.SubprocessError, OSError):
            pass
    try:
        os.rmdir(d)                                        # (empty now; the folder itself is in root's /tmp/models)
    except FileNotFoundError:
        pass
    except OSError:
        shutil.rmtree(d, ignore_errors=True)


def release(uid: int, d: str) -> None:
    """A uid back to the pool only when nothing of it is left; otherwise quarantined (the container's restart frees it)."""
    clean = kill_all(uid)
    remove(d, uid)
    if not clean or os.path.lexists(d) or _of_uid(uid):
        quarantine.add(uid)


async def unload(key: str, only=None):
    """only: unload just this very load (a newer one under the same key stays)."""
    m = loaded.get(key)
    if not m or (only is not None and m is not only):
        return
    loaded.pop(key, None)
    await asyncio.to_thread(release, m["uid"], m["dir"])
    try:
        await asyncio.wait_for(m["proc"].wait(), 5)
    except asyncio.TimeoutError:
        pass


def _free_uid() -> int:
    used = {m["uid"] for m in loaded.values()} | quarantine
    return next(u for u in range(FIRST_UID, FIRST_UID + 100) if u not in used and not _of_uid(u))


async def load(key: str, src: str) -> dict:
    src = os.path.realpath(src)
    if not src.startswith(DIR + "/models/") or not os.path.isdir(src):
        return {"error": "No such model folder."}
    if key in loaded:
        return {"loaded": True, "inputs": loaded[key]["inputs"]}
    while len(loaded) >= SLOTS:                            # (the one used longest ago makes room)
        await unload(min(loaded, key=lambda k: loaded[k]["used"]))
    uid = _free_uid()
    d = f"{MODELS_TMP}/m-{uid}"
    await asyncio.to_thread(remove, d, uid)              # (one left by a process that died)
    if os.path.lexists(d):
        quarantine.add(uid)
        return {"error": "The model service needs a restart (a folder it can't clear): ask a platform admin."}
    shutil.copytree(src, d, symlinks=True)
    os.chmod(d, 0o700)                                     # (before it's given away: root here may change modes of its own files only)
    for root, dirs, files in os.walk(d, topdown=False):    # (deepest first: once a folder is the model's, root can't go in)
        for f in files:
            os.chown(os.path.join(root, f), uid, uid, follow_symlinks=False)
        os.chown(root, uid, uid, follow_symlinks=False)
    try:
        return await _start(key, uid, d)
    except Exception as e:                                 # noqa: BLE001 — whatever went wrong: nothing of it stays running
        await asyncio.to_thread(release, uid, d)
        return {"error": f"The model didn't load ({type(e).__name__})."}


async def _start(key: str, uid: int, d: str) -> dict:
    proc = await asyncio.create_subprocess_exec(sys.executable, "/opt/models/child.py", d, str(MEM), stdin=asyncio.subprocess.PIPE,
                                                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL, env={**ENV, "HOME": d, "TMPDIR": d}, cwd="/tmp",   # (it goes into d itself: as root, without the right, we can't)
                                                user=uid, group=uid, extra_groups=[], limit=MAX_LINE)
    try:
        first = json.loads(await asyncio.wait_for(proc.stdout.readline(), LOAD_SECONDS) or b'{"error": "The model process ended while loading."}')
    except asyncio.TimeoutError:
        first = {"error": f"The model took over {LOAD_SECONDS} seconds to load."}
    if not isinstance(first, dict) or first.get("loaded") is not True:
        await asyncio.to_thread(release, uid, d)
        return {"error": str(first.get("error") if isinstance(first, dict) else "The model said something else while loading.")[:500]}
    loaded[key] = {"proc": proc, "uid": uid, "dir": d, "used": time.time(), "lock": asyncio.Lock(), "inputs": first.get("inputs")}
    return {"loaded": True, "inputs": first.get("inputs")}


async def predict(key: str, rows) -> dict:
    m = loaded.get(key)
    if not m or m["proc"].returncode is not None:
        if m:
            await unload(key)
        return {"not_loaded": True}
    async with m["lock"]:
        m["used"] = time.time()
        m["proc"].stdin.write(json.dumps({"rows": rows}).encode() + b"\n")
        await m["proc"].stdin.drain()
        try:
            line = await asyncio.wait_for(m["proc"].stdout.readline(), 60)
        except (asyncio.TimeoutError, ValueError):
            await unload(key, only=m)
            return {"error": "The prediction took over a minute (or said too much): the model was unloaded."}
    if not line:
        await unload(key, only=m)
        return {"error": "The model process ended (out of memory?): it was unloaded."}
    try:
        out = json.loads(line)
    except ValueError:
        out = None
    if not isinstance(out, dict) or not ("predictions" in out or "error" in out):
        await unload(key, only=m)
        return {"error": "The model answered something else: it was unloaded."}
    return {k: out[k] for k in ("predictions", "error") if k in out}


async def serve(reader, writer):
    try:
        req = json.loads(await reader.readline())
        if req.get("ping"):
            out = {"ok": True, "loaded": sorted(loaded)}
        elif "load" in req:
            async with lock:
                out = await load(str(req["load"]), str(req.get("dir") or ""))
        elif "predict" in req:
            out = await predict(str(req["predict"]), req.get("rows") or [])
        elif "unload" in req:
            async with lock:
                await unload(str(req["unload"]))
            out = {"ok": True}
        else:
            out = {"error": "unknown request"}
    except Exception as e:                                  # noqa: BLE001
        out = {"error": f"{type(e).__name__}: {str(e)[:300]}"}
    try:
        writer.write(json.dumps(out, default=str).encode() + b"\n")
        await writer.drain()
    finally:
        writer.close()


async def reaper():
    while True:
        await asyncio.sleep(60)
        for k in [k for k, m in loaded.items() if time.time() - m["used"] > IDLE]:
            async with lock:
                await unload(k)


_kept: set = set()                                          # the tasks main() starts


async def main():
    os.makedirs(DIR + "/models", exist_ok=True)
    os.chmod(DIR, 0o700)
    os.makedirs(MODELS_TMP, exist_ok=True)
    os.chmod(MODELS_TMP, 0o711)
    if os.path.exists(SOCK):
        os.unlink(SOCK)
    server = await asyncio.start_unix_server(serve, SOCK, limit=MAX_LINE)
    os.chmod(SOCK, 0o600)
    _kept.add(asyncio.create_task(reaper()))                # (held: the loop keeps tasks only weakly)
    async with server:
        await server.serve_forever()


def check():
    s = socket.socket(socket.AF_UNIX)
    s.settimeout(5)
    s.connect(SOCK)
    s.sendall(b'{"ping": true}\n')
    assert b'"ok"' in s.recv(65536)


if __name__ == "__main__":
    if sys.argv[1:] == ["check"]:
        check()
    else:
        asyncio.run(main())

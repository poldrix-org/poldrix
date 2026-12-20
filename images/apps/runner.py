"""Workspace Streamlit apps for Studio (studio/app/apps.py), over a Unix socket.

Requests are JSON lines, one answer each:
  {"ping": true}                              -> {"ok": true, "running": [keys]}
  {"start": key, "dir": "<path in the volume>", "base": "/"}   -> {"sock": "<path>"} | {"error"}
  {"stop": key}                               -> {"ok": true}
  {"test": "<path in the volume>", "cap": "...", "seconds": 60}
                                              -> {"exceptions": [...], "shown": {kind: n}, "errors_shown": [...], "titles": [...]}
     (the app run once, headless (Streamlit's AppTest), under a user of its own, with that capability for its data)

A key is one app's version for one viewer (Studio: workspace:app:code:person), so an app's process only ever holds one
person's data. Each is a Streamlit server of its own under a user of its own (uid 3100 and up), in a copy of its files that
only that user can read. It listens on a Unix socket, not a port: once it has started, its folder is handed to root, so only
the runner reaches it (no app reaches another's, nor replaces its own with a link to one). Studio reaches it through a socket
per key (relayed here). At most SLOTS at once: starting another stops the one used longest ago; one unused for IDLE seconds is
stopped. A uid that still has processes after being stopped is never handed out again (until a restart).
"""
import asyncio
import hashlib
import json
import os
import shutil
import signal
import socket
import stat
import subprocess
import sys
import time

DIR, SOCK = "/run/poldrix-apps", "/run/poldrix-apps/runner.sock"
SLOTS = int(os.environ.get("APP_SLOTS", "8"))
IDLE = int(os.environ.get("APP_IDLE_SECONDS", "900"))
MEM = int(os.environ.get("APP_MEM_BYTES", str(1024 * 2**20)))     # real memory (RSS) an app may use: watched, see guard()
SPACE = 4 * 2**30                         # its address space: far more than it uses (threads, arenas and Arrow reserve it)
FIRST_UID, UIDS = 3100, 200
ENV = {"PATH": "/usr/local/bin:/usr/bin:/bin", "LANG": "C.UTF-8", "PYTHONDONTWRITEBYTECODE": "1",
       "MALLOC_ARENA_MAX": "2", "ARROW_DEFAULT_MEMORY_POOL": "system",       # (not 64 MB reserved per thread, nor Arrow's own pools)
       "POLDRIX_APP_SOCK": f"{DIR}/studio.sock", "STREAMLIT_BROWSER_GATHER_USAGE_STATS": "false"}
PACKAGES = "/opt/poldrix-packages"          # approved packages (Studio's apppackages.py), read-only: after the image's own on sys.path
LOCK = ("import sys; sys.path.insert(0, '/opt/apps'); import sandbox; sandbox.lock(); import compat; compat.install(); sys.path.pop(0); import os as _o; "
        f"sys.path.extend(sorted(_o.path.join({PACKAGES!r}, x) for x in (_o.listdir({PACKAGES!r}) if _o.path.isdir({PACKAGES!r}) else []) "
        "if not x.startswith('.'))); del _o")   # (sandbox.py: before any app code)
APPS_TMP = "/tmp/apps"                    # root's, 0711: an app reaches its own folder in it, never lists it
running: dict[str, dict] = {}             # key -> {"proc", "uid", "dir", "listen", "sock", "server", "used"}
quarantine: set[int] = set()
testing: set[int] = set()                 # uids of apps being tested
lock = asyncio.Lock()
tests = asyncio.Semaphore(2)


def _of_uid(uid: int) -> list[int]:
    out = []
    for p in os.listdir("/proc"):
        if p.isdigit():
            try:
                with open(f"/proc/{p}/status") as f:
                    st = f.read()
                if int(next(x for x in st.splitlines() if x.startswith("Uid:")).split()[1]) == uid and "\nState:\tZ" not in st:
                    out.append(int(p))
            except (OSError, StopIteration, ValueError):
                continue
    return out


def _as(uid: int, code: str, timeout: int = 30):
    try:
        subprocess.run([sys.executable, "-c", code], user=uid, group=uid, extra_groups=[], cwd="/", env=ENV, timeout=timeout,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except (subprocess.SubprocessError, OSError):
        pass


def kill_all(uid: int) -> bool:
    for _ in range(10):
        if not _of_uid(uid):
            return True
        _as(uid, "import os, signal; os.kill(-1, signal.SIGKILL)", 10)
        for p in _of_uid(uid):
            try:
                os.kill(p, signal.SIGKILL)
            except OSError:
                pass
        time.sleep(0.05)
    return not _of_uid(uid)


# (as the app's user: what it left, made writable first, then gone; its IPC objects too. Root here can't: no DAC_OVERRIDE)
CLEAN = r"""
import os, shutil, subprocess, sys
for top in sys.argv[1:]:
    if not os.path.lexists(top):
        continue
    for root, dirs, files in os.walk(top):
        for x in dirs:
            p = os.path.join(root, x)
            if not os.path.islink(p) and os.lstat(p).st_uid == os.getuid():
                os.chmod(p, 0o700)
    if top == "/dev/shm":
        for x in os.listdir(top):
            p = os.path.join(top, x)
            try:
                if os.lstat(p).st_uid == os.getuid():
                    shutil.rmtree(p) if os.path.isdir(p) and not os.path.islink(p) else os.unlink(p)
            except OSError:
                pass
    else:
        shutil.rmtree(top, ignore_errors=True)
subprocess.run(["ipcrm", "--all"], stderr=subprocess.DEVNULL)
"""


def remove(d: str, uid: int):
    try:
        subprocess.run([sys.executable, "-c", CLEAN, d, f"{d}.s", "/dev/shm"], user=uid, group=uid, extra_groups=[], cwd="/", env=ENV, timeout=60,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except (subprocess.SubprocessError, OSError):
        pass
    for x in (d, f"{d}.s"):                   # (the socket folder is root's again by then)
        shutil.rmtree(x, ignore_errors=True)
        try:
            os.rmdir(x)
        except OSError:
            pass


def release(uid: int, d: str):
    clean = kill_all(uid)
    remove(d, uid)
    if not clean or os.path.lexists(d) or _of_uid(uid):
        quarantine.add(uid)


def _sock_of(key: str) -> str:
    return f"{DIR}/app-{hashlib.sha256(key.encode()).hexdigest()[:20]}.sock"


async def stop(key: str):
    a = running.pop(key, None)
    if not a:
        return
    a["server"].close()
    try:
        os.unlink(a["sock"])
    except OSError:
        pass
    await asyncio.to_thread(release, a["uid"], a["dir"])


def _free() -> int | None:
    used = {a["uid"] for a in running.values()} | quarantine | testing
    return next((u for u in range(FIRST_UID, FIRST_UID + UIDS) if u not in used and not _of_uid(u)), None)


async def _relay(key: str, reader, writer):
    """Studio's connection to the app: bytes both ways to the app's socket (and the app counts as used)."""
    a = running.get(key)
    if not a:
        writer.close()
        return
    a["used"] = time.time()
    try:
        r2, w2 = await asyncio.open_unix_connection(a["listen"])
    except OSError:
        writer.close()
        return

    async def pipe(src, dst):
        try:
            while data := await src.read(65536):
                dst.write(data)
                await dst.drain()
                if key in running:
                    running[key]["used"] = time.time()
        except (OSError, asyncio.IncompleteReadError):
            pass
        finally:
            try:
                dst.close()
            except OSError:
                pass
    await asyncio.gather(pipe(reader, w2), pipe(r2, writer))


async def _seal(sdir: str, listen: str, uid: int, proc, seconds: float) -> bool:
    """Wait for the app's socket, then make its folder and the socket root's: from then on the app can't swap it for anything."""
    end = time.time() + seconds
    while time.time() < end and proc.returncode is None:
        try:
            st = os.lstat(listen)
            if stat.S_ISSOCK(st.st_mode) and st.st_uid == uid:
                os.chown(sdir, 0, 0, follow_symlinks=False)          # (root's alone now: the app can't change what's in it)
                st2 = os.lstat(listen)
                if not stat.S_ISSOCK(st2.st_mode) or st2.st_ino != st.st_ino or len(os.listdir(sdir)) != 1:
                    return False
                os.chown(listen, 0, 0, follow_symlinks=False)
                return True
        except FileNotFoundError:
            pass
        except OSError:
            return False
        await asyncio.sleep(0.3)
    return False


async def _answers(listen: str, proc, seconds: float) -> bool:
    end = time.time() + seconds
    while time.time() < end and proc.returncode is None:
        try:
            r, w = await asyncio.open_unix_connection(listen)
            w.write(b"GET /_stcore/health HTTP/1.0\r\nHost: app\r\n\r\n")
            await w.drain()
            line = await asyncio.wait_for(r.readline(), 3)
            w.close()
            if b" 200 " in line:
                return proc.returncode is None
        except (OSError, asyncio.TimeoutError):
            pass
        await asyncio.sleep(0.5)
    return False


async def start(key: str, src: str, base: str) -> dict:
    src = os.path.realpath(src)
    if not src.startswith(DIR + "/src/") or not os.path.isfile(os.path.join(src, "app.py")):
        return {"error": "No such app folder."}
    if key in running and running[key]["proc"].returncode is None:
        running[key]["used"] = time.time()
        return {"sock": running[key]["sock"]}
    if key in running:
        await stop(key)
    while len(running) >= SLOTS:
        await stop(min(running, key=lambda k: running[k]["used"]))
    uid = _free()
    if uid is None:
        return {"error": "The apps service needs a restart (no app users left): ask a platform admin."}
    d, sdir = f"{APPS_TMP}/a-{uid}", f"{APPS_TMP}/a-{uid}.s"
    await asyncio.to_thread(remove, d, uid)
    if os.path.lexists(d) or os.path.lexists(sdir):
        quarantine.add(uid)
        return {"error": "The apps service needs a restart (a folder it can't clear): ask a platform admin."}
    shutil.copytree(src, d, symlinks=False)
    os.makedirs(f"{d}/.streamlit", exist_ok=True)
    os.chmod(d, 0o700)
    for root, dirs, files in os.walk(d, topdown=False):
        for f in files:
            os.chown(os.path.join(root, f), uid, uid, follow_symlinks=False)
        os.chown(root, uid, uid, follow_symlinks=False)
    os.mkdir(sdir)
    os.chmod(sdir, 0o710)                     # (the app's, for its socket; root may look in it: group root, search only)
    os.chown(sdir, uid, 0)
    listen = f"{sdir}/st.sock"
    # (into its folder as itself: subprocess changes directory before it changes user, and root here may not enter a folder it gave away)
    limits = (f"import os, resource; resource.setrlimit(resource.RLIMIT_AS, ({SPACE}, {SPACE})); resource.setrlimit(resource.RLIMIT_NPROC, (256, 256)); "
              f"resource.setrlimit(resource.RLIMIT_FSIZE, ({256 * 2**20}, {256 * 2**20})); os.umask(0o077); os.chdir({d!r}); {LOCK}")
    args = [sys.executable, "-c", limits + "; import sys, runpy; sys.argv = sys.argv[1:]; runpy.run_module('streamlit', run_name='__main__')",
            "streamlit", "run", "app.py", "--server.address", f"unix://{listen}", "--server.headless", "true",
            "--server.baseUrlPath", base.strip("/"), "--server.enableCORS", "false", "--server.enableXsrfProtection", "false",
            "--server.fileWatcherType", "none", "--server.runOnSave", "false", "--global.developmentMode", "false",
            "--client.toolbarMode", "viewer", "--browser.gatherUsageStats", "false", "--server.maxUploadSize", "10"]
    proc = await asyncio.create_subprocess_exec(*args, cwd="/tmp", env={**ENV, "HOME": d, "TMPDIR": d}, user=uid, group=uid, extra_groups=[],
                                                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
    if not (await _seal(sdir, listen, uid, proc, 40) and await _answers(listen, proc, 20)):
        try:
            proc.kill()
        except ProcessLookupError:
            pass
        await asyncio.to_thread(release, uid, d)
        return {"error": "The app didn't start within a minute (does app.py run?)."}
    sock = _sock_of(key)
    try:
        os.unlink(sock)
    except OSError:
        pass
    server = await asyncio.start_unix_server(lambda r, w: _relay(key, r, w), sock)
    os.chmod(sock, 0o600)                     # (Studio only)
    running[key] = {"proc": proc, "uid": uid, "dir": d, "listen": listen, "sock": sock, "server": server, "used": time.time()}
    return {"sock": sock}


TEST = r"""
import json, sys, traceback
out = {"exceptions": [], "shown": {}, "errors_shown": [], "titles": []}


def detail(at, rows=4, budget=40000):
    import pyarrow as pa
    items, used = [], 0

    def put(x):
        nonlocal used
        n = len(json.dumps(x, default=str))
        if used + n <= budget:
            items.append(x)
            used += n

    def table(c):
        p = c.proto
        try:
            conf = json.loads(p.columns or "{}")
        except ValueError:
            conf = {}
        df = c.value
        shown = None
        # (Streamlit 1.56: a Dataframe proto with arrow_data.styler; 1.40: an Arrow proto with styler)
        held = p.arrow_data if "arrow_data" in p.DESCRIPTOR.fields_by_name else p
        if held.HasField("styler") and held.styler.display_values:
            try:
                shown = pa.ipc.open_stream(held.styler.display_values).read_all().to_pandas()
            except Exception:
                shown = None
        cols = []
        for name in df.columns:
            cc = conf.get(str(name)) or {}
            cols.append({"column": str(name), "label": cc.get("label") or str(name),
                         **({"format": (cc.get("type_config") or {}).get("format")} if (cc.get("type_config") or {}).get("format") else {}),
                         **({"hidden": True} if cc.get("hidden") else {})})
        src = shown if shown is not None and list(shown.columns) == list(df.columns) else df
        return {"table": {"rows": int(len(df)), "styled": shown is not None, "columns": cols,
                          "first_rows": [[None if v is None else str(v)[:60] for v in r] for r in src.head(rows).itertuples(index=False)]}}

    def chart(c):
        spec = json.loads(c.proto.spec or "{}")
        layers = spec.get("layer") or [spec]
        enc = {}
        for l in layers:
            for ch, e in (l.get("encoding") or {}).items():
                if isinstance(e, dict) and ch not in enc:
                    enc[ch] = {k: e[k] for k in ("field", "type", "title", "aggregate", "timeUnit") if k in e}
                    ax = e.get("axis") or e.get("legend") or {}
                    if isinstance(ax, dict) and ax.get("format"):
                        enc[ch]["format"] = ax["format"]
        t = spec.get("title")
        return {"chart": {"title": t.get("text") if isinstance(t, dict) else t,
                          "marks": [(l.get("mark") or {}).get("type") if isinstance(l.get("mark"), dict) else l.get("mark") for l in layers],
                          "encoding": enc, "theme": c.proto.theme or "(none)"}}

    def walk(node):
        for c in getattr(node, "children", {}).values():
            t = str(getattr(c, "type", "") or "")
            try:
                if t == "metric":
                    put({"metric": str(c.label), "value": str(c.value), **({"delta": str(c.delta)} if getattr(c, "delta", "") else {})})
                elif t in ("title", "header", "subheader", "markdown", "caption", "info", "warning", "error", "success", "text"):
                    put({t: str(c.value)[:400]})
                elif t in ("arrow_data_frame", "dataframe"):
                    put(table(c))
                elif t in ("arrow_vega_lite_chart", "vega_lite_chart"):
                    put(chart(c))
                elif t in ("selectbox", "multiselect", "slider", "select_slider", "date_input", "checkbox", "radio", "text_area"):
                    put({t: str(getattr(c, "label", "")), "value": str(getattr(c, "value", ""))[:200]})
            except Exception as e:
                put({t: f"(not readable: {type(e).__name__}: {str(e)[:120]})"})
            walk(c)
    walk(at._tree)
    return items
try:
    from streamlit.testing.v1 import AppTest
    at = AppTest.from_file("app.py", default_timeout=float(sys.argv[1]))
    at.run()
    out["exceptions"] = [{"message": str(e.message)[:2000], "trace": "\n".join(e.stack_trace or [])[-3000:]} for e in at.exception]
    # (arrow_*: Streamlit 1.40's names; 1.56 says dataframe, table, vega_lite_chart)
    kinds = {"arrow_data_frame": "dataframe", "arrow_table": "table", "tab_container": "tabs", "expandable": "expander",
             "arrow_vega_lite_chart": "chart", "vega_lite_chart": "chart", "plotly_chart": "chart", "deck_gl_json_chart": "chart",
             "graphviz_chart": "chart", "map": "chart", "imgs": "chart", "bokeh_chart": "chart"}
    shown = {}
    def walk(node):
        for c in getattr(node, "children", {}).values():
            t = str(getattr(c, "type", "") or "")
            if t and t not in ("main", "sidebar", "event", "tab", "column", "vertical", "horizontal", "flex_container"):
                k = kinds.get(t, t)
                shown[k] = shown.get(k, 0) + 1
            walk(c)
    walk(at._tree)
    out["shown"] = shown
    out["errors_shown"] = [str(e.value)[:500] for e in at.error][:5]
    out["titles"] = [str(t.value)[:120] for t in at.title][:3]
    if sys.argv[2:3] == ["detail"]:            # what each element showed, as the viewer would read it (formats applied where we can)
        out["detail"] = detail(at)
except Exception as e:
    out["exceptions"].append({"message": f"{type(e).__name__}: {e}"[:2000], "trace": traceback.format_exc()[-3000:]})
print("@@POLDRIX@@" + json.dumps(out, default=str))
"""


async def test(src: str, cap: str, seconds: float, detail: bool = False) -> dict:
    """Run an app once, headless, under a user of its own (the same limits as an app), and say what it showed and what failed."""
    src = os.path.realpath(src)
    if not src.startswith(DIR + "/src/") or not os.path.isfile(os.path.join(src, "app.py")):
        return {"error": "No such app folder."}
    seconds = max(5.0, min(float(seconds or 60), 120.0))
    try:
        await asyncio.wait_for(tests.acquire(), 30)
    except asyncio.TimeoutError:
        return {"error": "The apps service is busy trying other apps: try again in a minute."}
    try:
        async with lock:
            uid = _free()
            if uid is None:
                return {"error": "The apps service needs a restart (no app users left): ask a platform admin."}
            testing.add(uid)
        d = f"{APPS_TMP}/t-{uid}"
        try:
            await asyncio.to_thread(remove, d, uid)
            if os.path.lexists(d):
                quarantine.add(uid)
                return {"error": "The apps service needs a restart (a folder it can't clear): ask a platform admin."}
            shutil.copytree(src, d, symlinks=False)
            os.chmod(d, 0o700)
            for root, dirs, files in os.walk(d, topdown=False):
                for f in files:
                    os.chown(os.path.join(root, f), uid, uid, follow_symlinks=False)
                os.chown(root, uid, uid, follow_symlinks=False)
            limits = (f"import os, resource; resource.setrlimit(resource.RLIMIT_AS, ({SPACE}, {SPACE})); resource.setrlimit(resource.RLIMIT_NPROC, (256, 256)); "
                      f"resource.setrlimit(resource.RLIMIT_FSIZE, ({64 * 2**20}, {64 * 2**20})); os.umask(0o077); os.chdir({d!r}); {LOCK}")
            proc = await asyncio.create_subprocess_exec(sys.executable, "-c", limits + "\n" + TEST, str(seconds), *(["detail"] if detail else []), cwd="/tmp",
                                                        env={**ENV, "HOME": d, "TMPDIR": d, "POLDRIX_APP_CAP": cap}, user=uid, group=uid, extra_groups=[],
                                                        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)

            async def capped():                    # (what it prints is the app's to choose: at most 2 MB of it is read)
                buf = b""
                while chunk := await proc.stdout.read(65536):
                    buf = (buf + chunk)[-2 * 2**20:]
                await proc.wait()
                return buf
            try:
                out = await asyncio.wait_for(capped(), seconds + 30)
            except asyncio.TimeoutError:
                return {"exceptions": [{"message": f"The app didn't finish within {int(seconds)} seconds.", "trace": ""}], "shown": {}}
            finally:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
            text = out.decode(errors="replace")
            if "@@POLDRIX@@" not in text:
                return {"exceptions": [{"message": "The app stopped without an answer (out of memory?).", "trace": text[-1500:]}], "shown": {}}
            return json.loads(text.rsplit("@@POLDRIX@@", 1)[1])
        finally:
            await asyncio.to_thread(release, uid, d)
            testing.discard(uid)
    finally:
        tests.release()


async def serve(reader, writer):
    try:
        req = json.loads(await reader.readline())
        if req.get("ping"):
            out = {"ok": True, "running": sorted(running)}
        elif "start" in req:
            k = str(req["start"])
            a = running.get(k)
            if a and a["proc"].returncode is None:          # (running: no need to wait for another app's start)
                a["used"] = time.time()
                out = {"sock": a["sock"]}
            else:
                async with lock:
                    out = await start(k, str(req.get("dir") or ""), str(req.get("base") or "/"))
        elif "test" in req:
            out = await test(str(req["test"]), str(req.get("cap") or ""), req.get("seconds") or 60, bool(req.get("detail")))
        elif "stop" in req:
            async with lock:
                await stop(str(req["stop"]))
            out = {"ok": True}
        else:
            out = {"error": "unknown request"}
    except Exception as e:                                  # noqa: BLE001
        out = {"error": f"{type(e).__name__}: {str(e)[:300]}"}
    try:
        writer.write(json.dumps(out).encode() + b"\n")
        await writer.drain()
    finally:
        writer.close()


def _rss(uid: int) -> int:
    total = 0
    for p in _of_uid(uid):
        try:
            with open(f"/proc/{p}/status") as f:
                total += next((int(x.split()[1]) for x in f if x.startswith("VmRSS:")), 0) * 1024
        except OSError:
            pass
    return total


async def guard():
    """An app over its memory (all its processes together) is stopped; its viewer's page says it was disconnected."""
    while True:
        await asyncio.sleep(2)
        for k, a in list(running.items()):
            if await asyncio.to_thread(_rss, a["uid"]) > MEM:
                print(f"apps: {k.split(':')[1]} used over {MEM >> 20} MB of memory: stopped", flush=True)
                async with lock:
                    await stop(k)
        for uid in list(testing):                  # (a test run: the same limit; its process ends, the test says so)
            if await asyncio.to_thread(_rss, uid) > MEM:
                print(f"apps: a test run used over {MEM >> 20} MB of memory: stopped", flush=True)
                await asyncio.to_thread(kill_all, uid)


async def reaper():
    while True:
        await asyncio.sleep(60)
        async with lock:
            for k in [k for k, a in running.items() if time.time() - a["used"] > IDLE or a["proc"].returncode is not None]:
                await stop(k)


def describe_base():
    """What the image has, for Studio (apppackages.py): its packages with versions, the modules they give, the stdlib's."""
    import importlib.metadata as md
    import pkgutil
    pk = {d.metadata["Name"]: d.version for d in md.distributions() if d.metadata["Name"]}
    mods = sorted({m.name for m in pkgutil.iter_modules() if not m.name.startswith("_")} | {"poldrix_app"})
    out = {"python": sys.version.split()[0], "packages": pk, "modules": mods, "stdlib": sorted(sys.stdlib_module_names)}
    tmp = f"{DIR}/base.json.tmp"
    with open(tmp, "w") as f:
        json.dump(out, f)
    os.chmod(tmp, 0o644)
    os.replace(tmp, f"{DIR}/base.json")


_kept: set = set()                                          # the tasks main() starts


async def main():
    os.makedirs(DIR + "/src", exist_ok=True)
    describe_base()
    os.chmod(DIR + "/src", 0o700)             # (the apps' code, as Studio put it there: root only; each app gets its own copy)
    os.chmod(DIR, 0o711)                      # (the apps' users reach studio.sock in it, nothing else: the rest is 0600 or 0700)
    os.chmod("/dev/shm", 0o755)               # (nowhere to leave something for another app)
    os.makedirs(APPS_TMP, exist_ok=True)
    os.chmod(APPS_TMP, 0o711)
    for x in os.listdir(DIR):                 # (relays of before a restart)
        if x.startswith("app-") and x.endswith(".sock"):
            os.unlink(os.path.join(DIR, x))
    if os.path.exists(SOCK):
        os.unlink(SOCK)
    server = await asyncio.start_unix_server(serve, SOCK)
    os.chmod(SOCK, 0o600)
    _kept.update((asyncio.create_task(reaper()), asyncio.create_task(guard())))      # (held: the loop keeps tasks only weakly)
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

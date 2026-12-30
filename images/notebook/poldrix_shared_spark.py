"""One Spark session shared by a person's notebooks (Fabric: high concurrency mode).

A Spark Connect server (Spark 4.1 ships it) runs on demand in the person's own notebook server, listening on 127.0.0.1
only (the container's own processes: the person's kernels, nobody else), started by the first notebook that asks
(`poldrix.spark(shared=True)`, `lh.spark(shared=True)`, or the notebook's "Shared Spark session" setting: metadata
`poldrix.shared_session`). Later notebooks attach in about a second instead of starting their own JVM, and see the same
session: temp views, cached tables, settings. It belongs to one lakehouse (its catalog is the default one, its Files
credentials are that lakehouse's and its attached ones'), as Fabric shares a session only between notebooks with the same
default lakehouse; another lakehouse's notebook says so instead of quietly using the wrong one.

Memory: the container has one memory limit (NOTEBOOK_MEM_LIMIT, 2 GB by default) and a JVM per Spark session. The server
starts only when its heap and overhead fit in what's free; a kernel that attaches stops its own Spark first (the shared
session replaces it, it never runs beside it in that kernel). When it doesn't fit, the message names the notebooks whose
own Spark holds the memory.

It stops when no kernel that attached to it has been alive for POLDRIX_SHARED_SPARK_IDLE seconds (10 minutes; kernels stop
after 30 idle minutes themselves), or with stop(). Pipeline runs never use it (they have their own container and session).

    python -m poldrix_shared_spark status | stop | watch
"""
from __future__ import annotations

import fcntl
import json
import os
import re
import signal
import socket
import subprocess
import sys
import time
import uuid

DIR = os.environ.get("POLDRIX_SHARED_SPARK_DIR", "/tmp/poldrix-shared-spark")
IDLE = int(os.environ.get("POLDRIX_SHARED_SPARK_IDLE", "600"))
OVERHEAD = 400 * 2**20            # a driver JVM's memory beyond its heap (metaspace, threads, direct buffers), seen ~550 MB at 1g
START_WAIT = 120                  # seconds for the server to listen
CGROUP = "/sys/fs/cgroup"
SERVER_CLASS = "org.apache.spark.sql.connect.service.SparkConnectServer"


class SharedSessionError(RuntimeError):
    """Why the shared session can't be used now, in words for the notebook."""


def _path(name: str) -> str:
    return os.path.join(DIR, name)


def _dir():
    os.makedirs(DIR, mode=0o700, exist_ok=True)
    os.chmod(DIR, 0o700)


class _Lock:
    def __enter__(self):
        _dir()
        self.f = open(_path("lock"), "w")
        fcntl.flock(self.f, fcntl.LOCK_EX)
        return self

    def __exit__(self, *a):
        fcntl.flock(self.f, fcntl.LOCK_UN)
        self.f.close()


def bytes_of(text: str) -> int:
    m = re.fullmatch(r"\s*(\d+)\s*([kmgt]?)b?\s*", str(text).lower())
    if not m:
        raise ValueError(f"not a size: {text!r}")
    return int(m.group(1)) * {"": 1, "k": 2**10, "m": 2**20, "g": 2**30, "t": 2**40}[m.group(2)]


def _read(name: str) -> str:
    try:
        with open(f"{CGROUP}/{name}") as f:
            return f.read().strip()
    except OSError:
        return ""


def memory() -> tuple[int | None, int | None]:
    """(in use, limit) of this container (cgroup v2), without reclaimable file cache; None where unknown."""
    cur, top = _read("memory.current"), _read("memory.max")
    stat = dict(line.split() for line in _read("memory.stat").splitlines() if line.count(" ") == 1)
    used = int(cur) - int(stat.get("inactive_file", 0)) if cur.isdigit() else None
    return used, (int(top) if top.isdigit() else None)


def default_heap(limit: int | None = None) -> str:
    """A driver's heap when nobody asked for one: half of what the container has beyond 1.5 GB (the other half is
    pandas'), at least 1g: 1g in 3.5 GB or less, 3.2g in 8 GB."""
    if own := os.environ.get("POLDRIX_SPARK_DRIVER_MEMORY"):
        return own
    limit = limit or memory()[1] or 0
    return f"{max(1024, (limit - 1536 * 2**20) // 2 // 2**20)}m"


def heap_for(asked: str | None, limit: int | None) -> str:
    """The server's heap: what was asked (the environment's spark.driver.memory, else default_heap), at most what the container
    leaves after the JVM's overhead and ~400 MB for the kernels, at least 512m."""
    want = bytes_of(asked or default_heap(limit))
    if limit:
        want = min(want, limit - OVERHEAD - 400 * 2**20)
    return f"{max(512, want // 2**20)}m"


def spark_jvms() -> list[dict]:
    """Spark driver JVMs in this container: {"pid", "rss", "kernel" (the kernel process it belongs to), "shared"}."""
    try:
        import psutil
    except ImportError:
        return []
    out = []
    for p in psutil.process_iter(["pid", "name", "cmdline", "memory_info"]):
        try:
            cmd = p.info["cmdline"] or []
            if p.info["name"] != "java" or not any("SparkSubmit" in a for a in cmd):
                continue
            parent = p.parent()
            out.append({"pid": p.pid, "rss": p.info["memory_info"].rss if p.info["memory_info"] else 0,
                        "shared": SERVER_CLASS in cmd, "kernel": parent.pid if parent else None})
        except Exception:                    # noqa: BLE001 — gone meanwhile
            continue
    return out


def check_memory(heap: str, used: int | None, limit: int | None, others: list[dict]):
    """Refuse to start when the server wouldn't fit: told with what holds the memory."""
    if not limit or used is None:
        return
    need = bytes_of(heap) + OVERHEAD
    free = limit - used
    if need <= free:
        return
    held = [o for o in others if not o["shared"]]
    gb = lambda n: f"{n / 2**30:.1f} GB"           # noqa: E731
    why = (f" {len(held)} other notebook{'s' if len(held) != 1 else ''} run{'s' if len(held) == 1 else ''} its own Spark ({gb(sum(o['rss'] for o in held))}): "
           "restart their kernels with the shared session on, or stop them (Monitor, or close the notebook)." if held else
           " Stop kernels you don't use (Monitor, or close their notebooks).")
    raise SharedSessionError(f"Not enough memory in your notebook server for the shared Spark session: it needs about {gb(need)}, "
                             f"{gb(max(free, 0))} of {gb(limit)} is free." + why)


def _alive(pid: int | None) -> bool:
    if not pid:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    try:                                       # (stopped but not collected yet by the kernel that started it: a zombie)
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] != "Z"
    except (OSError, IndexError):
        return True


def state() -> dict | None:
    """The running server's state ({pid, port, session_id, lakehouse, heap, started, ui_port, conf_keys}), or None."""
    try:
        with open(_path("state.json")) as f:
            st = json.load(f)
    except (OSError, ValueError):
        return None
    return st if _alive(st.get("pid")) else None


def _write_state(st: dict):
    tmp = _path("state.json.tmp")
    with open(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
        json.dump(st, f)
    os.replace(tmp, _path("state.json"))


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _listening(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True
    except OSError:
        return False


def properties(conf: dict, port: int, heap: str) -> str:
    """The server's spark-defaults: the session's settings, then the server's own (they win)."""
    own = {"spark.master": "local[*]", "spark.app.name": "poldrix shared session", "spark.driver.memory": heap,
           "spark.connect.grpc.binding.address": "127.0.0.1", "spark.connect.grpc.binding.port": str(port),
           # a notebook idle for a while keeps its session (the server stops when no kernel uses it)
           "spark.connect.session.manager.defaultSessionTimeout": "12h"}
    lines = []
    for k, v in {**{str(k): str(v) for k, v in conf.items()}, **own}.items():
        if "\n" in k or "\n" in v:
            raise SharedSessionError(f"a Spark setting with a line break: {k}")
        lines.append(f"{k} {v}")
    return "\n".join(lines) + "\n"


def ensure(lakehouse: str, conf: dict, memory_asked: str | None = None, restart: bool = False) -> dict:
    """The shared server for `lakehouse`, started if it isn't running (conf: the full Spark settings it starts with)."""
    with _Lock():
        st = state()
        if st and (restart or st["lakehouse"] != lakehouse):
            if not restart:
                users = [p for p in clients(st) if p != os.getpid()]
                if users:
                    raise SharedSessionError(
                        f"Your shared Spark session is on the lakehouse {st['lakehouse']} and {len(users)} other kernel"
                        f"{'s use' if len(users) != 1 else ' uses'} it; a notebook on {lakehouse} can't share it. Use its own session "
                        "(turn the shared session off for this notebook), or poldrix.spark(shared=True, restart=True) to start it over on "
                        f"{lakehouse} (the other notebooks then need to attach again).")
            _stop(st)
            st = None
        if st:
            return st
        used, limit = memory()
        heap = heap_for(memory_asked, limit)
        check_memory(heap, used, limit, spark_jvms())
        port = _free_port()
        props = _path("spark-defaults.conf")
        with open(os.open(props, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:   # (tokens and Files keys: 0600)
            f.write(properties(conf, port, heap))
        home = os.environ.get("SPARK_HOME", "/usr/local/spark")
        log = open(os.open(_path("server.log"), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w")
        p = subprocess.Popen([f"{home}/bin/spark-submit", "--class", SERVER_CLASS, "--name", "poldrix shared session",
                              "--properties-file", props, "--driver-memory", heap, "spark-internal"],
                             stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=True,
                             env={**os.environ, "PYSPARK_PYTHON": sys.executable})
        deadline = time.time() + START_WAIT
        while not _listening(port):
            if p.poll() is not None or time.time() > deadline:
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except OSError:
                    pass
                raise SharedSessionError("The shared Spark session didn't start: " + _tail())
            time.sleep(0.5)
        os.remove(props)                                       # (read at start; the running JVM keeps them)
        st = {"pid": p.pid, "port": port, "session_id": str(uuid.uuid4()), "lakehouse": lakehouse, "heap": heap,
              "started": time.time(), "ui_port": int(conf.get("spark.ui.port", 0) or 0) or None, "conf_keys": sorted(conf)}
        _write_state(st)
        _start_watch()
        return st


def _tail(n: int = 12) -> str:
    try:
        with open(_path("server.log")) as f:
            lines = [x.rstrip() for x in f if x.strip()]
    except OSError:
        return "no log"
    errs = [x for x in lines if re.search(r"Exception|Error|error:", x)]
    return " / ".join((errs or lines)[-3:])[-800:] or "no log"


def register(pid: int | None = None):
    """A kernel attached: the server keeps running while it lives."""
    _dir()
    pid = pid or os.getpid()
    with open(os.open(_path(f"client-{pid}"), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
        f.write(str(time.time()))


def clients(st: dict | None = None) -> list[int]:
    """Kernels that attached and still live (stale files cleaned)."""
    out = []
    try:
        names = os.listdir(DIR)
    except OSError:
        return []
    for n in names:
        m = re.fullmatch(r"client-(\d+)", n)
        if not m:
            continue
        pid = int(m.group(1))
        if _alive(pid):
            out.append(pid)
        else:
            try:
                os.remove(_path(n))
            except OSError:
                pass
    return out


def _stop(st: dict | None):
    if st:
        try:
            os.killpg(st["pid"], signal.SIGTERM)
            for _ in range(40):
                if not _alive(st["pid"]):
                    break
                time.sleep(0.25)
            else:
                os.killpg(st["pid"], signal.SIGKILL)
        except OSError:
            pass
    for n in os.listdir(DIR) if os.path.isdir(DIR) else []:
        if n == "state.json" or n.startswith("client-"):
            try:
                os.remove(_path(n))
            except OSError:
                pass


def stop() -> bool:
    """Stop the shared session (every notebook attached to it loses it). True if one ran."""
    with _Lock():
        st = state()
        _stop(st)
        return st is not None


def status() -> dict:
    """For Studio's session chip and poldrix.shared_spark_status(): running or not, its lakehouse, memory, kernels."""
    st = state()
    if not st:
        return {"running": False}
    rss = next((j["rss"] for j in spark_jvms() if j["shared"]), None)
    return {"running": True, "lakehouse": st["lakehouse"], "heap": st["heap"], "rss": rss, "kernels": len(clients(st)),
            "since": st["started"], "spark_ui": st.get("ui_port"), "idle_stop_seconds": IDLE}


def _start_watch():
    subprocess.Popen([sys.executable, "-m", "poldrix_shared_spark", "watch"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                     stderr=subprocess.DEVNULL, start_new_session=True, env=os.environ.copy())


def idle_since(last_used: float, have_clients: bool, now: float) -> float:
    return now if have_clients else last_used


def watch(poll: float = 20.0):
    """Stop the server once no kernel that attached has lived for IDLE seconds; exit when it's gone."""
    last = time.time()
    while True:
        time.sleep(poll)
        st = state()
        if not st:
            return
        last = idle_since(last, bool(clients(st)), time.time())
        if time.time() - last > IDLE:
            with _Lock():
                if state() and not clients(st):
                    _stop(st)
            return


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    if cmd == "watch":
        watch()
    elif cmd == "stop":
        print("stopped" if stop() else "not running")
    else:
        print(json.dumps(status()))

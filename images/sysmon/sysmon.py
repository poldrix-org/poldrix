"""sysmon: the numbers behind Studio's admin Status page, and nothing else.

Studio must never hold the Docker socket or see the host. This small service does, read-only, and
answers Studio alone (a shared secret, on an internal network only the two of them are on) with
*aggregates*:

* GET /v1/host        host CPU / load / memory / swap / disk and network IO / filesystems / uptime,
                      the last NAS backup, and an hour of history (sampled every 5 s, in memory)
* GET /v1/containers  the stack's containers (compose project, per-user notebook servers, pipeline
                      runs, test sources): name, a few whitelisted labels, state, health, restart
                      count, exit code, memory limit, CPU %, memory, network and block IO
* GET /v1/docker-df   Docker's disk usage: images, containers, build cache, volume sizes
* GET /healthz        "ok" (no data, no secret: the healthcheck)

What it never does: forward a request to Docker, call anything but a fixed list of GET endpoints,
or return a field it didn't pick (no container environment, command, mounts, health check output
or labels outside LABELS; inspect output is reduced to state numbers before anything else sees it).
The Docker socket is mounted read-only, which only stops the socket file from being replaced: the
API behind it is not read-only, so the guarantee is this code (GET only, see docker_get).

Host numbers come from the host's /proc mounted read-only (stat, loadavg, meminfo, uptime,
diskstats, the host network namespace's 1/net/dev), filesystem usage from statvfs on read-only
mounts (one per filesystem to report: a harmless file or directory on it, never read), and the
time of the last backup the NAS stored from /var/backups/poldrix/last-ok (a snapshot id). Next to it, and read the same way:
where backups are kept (kept-at) and how big the local copy is (size), written by poldrix-backup, and the last restore
test's result (restore-test), left by scripts/dr_verify_drill.py; each is checked and reduced here.
"""
import asyncio
import hmac
import json
import os
import re
import sys
import time
from collections import deque

from aiohttp import ClientSession, ClientTimeout, UnixConnector, web

SOCK = os.environ.get("SYSMON_SOCKET", "/var/run/docker.sock")
PROC = os.environ.get("SYSMON_PROC", "/host/proc")
SECRET = os.environ.get("SYSMON_SECRET", "")
PROJECT = os.environ.get("SYSMON_PROJECT", "poldrix")
# "<what it is on the host>=<where it's mounted here>", comma-separated
FILESYSTEMS = os.environ.get(
    "SYSMON_FS", "/=/host/fs/root,/var/lib/docker=/host/fs/docker,/var/backups/poldrix=/host/fs/backups")
BACKUP_MARK = os.environ.get("SYSMON_BACKUP_MARK", "/host/fs/backups/last-ok")
# the host's /etc/hostname (also the root filesystem's statvfs mount): the UTS name in /proc is ours
HOSTNAME_FILE = os.environ.get("SYSMON_HOSTNAME_FILE", "/host/fs/root")
INTERVAL = 5                                   # host sampling, seconds
HISTORY = 720                                  # one hour at INTERVAL
CONTAINERS_TTL = 3                             # several viewers share one Docker round
DF_TTL = 300                                   # `system df` walks every volume: rarely
DF_TIMEOUT = 120                               # ... and takes its time on a full disk (Capacity waits for it, once a day)
LABELS = ("com.docker.compose.project", "com.docker.compose.service", "com.docker.compose.oneoff",
          "poldrix.role", "poldrix.guard", "poldrix.run_id")      # (a pipeline run's: Studio's Observatory heats its pipeline)
ROLES = ("pipeline-run", "test-source")
NB_PREFIX = "poldrix-nb-"
CID = re.compile(r"^[0-9a-f]{64}$")
DOCKER_PATHS = (re.compile(r"^/containers/json\?all=1$"),
                re.compile(r"^/containers/[0-9a-f]{64}/json$"),
                re.compile(r"^/containers/[0-9a-f]{64}/stats\?stream=false&one-shot=true$"),
                re.compile(r"^/system/df$"))
# interfaces that are Docker's own (their traffic is the containers', counted there)
VIRTUAL_IF = re.compile(r"^(lo|veth|br-|docker|poldrix-|virbr)")
WHOLE_DISK = re.compile(r"^(sd[a-z]+|vd[a-z]+|xvd[a-z]+|hd[a-z]+|nvme\d+n\d+|mmcblk\d+)$")
SNAPSHOT_ID = re.compile(r"^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})Z$")


def log(*a):
    print("sysmon:", *a, file=sys.stderr, flush=True)


# ── host ────────────────────────────────────────────────────────────────────
def read(path: str, limit: int = 1 << 20) -> str:
    with open(path) as f:
        return f.read(limit)


def parse_stat(text: str) -> dict[str, tuple[int, int, int]]:
    """/proc/stat cpu lines -> {"cpu": (busy, iowait, total), "cpu0": ...} in jiffies."""
    out = {}
    for line in text.splitlines():
        if not line.startswith("cpu"):
            continue
        name, *vals = line.split()
        v = [int(x) for x in vals[:8]] + [0] * (8 - len(vals[:8]))
        user, nice, system, idle, iowait, irq, softirq, steal = v
        out[name] = (user + nice + system + irq + softirq + steal, iowait, sum(v))
    return out


def cpu_pct(prev: tuple | None, cur: tuple) -> tuple[float | None, float | None]:
    """(busy %, iowait %) between two samples of one cpu line."""
    if not prev or cur[2] <= prev[2]:
        return None, None
    dt = cur[2] - prev[2]
    return round(100 * (cur[0] - prev[0]) / dt, 1), round(100 * (cur[1] - prev[1]) / dt, 1)


def parse_meminfo(text: str) -> dict:
    kb = {}
    for line in text.splitlines():
        k, _, rest = line.partition(":")
        parts = rest.split()
        if parts and parts[0].isdigit():
            kb[k] = int(parts[0]) * 1024
    total, avail = kb.get("MemTotal", 0), kb.get("MemAvailable", 0)
    return {"total": total, "available": avail, "used": max(0, total - avail),
            "cached": kb.get("Cached", 0) + kb.get("Buffers", 0),
            "swap_total": kb.get("SwapTotal", 0), "swap_used": max(0, kb.get("SwapTotal", 0) - kb.get("SwapFree", 0))}


def parse_diskstats(text: str) -> dict[str, tuple[int, int, int]]:
    """Whole disks only (partitions would count twice): {name: (read bytes, written bytes, ms busy)}."""
    out = {}
    for line in text.splitlines():
        f = line.split()
        if len(f) >= 14 and WHOLE_DISK.match(f[2]):
            out[f[2]] = (int(f[5]) * 512, int(f[9]) * 512, int(f[12]))
    return out


def parse_netdev(text: str) -> dict[str, tuple[int, int]]:
    """The host's own interfaces: {name: (rx bytes, tx bytes)}."""
    out = {}
    for line in text.splitlines()[2:]:
        name, _, rest = line.partition(":")
        name, f = name.strip(), rest.split()
        if len(f) >= 9 and not VIRTUAL_IF.match(name):
            out[name] = (int(f[0]), int(f[8]))
    return out


def rate(prev, cur, dt) -> float | None:
    if prev is None or cur is None or dt <= 0 or cur < prev:
        return None
    return round((cur - prev) / dt, 1)


def filesystems(spec: str = FILESYSTEMS) -> list[dict]:
    """statvfs of each mount; filesystems shared by several paths are one row (same st_dev)."""
    rows: dict[int, dict] = {}
    for item in filter(None, (s.strip() for s in spec.split(","))):
        label, _, path = item.partition("=")
        try:
            dev, st = os.stat(path).st_dev, os.statvfs(path)
        except OSError:
            continue
        if dev in rows:
            rows[dev]["paths"].append(label)
            continue
        total, free = st.f_blocks * st.f_frsize, st.f_bavail * st.f_frsize
        used = total - st.f_bfree * st.f_frsize
        rows[dev] = {"paths": [label], "total": total, "used": used, "free": free,
                     "pct": round(100 * used / (used + free), 1) if used + free else None,
                     "inodes_pct": round(100 * (st.f_files - st.f_ffree) / st.f_files, 1) if st.f_files else None}
    return list(rows.values())


def last_backup(path: str = BACKUP_MARK) -> float | None:
    """When the last backup was stored (poldrix-backup `run`, or a backup server's `done <id>`), from its id."""
    import calendar
    try:
        m = SNAPSHOT_ID.match(read(path, 64).strip())
    except OSError:
        return None
    return float(calendar.timegm(tuple(int(x) for x in m.groups()) + (0, 0, 0))) if m else None


def backup_stale_after(path: str = "") -> int | None:
    """How old the last backup may be before it counts as stale (poldrix-backup writes it next to last-ok: daily backups
    allow more than hourly ones); None: the platform's default."""
    try:
        n = read(path or os.path.join(os.path.dirname(BACKUP_MARK), "stale-after"), 32).strip()
    except OSError:
        return None
    return int(n) if n.isdigit() and 600 <= int(n) <= 31 * 86400 else None


def _beside(name: str, limit: int) -> str:
    """A small file next to last-ok; "" when it isn't there."""
    try:
        return read(os.path.join(os.path.dirname(BACKUP_MARK), name), limit)
    except (OSError, UnicodeDecodeError):
        return ""


def _plain(v, n: int) -> str:
    return "".join(ch for ch in str(v or "") if ch.isprintable()).strip()[:n]


def backup_kept() -> dict | None:
    """Where the last backup went, as poldrix-backup wrote it when it stored it: {"where", "disk": "same" (as the data), "server"
    (another filesystem of this server) or ""}; None: not known."""
    lines = _beside("kept-at", 1000).splitlines()
    where = _plain(lines[0], 200) if lines else ""
    disk = lines[1].strip() if len(lines) > 1 else ""
    return {"where": where, "disk": disk if disk in ("same", "server") else ""} if where else None


def backup_size() -> int | None:
    """The bytes of the local copy, as poldrix-backup measured them last."""
    n = _beside("size", 32).strip()
    return int(n) if n.isdigit() and len(n) < 19 else None


def _when(v) -> float | None:
    import datetime as dt
    try:
        d = dt.datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except ValueError:
        return None
    return (d if d.tzinfo else d.replace(tzinfo=dt.timezone.utc)).timestamp()


def restore_test() -> dict | None:
    """The last restore test (dr_verify_drill.py): when, of a backup of when, PASS, PARTIAL or FAIL, how many checks passed and
    the names of those that didn't. None: none is recorded, or what's there can't be read (status "")."""
    text = _beside("restore-test", 20000)
    if not text:
        return None
    try:
        r = json.loads(text)
        at, status = _when(r.get("verified_at")), r.get("status")
        if at is None or status not in ("PASS", "PARTIAL", "FAIL"):
            raise ValueError
        count = lambda k: r[k] if isinstance(r.get(k), int) and 0 <= r[k] < 1000 else 0          # noqa: E731
        return {"at": at, "of": _when(r.get("prepared_at")), "status": status, "passed": count("passed"), "total": count("total"),
                "open": [_plain(x, 80) for x in (r.get("open") or [])[:10] if isinstance(x, str)]}
    except (ValueError, AttributeError, TypeError):
        return {"at": None, "of": None, "status": "", "passed": 0, "total": 0, "open": []}


def hostname(path: str = "") -> str:
    try:
        name = read(path or HOSTNAME_FILE, 256).strip().split("\n")[0]
    except OSError:
        return ""
    return name if re.fullmatch(r"[A-Za-z0-9.-]{1,253}", name) else ""


class Host:
    """Samples the host every INTERVAL seconds; keeps the latest numbers and an hour of history."""

    def __init__(self, proc: str = PROC):
        self.proc = proc
        self.prev: dict | None = None
        self.latest: dict = {}
        self.history = deque(maxlen=HISTORY)

    def raw(self) -> dict:
        p = self.proc
        return {"t": time.time(), "stat": parse_stat(read(f"{p}/stat")),
                "disk": parse_diskstats(read(f"{p}/diskstats")), "net": parse_netdev(read(f"{p}/1/net/dev"))}

    def sample(self) -> dict:
        p, cur, prev = self.proc, self.raw(), self.prev
        dt = cur["t"] - prev["t"] if prev else 0
        pstat = prev["stat"] if prev else {}
        busy, iowait = cpu_pct(pstat.get("cpu"), cur["stat"]["cpu"])
        cores = [cpu_pct(pstat.get(k), v)[0] for k, v in sorted(cur["stat"].items(), key=lambda kv: (len(kv[0]), kv[0]))
                 if k != "cpu"]
        disks = []
        for name, (r, w, ms) in cur["disk"].items():
            pr = prev["disk"].get(name) if prev else None
            util = rate(pr[2], ms, dt) if pr else None
            disks.append({"name": name, "read_bps": rate(pr and pr[0], r, dt), "write_bps": rate(pr and pr[1], w, dt),
                          "util": None if util is None else min(100.0, round(util / 10, 1))})   # ms/s -> %
        nets = []
        for name, (rx, tx) in cur["net"].items():
            pn = prev["net"].get(name) if prev else None
            nets.append({"name": name, "rx_bps": rate(pn and pn[0], rx, dt), "tx_bps": rate(pn and pn[1], tx, dt)})
        load = read(f"{p}/loadavg").split()
        mem = parse_meminfo(read(f"{p}/meminfo"))
        self.latest = {
            "t": cur["t"], "hostname": hostname(),
            "uptime": float(read(f"{p}/uptime").split()[0]),
            "cpu": {"pct": busy, "iowait": iowait, "cores": cores, "n": len(cores)},
            "load": [float(x) for x in load[:3]], "mem": mem, "disks": disks, "net": nets,
            "fs": filesystems(), "backup": last_backup(), "backup_stale": backup_stale_after(),
            "backup_kept": backup_kept(), "backup_size": backup_size(), "restore_test": restore_test()}
        self.prev = cur
        if busy is not None:
            self.history.append({
                "t": round(cur["t"]), "cpu": busy, "iowait": iowait,
                "mem": round(100 * mem["used"] / mem["total"], 1) if mem["total"] else None,
                "load": float(load[0]),
                "read": sum(d["read_bps"] or 0 for d in disks), "write": sum(d["write_bps"] or 0 for d in disks),
                "rx": sum(n["rx_bps"] or 0 for n in nets), "tx": sum(n["tx_bps"] or 0 for n in nets)})
        return self.latest

    def view(self) -> dict:
        """The latest numbers plus the history, column-wise (smaller than a list of points)."""
        keys = ("t", "cpu", "iowait", "mem", "load", "read", "write", "rx", "tx")
        return {**self.latest, "history": {k: [h[k] for h in self.history] for k in keys}}


# ── Docker (GET only) ──────────────────────────────────────────────────────
async def docker_get(app, path: str):
    """The only way this service talks to Docker: GET, and only the paths in DOCKER_PATHS."""
    if not any(rx.match(path) for rx in DOCKER_PATHS):
        raise ValueError(f"not an allowed Docker call: {path}")
    slow = {"timeout": ClientTimeout(total=DF_TIMEOUT)} if path == "/system/df" else {}
    async with app["docker"].get(f"http://docker{path}", **slow) as r:
        if r.status != 200:
            return None
        return await r.json()


def wanted(c: dict, project: str = PROJECT) -> bool:
    """The stack's containers and the ones it starts: per-user notebook servers (DockerSpawner,
    named poldrix-nb-<user>), pipeline runs and test sources (poldrix.role)."""
    labels = c.get("Labels") or {}
    names = [n.lstrip("/") for n in c.get("Names") or []]
    return (labels.get("com.docker.compose.project") == project or labels.get("poldrix.role") in ROLES
            or any(n.startswith(NB_PREFIX) for n in names))


def from_inspect(info: dict) -> dict:
    """The state numbers of an inspect answer; everything else (Config.Env above all) stays here."""
    st = info.get("State") or {}
    hc = info.get("HostConfig") or {}
    health = (st.get("Health") or {}) if st.get("Running") else {}     # a stopped one's is stale
    return {"state": st.get("Status"), "exit_code": st.get("ExitCode"), "oom_killed": bool(st.get("OOMKilled")),
            "started_at": st.get("StartedAt"), "finished_at": st.get("FinishedAt"),
            "health": health.get("Status"), "failing_streak": health.get("FailingStreak"),
            "restarts": info.get("RestartCount", 0), "restart_policy": (hc.get("RestartPolicy") or {}).get("Name"),
            "mem_limit": hc.get("Memory") or None, "cpu_limit": (hc.get("NanoCpus") or 0) / 1e9 or None}


def from_stats(s: dict, prev: dict | None, now: float) -> dict:
    """CPU % (against our previous sample: a one-shot sample has no precpu), memory as `docker
    stats` shows it (without the page cache), network and block IO totals and rates."""
    cpu = s.get("cpu_stats") or {}
    total = (cpu.get("cpu_usage") or {}).get("total_usage")
    system = cpu.get("system_cpu_usage")
    ncpu = cpu.get("online_cpus") or 1
    mem = s.get("memory_stats") or {}
    usage = mem.get("usage")
    cache = (mem.get("stats") or {}).get("inactive_file", 0)
    nets = (s.get("networks") or {}).values()
    rx, tx = sum(n.get("rx_bytes", 0) for n in nets), sum(n.get("tx_bytes", 0) for n in nets)
    blk = (s.get("blkio_stats") or {}).get("io_service_bytes_recursive") or []
    br = sum(b.get("value", 0) for b in blk if str(b.get("op")).lower() == "read")
    bw = sum(b.get("value", 0) for b in blk if str(b.get("op")).lower() == "write")
    out = {"cpu_total": total, "cpu_system": system, "t": now,
           "mem": None if usage is None else max(0, usage - cache), "mem_max": mem.get("limit"),
           "net_rx": rx, "net_tx": tx, "blk_read": br, "blk_write": bw,
           "pids": (s.get("pids_stats") or {}).get("current"), "cpu": None,
           "net_rx_bps": None, "net_tx_bps": None, "blk_read_bps": None, "blk_write_bps": None}
    if prev and total is not None and system and prev.get("cpu_system") and system > prev["cpu_system"]:
        out["cpu"] = round(100 * ncpu * max(0, total - prev["cpu_total"]) / (system - prev["cpu_system"]), 1)
    if prev and now - prev["t"] < 120:
        dt = now - prev["t"]
        for k in ("net_rx", "net_tx", "blk_read", "blk_write"):
            out[f"{k}_bps"] = rate(prev[k], out[k], dt)
    return out


def summarize(c: dict, info: dict | None, stats: dict | None) -> dict:
    labels = c.get("Labels") or {}
    out = {"id": c["Id"][:12], "name": (c.get("Names") or ["?"])[0].lstrip("/"),
           "image": (c.get("Image") or "").split("@")[0], "created": c.get("Created"), "status": c.get("Status"),
           "labels": {k: labels[k] for k in LABELS if k in labels}, "state": c.get("State")}
    if info:
        out.update(from_inspect(info))
    if stats:
        out.update({k: v for k, v in stats.items() if k not in ("cpu_total", "cpu_system", "t")})
    return out


async def containers(app) -> list[dict]:
    listed = [c for c in await docker_get(app, "/containers/json?all=1") or [] if wanted(c) and CID.match(c.get("Id", ""))]
    prev, now, sem = app["stats_prev"], time.time(), asyncio.Semaphore(8)

    async def one(c):
        async with sem:
            info = await docker_get(app, f"/containers/{c['Id']}/json")
            raw = None
            if c.get("State") == "running":
                raw = await docker_get(app, f"/containers/{c['Id']}/stats?stream=false&one-shot=true")
        stats = from_stats(raw, prev.get(c["Id"]), now) if raw else None
        return c["Id"], stats, summarize(c, info, stats)
    done = [r for r in await asyncio.gather(*(one(c) for c in listed), return_exceptions=True)
            if not isinstance(r, BaseException)]
    prev.clear()                                 # (the app's state dict is fixed once it runs)
    prev.update({cid: stats for cid, stats, _ in done if stats})
    return [row for _, _, row in done]


def summarize_df(df: dict, project: str = PROJECT) -> dict:
    """`system df` reduced to sizes: the stack's volumes by name (they include the Postgres,
    SeaweedFS, Kafka data), everything else as one number."""
    images = df.get("Images") or []
    ctrs = df.get("Containers") or []
    vols = df.get("Volumes") or []
    cache = df.get("BuildCache") or []
    mine, other = [], 0
    for v in vols:
        size = max(0, (v.get("UsageData") or {}).get("Size") or 0)
        name = v.get("Name", "")
        if (v.get("Labels") or {}).get("com.docker.compose.project") == project or name.startswith(f"{project}-nb-"):
            mine.append({"name": name, "size": size, "in_use": ((v.get("UsageData") or {}).get("RefCount") or 0) > 0})
        else:
            other += size
    mine.sort(key=lambda v: -v["size"])
    return {"images": {"count": len(images), "size": df.get("LayersSize") or sum(i.get("Size", 0) for i in images),
                       "unused": sum(i.get("Size", 0) for i in images if not i.get("Containers")),
                       # (what removing the unused ones frees at least: layers another image has too aren't counted)
                       "unused_own": sum(max(0, i.get("Size", 0) - i["SharedSize"]) for i in images if not i.get("Containers") and (i.get("SharedSize") or 0) >= 0
                                         and "SharedSize" in i)},
            "containers": {"count": len(ctrs), "size": sum(c.get("SizeRw") or 0 for c in ctrs)},
            "volumes": mine, "volumes_other": other,
            "build_cache": sum(b.get("Size", 0) for b in cache if not b.get("Shared"))}


# ── HTTP ────────────────────────────────────────────────────────────────────
def authorized(request: web.Request, secret: str = "") -> bool:
    secret = secret or SECRET
    got = request.headers.get("Authorization", "")
    return bool(secret) and hmac.compare_digest(got.encode(), f"Bearer {secret}".encode())


async def cached(app, key: str, ttl: float, make):
    """One Docker round per `ttl`, shared by concurrent callers."""
    hit = app["cache"].get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    async with app["locks"].setdefault(key, asyncio.Lock()):
        hit = app["cache"].get(key)
        if hit and time.time() - hit[0] < ttl:
            return hit[1]
        val = await make()
        app["cache"][key] = (time.time(), val)
        return val


async def h_host(request):
    return web.json_response(request.app["host"].view())


async def h_containers(request):
    app = request.app
    return web.json_response({"t": time.time(), "containers": await cached(app, "containers", CONTAINERS_TTL,
                                                                            lambda: containers(app))})


async def h_df(request):
    app = request.app

    async def make():
        return {"t": time.time(), **summarize_df(await docker_get(app, "/system/df") or {})}
    return web.json_response(await cached(app, "df", DF_TTL, make))


ROUTES = {"/v1/host": h_host, "/v1/containers": h_containers, "/v1/docker-df": h_df}


async def handle(request: web.Request):
    if request.path == "/healthz" and request.method in ("GET", "HEAD"):
        return web.Response(text="ok")
    if not authorized(request, request.app["secret"]):
        return web.json_response({"error": "unauthorized"}, status=401)
    h = ROUTES.get(request.path)
    if h is None:
        return web.json_response({"error": "not found"}, status=404)
    if request.method != "GET":
        return web.json_response({"error": "read-only"}, status=405)
    try:
        return await h(request)
    except Exception as e:                       # the page shows "collector error", never a trace
        log("error", request.path, repr(e))
        return web.json_response({"error": type(e).__name__}, status=502)


async def sampler(app):
    while True:
        try:
            app["host"].sample()
        except Exception as e:
            log("host sample failed:", repr(e))
        await asyncio.sleep(INTERVAL)


async def start(app):
    app["docker"] = ClientSession(connector=UnixConnector(path=SOCK), timeout=ClientTimeout(total=20))
    app["task"] = asyncio.create_task(sampler(app))


async def stop(app):
    app["task"].cancel()
    await app["docker"].close()


def make_app(secret: str = "", proc: str = PROC, background: bool = True):
    app = web.Application(client_max_size=4096)          # nothing to upload
    app["secret"] = secret or SECRET
    app["host"] = Host(proc)
    app["cache"], app["locks"], app["stats_prev"] = {}, {}, {}
    if background:
        app.on_startup.append(start)
        app.on_cleanup.append(stop)
    app.router.add_route("*", "/{tail:.*}", handle)
    return app


if __name__ == "__main__":
    if len(SECRET) < 16:
        sys.exit("sysmon: SYSMON_SECRET must be set (16+ characters; scripts/gen-env.sh)")
    web.run_app(make_app(), host="0.0.0.0", port=int(os.environ.get("SYSMON_PORT", "9100")),
                access_log=None, print=None)

"""docker-guard: the Docker API, cut down to what JupyterHub (DockerSpawner) and Studio (pipeline
runs: studio/app/launcher.py) need. Neither mounts the Docker socket, which is root on the host
for anyone who takes over either process. Through the guard they can only:

* create containers from the platform's own images (GUARD_IMAGES prefixes), attached only to the
  user-code networks (GUARD_NETWORKS), with named volumes matching GUARD_VOLUME_PREFIX and
  nothing that reaches the host: no privileged mode, added capabilities, devices, host
  namespaces, bind mounts, volume driver options, sysctls or public ports; the only security option
  is no-new-privileges, and capabilities come back only after dropping ALL (SETUID/SETGID/
  AUDIT_WRITE, for the pipeline sandbox's sudo); never as uid or gid 0, nor without a user when
  the image's own is root; logs only to the local drivers (json-file, local: another would make
  dockerd, on the host's network, connect anywhere); never without a process limit, nor with the
  out-of-memory killer off;
* inspect / start / stop / kill / wait / remove / read logs of containers the guard created
  (label poldrix.guard), so other containers' configuration (and secrets) stay out of reach;
  inspect answers without the container's environment (it holds its user's tokens);
* inspect and pull allowed images, inspect allowed networks and connect guarded containers to them.

Everything else (exec, other containers, volumes, images, swarm, system) gets a 403.
"""
import json
import os
import re
import sys

from aiohttp import ClientSession, ClientTimeout, UnixConnector, web

SOCK = os.environ.get("GUARD_SOCKET", "/var/run/docker.sock")
IMAGES = tuple(p for p in os.environ.get("GUARD_IMAGES", "ghcr.io/poldrix-org/poldrix-").split(",") if p)
NETWORKS = {n for n in os.environ.get("GUARD_NETWORKS", "poldrix_nb,poldrix_pipelines").split(",") if n}
VOLUME_PREFIX = os.environ.get("GUARD_VOLUME_PREFIX", "poldrix-nb-")
LABEL = "poldrix.guard"
VERSION = re.compile(r"^/v\d+(\.\d+)?(?=/)")
NAME = r"([A-Za-z0-9][A-Za-z0-9_.-]*)"
FORWARD_HEADERS = ("content-type", "x-registry-auth")
BACK_HEADERS = ("content-type", "api-version", "docker-experimental", "ostype", "server")


OOM_SCORE = 500
PIDS_LIMIT = int(os.environ.get("GUARD_PIDS_LIMIT", "4096"))


NNP = ("no-new-privileges", "no-new-privileges:true", "no-new-privileges=true")
LOG_DRIVERS = ("json-file", "local")
CAP_ADD_OK = {"SETUID", "SETGID", "AUDIT_WRITE"}


class Denied(Exception):
    pass


def _is_root(user) -> bool:
    """uid (or group) 0 in any spelling: "root", "0", "00", "0:0", "1000:0", "root:users"."""
    for part in str(user or "").split(":")[:2]:
        p = part.strip()
        if p == "root" or (p.isdigit() and int(p) == 0):
            return True
    return False


def log(*a):
    print("docker-guard:", *a, file=sys.stderr, flush=True)


def image_ok(ref: str) -> bool:
    return bool(ref) and ref.startswith(IMAGES) and ".." not in ref


def check_create(body: dict) -> dict:
    hc = body.get("HostConfig") or {}
    bad = []
    if not image_ok(body.get("Image", "")):
        bad.append(f"image {body.get('Image')!r}")
    if hc.get("NetworkMode") not in NETWORKS:
        bad.append(f"network {hc.get('NetworkMode')!r}")
    for net in ((body.get("NetworkingConfig") or {}).get("EndpointsConfig") or {}):
        if net not in NETWORKS:
            bad.append(f"network {net!r}")
    for key in ("Privileged", "PublishAllPorts"):
        if hc.get(key):
            bad.append(key)
    for key in ("Devices", "DeviceRequests", "DeviceCgroupRules", "VolumesFrom", "Links",
                "Sysctls", "CgroupParent", "GroupAdd"):
        if hc.get(key):
            bad.append(key)
    # hardening only: no-new-privileges may be asked for (nothing else), and capabilities may be
    # added back only after dropping ALL, and only the few sudo needs (pipeline runs' sandbox)
    if any(o not in NNP for o in hc.get("SecurityOpt") or []):
        bad.append(f"SecurityOpt={hc.get('SecurityOpt')}")
    if hc.get("CapAdd"):
        drop = {str(c).upper().removeprefix("CAP_") for c in hc.get("CapDrop") or []}
        add = {str(c).upper().removeprefix("CAP_") for c in hc["CapAdd"]}
        if "ALL" not in drop or not add <= CAP_ADD_OK:
            bad.append(f"CapAdd={hc['CapAdd']}")
    for key, okv in (("PidMode", ""), ("UTSMode", ""), ("UsernsMode", ""), ("CgroupnsMode", "private")):
        if hc.get(key) not in (None, "", okv):
            bad.append(f"{key}={hc.get(key)}")
    if hc.get("IpcMode") not in (None, "", "private", "shareable", "none"):
        bad.append(f"IpcMode={hc.get('IpcMode')}")
    if hc.get("Runtime") not in (None, "", "runc"):
        bad.append(f"Runtime={hc.get('Runtime')}")
    # Docker's masked / read-only /proc paths are a container's protection: a request may not
    # clear them (an empty list would leave /proc/sys writable), nor run the container as root
    for key in ("MaskedPaths", "ReadonlyPaths"):
        if hc.get(key) is not None:
            bad.append(key)
    if _is_root(body.get("User")):
        bad.append(f"User={body.get('User')}")
    log_type = (hc.get("LogConfig") or {}).get("Type")
    if log_type not in (None, "", *LOG_DRIVERS):            # (syslog, gelf, fluentd, …: dockerd connects where it says)
        bad.append(f"LogConfig.Type={log_type}")
    if hc.get("OomKillDisable"):
        bad.append("OomKillDisable")
    for b in hc.get("Binds") or []:
        src = b.split(":", 1)[0]
        if not (src.startswith(VOLUME_PREFIX) and "/" not in src):
            bad.append(f"bind {src!r}")
    for m in hc.get("Mounts") or []:
        t = m.get("Type")
        if t == "tmpfs":
            continue
        if t != "volume" or not str(m.get("Source", "")).startswith(VOLUME_PREFIX) or "/" in str(m.get("Source")):
            bad.append(f"mount {m.get('Type')}:{m.get('Source')!r}")
        if (m.get("VolumeOptions") or {}).get("DriverConfig"):
            bad.append("volume driver options")
    for port, binds in (hc.get("PortBindings") or {}).items():
        for pb in binds or []:
            if (pb or {}).get("HostIp") not in ("127.0.0.1", "::1"):
                bad.append(f"public port {port}")
    if bad:
        raise Denied("container create refused: " + ", ".join(bad))
    pids = hc.get("PidsLimit")
    if not isinstance(pids, int) or isinstance(pids, bool) or not 0 < pids <= PIDS_LIMIT:   # (none, 0, -1 unlimited, or too many)
        body["HostConfig"] = {**hc, "PidsLimit": PIDS_LIMIT}  # a fork bomb in user code stays in its container
    # when the server itself runs out of memory, the kernel ends a notebook or a run before the database or the storage
    body["HostConfig"] = {**body["HostConfig"], "OomScoreAdj": OOM_SCORE}
    body.setdefault("Labels", {})
    body["Labels"] = {**(body["Labels"] or {}), LABEL: "1"}
    return body


async def upstream_json(app, path):
    async with app["docker"].get(f"http://docker{path}") as r:
        return r.status, (await r.json() if r.status == 200 else None)


async def image_user_ok(app, image: str):
    """A container without a user runs as its image's: refused when that's root (or unset, which is root). An image Docker
    doesn't have passes: the create answers 404 itself (and the caller pulls it)."""
    status, info = await upstream_json(app, f"/images/{image}/json")
    if status == 404:
        return
    user = ((info or {}).get("Config") or {}).get("User") if status == 200 else None
    if status != 200 or not str(user or "").strip() or _is_root(user):
        raise Denied(f"User unset and the image {image!r} runs as {user or 'root'}: name a non-root User")


async def guarded(app, ref):
    """The container must exist with our label (a missing one passes: Docker answers 404)."""
    status, info = await upstream_json(app, f"/containers/{ref}/json")
    if status == 404:
        return
    if status != 200 or ((info.get("Config") or {}).get("Labels") or {}).get(LABEL) != "1":
        raise Denied(f"container {ref} wasn't created through the guard")


async def network_ok(app, ref):
    if ref in NETWORKS:
        return
    status, info = await upstream_json(app, f"/networks/{ref}")
    if status != 200 or info.get("Name") not in NETWORKS:
        raise Denied(f"network {ref}")


async def authorize(app, method, path, query, raw: bytes) -> bytes:
    if (method in ("GET", "HEAD") and path in ("/_ping", "/version")):
        return raw
    if method == "GET" and (m := re.fullmatch(r"/images/(.+)/json", path)):
        if not image_ok(m.group(1)):
            raise Denied(f"image {m.group(1)}")
        return raw
    if method == "POST" and path == "/images/create":
        ref = query.get("fromImage", "")
        if not image_ok(ref) or query.get("fromSrc"):
            raise Denied(f"pull {ref}")
        return raw
    if method == "POST" and path == "/containers/create":
        body = check_create(json.loads(raw or b"{}"))
        if not str(body.get("User") or "").strip():
            await image_user_ok(app, body["Image"])
        return json.dumps(body).encode()
    if m := re.fullmatch(rf"/containers/{NAME}(/json|/start|/stop|/kill|/wait|/logs|/restart)?", path):
        sub = m.group(2) or ""
        allowed = {"": ("DELETE",), "/json": ("GET",), "/logs": ("GET",)}.get(sub, ("POST",))
        if method not in allowed:
            raise Denied(f"{method} {path}")
        await guarded(app, m.group(1))
        return raw
    if method == "GET" and (m := re.fullmatch(rf"/networks/{NAME}", path)):
        await network_ok(app, m.group(1))
        return raw
    if method == "POST" and (m := re.fullmatch(rf"/networks/{NAME}/connect", path)):
        await network_ok(app, m.group(1))
        await guarded(app, (json.loads(raw or b"{}")).get("Container", ""))
        return raw
    raise Denied(f"{method} {path}")


async def handle(request: web.Request):
    app = request.app
    path = VERSION.sub("", request.path)
    raw = await request.read()
    try:
        raw = await authorize(app, request.method, path, request.query, raw)
    except (Denied, ValueError) as e:
        log("DENY", request.method, request.path, "-", e)
        return web.json_response({"message": f"docker-guard: {e}"}, status=403)
    headers = {k: v for k, v in request.headers.items() if k.lower() in FORWARD_HEADERS}
    if request.method == "GET" and re.fullmatch(rf"/containers/{NAME}/json", path):
        # a container's environment holds its user's tokens: the callers never need it back
        async with app["docker"].get(f"http://docker{request.path_qs}") as up:
            body = await up.read()
            if up.status == 200:
                info = json.loads(body)
                if isinstance(info.get("Config"), dict):
                    info["Config"]["Env"] = []
                body = json.dumps(info).encode()
            return web.Response(status=up.status, body=body, headers={
                k: v for k, v in up.headers.items() if k.lower() in BACK_HEADERS})
    async with app["docker"].request(request.method, f"http://docker{request.path_qs}",
                                     data=raw or None, headers=headers) as up:
        resp = web.StreamResponse(status=up.status, headers={
            k: v for k, v in up.headers.items() if k.lower() in BACK_HEADERS})
        await resp.prepare(request)
        async for chunk in up.content.iter_any():
            await resp.write(chunk)
        await resp.write_eof()
        if request.method != "GET" or up.status >= 400:
            log(up.status, request.method, request.path)
        return resp


async def start(app):
    app["docker"] = ClientSession(connector=UnixConnector(path=SOCK), timeout=ClientTimeout(total=None))


async def stop(app):
    await app["docker"].close()


def make_app():
    app = web.Application(client_max_size=4 * 1024 * 1024)
    app.on_startup.append(start)
    app.on_cleanup.append(stop)
    app.router.add_route("*", "/{tail:.*}", handle)
    return app


if __name__ == "__main__":
    web.run_app(make_app(), host="0.0.0.0", port=int(os.environ.get("GUARD_PORT", "2375")),
                access_log=None, print=None)

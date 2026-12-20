"""A pipeline run's container, through docker-guard (images/docker-guard/guard.py), which lets Studio create containers
only from the platform's images, on the user-code networks, without host access, and touch only the containers it
created.

Each run: the pipelines image (python -m poldrix_pipelines.run), on the isolated network poldrix_pipelines (it reaches
the platform only through the public HTTPS edge), every capability dropped but the three sudo needs to start user code
as `runner` (the sandbox), MEMORY at most, CPUS at most. Its environment has the platform's domain, the run's id and its one-time run
code, and the platform's time zone (for the run's date), nothing else: no database password, no Studio secret. Studio removes the container once it has the run's end
(runs.reap), so a run that crashed still has its exit code and last lines to show."""
import json
import os
import re
import struct

import httpx

from . import config, schedules

GUARD = re.sub(r"^tcp://", "http://", os.environ.get("DOCKER_HOST", "tcp://docker-guard:2375"))
IMAGE = os.environ.get("PIPELINES_IMAGE", "")          # (compose.yaml passes it, with the release's tag: Studio's own)
NETWORK = os.environ.get("PIPELINES_NETWORK", "poldrix_pipelines")
MEMORY = int(os.environ.get("PIPELINES_RUN_MEMORY_MB", "3584")) * 2**20     # the fraud detection tutorial (pandas + SMOTE +
#                                                       LightGBM next to the Spark driver) peaks at ~2.9 GB
MAX_MEMORY = max(MEMORY, int(os.environ.get("PIPELINES_RUN_MEMORY_MAX_MB", "7168")) * 2**20)   # what a pipeline may ask for
try:                                                    # CPUs a run may use (Spark's local[*] sees as many): the host's others
    CPUS = max(0.0, float(os.environ.get("PIPELINES_RUN_CPUS", "") or 4))       # stay for Studio, Trino and the other runs; 0: no limit
except ValueError:
    CPUS = 4.0
CAPS = ["SETUID", "SETGID", "AUDIT_WRITE"]              # sudo into the sandbox (images/pipelines/Dockerfile)
COMMAND = ["python", "-m", "poldrix_pipelines.run"]
STOP_WAIT = 10                                          # seconds between SIGTERM and SIGKILL


def name(run_id: str) -> str:
    return f"poldrix-run-{run_id}"


def _image() -> str:
    if not IMAGE:
        raise RuntimeError("PIPELINES_IMAGE isn't set: compose.yaml gives Studio the pipelines image of its release")
    return IMAGE


def create_body(run_id: str, nonce: str, memory: int | None = None) -> dict:
    """The container create request of a run (`memory`: bytes, at most MAX_MEMORY; default MEMORY)."""
    env = [f"POLDRIX_DOMAIN={config.DOMAIN}", f"POLDRIX_RUN_ID={run_id}", f"POLDRIX_RUN_NONCE={nonce}",
           f"PIPELINES_TIMEZONE={schedules.TZ}"]
    hc: dict = {"NetworkMode": NETWORK, "Memory": min(memory or MEMORY, MAX_MEMORY), "CapDrop": ["ALL"], "CapAdd": CAPS, "AutoRemove": False,
                **({"NanoCpus": int(CPUS * 1e9)} if CPUS else {}),
                "LogConfig": {"Type": "json-file", "Config": {"max-size": "20m", "max-file": "2"}}}
    if config.TLS_MODE == "local":
        env += [
            "SSL_CERT_FILE=/etc/poldrix-local-ca/ca-certificates.crt",
            "REQUESTS_CA_BUNDLE=/etc/poldrix-local-ca/ca-certificates.crt",
            "CURL_CA_BUNDLE=/etc/poldrix-local-ca/ca-certificates.crt",
            "JAVA_TOOL_OPTIONS=-Djavax.net.ssl.trustStore=/etc/poldrix-local-ca/cacerts -Djavax.net.ssl.trustStorePassword=changeit",
        ]
        hc["Binds"] = ["poldrix-nb-local-ca:/etc/poldrix-local-ca:ro"]
    return {
        "Image": _image(), "Cmd": COMMAND,
        "Env": env,
        "Labels": {"poldrix.role": "pipeline-run", "poldrix.run_id": run_id},
        "HostConfig": hc,
    }


def _client() -> httpx.AsyncClient:
    return httpx.AsyncClient(base_url=GUARD, timeout=httpx.Timeout(60, read=600))


class Refused(RuntimeError):
    """docker-guard or Docker said no to the request itself (4xx): trying again won't help."""


class ImageMissing(RuntimeError):
    """The pipelines image isn't on the host: pull() it, then start again."""


def _fail(r: httpx.Response, what: str):
    """Raise for an answer that isn't the one wanted: Refused for a 4xx (the run fails), RuntimeError for the rest
    (docker-guard away or Docker busy: the run waits and is started again)."""
    try:
        msg = r.json().get("message") or r.text
    except ValueError:
        msg = r.text
    text = f"{what}: {r.status_code} {str(msg)[:300]}"
    raise (Refused if 400 <= r.status_code < 500 else RuntimeError)(text)


async def pull():
    """Pull the pipelines image (minutes, the first time): run outside the queue's loop (runs.dispatch)."""
    image = _image()
    repo, _, tag = image.rpartition(":") if ":" in image.rsplit("/", 1)[-1] else (image, "", "latest")   # (Docker's own default)
    async with _client() as h:
        r = await h.post("/images/create", params={"fromImage": repo, "tag": tag})
    if r.status_code != 200:
        _fail(r, f"pulling {IMAGE}")


async def start(run_id: str, nonce: str, memory: int | None = None) -> str:
    """Create and start a run's container; its name (runs keep it as the container's reference). ImageMissing when the
    image isn't there yet. A container of this run left by an earlier try (its answer lost) is replaced."""
    ref = name(run_id)
    async with _client() as h:
        body = create_body(run_id, nonce, memory)
        r = await h.post("/containers/create", params={"name": ref}, json=body)
        if r.status_code == 409:                                     # (an earlier try's: its code is single-use anyway)
            await h.delete(f"/containers/{ref}", params={"force": "1"})
            r = await h.post("/containers/create", params={"name": ref}, json=body)
        if r.status_code == 404:
            raise ImageMissing(f"{IMAGE} isn't on the host yet")
        if r.status_code != 201:
            _fail(r, "creating the run's container")
        s = await h.post(f"/containers/{ref}/start")
        if s.status_code not in (204, 304):
            await h.delete(f"/containers/{ref}", params={"force": "1"})
            _fail(s, "starting the run's container")
    return ref


async def inspect(ref: str) -> dict | None:
    """The container's state (Docker's inspect answer, without its environment); None when it's gone."""
    async with _client() as h:
        r = await h.get(f"/containers/{ref}/json")
    if r.status_code == 404:
        return None
    if r.status_code != 200:
        _fail(r, "looking at the run's container")
    return r.json()


async def stop(ref: str):
    async with _client() as h:
        r = await h.post(f"/containers/{ref}/stop", params={"t": str(STOP_WAIT)}, timeout=STOP_WAIT + 30)
    if r.status_code not in (204, 304, 404):
        _fail(r, "stopping the run's container")


async def remove(ref: str):
    async with _client() as h:
        r = await h.delete(f"/containers/{ref}", params={"force": "1"})
    if r.status_code not in (204, 404):
        _fail(r, "removing the run's container")


def demux(raw: bytes) -> str:
    """Docker's log stream without a TTY: frames of [stream, 0, 0, 0, size (4 bytes)] + data."""
    out, i = [], 0
    while i + 8 <= len(raw) and raw[i] in (0, 1, 2) and raw[i + 1:i + 4] == b"\0\0\0":
        size = struct.unpack(">I", raw[i + 4:i + 8])[0]
        out.append(raw[i + 8:i + 8 + size])
        i += 8 + size
    if i < len(raw):                                                 # (not framed: as it is)
        out.append(raw[i:])
    return b"".join(out).decode("utf-8", "replace")


async def tail(ref: str, n: int = 20) -> list[str]:
    """The container's last n lines of output."""
    async with _client() as h:
        r = await h.get(f"/containers/{ref}/logs", params={"stdout": "1", "stderr": "1", "tail": str(n)})
    if r.status_code != 200:
        return []
    return [ln for ln in demux(r.content).splitlines() if ln.strip()][-n:]


def describe() -> dict:
    """What runs get, for the admin Runs page."""
    return {"image": IMAGE, "network": NETWORK, "memory_mb": MEMORY // 2**20, "caps": CAPS,
            "command": " ".join(COMMAND), "env": json.dumps(["POLDRIX_DOMAIN", "POLDRIX_RUN_ID", "POLDRIX_RUN_NONCE"])}

"""Studio's run launcher (launcher.py) against a fake docker-guard: what it asks to create, how it starts, pulls a
missing image, cleans up a container that didn't start, and reads a stopped container's last lines."""
import asyncio
import json
import struct

import httpx
import pytest

from app import launcher


@pytest.fixture
def guard(monkeypatch):
    """A fake docker-guard: the requests it got; answers by (method, path) in st["answers"]."""
    st = {"seen": [], "answers": {}}

    def handle(req: httpx.Request):
        key = (req.method, req.url.path)
        st["seen"].append((req.method, req.url.path, dict(req.url.params), json.loads(req.content) if req.content else None))
        a = st["answers"].get(key)
        if isinstance(a, list):
            a = a.pop(0)
        code, body = a or (404, {"message": "no such container"})
        return httpx.Response(code, content=body) if isinstance(body, bytes) else httpx.Response(code, json=body)
    monkeypatch.setattr(launcher, "_client", lambda: httpx.AsyncClient(base_url="http://docker-guard:2375",
                                                                       transport=httpx.MockTransport(handle)))
    return st


RID = "4b6f1c1e-0000-4000-8000-000000000001"


def test_the_create_request():
    b = launcher.create_body(RID, "the-code")
    assert b["Image"].startswith("ghcr.io/poldrix-org/poldrix-pipelines:") and b["Cmd"] == ["python", "-m", "poldrix_pipelines.run"]
    assert b["Env"] == ["POLDRIX_DOMAIN=poldrix.test", f"POLDRIX_RUN_ID={RID}", "POLDRIX_RUN_NONCE=the-code",
                        "PIPELINES_TIMEZONE=Europe/Amsterdam"]                       # (the platform's: conftest sets one)
    assert b["Labels"] == {"poldrix.role": "pipeline-run", "poldrix.run_id": RID}
    hc = b["HostConfig"]
    assert hc["NetworkMode"] == "poldrix_pipelines" and hc["Memory"] == 3584 * 2**20
    assert hc["CapDrop"] == ["ALL"] and hc["CapAdd"] == ["SETUID", "SETGID", "AUDIT_WRITE"] and not hc["AutoRemove"]
    assert not any(k in json.dumps(b) for k in ("PASSWORD", "SECRET", "Binds", "Privileged"))


def test_a_run_has_a_cpu_limit(monkeypatch):
    """Each run's container uses at most PIPELINES_RUN_CPUS CPUs (4 by default; 0: no limit)."""
    assert launcher.create_body(RID, "n")["HostConfig"]["NanoCpus"] == 4 * 10**9
    monkeypatch.setattr(launcher, "CPUS", 1.5)
    assert launcher.create_body(RID, "n")["HostConfig"]["NanoCpus"] == 1_500_000_000
    monkeypatch.setattr(launcher, "CPUS", 0.0)
    assert "NanoCpus" not in launcher.create_body(RID, "n")["HostConfig"]


def test_start_creates_by_name_then_starts(guard):
    ref = f"poldrix-run-{RID}"
    guard["answers"] = {("POST", "/containers/create"): (201, {"Id": "abc"}), ("POST", f"/containers/{ref}/start"): (204, b"")}
    assert asyncio.run(launcher.start(RID, "n")) == ref
    (m1, p1, q1, body), (m2, p2, *_) = guard["seen"]
    assert (m1, p1, q1) == ("POST", "/containers/create", {"name": ref}) and body == launcher.create_body(RID, "n")
    assert (m2, p2) == ("POST", f"/containers/{ref}/start")


def test_a_missing_image_is_said_and_pulled_on_its_own(guard):
    guard["answers"] = {("POST", "/containers/create"): (404, {"message": "No such image"}), ("POST", "/images/create"): (200, b"{}")}
    with pytest.raises(launcher.ImageMissing):
        asyncio.run(launcher.start(RID, "n"))
    assert [s[1] for s in guard["seen"]] == ["/containers/create"]          # (no pull inside the start)
    asyncio.run(launcher.pull())
    pull = guard["seen"][-1]
    assert pull[1] == "/images/create" and pull[2] == {"fromImage": "ghcr.io/poldrix-org/poldrix-pipelines", "tag": launcher.IMAGE.rsplit(":", 1)[1]}


def test_a_container_left_by_an_earlier_try_is_replaced(guard):
    ref = f"poldrix-run-{RID}"
    guard["answers"] = {("POST", "/containers/create"): [(409, {"message": "name in use"}), (201, {"Id": "abc"})],
                        ("DELETE", f"/containers/{ref}"): (204, b""), ("POST", f"/containers/{ref}/start"): (204, b"")}
    assert asyncio.run(launcher.start(RID, "n")) == ref
    assert [(m, p) for m, p, *_ in guard["seen"]] == [("POST", "/containers/create"), ("DELETE", f"/containers/{ref}"),
                                                     ("POST", "/containers/create"), ("POST", f"/containers/{ref}/start")]


def test_refused_or_away(guard):
    guard["answers"] = {("POST", "/containers/create"): (403, {"message": "docker-guard: not allowed"})}
    with pytest.raises(launcher.Refused):
        asyncio.run(launcher.start(RID, "n"))
    guard["answers"] = {("POST", "/containers/create"): (502, {"message": "docker restarting"})}
    with pytest.raises(RuntimeError) as e:
        asyncio.run(launcher.start(RID, "n"))
    assert not isinstance(e.value, launcher.Refused)


def test_a_refused_create_or_start_raises_and_leaves_nothing(guard):
    guard["answers"] = {("POST", "/containers/create"): (403, {"message": "docker-guard: network not allowed"})}
    with pytest.raises(RuntimeError, match="network not allowed"):
        asyncio.run(launcher.start(RID, "n"))
    ref = f"poldrix-run-{RID}"
    guard["seen"].clear()
    guard["answers"] = {("POST", "/containers/create"): (201, {"Id": "abc"}), ("POST", f"/containers/{ref}/start"): (500, {"message": "oci error"}),
                        ("DELETE", f"/containers/{ref}"): (204, b"")}
    with pytest.raises(RuntimeError, match="oci error"):
        asyncio.run(launcher.start(RID, "n"))
    assert guard["seen"][-1][:3] == ("DELETE", f"/containers/{ref}", {"force": "1"})


def test_inspect_stop_remove_and_the_last_lines(guard):
    ref = f"poldrix-run-{RID}"
    framed = b"".join(bytes([s, 0, 0, 0]) + struct.pack(">I", len(t)) + t for s, t in ((1, b"step 1/2\n"), (2, b"Traceback\nboom\n")))
    guard["answers"] = {("GET", f"/containers/{ref}/json"): (200, {"State": {"Status": "exited", "ExitCode": 1}}),
                        ("POST", f"/containers/{ref}/stop"): (304, b""), ("DELETE", f"/containers/{ref}"): (404, {"message": "gone"}),
                        ("GET", f"/containers/{ref}/logs"): (200, framed)}
    assert asyncio.run(launcher.inspect(ref))["State"]["ExitCode"] == 1
    assert asyncio.run(launcher.inspect("poldrix-run-other")) is None
    asyncio.run(launcher.stop(ref))
    asyncio.run(launcher.remove(ref))
    assert asyncio.run(launcher.tail(ref, 2)) == ["Traceback", "boom"]
    assert launcher.demux(b"plain text\n") == "plain text\n"

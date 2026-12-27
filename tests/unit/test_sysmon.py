"""sysmon (images/sysmon/sysmon.py): the read-only collector behind the admin Status page. It holds
the Docker socket, so: only GETs of a fixed list of Docker paths, only aggregates out (never a
container's environment), only to the bearer of the shared secret."""
import asyncio
import importlib.util
import json

import pytest
from support import repo_path

spec = importlib.util.spec_from_file_location("sysmon", repo_path("images/sysmon/sysmon.py"))
sysmon = importlib.util.module_from_spec(spec)
try:
    spec.loader.exec_module(sysmon)
except ModuleNotFoundError:          # aiohttp not installed here
    pytest.skip("aiohttp missing", allow_module_level=True)

SECRET = "s3cret-for-the-tests-0123"
CID = "a" * 64
NB = "b" * 64
OTHER = "c" * 64
LISTED = [
    {"Id": CID, "Names": ["/poldrix-trino-1"], "Image": "trinodb/trino:484@sha256:abc", "State": "running",
     "Status": "Up 2 hours (healthy)", "Created": 1,
     "Labels": {"com.docker.compose.project": "poldrix", "com.docker.compose.service": "trino",
                "com.docker.compose.project.config_files": "/data/compose/25/docker-compose.yml",
                "some.vendor.label": "x"}},
    {"Id": NB, "Names": ["/poldrix-nb-alice"], "Image": "ghcr.io/poldrix-org/poldrix-notebook:latest", "State": "exited",
     "Status": "Exited (0)", "Labels": {"poldrix.guard": "1"}},
    {"Id": OTHER, "Names": ["/portainer_agent"], "Image": "portainer/agent", "State": "running", "Labels": {}},
]
INSPECT = {
    "Id": CID, "RestartCount": 2,
    "State": {"Status": "running", "Running": True, "ExitCode": 0, "StartedAt": "2026-11-23T09:00:00.123456789Z",
              "Health": {"Status": "healthy", "FailingStreak": 0, "Log": [{"Output": "token=LEAKED-HEALTH"}]}},
    "Config": {"Env": ["TRINO_CLIENT_SECRET=LEAKED-ENV", "PATH=/usr/bin"], "Cmd": ["--password", "LEAKED-CMD"],
               "Labels": {"x": "LEAKED-LABEL"}},
    "HostConfig": {"Memory": 3 << 30, "RestartPolicy": {"Name": "unless-stopped"}, "Binds": ["/secret:/s"]},
    "Mounts": [{"Source": "/var/lib/docker/volumes/LEAKED-MOUNT"}], "Args": ["LEAKED-ARGS"],
}


def stats(total, system, rx=1000, rd=0):
    return {"cpu_stats": {"cpu_usage": {"total_usage": total}, "system_cpu_usage": system, "online_cpus": 4},
            "memory_stats": {"usage": 600, "limit": 3 << 30, "stats": {"inactive_file": 100}},
            "networks": {"eth0": {"rx_bytes": rx, "tx_bytes": 10}},
            "blkio_stats": {"io_service_bytes_recursive": [{"op": "read", "value": rd}, {"op": "write", "value": 5}]},
            "pids_stats": {"current": 7}}


class FakeDocker:
    """Answers like the Docker API for the paths sysmon may ask, and records every call."""

    def __init__(self):
        self.calls = []
        self.tick = 0

    def get(self, url, **slow):
        assert not slow or url.endswith("/system/df")
        self.calls.append(("GET", url))
        path = url.removeprefix("http://docker")
        if path == "/containers/json?all=1":
            body = LISTED
        elif path == f"/containers/{CID}/json":
            body = INSPECT
        elif path == f"/containers/{NB}/json":
            body = {"State": {"Status": "exited", "ExitCode": 0, "Health": {"Status": "unhealthy"}}, "Config": {"Env": ["X=LEAKED"]}}
        elif path.startswith(f"/containers/{CID}/stats"):
            self.tick += 1
            body = stats(1_000_000 * self.tick, 10_000_000 * self.tick, rx=1000 * self.tick)
        elif path == "/system/df":
            body = {"LayersSize": 10, "Images": [{"Size": 7, "Containers": 1}, {"Size": 3, "Containers": 0}],
                    "Containers": [{"SizeRw": 4}], "BuildCache": [{"Size": 9, "Shared": False}],
                    "Volumes": [{"Name": "poldrix_poldrix-db", "Labels": {"com.docker.compose.project": "poldrix"},
                                 "UsageData": {"Size": 500, "RefCount": 1}, "Mountpoint": "/var/lib/docker/volumes/x"},
                                {"Name": "poldrix-nb-alice", "Labels": None, "UsageData": {"Size": 50, "RefCount": 0}},
                                {"Name": "deadbeef", "Labels": {}, "UsageData": {"Size": 70, "RefCount": 0}}]}
        else:
            return _Resp(404, None)
        return _Resp(200, body)

    def __getattr__(self, name):            # post/put/delete/request: never used
        raise AssertionError(f"sysmon called Docker with {name}")

    async def close(self):
        pass


class _Resp:
    def __init__(self, status, body):
        self.status, self.body = status, body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def json(self):
        return self.body


def make():
    app = sysmon.make_app(secret=SECRET, background=False)
    app["docker"] = FakeDocker()
    return app


async def _client(app):
    from aiohttp.test_utils import TestClient, TestServer
    c = TestClient(TestServer(app))
    await c.start_server()
    return c


def test_docker_calls_limited_to_fixed_gets():
    app = make()
    for bad in ("/containers/json", f"/containers/{CID}/exec", f"/containers/{CID}/logs", f"/containers/{CID}/json?x=1",
                "/containers/poldrix-trino-1/json", "/info", "/system/df?type=volume", "/containers/json?all=1&x",
                f"/containers/{CID}/../../info", "/images/json"):
        with pytest.raises(ValueError):
            asyncio.run(sysmon.docker_get(app, bad))
    assert app["docker"].calls == []


def test_inspect_reduced_to_state_numbers():
    out = sysmon.from_inspect(INSPECT)
    assert out["restarts"] == 2 and out["health"] == "healthy" and out["mem_limit"] == 3 << 30
    assert "LEAKED" not in json.dumps(out)
    # a stopped container's health is stale (the notebook-image one-shot reports "unhealthy")
    assert sysmon.from_inspect({"State": {"Status": "exited", "Health": {"Status": "unhealthy"}}})["health"] is None


def test_container_selection_and_labels():
    assert [sysmon.wanted(c) for c in LISTED] == [True, True, False]
    assert sysmon.wanted({"Names": ["/x"], "Labels": {"poldrix.role": "pipeline-run"}})
    assert sysmon.wanted({"Names": ["/poldrix-test-pg"], "Labels": {"poldrix.role": "test-source"}})
    row = sysmon.summarize(LISTED[0], INSPECT, None)
    assert row["labels"] == {"com.docker.compose.project": "poldrix", "com.docker.compose.service": "trino"}
    assert row["image"] == "trinodb/trino:484"


def test_cpu_and_rates_from_two_samples():
    a = sysmon.from_stats(stats(1_000_000, 10_000_000), None, 100.0)
    assert a["cpu"] is None and a["mem"] == 500 and a["net_rx"] == 1000 and a["pids"] == 7
    b = sysmon.from_stats(stats(2_000_000, 20_000_000, rx=6000, rd=1000), a, 105.0)
    assert b["cpu"] == 40.0                      # 4 cpus * 1e6 / 1e7
    assert b["net_rx_bps"] == 1000.0 and b["blk_read_bps"] == 200.0


def test_http_needs_the_secret_and_leaks_nothing():
    async def go():
        app = make()
        c = await _client(app)
        try:
            assert (await c.get("/healthz")).status == 200
            for headers in ({}, {"Authorization": "Bearer nope"}, {"Authorization": SECRET},
                            {"Authorization": f"Bearer {SECRET}x"}):
                r = await c.get("/v1/containers", headers=headers)
                assert r.status == 401
            assert app["docker"].calls == []           # nothing asked of Docker without the secret
            auth = {"Authorization": f"Bearer {SECRET}"}
            for path in ("/containers/json", "/v1.47/containers/json", "/v1/exec", "/_ping", "/"):
                assert (await c.get(path, headers=auth)).status == 404
            assert (await c.post("/v1/containers", headers=auth)).status == 405
            r = await c.get("/v1/containers", headers=auth)
            assert r.status == 200
            text = await r.text()
            assert "LEAKED" not in text and "config_files" not in text and "portainer" not in text
            names = [x["name"] for x in json.loads(text)["containers"]]
            assert names == ["poldrix-trino-1", "poldrix-nb-alice"]
            assert all(m == "GET" for m, _ in app["docker"].calls)
            df = await (await c.get("/v1/docker-df", headers=auth)).json()
            assert df["volumes"] == [{"name": "poldrix_poldrix-db", "size": 500, "in_use": True},
                                     {"name": "poldrix-nb-alice", "size": 50, "in_use": False}]
            assert df["volumes_other"] == 70 and df["images"]["unused"] == 3 and "Mountpoint" not in json.dumps(df)
        finally:
            await c.close()
    asyncio.run(go())


PROC_STAT = """cpu  {u} 0 {s} {i} {w} 0 0 0 0 0
cpu0 {u} 0 {s} {i} {w} 0 0 0 0 0
cpu1 0 0 0 {i} 0 0 0 0 0 0
intr 1 2 3
"""
MEMINFO = "MemTotal: 1000 kB\nMemFree: 100 kB\nMemAvailable: 400 kB\nBuffers: 10 kB\nCached: 90 kB\nSwapTotal: 0 kB\nSwapFree: 0 kB\n"
DISKSTATS = """   8       0 sda {r} 0 {rs} 0 0 0 {ws} 0 0 {ms} 0
   8       1 sda1 1 0 999999 0 0 0 999999 0 0 0 0
   7       0 loop0 1 0 999999 0 0 0 999999 0 0 0 0
"""
NETDEV = """Inter-|   Receive
 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets
    lo: 999 0 0 0 0 0 0 0 999 0 0 0 0 0 0 0
  eth0: {rx} 0 0 0 0 0 0 0 {tx} 0 0 0 0 0 0 0
veth12: 999 0 0 0 0 0 0 0 999 0 0 0 0 0 0 0
br-abc: 999 0 0 0 0 0 0 0 999 0 0 0 0 0 0 0
"""


def write_proc(root, n):
    (root / "1" / "net").mkdir(parents=True, exist_ok=True)
    (root / "stat").write_text(PROC_STAT.format(u=100 * n, s=50 * n, i=1000 * n, w=10 * n))
    (root / "meminfo").write_text(MEMINFO)
    (root / "loadavg").write_text("0.50 0.40 0.30 1/100 42\n")
    (root / "uptime").write_text("3600.5 100.0\n")
    (root / "diskstats").write_text(DISKSTATS.format(r=n, rs=2048 * n, ws=4096 * n, ms=500 * n))
    (root / "1" / "net" / "dev").write_text(NETDEV.format(rx=10_000 * n, tx=5_000 * n))


def test_host_sampling(tmp_path, monkeypatch):
    proc = tmp_path / "proc"
    write_proc(proc, 1)
    (tmp_path / "hostname").write_text("host01\n")
    (tmp_path / "last-ok").write_text("20261123T100502Z\n")
    monkeypatch.setattr(sysmon, "HOSTNAME_FILE", str(tmp_path / "hostname"))
    monkeypatch.setattr(sysmon, "filesystems", lambda: [])
    monkeypatch.setattr(sysmon, "last_backup", lambda: 1795428302.0)
    h = sysmon.Host(str(proc))
    first = h.sample()
    assert first["cpu"]["pct"] is None and h.view()["history"]["cpu"] == []
    h.prev["t"] -= 5                                 # as if sampled 5 s ago
    write_proc(proc, 2)
    v = h.sample()
    assert v["hostname"] == "host01" and v["uptime"] == 3600.5 and v["load"] == [0.5, 0.4, 0.3]
    assert v["cpu"]["pct"] == round(100 * 150 / 1160, 1) and v["cpu"]["n"] == 2 and v["cpu"]["cores"][1] == 0.0
    assert v["mem"]["used"] == 600 * 1024 and v["mem"]["available"] == 400 * 1024 and v["backup"] == 1795428302.0
    [d] = v["disks"]
    assert d["name"] == "sda" and d["read_bps"] == pytest.approx(2048 * 512 / 5, rel=.01)
    assert d["write_bps"] == pytest.approx(4096 * 512 / 5, rel=.01) and d["util"] == pytest.approx(10.0, rel=.01)
    [n] = v["net"]                                   # lo, veth*, br-* are Docker's / local
    assert n["name"] == "eth0" and n["rx_bps"] == pytest.approx(2000, rel=.01)
    assert h.view()["history"]["cpu"] == [v["cpu"]["pct"]]


def test_last_backup_and_hostname_files(tmp_path):
    p = tmp_path / "last-ok"
    p.write_text("20261123T100502Z\n")
    assert sysmon.last_backup(str(p)) == 1795428302.0
    p.write_text("rm -rf /\n")
    assert sysmon.last_backup(str(p)) is None
    assert sysmon.last_backup(str(tmp_path / "missing")) is None
    (tmp_path / "h").write_text("<script>\n")
    assert sysmon.hostname(str(tmp_path / "h")) == ""


def test_filesystems_one_row_per_device(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "b").write_text("x")
    rows = sysmon.filesystems(f"/=/{tmp_path}/a,/var/lib/docker={tmp_path}/b,/gone={tmp_path}/nope")
    assert len(rows) == 1 and rows[0]["paths"] == ["/", "/var/lib/docker"]
    assert rows[0]["total"] > 0 and 0 <= rows[0]["pct"] <= 100


def test_backup_stale_after_is_read_and_bounded(tmp_path):
    f = tmp_path / "stale-after"
    assert sysmon.backup_stale_after(str(f)) is None                     # (none: the platform's default)
    f.write_text("100800\n")
    assert sysmon.backup_stale_after(str(f)) == 100800
    for bad in ("5", "abc", str(90 * 86400), "-1"):
        f.write_text(bad)
        assert sysmon.backup_stale_after(str(f)) is None


def test_the_backups_place_size_and_last_restore_test(tmp_path, monkeypatch):
    monkeypatch.setattr(sysmon, "BACKUP_MARK", str(tmp_path / "last-ok"))
    assert (sysmon.backup_kept(), sysmon.backup_size(), sysmon.restore_test()) == (None, None, None)          # (nothing there: not known)
    (tmp_path / "kept-at").write_text("/mnt/backup/poldrix\nsame\n")
    (tmp_path / "size").write_text("123456\n")
    assert sysmon.backup_kept() == {"where": "/mnt/backup/poldrix", "disk": "same"} and sysmon.backup_size() == 123456
    (tmp_path / "kept-at").write_text("s3:https://store.example.com/b\x07" + "x" * 500 + "\n; rm\n")
    k = sysmon.backup_kept()
    assert k["disk"] == "" and len(k["where"]) == 200 and k["where"].isprintable()
    (tmp_path / "size").write_text("-5")
    assert sysmon.backup_size() is None
    good = {"verified_at": "2026-12-26T04:00:00Z", "prepared_at": "2026-12-26T03:00:00Z", "status": "PARTIAL", "passed": 4, "total": 5, "open": ["config"], "secret": "no"}
    (tmp_path / "restore-test").write_text(json.dumps(good))
    r = sysmon.restore_test()
    assert r["at"] - r["of"] == 3600 and (r["status"], r["passed"], r["total"], r["open"]) == ("PARTIAL", 4, 5, ["config"]) and "secret" not in r
    for bad in ("{", "[]", json.dumps({**good, "status": "GREAT"}), json.dumps({**good, "verified_at": "soon"})):
        (tmp_path / "restore-test").write_text(bad)
        assert sysmon.restore_test()["status"] == "" and sysmon.restore_test()["at"] is None, bad


def test_what_unused_images_take_by_themselves():
    images = [{"Size": 100, "SharedSize": 60, "Containers": 1}, {"Size": 90, "SharedSize": 60, "Containers": 0}, {"Size": 50, "SharedSize": -1, "Containers": 0}, {"Size": 40, "Containers": 0}]
    d = sysmon.summarize_df({"Images": images, "LayersSize": 200})["images"]
    assert d["size"] == 200 and d["unused"] == 180 and d["unused_own"] == 30         # (what isn't known isn't counted)

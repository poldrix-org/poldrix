"""docker-guard's policy (images/docker-guard/guard.py), on create bodies like the ones
DockerSpawner and Studio's run launcher (studio/app/launcher.py) send."""
import asyncio
import importlib.util

import pytest
from support import repo_path

spec = importlib.util.spec_from_file_location(
    "guard", repo_path("images/docker-guard/guard.py"))
guard = importlib.util.module_from_spec(spec)
try:
    spec.loader.exec_module(guard)
except ModuleNotFoundError:          # aiohttp not installed here
    pytest.skip("aiohttp missing", allow_module_level=True)


def spawner_body(**hc):
    return {"Image": "ghcr.io/poldrix-org/poldrix-notebook:latest", "Labels": {"x": "y"},
            "HostConfig": {"NetworkMode": "poldrix_nb", "Binds": ["poldrix-nb-alice:/home/jovyan/work:rw"],
                           "Memory": 2 << 30, "PortBindings": {"8888/tcp": [{"HostIp": "127.0.0.1"}]}, **hc},
            "NetworkingConfig": {"EndpointsConfig": {"poldrix_nb": {}}}}


def test_normal_creates_pass_and_get_the_label():
    out = guard.check_create(spawner_body())
    assert out["Labels"] == {"x": "y", "poldrix.guard": "1"}
    run = {"Image": "ghcr.io/poldrix-org/poldrix-pipelines:latest", "Labels": {"poldrix.role": "pipeline-run"},
           "HostConfig": {"NetworkMode": "poldrix_pipelines", "AutoRemove": True}}
    assert guard.check_create(run)["Labels"]["poldrix.guard"] == "1"


@pytest.mark.parametrize("hc", [
    {"Privileged": True}, {"CapAdd": ["SYS_ADMIN"]}, {"PidMode": "host"}, {"NetworkMode": "host"},
    {"NetworkMode": "poldrix"}, {"Binds": ["/:/host"]}, {"Binds": ["poldrix_traefik:/data"]},
    {"Mounts": [{"Type": "bind", "Source": "/", "Target": "/h"}]},
    {"Mounts": [{"Type": "volume", "Source": "poldrix-nb-x", "Target": "/h",
                 "VolumeOptions": {"DriverConfig": {"Name": "local", "Options": {"o": "bind", "device": "/"}}}}]},
    {"Devices": [{"PathOnHost": "/dev/sda"}]}, {"SecurityOpt": ["apparmor=unconfined"]},
    {"PortBindings": {"8888/tcp": [{"HostIp": ""}]}}, {"IpcMode": "host"}, {"UsernsMode": "host"},
    {"Sysctls": {"net.ipv4.ip_forward": "1"}}, {"VolumesFrom": ["poldrix-studio-1"]},
    {"MaskedPaths": []}, {"ReadonlyPaths": []},
])
def test_escapes_refused(hc):
    with pytest.raises(guard.Denied):
        guard.check_create(spawner_body(**hc))


def test_foreign_image_and_network_refused():
    with pytest.raises(guard.Denied):
        guard.check_create({**spawner_body(), "Image": "alpine"})
    with pytest.raises(guard.Denied):
        guard.check_create({**spawner_body(), "NetworkingConfig": {"EndpointsConfig": {"poldrix": {}}}})


def test_routes():
    class App(dict):
        pass
    app = App()

    async def fake_upstream(_app, path):
        if path.startswith("/containers/poldrix-nb-alice"):
            return 200, {"Config": {"Labels": {"poldrix.guard": "1"}}}
        if path.startswith("/containers/"):
            return 200, {"Config": {"Labels": {}}}
        return 404, None
    guard.upstream_json = fake_upstream
    run = lambda m, p, q=None, b=b"": asyncio.run(guard.authorize(app, m, p, q or {}, b))
    run("GET", "/_ping")
    run("GET", "/containers/poldrix-nb-alice/json")
    run("POST", "/containers/poldrix-nb-alice/stop")
    run("DELETE", "/containers/poldrix-nb-alice")
    run("POST", "/images/create", {"fromImage": "ghcr.io/poldrix-org/poldrix-notebook", "tag": "latest"})
    for m, p in [("GET", "/containers/poldrix-studio-1/json"), ("POST", "/containers/poldrix-nb-alice/exec"),
                 ("GET", "/containers/json"), ("POST", "/volumes/create"), ("GET", "/images/alpine/json"),
                 ("POST", "/images/create"), ("GET", "/info"), ("POST", "/containers/poldrix-studio-1/stop")]:
        with pytest.raises(guard.Denied):
            run(m, p)


def test_root_user_refused_and_pids_limited():
    for user in ("0", "root", "0:0", "root:root", "00", "0000", "1000:0", "jovyan:root", " 0"):
        with pytest.raises(guard.Denied):
            guard.check_create({**spawner_body(), "User": user})
    assert guard.check_create(spawner_body())["HostConfig"]["PidsLimit"] == guard.PIDS_LIMIT
    assert guard.check_create(spawner_body(PidsLimit=100))["HostConfig"]["PidsLimit"] == 100
    for asked in ({}, {"OomScoreAdj": -1000}, {"PidsLimit": 100, "OomScoreAdj": 0}):     # (they go before the database does)
        assert guard.check_create(spawner_body(**asked))["HostConfig"]["OomScoreAdj"] == guard.OOM_SCORE == 500


def test_hardening_allowed_but_nothing_more():
    """Containers may harden themselves (no-new-privileges, drop ALL and add back only what the
    pipeline sandbox's sudo needs); any other security option or added capability is refused."""
    ok = spawner_body(SecurityOpt=["no-new-privileges:true"], CapDrop=["ALL"])
    assert guard.check_create(ok)["HostConfig"]["SecurityOpt"] == ["no-new-privileges:true"]
    guard.check_create(spawner_body(CapDrop=["ALL"], CapAdd=["SETUID", "CAP_SETGID", "AUDIT_WRITE"]))
    for hc in ({"CapAdd": ["SETUID"]},                                   # without dropping ALL first
               {"CapDrop": ["ALL"], "CapAdd": ["SETUID", "NET_RAW"]},
               {"CapDrop": ["ALL"], "CapAdd": ["ALL"]},
               {"SecurityOpt": ["no-new-privileges:true", "seccomp=unconfined"]},
               {"SecurityOpt": ["no-new-privileges:false"]}):
        with pytest.raises(guard.Denied):
            guard.check_create(spawner_body(**hc))


def test_metadata_sync_dataset_tables():
    """images/metadata/sync.py: the tables a Superset dataset reads (Studio's SQL datasets use
    three-part names the OpenMetadata connector can't follow)."""
    import importlib.util, os, sys, types
    sys.modules.setdefault("requests", types.ModuleType("requests"))
    os.environ.setdefault("POLDRIX_DOMAIN", "example.test")
    path = repo_path("images/metadata/sync.py")
    spec = importlib.util.spec_from_file_location("poldrix_metadata_sync", path)
    s = importlib.util.module_from_spec(spec); spec.loader.exec_module(s)
    assert s.dataset_tables((None, None, "x", 'SELECT * FROM "sales_lh"."gold"."sales_products"')) == [("sales_lh", "gold", "sales_products")]
    assert s.dataset_tables((None, None, "x", 'select * from Lh.Dbo."My ""odd"" Table";')) == [("lh", "dbo", 'My "odd" Table')]
    assert s.dataset_tables(("lh", "gold", "orderpriority", "")) == [("lh", "gold", "orderpriority")]
    assert s.dataset_tables((None, None, "x", "")) == []


def test_studios_run_containers_pass_as_launcher_makes_them(monkeypatch):
    """The create body Studio's launcher sends for a run passes the guard as it is: the pipelines image on poldrix_pipelines,
    every capability dropped but sudo's three, its labels kept and the guard's added."""
    from app import launcher
    body = launcher.create_body("4b6f1c1e-0000-4000-8000-000000000001", "nonce")
    out = guard.check_create(body)
    assert out["Labels"] == {"poldrix.role": "pipeline-run", "poldrix.run_id": "4b6f1c1e-0000-4000-8000-000000000001",
                             "poldrix.guard": "1"}
    assert out["HostConfig"]["PidsLimit"] == guard.PIDS_LIMIT
    with pytest.raises(guard.Denied):                     # (not without dropping ALL first)
        guard.check_create({**body, "HostConfig": {**body["HostConfig"], "CapDrop": []}})


def test_guard_lets_studio_watch_and_remove_its_run_containers(monkeypatch):
    """inspect, logs, stop, wait and delete of a container the guard created; a create elsewhere is refused."""
    async def ours(app, ref):
        return None
    monkeypatch.setattr(guard, "guarded", ours)
    for method, path in (("GET", "/containers/poldrix-run-1/json"), ("GET", "/containers/poldrix-run-1/logs"),
                         ("POST", "/containers/poldrix-run-1/stop"), ("POST", "/containers/poldrix-run-1/start"),
                         ("POST", "/containers/poldrix-run-1/wait"), ("DELETE", "/containers/poldrix-run-1")):
        assert asyncio.run(guard.authorize(None, method, path, {}, b"")) == b""
    with pytest.raises(guard.Denied):
        asyncio.run(guard.authorize(None, "POST", "/containers/poldrix-run-1/exec", {}, b""))


def test_log_drivers_pids_and_oom_killer():
    """A log driver other than the local ones makes dockerd (on the host's network) connect anywhere; an
    unlimited or too high process limit is brought down; the out-of-memory killer stays on."""
    for t in ("syslog", "gelf", "fluentd", "splunk"):
        with pytest.raises(guard.Denied, match="LogConfig"):
            guard.check_create(spawner_body(LogConfig={"Type": t, "Config": {"syslog-address": "tcp://192.168.1.10:514"}}))
    for t in ("json-file", "local"):
        guard.check_create(spawner_body(LogConfig={"Type": t, "Config": {"max-size": "20m"}}))
    for pids in (-1, 0, guard.PIDS_LIMIT + 1, "10", True):
        assert guard.check_create(spawner_body(PidsLimit=pids))["HostConfig"]["PidsLimit"] == guard.PIDS_LIMIT
    with pytest.raises(guard.Denied, match="OomKillDisable"):
        guard.check_create(spawner_body(OomKillDisable=True))


def test_no_user_runs_as_the_images_and_never_as_root(monkeypatch):
    """Without a User the image's own applies: refused when that's root (or unset); an image Docker doesn't
    have yet passes (Docker answers 404 and the caller pulls it)."""
    images = {"ghcr.io/poldrix-org/poldrix-notebook:latest": "1000", "ghcr.io/poldrix-org/poldrix-tools:latest": "",
              "ghcr.io/poldrix-org/poldrix-studio:latest": "root", "ghcr.io/poldrix-org/poldrix-x:latest": "0:0"}

    async def upstream(app, path):
        for ref, user in images.items():
            if path == f"/images/{ref}/json":
                return 200, {"Config": {"User": user}}
        return 404, None
    monkeypatch.setattr(guard, "upstream_json", upstream)
    create = lambda body: asyncio.run(guard.authorize({}, "POST", "/containers/create", {}, guard.json.dumps(body).encode()))
    create(spawner_body())                                                     # (the notebook image runs as 1000)
    create({**spawner_body(), "Image": "ghcr.io/poldrix-org/poldrix-notebook:new"})          # (not pulled yet)
    create({**spawner_body(), "Image": "ghcr.io/poldrix-org/poldrix-studio:latest", "User": "1000"})
    for ref in ("ghcr.io/poldrix-org/poldrix-tools:latest", "ghcr.io/poldrix-org/poldrix-studio:latest", "ghcr.io/poldrix-org/poldrix-x:latest"):
        for user in (None, "", " "):
            with pytest.raises(guard.Denied, match="non-root User"):
                create({**spawner_body(), "Image": ref, **({"User": user} if user is not None else {})})

"""Unit tests for scripts/deploy.py (host_cpus, compose env filtering, compose & Portainer deploys, backup config)."""
import importlib.util
import io
import json
import sys
import urllib.error
from pathlib import Path
from types import SimpleNamespace

import pytest


def _load_deploy():
    for base in (Path("/srv/scripts"), Path(__file__).resolve().parents[2] / "scripts"):
        if (base / "deploy.py").exists():
            if str(base) not in sys.path:
                sys.path.insert(0, str(base))
            spec = importlib.util.spec_from_file_location("poldrix_deploy", base / "deploy.py")
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            return mod
    pytest.skip("scripts/deploy.py not mounted")


def test_host_cpus_local_remote_and_portainer(monkeypatch):
    d = _load_deploy()
    assert d.host_cpus({"POLDRIX_DEPLOY": "portainer"}) is None

    monkeypatch.setattr(d.os, "sched_getaffinity", lambda pid: {0, 1, 2, 3})
    assert d.host_cpus({"POLDRIX_DEPLOY": "compose"}) == {0, 1, 2, 3}

    monkeypatch.setattr(d, "on_host", lambda S, cmd, **kw: SimpleNamespace(returncode=0, stdout="0 2 4\n"))
    assert d.host_cpus({"POLDRIX_DEPLOY": "compose", "POLDRIX_HOST": "poldrix-staging"}) == [0, 2, 4]

    monkeypatch.setattr(d, "on_host", lambda S, cmd, **kw: SimpleNamespace(returncode=1, stdout="err"))
    assert d.host_cpus({"POLDRIX_DEPLOY": "compose", "POLDRIX_HOST": "poldrix-staging"}) is None


def test_build_stack_inputs_filters_env_and_enables_sim_profile(monkeypatch, tmp_path):
    d = _load_deploy()
    (tmp_path / "compose.yaml").write_text(
        "services:\n  studio:\n    environment:\n      - DOMAIN=${DOMAIN}\n  directory-sim:\n    profiles: [test-directory]\n"
    )
    (tmp_path / ".env").write_text(
        "# comment\nDOMAIN=demo.example\nSECRET_UNUSED=nope\nDIRECTORY_SOURCE=sim\n"
    )
    monkeypatch.setattr(d, "render", lambda txt, cpus=None, memory=None: txt)
    monkeypatch.setattr(d, "host_cpus", lambda S: {0, 1})

    compose, env, raw = d.build_stack_inputs(tmp_path, {})
    assert "profiles: [test-directory]" not in compose
    assert env == [{"name": "DOMAIN", "value": "demo.example"}]
    assert "SECRET_UNUSED=nope" in raw


def test_the_sizes_follow_the_stacks_host_not_this_machine(monkeypatch):
    d = _load_deploy()
    said = {"r": SimpleNamespace(returncode=0, stdout="MemTotal:       65873712 kB\nMemFree: 1 kB\n")}
    monkeypatch.setattr(d, "on_host", lambda S, cmd, **kw: said["r"])
    assert round(d.host_memory({"POLDRIX_HOST": "box.lan"})) == 63
    said["r"] = SimpleNamespace(returncode=255, stdout="")
    assert d.host_memory({"POLDRIX_HOST": "box.lan"}) is None              # (unknown: compose.yaml's own values)
    assert d.host_memory({"POLDRIX_DEPLOY": "portainer"}) is None
    assert d.host_memory({}) == d.sizes.host()[0] > 0


def test_deploy_compose_sets_docker_host_pull_and_errors(monkeypatch, tmp_path):
    d = _load_deploy()
    seen = {}

    def fake_run(cmd, env=None):
        seen["cmd"] = cmd
        seen["env"] = env
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(d.subprocess, "run", fake_run)
    monkeypatch.setattr(d.sys.stdout, "isatty", lambda: False)
    d.deploy_compose({"POLDRIX_HOST": "box.lan"}, "poldrix", True, "services: {}\n", [{"name": "A", "value": "1"}], tmp_path)
    assert seen["env"]["DOCKER_HOST"] == "ssh://box.lan"
    assert "--pull" in seen["cmd"] and "always" in seen["cmd"] and "--quiet-pull" in seen["cmd"]

    monkeypatch.setattr(d.subprocess, "run", lambda cmd, env=None: SimpleNamespace(returncode=2))
    with pytest.raises(SystemExit, match="docker compose up failed"):
        d.deploy_compose({}, "poldrix", False, "services: {}\n", [], tmp_path)


def test_deploy_portainer_create_update_and_failure(monkeypatch, tmp_path):
    d = _load_deploy()
    monkeypatch.setattr(d, "portainer_tls", lambda S: None)
    monkeypatch.setattr(d.time, "sleep", lambda _: None)

    with pytest.raises(SystemExit, match="PORTAINER_URL"):
        d.deploy_portainer({}, "poldrix", False, "x", [])

    cfg = tmp_path / "portainer.json"
    cfg.write_text(json.dumps({"base_url": "https://pt.lan", "api_key": "k1"}))
    with pytest.raises(SystemExit, match="PORTAINER_ENDPOINT"):
        d.deploy_portainer({"PORTAINER_CONFIG": str(cfg)}, "poldrix", False, "x", [])

    calls = []

    class Resp(io.BytesIO):
        def __enter__(self):
            return self
        def __exit__(self, *a):
            pass

    def fake_open(req, context=None, timeout=None):
        calls.append((req.get_method(), req.full_url))
        if req.get_method() == "GET" and req.full_url.endswith("/stacks"):
            return Resp(json.dumps([{"Id": 7, "Name": "poldrix", "EndpointId": 2, "DeploymentStatus": [{"Status": 1}]}]).encode())
        if req.get_method() == "PUT":
            return Resp(json.dumps({"Id": 7, "DeploymentStatus": [{"Status": 3}]}).encode())
        return Resp(json.dumps({"Id": 7, "DeploymentStatus": [{"Status": 1}]}).encode())

    monkeypatch.setattr(d.urllib.request, "urlopen", fake_open)
    d.deploy_portainer({"PORTAINER_CONFIG": str(cfg), "PORTAINER_ENDPOINT": "2"}, "poldrix", True, "services: {}", [])
    assert ("PUT", "https://pt.lan/api/stacks/7?endpointId=2") in calls

    # Failed deployment status 2 exits cleanly
    def fake_fail(req, context=None, timeout=None):
        if req.get_method() == "GET" and req.full_url.endswith("/stacks"):
            return Resp(b"[]")
        return Resp(json.dumps({"Id": 9, "DeploymentStatus": [{"Status": 2, "Message": "bad compose"}]}).encode())

    monkeypatch.setattr(d.urllib.request, "urlopen", fake_fail)
    with pytest.raises(SystemExit, match="bad compose"):
        d.deploy_portainer({"PORTAINER_URL": "https://pt.lan", "PORTAINER_API_KEY": "k", "PORTAINER_ENDPOINT": "2"}, "poldrix", False, "x", [])

    def fake_http_err(req, context=None, timeout=None):
        raise urllib.error.HTTPError(req.full_url, 500, "boom", {}, io.BytesIO(b"nope"))

    monkeypatch.setattr(d.urllib.request, "urlopen", fake_http_err)
    with pytest.raises(SystemExit, match="500"):
        d.deploy_portainer({"PORTAINER_URL": "https://pt.lan", "PORTAINER_API_KEY": "k", "PORTAINER_ENDPOINT": "2"}, "poldrix", False, "x", [])


def test_store_backup_config_ok_and_warning(monkeypatch):
    d = _load_deploy()
    monkeypatch.setattr(d.subprocess, "run", lambda *a, **kw: SimpleNamespace(returncode=0, stderr=b""))
    assert d.store_backup_config("bk.lan", "compose: 1", [{"name": "A", "value": "1"}], "BACKUP_ALERT_EMAIL=a@b\n") is True

    monkeypatch.setattr(d.subprocess, "run", lambda *a, **kw: SimpleNamespace(returncode=1, stderr=b"ssh denied"))
    assert d.store_backup_config("bk.lan", "compose: 1", [], "") is False

"""The REST API (rest.py: every MCP tool as POST /api/rest/<tool>, Files streamed) and the Poldrix command line."""
import importlib.util
import io
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app import audit, mcp_server as M, rest, tokens
from app.auth import User

ANN = User(sid="", sub="s-ann", username="ann", name="Ann", token="kc")


@pytest.fixture
def client(monkeypatch):
    from app.main import app

    async def auth(headers):
        if headers.get(b"authorization") != b"Bearer poldrix_pat_good":
            raise tokens.Invalid("send Authorization: Bearer <personal access token>")
        return ANN
    monkeypatch.setattr(M, "_authenticate", auth)
    with TestClient(app) as c:
        yield c


H = {"Authorization": "Bearer poldrix_pat_good"}


def test_every_tool_is_an_endpoint(client):
    spec = client.get("/api/rest/openapi.json").json()
    assert spec["openapi"].startswith("3.1") and spec["components"]["securitySchemes"]["bearer"]["scheme"] == "bearer"
    op = spec["paths"]["/api/rest/run_sql"]["post"]
    assert op["operationId"] == "run_sql" and "sql" in op["requestBody"]["content"]["application/json"]["schema"]["properties"]
    assert spec["paths"]["/api/rest/list_tables"]["post"]["x-read-only"] is True
    assert spec["paths"]["/api/rest/delete_workspace"]["post"]["x-destructive"] is True
    assert "/api/rest/files/{lakehouse}/{path}" in spec["paths"] and len(spec["paths"]) > 150
    assert not any(p.startswith("/api/rest/_") for p in spec["paths"])


def test_calls_act_as_the_tokens_person(client, monkeypatch):
    seen = []
    monkeypatch.setattr(audit, "record", lambda *a, **k: seen.append(a))
    r = client.post("/api/rest/whoami", headers=H)
    assert r.status_code == 200 and r.json()["username"] == "ann"
    assert client.post("/api/rest/whoami").status_code == 401
    assert client.post("/api/rest/whoami", headers={"Authorization": "Bearer nope"}).status_code == 401
    assert client.post("/api/rest/no_such_tool", headers=H).status_code == 404
    assert client.post("/api/rest/_ws", headers=H).status_code == 404               # (helpers aren't tools)
    r = client.post("/api/rest/get_workspace", headers=H, content=b"{}")
    assert r.status_code == 400 and "workspace" in r.json()["error"]                # the tool's own argument check
    r = client.post("/api/rest/get_workspace", headers=H, content=b"[1]")
    assert r.status_code == 400 and "JSON object" in r.json()["error"]


def test_tool_audits_say_api(client, monkeypatch):
    seen = []
    monkeypatch.setattr(audit, "record", lambda *a, **k: seen.append(a))
    client.post("/api/rest/create_workspace", headers=H, json={"name": "x"})        # (fails without Lakekeeper; still audited)
    assert seen and seen[-1][2] == "api"
    assert audit.VIA.get() == "mcp"                                                   # (and MCP's own calls stay "mcp")


def test_files_need_access(client, monkeypatch):
    async def lh(name, write=False):
        if name != "sales":
            raise M.ToolError(f"no lakehouse {name!r}")
        if write:
            raise M.ToolError("you're a viewer in this lakehouse's workspace")
        return "p1"
    monkeypatch.setattr(M, "_lh", lh)
    assert client.get("/api/rest/files/other/a.csv", headers=H).status_code == 404
    assert client.put("/api/rest/files/sales/a.csv", headers=H, content=b"x").status_code == 400
    assert client.get("/api/rest/files/sales/a.csv").status_code == 401
    assert client.get("/api/rest/files/sales/../x", headers=H).status_code in (400, 404)


def test_the_cli_file_is_served(client):
    r = client.get("/api/cli/poldrix.py")
    assert r.status_code == 200 and r.text.startswith("#!/usr/bin/env python3") and "def main" in r.text


# ── the command line ──────────────────────────────────────────────────────

def _cli():
    p = Path(rest.CLI)
    spec = importlib.util.spec_from_file_location("poldrix_cli", p)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_cli_commands(monkeypatch, capsys, tmp_path):
    cli = _cli()
    monkeypatch.setenv("POLDRIX_URL", "https://poldrix.test")
    monkeypatch.setenv("POLDRIX_TOKEN", "poldrix_pat_x")
    calls = []

    def fake(method, path, body=None, headers=None, stream=False, timeout=120):
        calls.append((method, path, json.loads(body) if isinstance(body, bytes) and body else body))
        name = path.rsplit("/", 1)[-1]
        if name == "list_workspaces":
            return json.dumps({"workspaces": [{"name": "Sales", "writable": True, "id": "w1"}]}).encode()
        if name == "run_sql":
            return json.dumps({"columns": ["region", "n"], "rows": [["north", 3], ["south", None]]}).encode()
        if name == "run_pipeline":
            return json.dumps({"pipeline": "Load", "pipeline_id": 4, "run_id": "r1", "status": "STARTED"}).encode()
        if name == "get_run":
            return json.dumps({"pipeline": "Load", "pipeline_id": 4, "run_id": "r1", "status": "FAILURE", "done": True, "log": ["error: boom"]}).encode()
        if method == "GET" and "/files/" in path:
            b = io.BytesIO(b"a,b\n1,2\n")
            return SimpleNamespace(read=b.read, headers={"Content-Length": "8"})
        return b"{}"
    monkeypatch.setattr(cli, "_request", fake)
    assert cli.main(["workspaces"]) == 0 and "Sales" in capsys.readouterr().out
    assert cli.main(["sql", "sales", "SELECT 1", "--csv"]) == 0
    assert capsys.readouterr().out.splitlines() == ["region,n", "north,3", "south,"]
    assert calls[-1][2] == {"lakehouse": "sales", "sql": "SELECT 1", "max_rows": 200}
    assert cli.main(["run", "Sales", "Load", "-p", "day=2026-01-01", "--wait"]) == 1      # the run failed: exit 1
    assert calls[-2][2]["parameters"] == {"day": "2026-01-01"} and "boom" in capsys.readouterr().err
    assert cli.main(["call", "list_tables", "lakehouse=sales", "n=5", "flag=true"]) == 0
    assert calls[-1][2] == {"lakehouse": "sales", "n": 5, "flag": True}
    assert cli.main(["cp", "sales:Files/in/a.csv", str(tmp_path)]) == 0
    assert (tmp_path / "a.csv").read_bytes() == b"a,b\n1,2\n" and calls[-1][:2] == ("GET", "/api/rest/files/sales/in/a.csv")
    src = tmp_path / "up.csv"
    src.write_bytes(b"x" * 10)
    assert cli.main(["cp", str(src), "sales:Files/in/"]) == 0 and calls[-1][1] == "/api/rest/files/sales/in/up.csv"
    assert cli.main(["cp", "a", "b"]) == 1                                             # neither side a lakehouse
    capsys.readouterr()


def test_cli_login_keeps_the_token_private(monkeypatch, tmp_path, capsys):
    cli = _cli()
    monkeypatch.setattr(cli, "CONFIG", tmp_path / "poldrix" / "config.json")
    monkeypatch.delenv("POLDRIX_URL", raising=False)
    monkeypatch.setenv("POLDRIX_TOKEN", "poldrix_pat_x")
    monkeypatch.setattr(cli, "call", lambda name, **a: {"username": "ann"})
    assert cli.main(["login", "poldrix.test"]) == 0
    c = json.loads(cli.CONFIG.read_text())
    assert c == {"url": "https://poldrix.test", "token": "poldrix_pat_x"} and (cli.CONFIG.stat().st_mode & 0o777) == 0o600
    assert "poldrix_pat_x" not in capsys.readouterr().out
    monkeypatch.delenv("POLDRIX_TOKEN")
    assert cli.settings() == ("https://poldrix.test", "poldrix_pat_x")


CREDS = {"endpoint": "https://s3.poldrix.test", "region": "us-east-1", "bucket": "lakehouse", "prefix": "w1/sales/Files/",
         "url": "s3://lakehouse/w1/sales/Files/", "write": False, "access_key_id": "AK", "secret_access_key": "SK",
         "session_token": "ST", "expiration": "2026-11-26T22:00:00+00:00"}


def test_cli_desktop_files(monkeypatch, tmp_path, capsys):
    import configparser
    cli = _cli()
    monkeypatch.setenv("POLDRIX_URL", "https://poldrix.test")
    monkeypatch.setenv("POLDRIX_TOKEN", "poldrix_pat_x")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "aws" / "config"))
    monkeypatch.setenv("RCLONE_CONFIG", str(tmp_path / "rclone.conf"))
    monkeypatch.setattr(cli, "CACHE", tmp_path / "cache")
    asked = []
    monkeypatch.setattr(cli, "_request", lambda m, path, *a, **k: asked.append(path) or json.dumps(CREDS).encode())
    assert cli.main(["creds", "sales"]) == 0
    assert json.loads(capsys.readouterr().out) == {"Version": 1, "AccessKeyId": "AK", "SecretAccessKey": "SK", "SessionToken": "ST",
                                                   "Expiration": "2026-11-26T22:00:00+00:00"}
    assert asked[-1] == "/api/rest/files-credentials/sales"
    CREDS["expiration"] = "2999-01-01T00:00:00+00:00"
    assert cli.main(["creds", "sales", "--write", "--env"]) == 0 and asked[-1].endswith("?write=true")
    n = len(asked)
    assert cli.main(["creds", "sales", "--write"]) == 0 and len(asked) == n            # kept until shortly before they run out
    assert ((tmp_path / "cache").stat().st_mode & 0o777) == 0o700
    assert cli.main(["creds", "x;rm -rf ~"]) == 1                                     # not a lakehouse name
    assert "export AWS_SESSION_TOKEN=ST" in capsys.readouterr().out
    (tmp_path / "rclone.conf").write_text("# my remotes\n[mine]\ntype = local\n")    # someone's own remote, comment and all, stays
    (tmp_path / "aws").mkdir()
    (tmp_path / "aws" / "config").write_text("# work\n[default]\nregion = eu-west-1\n")
    assert cli.main(["desktop", "sales", "--write"]) == 0
    assert cli.main(["desktop", "sales", "--write"]) == 0                              # again: the same, once
    text = (tmp_path / "rclone.conf").read_text()
    assert text.startswith("# my remotes\n[mine]") and text.count("[poldrix-sales]") == 1
    assert (tmp_path / "aws" / "config").read_text().startswith("# work\n[default]\nregion = eu-west-1")
    r = configparser.RawConfigParser()
    r.read(tmp_path / "rclone.conf")
    assert r["mine"]["type"] == "local" and r["poldrix-sales"]["remote"] == "poldrix-sales-s3:lakehouse/w1/sales/Files"
    assert r["poldrix-sales-s3"]["profile"] == "poldrix-sales" and r["poldrix-sales-s3"]["endpoint"] == "https://s3.poldrix.test"
    aws = configparser.RawConfigParser()
    aws.read(tmp_path / "aws" / "config")
    assert aws["profile poldrix-sales"]["credential_process"].endswith("creds sales --write") and "addressing_style = path" in aws["profile poldrix-sales"]["s3"]
    assert ((tmp_path / "rclone.conf").stat().st_mode & 0o777) == 0o600
    assert "rclone mount poldrix-sales:" in capsys.readouterr().out
    (tmp_path / "rclone.conf").write_text("[poldrix-other]\ntype = sftp\n")          # one of their own by that name: left alone
    assert cli.main(["desktop", "other"]) == 1 and "leaves it alone" in capsys.readouterr().err


def test_files_credentials_need_a_token(client, monkeypatch):
    from app import api
    seen = []

    async def creds(user, lakehouse, write=False, attached=""):
        seen.append((user.username, lakehouse, write))
        return CREDS
    monkeypatch.setattr(api, "files_credentials_for", creds)
    monkeypatch.setattr(audit, "record", lambda *a, **k: None)
    assert client.get("/api/rest/files-credentials/sales").status_code == 401
    r = client.get("/api/rest/files-credentials/sales?write=true", headers=H)
    assert r.status_code == 200 and r.json()["session_token"] == "ST" and seen == [("ann", "sales", True)]

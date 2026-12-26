"""Unit tests for previously 0%-covered container runtime helpers:
- images/notebook-collab/poldrix_authorizer.py
- images/notebook/poldrix_viewsec.py
- images/filesql/relay.py
"""
import asyncio
import importlib.util
import sys
import types
from pathlib import Path
from types import SimpleNamespace

import pytest


def _images_root() -> Path:
    for base in (Path("/srv/images"), Path(__file__).resolve().parents[2] / "images"):
        if base.exists():
            return base
    pytest.skip("images/ not mounted")


def _load_mod(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_collab_workspace_authorizer(monkeypatch):
    # Stub jupyter_server.auth.authorizer.Authorizer so tests run without jupyter_server installed
    js_pkg = types.ModuleType("jupyter_server")
    auth_pkg = types.ModuleType("jupyter_server.auth")
    authz_mod = types.ModuleType("jupyter_server.auth.authorizer")

    class DummyAuthorizer:
        def __init__(self):
            self.log = SimpleNamespace(info=lambda *a, **kw: None)

    authz_mod.Authorizer = DummyAuthorizer
    monkeypatch.setitem(sys.modules, "jupyter_server", js_pkg)
    monkeypatch.setitem(sys.modules, "jupyter_server.auth", auth_pkg)
    monkeypatch.setitem(sys.modules, "jupyter_server.auth.authorizer", authz_mod)

    mod = _load_mod("poldrix_authorizer_test", _images_root() / "notebook-collab" / "poldrix_authorizer.py")
    monkeypatch.setenv("JUPYTERHUB_USER", "owner-bot")
    monkeypatch.setenv("JUPYTERHUB_API_URL", "http://hub.local/api")
    monkeypatch.setenv("JUPYTERHUB_API_TOKEN", "tok")
    monkeypatch.setenv("POLDRIX_COLLAB_WRITERS", "ws-writers")
    mod._cache.update(at=0.0, names=frozenset())

    monkeypatch.setattr(mod.requests, "get", lambda *a, **kw: SimpleNamespace(ok=True, json=lambda: {"properties": {"writers": ["alice"]}}))
    authz = mod.WorkspaceAuthorizer()

    class OtherHandler:
        pass

    class DocSessionHandler:
        pass

    # Owner and writers can do anything
    assert authz.is_authorized(OtherHandler(), SimpleNamespace(username="owner-bot"), "write", "terminals") is True
    assert authz.is_authorized(OtherHandler(), SimpleNamespace(username="alice"), "execute", "kernels") is True

    # Viewer can read allowed resources and open DocSessionHandler rooms, but cannot write or read unlisted extensions
    viewer = SimpleNamespace(username="bob")
    assert authz.is_authorized(OtherHandler(), viewer, "read", "contents") is True
    assert authz.is_authorized(DocSessionHandler(), viewer, "write", "doc") is True
    assert authz.is_authorized(OtherHandler(), viewer, "write", "contents") is False
    assert authz.is_authorized(OtherHandler(), viewer, "read", "terminals") is False

    # Hub failure fails closed for new writers once TTL expires
    mod._cache.update(at=0.0, names=frozenset({"alice"}))
    monkeypatch.setattr(mod.requests, "get", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("hub down")))
    assert mod.may_write("alice") is False
    assert mod.may_write("owner-bot") is True


def test_notebook_viewsec_parse_as_invoker_and_run_view():
    mod = _load_mod("poldrix_viewsec_test", _images_root() / "notebook" / "poldrix_viewsec.py")

    # Non-view SQL returns None
    assert mod.parse("SELECT 1") is None
    assert mod.parse("CREATE MATERIALIZED VIEW m AS SELECT 1") is None

    # Default view gets SECURITY INVOKER inserted cleanly (preserving comments and WITH clauses)
    v = mod.parse("-- lead\nCREATE OR REPLACE VIEW dbo.v1 COMMENT 'it''s ok' WITH (foo = 'bar') AS SELECT 1")
    assert v is not None and v.replace is True and v.security == "INVOKER" and v.defaulted is True
    assert v.name == ["dbo", "v1"]
    assert "SECURITY INVOKER" in v.sql

    # Explicit SECURITY DEFINER kept by parse(), rewritten by as_invoker()
    d = mod.parse('CREATE VIEW "MyCat"."My""Sch".v2 SECURITY DEFINER AS SELECT 2')
    assert d is not None and d.security == "DEFINER" and d.defaulted is False
    assert d.name == ["MyCat", 'My"Sch', "v2"]
    assert "SECURITY INVOKER" in mod.as_invoker(d.sql)
    assert mod.as_invoker("SELECT 42") == "SELECT 42"

    # qualified(), is_definer(), explain(), quote()
    assert mod.qualified(v, "lh", "dbo") == ["lh", "dbo", "v1"]
    assert mod.is_definer("CREATE VIEW x SECURITY DEFINER AS\nSELECT 1") is True
    assert mod.is_definer("CREATE VIEW x SECURITY INVOKER AS\nSELECT 1") is False
    msg = mod.explain("View owner does not have sufficient privileges: View owner 'alice' cannot create view that selects from lh.dbo.secret")
    assert msg and "SECURITY INVOKER" in msg
    assert mod.explain("some other error") is None
    assert mod.quote("a", 'b"c') == '"a"."b""c"'

    # run_view drops existing DEFINER view before recreating as INVOKER, and restores on failure
    ran = []

    def ok_run(sql):
        ran.append(sql)
        if sql.startswith("SHOW CREATE VIEW"):
            return [("CREATE VIEW x SECURITY DEFINER AS\nSELECT 1",)]
        return []

    mod.run_view(ok_run, "CREATE OR REPLACE VIEW v1 AS SELECT 1", "lh", "dbo")
    assert any(s.startswith("EXPLAIN (TYPE VALIDATE)") for s in ran)
    assert any(s.startswith("DROP VIEW") for s in ran)
    assert any("SECURITY INVOKER" in s for s in ran)

    restored = []

    def fail_create(sql):
        restored.append(sql)
        if sql.startswith("SHOW CREATE VIEW"):
            return [("CREATE VIEW old_def SECURITY DEFINER AS\nSELECT 1",)]
        if "SECURITY INVOKER" in sql:
            raise RuntimeError("boom")
        return []

    with pytest.raises(RuntimeError, match="boom"):
        mod.run_view(fail_create, "CREATE OR REPLACE VIEW v1 AS SELECT 1", "lh", "dbo")
    assert "CREATE VIEW old_def SECURITY DEFINER AS\nSELECT 1" in restored


def test_filesql_relay_splice_bidirectional():
    mod = _load_mod("filesql_relay_test", _images_root() / "filesql" / "relay.py")

    async def _run():
        async def echo_backend(r, w):
            data = await r.read(1024)
            w.write(b"ECHO:" + data)
            await w.drain()
            w.close()

        backend = await asyncio.start_server(echo_backend, "127.0.0.1", 0)
        bport = backend.sockets[0].getsockname()[1]

        async def handle_front(r, w):
            await mod.splice(r, w, lambda: asyncio.open_connection("127.0.0.1", bport))

        front = await asyncio.start_server(handle_front, "127.0.0.1", 0)
        fport = front.sockets[0].getsockname()[1]
        try:
            cr, cw = await asyncio.open_connection("127.0.0.1", fport)
            cw.write(b"hello-s3")
            await cw.drain()
            cw.write_eof()
            got = await cr.read(1024)
            cw.close()
            assert got == b"ECHO:hello-s3"
        finally:
            front.close()
            backend.close()
            await front.wait_closed()
            await backend.wait_closed()

    asyncio.run(_run())

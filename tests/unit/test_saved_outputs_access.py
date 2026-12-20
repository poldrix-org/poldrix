"""A notebook is saved with what its cells printed, which may hold rows the row and column rules hide from viewers, or that a
reader may not see at all. Like a run's outputs (test_run_outputs_access.py), those saved outputs are for contributors,
members and admins: viewers and readers get the cells without them, on every path (the preview, an earlier version, the
contents API, MCP read_notebook and read_workspace_file)."""
import asyncio
import json

import pytest
from fastapi.testclient import TestClient

from app import api, auth, mcp_server as m, nbstore, nbversions, objstore
from app.auth import User
from app.web import notebooks as web_nb

VIEWER = User(sid="s", sub="vic", username="vic", name="Vic", token="t")
WRITER = User(sid="s", sub="cat", username="cat", name="Cat", token="t")
SECRET_ROW = "4111-1111-1111-1111  Jane Doe  salary 98000"
NB = json.dumps({"nbformat": 4, "nbformat_minor": 5, "metadata": {}, "cells": [
    {"cell_type": "markdown", "metadata": {}, "source": "# Customers"},
    {"cell_type": "code", "metadata": {}, "execution_count": 3, "source": "df.show()",
     "outputs": [{"output_type": "stream", "name": "stdout", "text": SECRET_ROW}]}]}).encode()


@pytest.fixture
def stored(monkeypatch):
    files = {nbstore._key("P", "load.ipynb"): NB, nbstore._key("P", "notes.txt"): b"plain " + SECRET_ROW.encode()}

    async def get(key, bucket=None): return (files[key], "t") if key in files else None
    monkeypatch.setattr(objstore, "get", get)

    async def access(user, pid):
        return True, user.username == "cat"
    monkeypatch.setattr(nbstore, "access", access)

    async def ws(ref):
        return {"project-id": "P", "project-name": "Sales"}
    monkeypatch.setattr(m, "_ws", ws)

    async def version(pid, name, vid):
        return NB
    monkeypatch.setattr(nbversions, "read", version)

    async def workspace(user, pid):
        return {"project-id": pid}
    monkeypatch.setattr(web_nb, "_workspace", workspace)
    return files


def as_(user, coro):
    tok = m._user.set(user)
    try:
        return asyncio.run(coro)
    finally:
        m._user.reset(tok)


def _call(tool, *a, **k):
    fn = getattr(tool, "__wrapped__", None) or getattr(tool, "fn", None) or tool
    return fn(*a, **k)


def test_the_helper_strips_outputs_for_viewers_only(stored):
    seen = json.loads(asyncio.run(nbstore.for_reader(VIEWER, "P", "load.ipynb", NB)))
    code = seen["cells"][1]
    assert code["source"] == "df.show()" and code["outputs"] == [] and code["execution_count"] is None
    assert seen["cells"][0]["source"] == "# Customers"
    assert asyncio.run(nbstore.for_reader(WRITER, "P", "load.ipynb", NB)) == NB
    assert asyncio.run(nbstore.for_reader(VIEWER, "P", "notes.txt", b"x")) == b"x"      # (not a notebook: as stored)


def test_mcp_read_notebook_and_read_workspace_file(stored):
    out = as_(VIEWER, _call(m.read_notebook, "Sales", "load"))
    assert SECRET_ROW not in json.dumps(out) and out["cells"][1]["source"] == "df.show()"
    assert out["etag"] == nbstore.etag(NB)                       # (the stored copy's: a writer's if_match still works)
    assert SECRET_ROW in json.dumps(as_(WRITER, _call(m.read_notebook, "Sales", "load")))
    assert SECRET_ROW not in as_(VIEWER, _call(m.read_workspace_file, "Sales", "load.ipynb"))["text"]
    assert SECRET_ROW in as_(WRITER, _call(m.read_workspace_file, "Sales", "load.ipynb"))["text"]


@pytest.mark.parametrize("who,sees", [(VIEWER, False), (WRITER, True)])
def test_the_contents_api_preview_and_versions(stored, who, sees):
    from app.main import app
    app.dependency_overrides[api.bearer_user] = lambda: who
    app.dependency_overrides[auth.current_user] = lambda: who
    try:
        c = TestClient(app)
        for url in ("/api/v1/workspaces/P/files/load.ipynb", "/w/P/nb/load.ipynb/preview", "/w/P/nb/load.ipynb/versions/1"):
            r = c.get(url)
            assert r.status_code == 200, url
            assert (SECRET_ROW in r.text) is sees, url
    finally:
        app.dependency_overrides.pop(api.bearer_user, None)
        app.dependency_overrides.pop(auth.current_user, None)

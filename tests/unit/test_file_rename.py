"""Renaming a workspace file through the REST API (api.py, nbstore.rename): onto its own name changes nothing (a copy onto
itself followed by a delete would lose the file and its versions), onto another file's name is refused (it would be
overwritten unseen), and a missing new name is a 400."""
import pytest
from fastapi.testclient import TestClient

from app import api, db, items, nbstore, nbversions, objstore
from app.auth import User

ANN = User(sid="", sub="s-ann", username="ann", name="Ann", token="kc")


@pytest.fixture
def store(monkeypatch):
    from app.main import app
    files = {}

    async def put(key, data, bucket=None): files[key] = bytes(data)
    async def get(key, bucket=None): return (files[key], "t") if key in files else None
    async def exists(key, bucket=None): return key in files
    async def delete(key, bucket=None): files.pop(key, None)
    async def copy(src, dst, bucket=None): files[dst] = files[src]
    for n, f in dict(put=put, get=get, exists=exists, delete=delete, copy=copy).items():
        monkeypatch.setattr(objstore, n, f)

    async def access(user, pid):
        return True, True
    monkeypatch.setattr(nbstore, "access", access)
    app.dependency_overrides[api.bearer_user] = lambda: ANN
    followed = []

    async def file_renamed(pid, old, new):
        followed.append((old, new))
        return []
    monkeypatch.setattr(items, "file_renamed", file_renamed)
    db.x("delete from nb_versions where project_id='pr'")
    files[nbstore._key("pr", "a.ipynb")] = b"A"
    files[nbstore._key("pr", "b.ipynb")] = b"B"
    db.x("insert into nb_versions (id, project_id, name, at, by, size) values (?,?,?,?,?,?)", 990001, "pr", "a.ipynb", 1.0, "ann", 1)
    files[nbversions._key("pr", "a.ipynb", 990001)] = b"A"
    try:
        yield TestClient(app), files, followed
    finally:
        app.dependency_overrides.pop(api.bearer_user, None)
        db.x("delete from nb_versions where project_id='pr'")


def test_rename_onto_itself_keeps_the_file_and_its_versions(store):
    c, files, followed = store
    r = c.post("/api/v1/workspaces/pr/files/a.ipynb/rename", json={"to": "a.ipynb"})
    assert r.status_code == 204 and followed == []
    assert files[nbstore._key("pr", "a.ipynb")] == b"A"
    assert files[nbversions._key("pr", "a.ipynb", 990001)] == b"A"


def test_rename_onto_another_file_is_refused(store):
    c, files, followed = store
    r = c.post("/api/v1/workspaces/pr/files/a.ipynb/rename", json={"to": "b.ipynb"})
    assert r.status_code == 409 and "already a file" in r.json()["detail"] and followed == []
    assert files[nbstore._key("pr", "a.ipynb")] == b"A" and files[nbstore._key("pr", "b.ipynb")] == b"B"
    assert [v["name"] for v in db.q("select name from nb_versions where project_id='pr'")] == ["a.ipynb"]


def test_rename_needs_a_new_name(store):
    c, _, _ = store
    assert c.post("/api/v1/workspaces/pr/files/a.ipynb/rename", json={}).status_code == 400
    assert c.post("/api/v1/workspaces/pr/files/nope.ipynb/rename", json={"to": "x.ipynb"}).status_code == 404


def test_a_rename_moves_the_file_and_its_versions(store):
    c, files, followed = store
    assert c.post("/api/v1/workspaces/pr/files/a.ipynb/rename", json={"to": "c.ipynb"}).status_code == 204
    assert followed == [("a.ipynb", "c.ipynb")]                   # (pipelines, folders and comments follow)
    assert nbstore._key("pr", "a.ipynb") not in files and files[nbstore._key("pr", "c.ipynb")] == b"A"
    assert files[nbversions._key("pr", "c.ipynb", 990001)] == b"A"

"""Who reads what's shared with several workspaces, when one of them is gone or can't be read."""
import asyncio

from app import services as svc, sharing
from app.services import ApiError


def test_one_workspace_that_cant_be_read(monkeypatch):
    there = ["a", "b"]

    async def readers(ops, pid):
        if pid == "a":
            return {"u1"}
        raise ApiError("403")

    async def lk(user, method, path, *a, **k):
        if there is None:
            raise ApiError("503")
        return {"projects": [{"project-id": p} for p in there]}
    monkeypatch.setattr(sharing, "readers", readers)
    monkeypatch.setattr(svc, "lk", lk)
    assert asyncio.run(sharing.readers_of(None, ["b", "a"])) == ({"u1"}, False)       # (not now: nobody loses anything)
    there = ["a"]
    assert asyncio.run(sharing.readers_of(None, ["b", "a"])) == ({"u1"}, True)        # (gone)
    there = None
    assert asyncio.run(sharing.readers_of(None, ["b"])) == (set(), False)

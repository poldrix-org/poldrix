"""A file's write lock lasts as long as someone holds or waits for it: the locks don't grow with every file ever written."""
import asyncio
import gc

from app import nbstore, objstore


def test_a_files_lock_goes_when_nobody_holds_it(monkeypatch):
    stored = {}

    async def put(key, data):
        stored[key] = data

    async def get(key):
        return (stored[key], {}) if key in stored else None

    async def after(pid, name, data, by, nbversions):
        return {"name": name}
    monkeypatch.setattr(objstore, "put", put)
    monkeypatch.setattr(objstore, "get", get)
    monkeypatch.setattr(nbstore, "_after_write", after)

    async def go():
        await asyncio.gather(*(nbstore.write("p1", f"f{i}.txt", b"x") for i in range(50)))
        await nbstore.write("p1", "f0.txt", b"y", if_match=nbstore.etag(b"x"))
    asyncio.run(go())
    gc.collect()
    assert len(stored) == 50 and len(nbstore._locks) == 0

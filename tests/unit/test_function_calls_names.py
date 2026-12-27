"""A function's recent calls name who called: by name where it's known, a pipeline's as the workspace identity, newest first."""
import asyncio
from types import SimpleNamespace as NS

from app import apppackages, shownames, udf
from app.web import functions as fw


def test_calls_are_shown_by_name(monkeypatch):
    call = {"at": 1, "function": "f", "via": "app", "ms": 5, "error": "", "sub": "u1"}
    monkeypatch.setattr(udf, "runs", lambda i, n: [{**call, "who": "ada@example.org", "ok": 1}, {**call, "who": "service-account-x", "ok": 1},
                                                   {**call, "who": "gone@example.org", "ok": 0}])
    monkeypatch.setattr(udf, "lakehouses", lambda pid: [])
    monkeypatch.setattr(udf, "problems", lambda s: [])
    monkeypatch.setattr(apppackages, "approved", lambda kind: [])
    got = {}

    async def later(x=None):
        return x

    async def known():
        return {"ada@example.org": "Ada Vos"}

    async def page(request, template, user, **ctx):
        got.update(ctx)
    monkeypatch.setattr(shownames, "_known", known)
    monkeypatch.setattr(shownames.db, "q", lambda *a: [])
    monkeypatch.setattr(fw, "_workspace", lambda *a: later({}))
    monkeypatch.setattr(fw.nbstore, "access", lambda *a: later((True, True)))
    monkeypatch.setattr(fw, "page", page)
    asyncio.run(fw._functions_page(None, NS(sub="u1"), "p", {"id": 1, "source": "", "name": "x"}))
    assert [r["by"] for r in got["runs"]] == ["Ada Vos", "service-account-x", "gone@example.org"]
    assert got["failed"] == [1]

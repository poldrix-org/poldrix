"""The catalog's permission service can be busy for a moment (503): a read is asked again, a change isn't."""
import asyncio
from types import SimpleNamespace

import httpx
import pytest

from app import services as svc

USER = SimpleNamespace(token="t", username="ann", sub="u-ann")


@pytest.fixture
def catalog(monkeypatch):
    calls, answers = [], []

    async def request(method, url, **kw):
        calls.append(method)
        return httpx.Response(answers.pop(0) if answers else 200, json={"error": {"message": "Authorization service is unavailable"}})

    async def fresh(user):
        pass
    monkeypatch.setattr(svc, "shared_client", lambda: SimpleNamespace(request=request))
    monkeypatch.setattr(svc, "keep_fresh", fresh)
    monkeypatch.setattr(svc, "BUSY_WAITS", (0, 0))
    return calls, answers


def test_a_read_is_asked_again(catalog):
    calls, answers = catalog
    answers += [503, 503]
    asyncio.run(svc.lk(USER, "GET", "/x"))
    assert calls == ["GET"] * 3


def test_it_gives_up_and_other_refusals_are_not_repeated(catalog):
    calls, answers = catalog
    answers += [503] * 3
    with pytest.raises(svc.ApiError, match="503"):
        asyncio.run(svc.lk(USER, "GET", "/x"))
    assert len(calls) == 3
    answers += [403]
    with pytest.raises(svc.ApiError, match="403"):
        asyncio.run(svc.lk(USER, "GET", "/x"))
    assert len(calls) == 4


def test_a_change_is_sent_once(catalog):
    calls, answers = catalog
    answers += [503]
    with pytest.raises(svc.ApiError):
        asyncio.run(svc.lk(USER, "POST", "/x"))
    assert calls == ["POST"]

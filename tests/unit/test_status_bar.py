"""The status bar (status.bar): calm until something needs a look, and sysmon asked once for everybody."""
import asyncio
import types

import pytest

from app import status

G = 2**30


def _host(mem=8, disk=50):
    return {"cpu": {"pct": 5.2, "n": 8}, "mem": {"total": 16 * G, "used": mem * G}, "fs": [{"pct": disk, "paths": ["/"]}]}


@pytest.fixture
def server(monkeypatch):
    status._cache.clear()
    s = types.SimpleNamespace(host=_host(), groups=[], errors=[], asked=0)

    async def live():
        s.asked += 1
        return {"host": s.host, "groups": s.groups, "errors": s.errors}

    async def queries(user):
        return {"running": 1}
    monkeypatch.setattr(status, "live", live)
    monkeypatch.setattr(status, "trino_activity", queries)
    from app import runs
    monkeypatch.setattr(runs, "counts", lambda: {"QUEUED": 1, "STARTED": 2})
    yield s
    status._cache.clear()


def _bar(sub="a"):
    return asyncio.run(status.bar(types.SimpleNamespace(sub=sub, kind="admin")))


def test_calm(server):
    b = _bar()
    assert b["level"] == "ok" and b["text"] == "All services running" and (b["running"], b["queued"], b["queries"]) == (2, 1, 1)
    assert [p["text"] for p in b["parts"]] == ["CPU 5%", "Memory 8.0 of 16.0 GB", "Disk 50%"] and {p["level"] for p in b["parts"]} == {"ok"}


def test_two_people_ask_sysmon_once(server):
    _bar("a"), _bar("b")
    assert server.asked == 1


def test_only_what_is_wrong_is_coloured(server):
    server.host = _host(mem=15, disk=96)
    server.groups = [{"rows": [{"level": "bad", "label": "trino", "note": "stopped"}, {"level": "ok", "label": "kafka", "note": ""}]}]
    b = _bar()
    assert b["level"] == "bad" and b["text"] == "trino stopped"
    assert [(p["level"]) for p in b["parts"]] == ["ok", "warn", "bad"] and "(94%)" in b["parts"][1]["text"]


def test_no_collector(server):
    server.host, server.errors = None, ["the collector didn't answer"]
    b = _bar()
    assert b["level"] == "warn" and b["parts"] == []

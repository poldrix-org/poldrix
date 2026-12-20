"""Live reports: charts on the eventhouse."""
import asyncio

import pytest

from app import realtime as rt, reports as rpt
from app.services import ApiError


def test_a_live_dataset_is_the_workspaces_own_database(monkeypatch):
    sent, posts = [], []

    async def sync(payload):
        sent.append(payload)
        return {"realtime": {"p1": 7}}

    async def call(self, method, path, **kw):
        if method == "GET":
            return {"result": []}
        posts.append(kw["json"])
        return {"id": 3}
    monkeypatch.setattr(rpt, "_sync_answer", sync)
    monkeypatch.setattr(rpt.Superset, "call", call)
    monkeypatch.setattr(rt, "info", lambda pid: {"ro_user": "ws_t_ro", "ro_password": "p@ss/word", "database": "ws_t"})
    sc = rpt.Superset.__new__(rpt.Superset)
    assert asyncio.run(sc.ensure_dataset(f"{rpt.LIVE}:p1", "public", 'mv"x')) == 3
    assert sent[0]["realtime"]["p1"] == "postgresql+psycopg2://ws_t_ro:p%40ss%2Fword@risingwave:4566/ws_t"
    assert posts[0]["database"] == 7 and posts[0]["sql"] == 'SELECT * FROM "public"."mv""x"' and "catalog" not in posts[0]
    monkeypatch.setattr(rt, "info", lambda pid: None)
    with pytest.raises(ApiError, match="Real-time"):
        asyncio.run(rpt.live_database("p1"))

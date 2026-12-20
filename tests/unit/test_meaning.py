"""Search by meaning: cached vectors, nearest first, nothing when nothing is near, never in the way of words."""
import asyncio

import pytest

from app import db, meaning

VOCAB = ["revenue", "customer", "order", "employee", "salary", "weather", "temperature", "bike", "station"]


def fake_vec(text):
    t = text.lower()
    return [float(t.count(w)) + 0.01 for w in VOCAB]


@pytest.fixture
def fake(monkeypatch):
    db.init(); meaning.init(); db.x("delete from emb_cache")
    calls = []

    async def call(m, texts):
        calls.append(len(texts))
        return [fake_vec(t) for t in texts]
    async def no_expand(q, budget=1.5):
        return ""
    monkeypatch.setattr(meaning, "_call", call)
    monkeypatch.setattr(meaning, "expand", no_expand)
    monkeypatch.setattr(meaning, "model", lambda: {"provider": "ollama", "base_url": "http://x", "model": "m"})
    return calls


def test_nearest_first_and_cached(fake):
    texts = ["Table sales.orders: order revenue per customer", "Table hr.staff: employee salary", "Table iot.readings: weather temperature"]
    got = asyncio.run(meaning.rank("how much revenue does each customer bring", texts))
    assert got and got[0][0] == 0
    first = sum(fake)
    assert first == 1 + len(meaning.REFERENCE) + 3          # (the question, the reference tables, the 3 documents)
    asyncio.run(meaning.rank("how much revenue does each customer bring", texts))
    assert sum(fake) == first                              # (then all from the cache)


def test_nothing_near_is_nothing(fake):
    texts = ["Table hr.staff: employee salary"]
    assert asyncio.run(meaning.rank("bike station", texts)) == []


def test_never_in_the_way(monkeypatch):
    async def broken(m, texts):
        raise RuntimeError("the model server is away")
    monkeypatch.setattr(meaning, "_call", broken)
    monkeypatch.setattr(meaning, "expand", lambda q, budget=1.5: asyncio.sleep(0, ""))
    monkeypatch.setattr(meaning, "model", lambda: {"provider": "ollama", "base_url": "http://x", "model": "m"})
    db.init(); meaning.init(); db.x("delete from emb_cache")
    assert asyncio.run(meaning.safely(meaning.rank("revenue", ["Table x: revenue"]), 2)) == []


def test_a_table_is_described_by_its_columns_and_terms():
    db.init(); meaning.init()
    from app import datagov
    datagov.init()
    db.x("delete from table_columns"); db.x("delete from column_info")
    datagov.remember_columns("lh1", "sales", "orders", [("cust_id", "bigint"), ("amt", "double")])
    db.x("insert or replace into column_info (project_id, ref, col, description, term_id, by, at) values (?,?,?,?,?,?,?)", "p1", "table:lh1.sales.orders", "amt", "Order amount in euros", None, "x", 0)
    t, = meaning.table_texts([{"pid": "p1", "endpoint": "lh1", "schema": "sales", "name": "orders", "lakehouse": "lh1", "workspace": "Shop"}])
    assert "cust id" in t and "amt (Order amount in euros)" in t and "workspace Shop" in t and "(sales.orders)" in t   # (names as words, and as written)

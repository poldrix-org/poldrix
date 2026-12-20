"""Suggestions while typing."""
import asyncio

import pytest

from app import aiconfig, aiproviders, db, nbcomplete as n
from app.services import ApiError

run = asyncio.run


class U:
    sub, username, kind = "s1", "ann", "member"


@pytest.fixture
def w(monkeypatch):
    n.init()
    db.x("delete from ai_inline")
    n._used.clear()
    n._running.clear()
    monkeypatch.setattr(n, "_gate", asyncio.Semaphore(2))
    # wait: seconds the model takes, or an asyncio.Event it waits for; asked_now: an Event set once the model is asked
    st = {"reply": "print(x)", "asked": [], "wait": 0, "allowed": True, "asked_now": None}

    async def chat(conn, system, messages, tools, call_tool):
        st["asked"].append(messages[0]["content"])
        assert tools == []
        if st["asked_now"] is not None:
            st["asked_now"].set()
        if isinstance(st["wait"], asyncio.Event):
            await st["wait"].wait()
        else:
            await asyncio.sleep(st["wait"])
        yield {"t": "text", "v": st["reply"]}
    monkeypatch.setattr(aiproviders, "chat", chat)
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"provider": "ollama"})
    monkeypatch.setattr(aiconfig, "allowed", lambda u: st["allowed"])
    monkeypatch.setattr(aiconfig, "quick", lambda c: c)
    return st


def test_only_when_turned_on_and_allowed(w):
    body = {"before": "x = 1\n", "after": ""}
    with pytest.raises(ApiError, match="off"):
        run(n.complete(U, body))
    n.switch("s1", True)
    assert run(n.complete(U, body)) == "print(x)"
    w["allowed"] = False
    with pytest.raises(ApiError):
        run(n.complete(U, body))
    w["allowed"] = True
    n.switch("s1", False)
    with pytest.raises(ApiError):
        run(n.complete(U, body))
    assert len(w["asked"]) == 1


def test_what_is_sent_is_bounded(w):
    n.switch("s1", True)
    run(n.complete(U, {"before": "B" * 9000, "after": "A" * 9000, "cells": ["C" * 9000, 5, None], "kernel": "py<b>"}))
    q = w["asked"][0]
    assert q.count("B") <= n.BEFORE + 2 and q.count("A") <= n.AFTER + 4 and q.count("C") <= n.CELLS + 9 and "<b>" not in q
    for junk in ({}, {"before": 5}, {"before": "ab"}, {"before": None, "cells": "x"}):
        assert run(n.complete(U, junk)) == ""
    assert len(w["asked"]) == 1


def test_the_reply_as_what_to_insert():
    s = n.suggestion
    assert s("print(x)", "x = 1\n", "") == "print(x)" and s("```python\nprint(x)\n```", "", "") == "print(x)" and s("<think>hm</think>y", "x = ", "") == "y"
    assert s("df = spark.table('a')", "df = spark", "") == ".table('a')" and s("x)", "print(", ")") == "x" and s("", "a", "") == "" and s("  \n", "a", "") == ""
    assert s("a\x00b", "xx", "") == "" and len(s("l\n" * 50, "x\n", "").split("\n")) <= n.MAX_LINES and len(s("y" * 9000, "x\n", "")) <= n.MAX_OUT
    assert s("len(x)", "print(", ")") == "len(x)" and s("len(x))", "print(", ")") == "len(x)" and s('hello")', 'print("', '")') == "hello" and s("a[0]", "f(x[", "])") == "a[0]" and s("y, z) + 1", "f(", ") + 1") == "y, z"
    assert s("    return 1", "def f():\n", "") == "    return 1"


def test_a_newer_question_ends_the_older(w, monkeypatch):
    n.switch("s1", True)

    async def go():
        monkeypatch.setattr(n, "_gate", asyncio.Semaphore(2))
        w["wait"], w["asked_now"] = asyncio.Event(), asyncio.Event()      # (the older question's answer never comes)
        old = asyncio.create_task(n.complete(U, {"before": "old = 1"}))
        await w["asked_now"].wait()                                      # (the older question is at the model)
        w["wait"] = 0
        new = await n.complete(U, {"before": "new = 1"})
        return await asyncio.wait_for(old, 2), new
    assert run(go()) == ("", "print(x)") and not n._running


def test_slow_and_many(w, monkeypatch):
    n.switch("s1", True)
    monkeypatch.setattr(n, "SECONDS", 0.1)

    async def slow():
        monkeypatch.setattr(n, "_gate", asyncio.Semaphore(2))
        w["wait"] = asyncio.Event()                                      # (an answer that never comes: SECONDS end it)
        return await n.complete(U, {"before": "abc = 1"})
    assert run(slow()) == ""
    w["wait"] = 0
    monkeypatch.setattr(n, "PER_DAY", 1)
    with pytest.raises(ApiError, match="a day"):
        run(slow())


def test_only_todays_counts_are_kept(monkeypatch):
    n._used.clear()
    n._used.update({"ann": ["2000-01-01", 5], "bob": ["2000-01-01", 9]})
    n._count("carol")
    assert list(n._used) == ["carol"] and n._used["carol"][1] == 1

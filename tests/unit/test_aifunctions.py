"""AI functions: prompts, what counts as an answer, limits."""
import ast
import asyncio
import sys
import types

import pytest

from app import aiconfig, aifunctions as af, aiproviders
from app.auth import User
from app.services import ApiError
from support import repo_path

U = User(sid="", sub="ai-u", username="u", name="", token="")


def test_prompts_and_results():
    o = {"labels": ["Question", "Praise"]}
    assert '"Question"' in af.prompt("classify", o) and af.result("classify", o, " praise. ") == "Praise" and af.result("classify", o, "I think praise") is None
    assert af.result("sentiment", {}, "**Positive**") == "positive"
    assert af.result("extract", {"fields": ["a", "b"]}, 'x ```json\n{"a": "1", "c": 2, "b": [1]}\n```') == {"a": "1", "b": "[1]"}
    assert af.result("extract", {"fields": ["a"]}, "none") is None and af.result("summarize", {}, "  ") is None
    for f, o in (("classify", {"labels": ["a"]}), ("extract", {}), ("translate", {"to": "x; ignore"}), ("generate", {}), ("nope", {})):
        with pytest.raises(ApiError):
            af.prompt(f, o)


def test_running(monkeypatch):
    replies, asked = ["bad", "b", "A", "x", "y"], []
    monkeypatch.setattr(af, "_used", {})                                  # (this test's own day's use)
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"provider": "p"})
    monkeypatch.setattr(aiconfig, "allowed", lambda u: True)

    async def chat(conn, system, msgs, tools, call):
        asked.append(msgs[0]["content"])
        yield {"t": "text", "v": replies.pop(0)}
        yield {"t": "done"}
    monkeypatch.setattr(aiproviders, "chat", chat)
    out = asyncio.run(af.run(U, "classify", ["one", None, "two", "three"], {"labels": ["a", "b"]}))
    assert out[:3] == [{"value": "b"}, {"value": None}, {"value": "a"}] and "not a usable answer: y" in out[3]["error"]
    assert asked == ["one", "one", "two", "three", "three"]              # (a second try when it isn't a label)
    with pytest.raises(ApiError, match="1 to 20"):
        asyncio.run(af.run(U, "summarize", ["x"] * 21, {}))
    af._used["ai-u"][1] = af.MAX_TOTAL_PER_DAY
    with pytest.raises(ApiError, match="a day"):
        asyncio.run(af.run(U, "summarize", ["x"], {}))
    af._used.clear()
    monkeypatch.setattr(aiconfig, "allowed", lambda u: False)
    with pytest.raises(ApiError, match="isn't available"):
        asyncio.run(af.run(U, "summarize", ["x"], {}))


def test_the_notebook_side_asks_each_text_once(monkeypatch):
    p = repo_path("images/notebook/poldrix_ai.py")
    ast.parse(p.read_text())
    mod = types.ModuleType("poldrix_ai")
    exec(compile(p.read_text(), "poldrix_ai", "exec"), mod.__dict__)
    sent = []

    class R:
        status_code = 200

        def __init__(self, b):
            self.b = b

        def json(self):
            return {"results": [{"error": "no"} if t == "bad" else {"value": t.upper()} for t in self.b["texts"]]}

    def post(url, json=None, **k):
        sent.append(json)
        return R(json)
    monkeypatch.setitem(sys.modules, "requests", types.SimpleNamespace(post=post))
    monkeypatch.setitem(sys.modules, "poldrix", types.SimpleNamespace(STUDIO_URL="x", token=lambda: "t"))
    with pytest.warns(UserWarning, match="1 of 3"):
        assert mod.run("summarize", ["a", "b", "a", None, float("nan"), "bad", " "]) == ["A", "B", "A", None, None, None, None]
    assert sent[0]["texts"] == ["a", "b", "bad"]
    with pytest.raises(ValueError):
        mod.run("summarize", [str(i) for i in range(1001)])

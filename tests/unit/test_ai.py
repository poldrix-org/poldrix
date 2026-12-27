"""AI configuration (aiconfig), the provider loops (aiproviders) and the admin pages."""
import asyncio
import json

import httpx
import pytest

from app import db
from app.auth import User

class _Admin(User):
    @property
    def kind(self):
        return "admin"


ADMIN = _Admin(sid="s", sub="adm", username="root", name="Root", token="tok")
ALICE = User(sid="s", sub="u-alice", username="alice", name="Alice", token="tok")
BOB = User(sid="s", sub="u-bob", username="bob", name="Bob", token="tok")


@pytest.fixture()
def ai():
    from app import aiconfig
    aiconfig.init()
    db.x("delete from ai_models"); db.x("delete from ai_settings"); db.x("delete from ai_access")
    return aiconfig


def test_connections_keys_and_default(ai):
    with pytest.raises(ValueError):
        ai.save(None, {"provider": "nope", "name": "x", "model": "m"}, "root")
    with pytest.raises(ValueError):
        ai.save(None, {"provider": "openai", "name": "x", "model": "m", "base_url": ""}, "root")
    with pytest.raises(ValueError):
        ai.save(None, {"provider": "ollama", "name": "x", "model": "m", "base_url": "ftp://x"}, "root")
    mid = ai.save(None, {"provider": "anthropic", "name": "Claude", "model": "claude-opus-5-5",
                         "api_key": "sk-ant-secret", "options": {"effort": "high", "max_tokens": ""}}, "root")
    raw = db.q("select api_key from ai_models where id=?", mid)[0]["api_key"]
    assert "sk-ant-secret" not in raw and raw.startswith("v1:")                   # encrypted at rest
    m = ai.model(mid)
    assert m["has_key"] and "api_key" not in m and m["options"] == {"effort": "high"}
    assert ai.model(mid, with_key=True)["api_key"] == "sk-ant-secret"
    ai.save(mid, {"provider": "anthropic", "name": "Claude", "model": "claude-sonnet-5-5", "api_key": ""}, "root")
    assert ai.model(mid, with_key=True)["api_key"] == "sk-ant-secret"            # empty key: the stored one stays
    with pytest.raises(ValueError):
        ai.save(mid, {"provider": "anthropic", "name": "C", "model": "m", "options": {"effort": "turbo"}}, "root")
    assert ai.default_model() is None
    ai.set_setting("default_model", str(mid))
    assert ai.default_model()["model"] == "claude-sonnet-5-5"
    assert ai.describe(ai.default_model()) == "claude-sonnet-5-5 at Anthropic"
    ai.delete(mid)
    assert ai.default_model() is None and ai.setting("default_model") == ""


def test_access_rules(ai):
    assert not ai.allowed(ALICE)                                                 # no model: no AI for anyone
    mid = ai.save(None, {"provider": "ollama", "name": "L", "model": "qwen", "base_url": "http://o:11434"}, "root")
    ai.set_setting("default_model", str(mid))
    assert ai.allowed(ALICE) and ai.allowed(BOB)                                  # on for everyone by default
    ai.set_access(BOB.sub, "off", "root")
    assert ai.allowed(ALICE) and not ai.allowed(BOB)
    ai.set_setting("access_default", "off")
    ai.set_access(ALICE.sub, "on", "root")
    assert ai.allowed(ALICE) and not ai.allowed(BOB) and not ai.allowed(ADMIN)
    ai.set_access(ALICE.sub, "default", "root")
    assert not ai.allowed(ALICE)
    ai.save(mid, {"provider": "ollama", "name": "L", "model": "qwen", "base_url": "http://o:11434", "enabled": False}, "root")
    ai.set_setting("access_default", "on")
    assert not ai.allowed(ALICE)                                                 # the default model is disabled


def test_setup_s_ollama_server_seeds_the_first_connection(ai, monkeypatch):
    from app import config
    monkeypatch.setattr(config, "AI_URL", "http://192.0.2.5:11434")
    monkeypatch.setattr(config, "AI_MODEL", "qwen3.6:35b-a3b")
    ai.init()
    d = ai.default_model()
    assert d["provider"] == "ollama" and d["model"] == "qwen3.6:35b-a3b" and d["options"]["num_ctx"] == 32768
    ai.init()
    assert len(ai.models()) == 1                                                 # only once


_REAL_CLIENT = httpx.AsyncClient


def _patch_http(monkeypatch, handler):
    from app import aiproviders
    monkeypatch.setattr(aiproviders.httpx, "AsyncClient",
                        lambda *a, **k: _REAL_CLIENT(*a, transport=httpx.MockTransport(handler), **{x: y for x, y in k.items() if x != "transport"}))


TOOLS = [{"name": "lookup_value", "description": "d", "parameters": {"type": "object", "properties": {"name": {"type": "string"}}}}]


async def _collect(conn, calls):
    from app import aiproviders

    async def call_tool(name, args):
        calls.append((name, args))
        return json.dumps({"value": 42})
    return [ev async for ev in aiproviders.chat(conn, "sys", [{"role": "user", "content": "hi"}], TOOLS, call_tool)]


def test_openai_compatible_loop(monkeypatch):
    bodies = []

    def handler(req):
        body = json.loads(req.content)
        bodies.append(body)
        assert req.headers["authorization"] == "Bearer k1" and req.url.path == "/v1/chat/completions"
        if len(bodies) == 1:                         # a tool call, its arguments in two pieces
            chunks = [{"choices": [{"delta": {"tool_calls": [{"index": 0, "id": "c1", "function": {"name": "lookup_value", "arguments": '{"na'}}]}}]},
                      {"choices": [{"delta": {"tool_calls": [{"index": 0, "function": {"arguments": 'me": "x"}'}}]}}]}]
        else:
            chunks = [{"choices": [{"delta": {"content": "It is "}}]}, {"choices": [{"delta": {"content": "42."}}]}]
        sse = "".join(f"data: {json.dumps(c)}\n\n" for c in chunks) + "data: [DONE]\n\n"
        return httpx.Response(200, text=sse, headers={"content-type": "text/event-stream"})
    _patch_http(monkeypatch, handler)
    calls = []
    conn = {"provider": "openai", "base_url": "https://api.example/v1", "model": "m", "api_key": "k1", "options": {}}
    evs = asyncio.run(_collect(conn, calls))
    assert calls == [("lookup_value", {"name": "x"})]
    assert "".join(e["v"] for e in evs if e["t"] == "text") == "It is 42." and evs[-1] == {"t": "done"}
    second = bodies[1]["messages"]
    assert second[-2]["tool_calls"][0]["id"] == "c1" and second[-1] == {"role": "tool", "tool_call_id": "c1", "content": '{"value": 42}'}


def test_ollama_loop_and_errors(monkeypatch):
    n = []

    def handler(req):
        n.append(json.loads(req.content))
        if len(n) == 1:
            lines = [{"message": {"content": "", "tool_calls": [{"function": {"name": "lookup_value", "arguments": {"name": "y"}}}]}}]
        else:
            lines = [{"message": {"content": "<tool_call>Done 42"}}, {"done": True}]
        return httpx.Response(200, text="\n".join(json.dumps(x) for x in lines))
    _patch_http(monkeypatch, handler)
    calls = []
    conn = {"provider": "ollama", "base_url": "http://o:11434", "model": "q", "options": {"num_ctx": 8192}}
    evs = asyncio.run(_collect(conn, calls))
    assert calls == [("lookup_value", {"name": "y"})] and n[0]["options"] == {"num_ctx": 8192}
    assert "".join(e["v"] for e in evs if e["t"] == "text") == "Done 42"          # stray marker removed
    assert n[1]["messages"][-1]["role"] == "tool"
    _patch_http(monkeypatch, lambda req: httpx.Response(404, text="model 'q' not found"))
    evs = asyncio.run(_collect(conn, []))
    assert evs[0]["t"] == "error" and "404" in evs[0]["v"]


def test_anthropic_request_shape_and_loop(monkeypatch):
    """Through the official SDK: tools with eager input streaming, the fallback beta on Claude
    Opus 5.5, the tool result in one user message, the thinking-free answer streamed."""
    import anthropic
    from app import aiproviders
    try:
        import httpx2
    except ImportError:
        httpx2 = httpx
    seen = []

    def sse(events):
        return "".join(f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events)

    def msg(stop, blocks):
        evs = [{"type": "message_start", "message": {"id": "msg_1", "type": "message", "role": "assistant", "model": "claude-opus-5-5",
                                                      "content": [], "stop_reason": None, "stop_sequence": None,
                                                      "usage": {"input_tokens": 5, "output_tokens": 1}}}]
        for i, b in enumerate(blocks):
            if b["type"] == "tool_use":
                evs += [{"type": "content_block_start", "index": i, "content_block": {"type": "tool_use", "id": b["id"], "name": b["name"], "input": {}}},
                        {"type": "content_block_delta", "index": i, "delta": {"type": "input_json_delta", "partial_json": json.dumps(b["input"])}}]
            else:
                evs += [{"type": "content_block_start", "index": i, "content_block": {"type": "text", "text": ""}},
                        {"type": "content_block_delta", "index": i, "delta": {"type": "text_delta", "text": b["text"]}}]
            evs.append({"type": "content_block_stop", "index": i})
        evs += [{"type": "message_delta", "delta": {"stop_reason": stop, "stop_sequence": None}, "usage": {"output_tokens": 3}},
                {"type": "message_stop"}]
        return sse(evs)

    def handler(req):
        seen.append({"path": req.url.path, "beta": req.headers.get("anthropic-beta", ""), "body": json.loads(req.content)})
        body = msg("tool_use", [{"type": "tool_use", "id": "tu1", "name": "lookup_value", "input": {"name": "z"}}]) if len(seen) == 1 \
            else msg("end_turn", [{"type": "text", "text": "The value is 42."}])
        return httpx2.Response(200, text=body, headers={"content-type": "text/event-stream"})

    def client(conn):
        return anthropic.AsyncAnthropic(api_key="sk-test", http_client=anthropic.DefaultAsyncHttpxClient(transport=httpx2.MockTransport(handler)))
    monkeypatch.setattr(aiproviders, "_anthropic_client", client)
    calls = []
    conn = {"provider": "anthropic", "base_url": "", "model": "claude-opus-5-5", "api_key": "sk-test", "options": {"effort": "low"}}
    evs = asyncio.run(_collect(conn, calls))
    assert calls == [("lookup_value", {"name": "z"})]
    assert "".join(e["v"] for e in evs if e["t"] == "text") == "The value is 42." and evs[-1] == {"t": "done"}
    first = seen[0]["body"]
    assert "server-side-fallback-2026-07-01" in seen[0]["beta"] and first["fallbacks"] == "default"
    assert first["tools"][0]["eager_input_streaming"] is True and first["tools"][0]["input_schema"]["type"] == "object"
    assert first["output_config"] == {"effort": "low"} and first["system"] == "sys" and "temperature" not in first
    results = seen[1]["body"]["messages"][-1]
    assert results["role"] == "user" and results["content"][0]["type"] == "tool_result" and results["content"][0]["tool_use_id"] == "tu1"


def test_admin_pages_admin_only_and_test_button(ai, monkeypatch):
    from fastapi.testclient import TestClient
    from app import main, aiproviders, people, services as svc
    from app.auth import current_user

    async def nobody():
        return [{"sub": ALICE.sub, "email": "a@x", "name": "Alice", "kind": "creator"}]
    monkeypatch.setattr(people, "people", nobody)
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)

    async def fake_test(conn, prompt=""):
        assert conn["api_key"] == "k"
        return {"ok": True, "error": None, "answer": "42 it is", "tools": ["lookup_value"], "first_s": 0.4, "total_s": 1.2, "tool_calling": True}
    monkeypatch.setattr(aiproviders, "test", fake_test)
    monkeypatch.setattr(main.auth, "require_recent_auth", lambda user, max_age=3600: None)   # step-up: tested elsewhere
    try:
        main.app.dependency_overrides[current_user] = lambda: ALICE
        with TestClient(main.app, raise_server_exceptions=False) as c:
            assert c.get("/admin/ai").status_code != 200
            assert c.post("/admin/ai/models", data={"provider": "openai", "name": "x", "model": "m", "base_url": "https://e/v1"},
                          follow_redirects=False).status_code != 303
        main.app.dependency_overrides[current_user] = lambda: ADMIN
        with TestClient(main.app) as c:
            r = c.post("/admin/ai/models", data={"provider": "openai", "name": "GPT", "model": "gpt-x", "base_url": "https://e/v1",
                                                 "api_key": "k", "enabled": "on"}, follow_redirects=False)
            assert r.status_code == 303 and "error" not in r.headers["location"], r.headers["location"]
            mid = ai.models()[0]["id"]
            assert ai.setting("default_model") == str(mid)                        # the first one becomes the default
            page = c.get("/admin/ai").text
            assert "GPT" in page and "gpt-x" in page and "Alice" in page and ">k<" not in page
            r = c.post(f"/admin/ai/models/{mid}/test")
            assert "Works" in r.text and "42 it is" in r.text and ai.model(mid)["last_test"]["ok"]
            c.post(f"/admin/ai/access/{ALICE.sub}", data={"value": "off"})
            assert not ai.allowed(ALICE) and ai.allowed(ADMIN)
    finally:
        main.app.dependency_overrides.clear()


def test_when_a_model_last_answered_comes_from_real_calls(ai, monkeypatch):
    """Any use that gets an answer counts, per connection and model; a refusal doesn't, nor does a connection that isn't saved."""
    import asyncio
    from app import aiproviders
    mid = ai.save(None, {"name": "Local", "provider": "ollama", "model": "gemma4:26b", "base_url": "http://ollama:11434", "enabled": True, "options": {}}, "t")
    says = {"ev": {"t": "error", "v": "busy"}}

    async def fake(conn, *a):
        yield says["ev"]
        yield says["ev"]
    monkeypatch.setattr(aiproviders, "_ollama", fake)

    async def ask(conn):
        return [e async for e in aiproviders.chat(conn, "s", [], [], None)]
    asyncio.run(ask(ai.model(mid)))
    assert mid not in ai.last_answers()
    says["ev"] = {"t": "text", "v": "hello"}
    assert [e["t"] for e in asyncio.run(ask({**ai.model(mid), "model": "qwen4"}))] == ["text", "text", "done"]
    assert ai.last_answers()[mid]["model"] == "qwen4" and ai.last_answers()[mid]["at"] > 0
    before = ai.last_answers()
    asyncio.run(ask({"provider": "ollama", "model": "x", "options": {}}))
    assert ai.last_answers() == before
    ai.delete(mid)
    assert mid not in ai.last_answers()

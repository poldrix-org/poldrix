"""Chat with tools on the configured providers (aiconfig): one loop per provider, one shape for
callers.

    async for ev in chat(conn, system, messages, tools, call_tool): ...
        {"t": "text", "v": "..."} · {"t": "tool", "name", "args"} · {"t": "error", "v"} · {"t": "done"}

`messages` are plain {"role": "user"|"assistant", "content": str}; `tools` are
{"name", "description", "parameters": <JSON schema>}; `call_tool(name, args) -> str` runs one.
The model may call tools for up to MAX_ROUNDS turns, then must answer.

Anthropic goes through the official SDK (streaming, adaptive thinking left to the model's
default, server-side refusal fallbacks on the models that support them); OpenAI-compatible
endpoints through /chat/completions (SSE); Ollama through /api/chat.
"""
import json
import logging
import re
import time

import httpx

log = logging.getLogger("studio.ai")

MAX_ROUNDS = 6
STRAY = re.compile(r"</?tool_call>")             # a tool-call marker some local models leak into text
FALLBACK_MODELS = {"claude-fable-5-2", "claude-fable-5-1", "claude-opus-5-5", "claude-opus-5", "claude-sonnet-5-5"}


def _ev(**k) -> dict:
    return k


def _short(e: Exception) -> str:
    return re.sub(r"(sk-|key-)[A-Za-z0-9_\-]{6,}", r"\1…", str(e))[:400]


# ── Ollama ────────────────────────────────────────────────────────────────
async def _ollama(conn, system, messages, tools, call_tool):
    msgs = [{"role": "system", "content": system}] + messages
    specs = [{"type": "function", "function": {"name": t["name"], "description": t["description"],
                                                "parameters": t["parameters"]}} for t in tools]
    opts = {"num_ctx": conn["options"].get("num_ctx", 32768)}
    async with httpx.AsyncClient(timeout=httpx.Timeout(30, read=300)) as h:
        for rnd in range(MAX_ROUNDS + 1):
            calls, text = [], ""
            body = {"model": conn["model"], "messages": msgs, "stream": True, "options": opts}
            if rnd < MAX_ROUNDS and specs:
                body["tools"] = specs
            if conn["options"].get("think") is False:      # a feature that wants quick answers (SQL)
                body["think"] = False
            elif conn["options"].get("think") is True:     # one that shows the thinking as it goes (apps)
                body["think"] = True
            for attempt in (0, 1):                     # (a model without a thinking mode refuses "think": asked again without)
                async with h.stream("POST", f"{conn['base_url']}/api/chat", json=body) as r:
                    if r.status_code != 200:
                        said = (await r.aread())[:300].decode(errors="replace")
                        if attempt == 0 and "think" in body and "think" in said.lower():
                            body.pop("think")
                            continue
                        yield _ev(t="error", v=f"Ollama answered {r.status_code}: {said}")
                        return
                    async for line in r.aiter_lines():
                        if not line.strip():
                            continue
                        d = json.loads(line)
                        if d.get("error"):
                            yield _ev(t="error", v=str(d["error"])[:400])
                            return
                        m = d.get("message") or {}
                        if m.get("thinking"):                  # (a reasoning model's thinking: said, so a long silence isn't one)
                            yield _ev(t="thinking", v=m["thinking"])
                        piece = STRAY.sub("", m.get("content") or "")
                        if piece:
                            text += piece
                            yield _ev(t="text", v=piece)
                        calls += m.get("tool_calls") or []
                break
            if not calls:
                return
            msgs.append({"role": "assistant", "content": text, "tool_calls": calls})
            for c in calls:
                f = c.get("function") or {}
                args = _args(f.get("arguments"))
                yield _ev(t="tool", name=f.get("name"), args=args)
                msgs.append({"role": "tool", "tool_name": f.get("name"), "content": await call_tool(str(f.get("name")), args)})


def _args(a) -> dict:
    if isinstance(a, dict):
        return a
    try:
        v = json.loads(a or "{}")
        return v if isinstance(v, dict) else {}
    except ValueError:
        return {}


# ── OpenAI-compatible (/chat/completions) ────────────────────────────────
async def _openai(conn, system, messages, tools, call_tool):
    msgs = [{"role": "system", "content": system}] + messages
    specs = [{"type": "function", "function": {"name": t["name"], "description": t["description"],
                                                "parameters": t["parameters"]}} for t in tools]
    headers = {"Authorization": f"Bearer {conn['api_key']}"} if conn.get("api_key") else {}
    async with httpx.AsyncClient(timeout=httpx.Timeout(30, read=300)) as h:
        for rnd in range(MAX_ROUNDS + 1):
            text, calls = "", {}
            body = {"model": conn["model"], "messages": msgs, "stream": True}
            if conn["options"].get("max_tokens"):
                body["max_tokens"] = conn["options"]["max_tokens"]
            if rnd < MAX_ROUNDS and specs:
                body["tools"] = specs
            async with h.stream("POST", f"{conn['base_url']}/chat/completions", json=body, headers=headers) as r:
                if r.status_code != 200:
                    yield _ev(t="error", v=f"The endpoint answered {r.status_code}: {(await r.aread())[:300].decode(errors='replace')}")
                    return
                async for line in r.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if data == "[DONE]":
                        break
                    d = json.loads(data)
                    if d.get("error"):
                        yield _ev(t="error", v=str(d["error"])[:400])
                        return
                    for ch in d.get("choices") or []:
                        delta = ch.get("delta") or {}
                        if delta.get("content"):
                            text += delta["content"]
                            yield _ev(t="text", v=delta["content"])
                        for tc in delta.get("tool_calls") or []:
                            cur = calls.setdefault(tc.get("index", 0), {"id": "", "name": "", "arguments": ""})
                            cur["id"] = tc.get("id") or cur["id"]
                            f = tc.get("function") or {}
                            cur["name"] += f.get("name") or ""
                            cur["arguments"] += f.get("arguments") or ""
            if not calls:
                return
            ordered = [calls[i] for i in sorted(calls)]
            msgs.append({"role": "assistant", "content": text or None, "tool_calls": [
                {"id": c["id"] or f"call_{i}", "type": "function", "function": {"name": c["name"], "arguments": c["arguments"] or "{}"}}
                for i, c in enumerate(ordered)]})
            for i, c in enumerate(ordered):
                args = _args(c["arguments"])
                yield _ev(t="tool", name=c["name"], args=args)
                msgs.append({"role": "tool", "tool_call_id": c["id"] or f"call_{i}",
                             "content": await call_tool(c["name"], args)})


# ── Anthropic (official SDK) ─────────────────────────────────────────────
def _anthropic_client(conn):
    import anthropic
    kw = {"api_key": conn.get("api_key") or None}
    if conn.get("base_url"):
        kw["base_url"] = conn["base_url"]
    return anthropic.AsyncAnthropic(**kw)


async def _anthropic(conn, system, messages, tools, call_tool):
    import anthropic
    client = _anthropic_client(conn)
    specs = [{"name": t["name"], "description": t["description"], "input_schema": t["parameters"],
              "eager_input_streaming": True} for t in tools]
    msgs = [dict(m) for m in messages]
    kw = {"model": conn["model"], "max_tokens": conn["options"].get("max_tokens", 64000), "system": system}
    if conn["options"].get("effort"):
        kw["output_config"] = {"effort": conn["options"]["effort"]}
    # a policy decline is answered by Anthropic's fallback model in the same call (not via a gateway)
    fallbacks = conn["model"] in FALLBACK_MODELS and not conn.get("base_url")
    retries = 0
    try:
        rnd = 0
        while rnd <= MAX_ROUNDS:
            args = dict(kw, messages=msgs)
            if rnd < MAX_ROUNDS and specs:
                args["tools"] = specs
            try:
                if fallbacks:
                    ctx = client.beta.messages.stream(betas=["server-side-fallback-2026-07-01"], fallbacks="default", **args)
                else:
                    ctx = client.messages.stream(**args)
                async with ctx as stream:
                    async for event in stream:
                        if event.type == "text" and event.text:
                            yield _ev(t="text", v=event.text)
                    final = await stream.get_final_message()
                retries = 0
            except ValueError:            # a tool input the SDK couldn't parse at all: re-issue the turn
                retries += 1
                if retries > 2:
                    yield _ev(t="error", v="The model sent a tool call that couldn't be read.")
                    return
                continue
            if final.stop_reason == "refusal":
                yield _ev(t="error", v="The model declined to answer this.")
                return
            if final.stop_reason == "pause_turn":
                msgs.append({"role": "assistant", "content": final.content})
                continue
            uses = [b for b in final.content if b.type == "tool_use"]
            if not uses:
                return
            if final.stop_reason == "max_tokens":
                yield _ev(t="error", v="The answer was cut off (max tokens).")
                return
            msgs.append({"role": "assistant", "content": final.content})
            results = []
            for b in uses:
                if not isinstance(b.input, dict):      # validate before running (eager streaming)
                    results.append({"type": "tool_result", "tool_use_id": b.id, "is_error": True,
                                    "content": json.dumps({"INVALID_JSON": str(b.input)[:500]})})
                    continue
                yield _ev(t="tool", name=b.name, args=b.input)
                results.append({"type": "tool_result", "tool_use_id": b.id, "content": await call_tool(b.name, b.input)})
            msgs.append({"role": "user", "content": results})       # all results in one message
            rnd += 1
    except anthropic.AuthenticationError:
        yield _ev(t="error", v="Anthropic rejected the API key.")
    except anthropic.PermissionDeniedError:
        yield _ev(t="error", v="This API key may not use that model.")
    except anthropic.NotFoundError:
        yield _ev(t="error", v=f"Anthropic doesn't know the model {conn['model']!r}.")
    except anthropic.RateLimitError:
        yield _ev(t="error", v="Anthropic's rate limit was reached: try again in a minute.")
    except anthropic.BadRequestError as e:
        yield _ev(t="error", v=f"Anthropic refused the request: {_short(e)}")
    except anthropic.APIStatusError as e:
        yield _ev(t="error", v=f"Anthropic answered {e.status_code}: {_short(e)}")
    except anthropic.APIConnectionError:
        yield _ev(t="error", v="Anthropic's API can't be reached from the platform.")


# ── the shared entry points ──────────────────────────────────────────────
async def chat(conn, system, messages, tools, call_tool):
    from . import aiconfig, tenant
    if conn["provider"] != "ollama" and not tenant.on("external_ai"):    # (tenant settings: no data to an outside AI)
        yield _ev(t="error", v="AI models outside the platform are turned off here (a platform admin: Configuration > Tenant settings).")
        return
    run = {"ollama": _ollama, "openai": _openai, "anthropic": _anthropic}[conn["provider"]]
    said = False
    try:
        async for ev in run(conn, system, messages, tools, call_tool):
            if not said and ev["t"] in ("text", "tool"):                     # (it answers: Configuration > AI says when it last did)
                said = True
                aiconfig.answered(conn)
            yield ev
        yield _ev(t="done")
    except httpx.HTTPError as e:
        log.warning("AI chat (%s) failed: %s", conn["provider"], e)
        yield _ev(t="error", v=f"The model server can't be reached ({type(e).__name__}).")
    except Exception as e:                   # noqa: BLE001 — a provider's odd reply: say so, don't crash the stream
        log.exception("AI chat (%s) failed", conn["provider"])
        yield _ev(t="error", v=f"The AI request failed: {_short(e)}")


async def list_models(conn) -> list[str]:
    """Model ids the connection offers (to pick from)."""
    if conn["provider"] == "anthropic":
        client = _anthropic_client(conn)
        return [m.id async for m in client.models.list()]
    async with httpx.AsyncClient(timeout=20) as h:
        if conn["provider"] == "ollama":
            r = await h.get(f"{conn['base_url']}/api/tags")
            r.raise_for_status()
            return sorted(m["name"] for m in r.json().get("models", []))           # (embedding models too: Search by meaning)
        headers = {"Authorization": f"Bearer {conn['api_key']}"} if conn.get("api_key") else {}
        r = await h.get(f"{conn['base_url']}/models", headers=headers)
        r.raise_for_status()
        return sorted(m["id"] for m in r.json().get("data", []))


TEST_TOOL = {"name": "lookup_value", "description": "Look up the value stored under a name.",
             "parameters": {"type": "object", "properties": {"name": {"type": "string"}}, "required": ["name"]}}


async def test(conn, prompt: str = "") -> dict:
    """Connection test: an answer comes back, and (without a prompt) a tool is called and its
    result used. Times: to the first event, and in all."""
    t0 = time.monotonic()
    first, text, tools_called, error = None, "", [], None

    async def call_tool(name, args):
        return json.dumps({"name": args.get("name"), "value": 42})
    system = "You are testing a connection. Be brief."
    q = prompt.strip() or "Use the lookup_value tool for the name \"answer\", then reply with one short sentence that includes the value."
    async for ev in chat(conn, system, [{"role": "user", "content": q[:4000]}], [] if prompt.strip() else [TEST_TOOL], call_tool):
        if first is None and ev["t"] in ("text", "tool"):
            first = time.monotonic() - t0
        if ev["t"] == "text":
            text += ev["v"]
        elif ev["t"] == "tool":
            tools_called.append(ev["name"])
        elif ev["t"] == "error":
            error = ev["v"]
    total = time.monotonic() - t0
    ok = error is None and bool(text.strip()) and (bool(prompt.strip()) or ("lookup_value" in tools_called and "42" in text))
    return {"ok": ok, "error": error, "answer": text.strip()[:1500], "tools": tools_called,
            "first_s": round(first, 2) if first is not None else None, "total_s": round(total, 2),
            "tool_calling": None if prompt.strip() else ("lookup_value" in tools_called)}

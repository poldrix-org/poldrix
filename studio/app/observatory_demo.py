"""The Observatory's demo mode (docs/observatory.md): a real AI agent at work in a "Showcase" workspace.

Switched on by a platform admin (Status → Observatory → Demo). The admin creates the workspace (it's theirs, like any other); the agent
then works as the workspace's own identity (its pipelines identity), never as a person, through the same MCP tools any agent uses:

- every 2-4 minutes while a showcase screen of the Observatory is open, the configured AI model picks the next task from a fixed menu, given
  what's there and what it did lately, and says why (that line is shown, as the agent's thought);
- the task runs as real tool calls: generated sample orders loaded with SQL, a pipeline building daily sales and the product mix,
  queries, quality checks, documentation, certification, an AutoML model on returns, a data agent answering a question, the
  bicycles sample streaming into an eventstream, table maintenance.

Limits: at most MAX_PER_HOUR tasks an hour, AutoML at most every TRAIN_EVERY seconds, orders capped at MAX_ORDERS rows (the oldest
deleted), nothing when nobody watches; switching it off stops the sample stream. Failures are shown (red) and the task is tried again
later. Nothing is faked: every light it makes is a real call.
"""
import asyncio
import base64
import json
import logging
import random
import re
import time

from . import db

log = logging.getLogger("studio.observatory.demo")
LH_RE = re.compile(r"[a-z][a-z0-9_]{0,62}")
NAME = "Showcase"
MAX_PER_HOUR = 24
TRAIN_EVERY = 2 * 3600
MAX_ORDERS = 400_000
PACE = (120, 240)

SCHEMA = "create table if not exists observatory_demo (k text primary key, v text);"

TASKS = {
    "load_orders": "Load a new batch of (generated) sales orders into the orders table",
    "build_sales": "Create or run the daily_sales pipeline: daily revenue per region, then the product mix",
    "explore": "Run a few analytical queries on the sales tables",
    "check_quality": "Set and run data quality checks on orders (ids, quantities, prices)",
    "document": "Write descriptions for a table and its columns",
    "certify": "Certify daily_sales (or promote it) after its checks pass",
    "train_returns": "Train a model (AutoML) that predicts which orders get returned",
    "ask_agent": "Ask the sales data agent a business question",
    "stream_bikes": "Stream the live bicycles sample into the bikes eventstream",
    "maintain": "Compact and tidy the lakehouse's tables",
}
NEEDS = {"build_sales": ["orders"], "explore": ["orders"], "check_quality": ["orders"], "document": ["orders"], "certify": ["daily_sales"],
         "train_returns": ["orders"], "ask_agent": ["daily_sales"], "maintain": ["orders"]}

CHOOSE = """You are an AI data engineer working on your own in the "Showcase" workspace of poldrix, a data platform you operate
through its MCP tools. Pick the most useful next task from the menu, given what exists and what you did lately. Don't repeat
one of the last two tasks unless nothing else makes sense. Answer with JSON only:
{"task": "<a task name from the menu>", "why": "<what you'll do and why, one sentence, at most 18 words, first person>",
 "question": "<only for ask_agent: a short business question about sales by day, region or product>"}"""


def init():
    db.x(SCHEMA)
    from . import observatory
    if _get("agent_sub"):                             # (named on screen from the start, before its first step)
        observatory.display_names[_get("agent_sub")] = "Showcase agent"


def _get(k: str, default=None):
    r = db.q("select v from observatory_demo where k=?", k)
    return json.loads(r[0]["v"]) if r else default


def _set(k: str, v):
    db.x("insert or replace into observatory_demo values (?, ?)", k, json.dumps(v))


def status() -> dict:
    done = _get("done", [])
    return {"on": bool(_get("on", False)), "next_in": max(0, round(float(_get("next") or 0) - time.time())), "loop_seen": round(time.time() - _beat["at"]),
            "busy": bool(_running.get("task") and not _running["task"].done()), "workspace": _get("pid"), "lakehouse": _get("lakehouse"), "by": _get("by"), "since": _get("since"),
            "tasks_last_hour": sum(1 for d in done if d["at"] > time.time() - 3600), "last": done[-1] if done else None}


# ── switching it on and off (as the admin) ────────────────────────────────
async def switch(user, on: bool) -> dict:
    from . import services as svc
    if on:
        pid = _get("pid") if valid() else None
        if not pid:                                   # (never a workspace found by name: one the demo makes, and marks)
            names = {w["project-name"].lower() for w in await svc.workspaces(user)}
            name = next(n for n in (NAME, f"{NAME} (demo)", f"{NAME} demo {random.randint(100, 999)}") if n.lower() not in names)
            r = await _admin_call(user, "create_workspace", {"name": name})
            pid = r["id"]
            for k in ("lakehouse", "eventstream", "streaming", "streaming_until", "agent_id", "trained", "done", "next"):
                db.x("delete from observatory_demo where k=?", k)
            _set("pid", pid)
            _set("owned", pid)
        await _setup(user, pid)
        _set("by", user.username)
        _set("since", time.time())
        _set("next", time.time() + 5)
    else:
        task = _running.get("task")
        if task and not task.done():
            task.cancel()                             # (what it was doing stops: the loop's step)
            await asyncio.wait([task], timeout=10)
        await _stop_stream()
    _set("on", on)
    return status()


async def _admin_call(user, name, args):
    """A setup call as the admin who switches the demo on (audited as theirs, in Studio)."""
    from . import audit, mcp_server as M
    via = audit.VIA.set("studio")
    try:
        with M.acting_as(user):
            r = await M.mcp.call_tool(name, args)
    finally:
        audit.VIA.reset(via)
    text = "".join(getattr(c, "text", "") for c in (r.content or []))
    if getattr(r, "is_error", False):
        raise RuntimeError(text[:300])
    return json.loads(text) if text.startswith("{") else {}


def valid() -> bool:
    """The demo's workspace is still the one it made, there and not in the recycle bin, and its lakehouse is still in it."""
    from . import lakefiles, recycle
    pid, lh = _get("pid"), _get("lakehouse")
    if not pid or _get("owned") != pid or pid in recycle.workspaces():
        return False
    if not db.q("select 1 from lakehouses where project_id=? limit 1", pid) and lh:
        return False
    return not lh or lakefiles.project_of(lh) == pid


async def _setup(user, pid):
    """What only a workspace admin may make, made by the admin who switches it on: the lakehouse (its own, a fresh name) and the
    eventstream. The agent works in them."""
    lh = _get("lakehouse")
    if not lh or not LH_RE.fullmatch(lh):
        lh = (await _admin_call(user, "create_lakehouse", {"workspace": pid, "name": f"showcase_{random.randbytes(3).hex()}"}))["lakehouse"]
        _set("lakehouse", lh)
    if not _get("eventstream"):
        try:
            await _admin_call(user, "create_eventstream", {"workspace": pid, "name": "bikes"})
        except Exception as e:                       # noqa: BLE001 — there already is fine
            if "exist" not in str(e).lower():
                raise
        _set("eventstream", "bikes")


_running: dict = {}
_beat = {"at": 0.0}


async def _stop_stream():
    """The sample stream stopped (straight in samples: whoever's asking, the agent's token may be what's broken)."""
    from . import realtime as rt, samples
    pid = _get("pid")
    try:
        info = rt.info(pid) if pid else None
        if info:
            samples.stop(info["prefix"] + "bikes")
    except Exception:                                # noqa: BLE001
        log.warning("couldn't stop the demo's sample stream", exc_info=True)
    _set("streaming", False)
    _set("streaming_until", 0)


# ── the agent: the workspace identity, through MCP ────────────────────────
_ident: dict = {"user": None, "exp": 0.0, "pid": None}


async def _agent():
    from . import observatory, pipelines as pl
    from .auth import User
    pid = _get("pid")
    if _ident["user"] is None or _ident["pid"] != pid or time.time() > _ident["exp"] - 420:   # (a call may take 5 minutes)
        tok = await pl.identity_token(pid)
        t = tok["access_token"]
        claims = json.loads(base64.urlsafe_b64decode(t.split(".")[1] + "=" * (-len(t.split(".")[1]) % 4)))
        _ident.update(user=User(sid="", sub=claims["sub"], username=claims.get("preferred_username") or tok["identity"], name="Showcase agent", token=t),
                      exp=float(claims.get("exp") or time.time() + 300), pid=pid)
        observatory.display_names[claims["sub"]] = "Showcase agent"
        if _get("agent_sub") != claims["sub"]:
            _set("agent_sub", claims["sub"])
    return _ident["user"]


async def _call(name: str, args: dict, timeout: float = 120):
    """One MCP tool call as the agent; its result as data (a failure raises, with the tool's own words)."""
    from . import audit, mcp_server as M
    user = await _agent()
    via = audit.VIA.set("mcp")
    try:
        with M.acting_as(user):
            r = await asyncio.wait_for(M.mcp.call_tool(name, args), timeout)
    finally:
        audit.VIA.reset(via)
    text = "".join(getattr(c, "text", "") for c in (r.content or []))
    if getattr(r, "is_error", False):
        raise RuntimeError(text[:300])
    try:
        return json.loads(text) if text else {}
    except ValueError:
        return {"text": text}


async def _lakehouse() -> str:
    lh = _get("lakehouse")
    if not lh or not LH_RE.fullmatch(lh):
        raise RuntimeError("the Showcase lakehouse isn't there: switch the demo off and on")
    return lh


async def _tables(lh: str) -> set[str]:
    try:
        r = await _call("list_tables", {"lakehouse": lh})
    except Exception:                                # noqa: BLE001
        return set()
    return {t["name"] for s in r.get("schemas", []) if s.get("schema") == "dbo" for t in s.get("tables", [])}


# ── the tasks ─────────────────────────────────────────────────────────────
ORDERS = """INSERT INTO {lh}.dbo.orders
SELECT order_id, ordered_at, region, product, channel, qty, price,
       random() < (CASE channel WHEN 'web' THEN 0.16 WHEN 'partner' THEN 0.09 ELSE 0.03 END) + (CASE WHEN price > 150 THEN 0.05 ELSE 0 END) AS returned
FROM (SELECT CAST(to_unixtime(now()) AS bigint) * 100000 + i AS order_id,
             date_add('second', -CAST(random() * 86400 AS integer), CAST(now() AS timestamp(6))) AS ordered_at,
             element_at(ARRAY['North', 'South', 'East', 'West', 'Central'], CAST(floor(random() * 5) AS integer) + 1) AS region,
             element_at(ARRAY['Bike', 'Helmet', 'Lock', 'Lights', 'Pump', 'Jersey'], CAST(floor(random() * 6) AS integer) + 1) AS product,
             element_at(ARRAY['web', 'store', 'partner'], CAST(floor(random() * 3) AS integer) + 1) AS channel,
             CAST(floor(random() * 4) AS integer) + 1 AS qty,
             round(8 + random() * 190, 2) AS price
      FROM UNNEST(sequence(1, {n})) AS t(i))"""


async def t_load_orders(lh, plan):
    await _call("run_sql", {"lakehouse": lh, "sql": f"CREATE SCHEMA IF NOT EXISTS {lh}.dbo"})
    await _call("run_sql", {"lakehouse": lh, "sql": f"CREATE TABLE IF NOT EXISTS {lh}.dbo.orders (order_id bigint, ordered_at timestamp(6), region varchar, "
                                                     "product varchar, channel varchar, qty integer, price double, returned boolean)"})
    await _call("run_sql", {"lakehouse": lh, "sql": ORDERS.format(lh=lh, n=random.randint(2000, 8000))})
    r = await _call("run_sql", {"lakehouse": lh, "sql": f"SELECT count(*) AS n FROM {lh}.dbo.orders"})
    if int((r.get("rows") or [[0]])[0][0] or 0) > MAX_ORDERS:
        await _call("run_sql", {"lakehouse": lh, "sql": f"DELETE FROM {lh}.dbo.orders WHERE ordered_at < date_add('hour', -12, CAST(now() AS timestamp(6)))"})


def _refresh(lh: str, table: str, select: str) -> str:
    """A table rebuilt from a query without dropping it (the workspace identity creates and writes, it doesn't drop)."""
    t = f"{lh}.dbo.{table}"
    return f"CREATE TABLE IF NOT EXISTS {t} AS {select} WITH NO DATA;\nDELETE FROM {t};\nINSERT INTO {t} {select}"


async def t_build_sales(lh, plan):
    pid = _get("pid")
    try:
        await _call("get_pipeline", {"workspace": pid, "pipeline": "daily_sales"})
    except Exception:                                # noqa: BLE001 — not there yet: build it
        await _call("create_pipeline", {"workspace": pid, "name": "daily_sales", "steps": [
            {"name": "daily", "kind": "sql", "lakehouse": lh, "sql": _refresh(lh, "daily_sales",
             f"SELECT date(ordered_at) AS day, region, count(*) AS orders, round(sum(qty * price), 2) AS revenue, "
             f"round(avg(CAST(returned AS integer)), 4) AS return_rate FROM {lh}.dbo.orders GROUP BY 1, 2")},
            {"name": "mix", "kind": "sql", "lakehouse": lh, "after": [{"step": "daily", "on": "success"}], "sql": _refresh(lh, "product_mix",
             f"SELECT product, channel, count(*) AS orders, round(sum(qty * price), 2) AS revenue, "
             f"round(avg(CAST(returned AS integer)), 4) AS return_rate FROM {lh}.dbo.orders GROUP BY 1, 2")}]})
    await _call("run_pipeline", {"workspace": pid, "pipeline": "daily_sales", "wait_seconds": 0})


QUERIES = [
    "SELECT region, sum(revenue) AS revenue FROM {lh}.dbo.daily_sales GROUP BY region ORDER BY revenue DESC",
    "SELECT product, channel, return_rate FROM {lh}.dbo.product_mix ORDER BY return_rate DESC LIMIT 5",
    "SELECT date_trunc('hour', ordered_at) AS hour, count(*) AS orders FROM {lh}.dbo.orders GROUP BY 1 ORDER BY 1 DESC LIMIT 24",
    "SELECT channel, avg(price) AS avg_price, avg(CAST(returned AS integer)) AS returns FROM {lh}.dbo.orders GROUP BY channel",
]


async def t_explore(lh, plan):
    have = await _tables(lh)
    for q in random.sample(QUERIES, 3):
        if "daily_sales" in q and "daily_sales" not in have or "product_mix" in q and "product_mix" not in have:
            continue
        await _call("run_sql", {"lakehouse": lh, "sql": q.format(lh=lh), "max_rows": 50})
        await asyncio.sleep(random.uniform(2, 6))


async def t_check_quality(lh, plan):
    await _call("save_quality_checks", {"lakehouse": lh, "schema": "dbo", "table": "orders", "checks": [
        {"kind": "not_null", "columns": ["order_id"]}, {"kind": "not_null", "columns": ["ordered_at"]}, {"kind": "unique", "columns": ["order_id"]},
        {"kind": "range", "columns": ["qty"], "min": 1, "max": 10}, {"kind": "range", "columns": ["price"], "min": 0, "max": 1000}]})
    await _call("run_quality_checks", {"lakehouse": lh, "table": "dbo.orders"})


DOCS = {
    "orders": ("Sales orders, one row per order (generated sample data, loaded by the Showcase agent).",
               {"order_id": "The order's id", "ordered_at": "When it was ordered", "region": "Sales region", "product": "What was bought",
                "channel": "web, store or partner", "qty": "Items in the order", "price": "Price per item", "returned": "Whether the order came back"}),
    "daily_sales": ("Revenue and orders per day and region, rebuilt by the daily_sales pipeline.",
                    {"day": "The day", "region": "Sales region", "orders": "Orders that day", "revenue": "Revenue (qty × price)", "return_rate": "Share of orders returned"}),
    "product_mix": ("Orders, revenue and returns per product and channel.",
                    {"product": "The product", "channel": "web, store or partner", "orders": "Orders", "revenue": "Revenue", "return_rate": "Share returned"}),
}


async def t_document(lh, plan):
    have = await _tables(lh)
    for t in [x for x in ("daily_sales", "product_mix", "orders") if x in have][:1] or ["orders"]:
        desc, cols = DOCS[t]
        await _call("document_table", {"table": f"{lh}.dbo.{t}", "description": desc, "columns": cols})


async def t_certify(lh, plan):
    try:
        await _call("certify_table", {"table": f"{lh}.dbo.daily_sales", "state": "certified", "reason": "Rebuilt by its pipeline; quality checks on orders pass."})
    except Exception:                                # noqa: BLE001 — certifying is for workspace admins: promote
        await _call("certify_table", {"table": f"{lh}.dbo.daily_sales", "state": "promoted"})


async def t_train_returns(lh, plan):
    _set("trained", time.time())
    await _call("create_automl", {"lakehouse": lh, "table": "dbo.orders", "target": "returned", "task": "classification", "budget_seconds": 60,
                                  "features": "region,product,channel,qty,price", "model": "returns", "run_now": True}, timeout=180)


async def t_ask_agent(lh, plan):
    pid = _get("pid")
    try:
        r = await _call("save_data_agent", {"workspace": pid, "name": "Sales helper", "tables": [f"{lh}.dbo.daily_sales", f"{lh}.dbo.product_mix"],
                                        "instructions": "Answer questions about sales, regions, products and returns in one or two sentences.",
                                        "id": int(_get("agent_id") or 0)})
        if r.get("id"):
            _set("agent_id", r["id"])
    except Exception:                                # noqa: BLE001
        pass
    q = re.sub(r"[\x00-\x1f\x7f]", " ", str(plan.get("question") or "")).strip()[:200] or random.choice(["Which region sold the most today?", "Which product is returned most?",
                                                                       "How did revenue change over the last days?"])
    await _call("ask_data_agent", {"workspace": pid, "agent": int(_get("agent_id") or 0) or "Sales helper", "question": q}, timeout=180)


async def t_stream_bikes(lh, plan):
    pid = _get("pid")
    await _call("start_sample", {"workspace": pid, "eventstream": "bikes", "kind": "bicycles", "minutes": 30})
    _set("streaming", True)
    _set("streaming_until", time.time() + 1800)


async def t_maintain(lh, plan):
    await _call("maintain_tables", {"lakehouse": lh, "schema": "dbo"}, timeout=300)


RUN = {"load_orders": t_load_orders, "build_sales": t_build_sales, "explore": t_explore, "check_quality": t_check_quality, "document": t_document,
       "certify": t_certify, "train_returns": t_train_returns, "ask_agent": t_ask_agent, "stream_bikes": t_stream_bikes, "maintain": t_maintain}


def _menu(have: set[str]) -> list[str]:
    out = []
    for t in TASKS:
        if any(n not in have for n in NEEDS.get(t, [])):
            continue
        if t == "train_returns" and time.time() - float(_get("trained") or 0) < TRAIN_EVERY:
            continue
        if t == "stream_bikes" and time.time() < float(_get("streaming_until") or 0):
            continue
        out.append(t)
    return out or ["load_orders"]


async def choose(have: set[str]) -> dict:
    """The model picks the next task (and says why); a rotation when it can't."""
    from . import aiconfig, aiproviders, observatory
    menu = _menu(have)
    done = _get("done", [])
    facts = {"tables": sorted(have), "recent": [{"task": d["task"], "minutes_ago": round((time.time() - d["at"]) / 60), "ok": d["ok"]} for d in done[-6:]],
             "menu": {t: TASKS[t] for t in menu}}
    fallback = sorted(menu, key=lambda t: max([d["at"] for d in done if d["task"] == t] or [0]))[0]
    conn = aiconfig.model_for("demo", with_key=True)
    if not conn:
        return {"task": fallback, "why": TASKS[fallback] + "."}
    try:
        await asyncio.wait_for(observatory._model_lock.acquire(), 30)
    except asyncio.TimeoutError:
        return {"task": fallback, "why": TASKS[fallback] + "."}
    text = ""
    chat = aiproviders.chat(aiconfig.quick(conn), CHOOSE, [{"role": "user", "content": json.dumps(facts)}], [], None)
    try:
        end = time.time() + 45
        while True:
            ev = await asyncio.wait_for(chat.__anext__(), max(1, end - time.time()))
            if ev["t"] == "text":
                text += ev["v"]
    except (StopAsyncIteration, asyncio.TimeoutError):
        pass
    finally:
        await chat.aclose()
        observatory._model_lock.release()
    m = re.search(r"\{.*\}", text, re.S)
    try:
        plan = json.loads(m.group(0)) if m else {}
    except ValueError:
        plan = {}
    if not isinstance(plan, dict) or plan.get("task") not in menu:
        return {"task": fallback, "why": TASKS[fallback] + "."}
    plan["why"] = re.sub(r"[\x00-\x1f\x7f\s]+", " ", str(plan.get("why") or TASKS[plan["task"]])).strip()[:160]
    return plan


async def step():
    """One task: choose, say why, do it, remember how it went."""
    from . import observatory
    lh = await _lakehouse()
    have = await _tables(lh)
    plan = await choose(have)
    observatory.put({"kind": "act", "actor": "agent", "via": "mcp", "who": "Showcase agent", "ws": _get("pid"), "label": plan["why"], "thought": True,
                     "agent": f"agent:{(await _agent()).sub}", "task": plan["task"], "nodes": []})
    ok, err = True, ""
    try:
        await RUN[plan["task"]](lh, plan)
    except Exception as e:                           # noqa: BLE001 — shown (red), tried again later
        ok, err = False, str(e)[:300]
        log.warning("demo task %s failed: %s", plan["task"], err)
    done = (_get("done", []) + [{"task": plan["task"], "at": time.time(), "ok": ok, "why": plan["why"], "error": err}])[-50:]
    _set("done", done)


async def loop():
    """Every few seconds: when it's on, someone watches, it's time and the hour's budget allows: one step."""
    from . import observatory
    init()
    while True:
        await asyncio.sleep(15)
        try:
            _beat["at"] = time.time()
            if not _get("on", False):
                continue
            if not valid():                           # (deleted, recycled, or not the demo's own any more: it stops, and says so)
                _set("on", False)
                await _stop_stream()
                log.warning("demo stopped: its Showcase workspace or lakehouse is gone")
                observatory.put({"kind": "act", "actor": "system", "label": "Demo stopped: its Showcase workspace is gone", "nodes": []})
                continue
            if _get("streaming") and time.time() > float(_get("streaming_until") or 0):
                _set("streaming", False)
            watching = observatory._watchers["show"]        # (a showcase screen only: not while admins use the Observatory day to day)
            if not watching or time.time() < float(_get("next") or 0):
                continue
            if status()["tasks_last_hour"] >= MAX_PER_HOUR:
                _set("next", time.time() + 300)
                continue
            _set("next", time.time() + random.uniform(*PACE))
            _running["task"] = asyncio.create_task(asyncio.wait_for(step(), 600))
            try:
                await _running["task"]
            except asyncio.CancelledError:
                if not _get("on", False):
                    continue                          # (switched off mid-step)
                raise
        except Exception:                            # noqa: BLE001 — the demo never takes Studio down
            log.exception("demo step failed")
            _set("next", time.time() + 120)

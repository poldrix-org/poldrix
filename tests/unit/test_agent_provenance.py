"""CORE-03 unit tests: Certified-Only AI Default, Assumption Disclosure, 30s Row Provenance & AI Audit Ledger."""
import asyncio
import json
import urllib.parse

import pytest

from app import agents as ag, aiconfig, aiproviders, audit, db, folders, marks, products, recycle, services as svc
from app.auth import User

U = User(sid="s1", sub="u-fpa", username="hannah", name="Hannah Brooks", token="")
run = asyncio.run


def _plan(*tables):
    return json.dumps({
        "inputTableColumnInfos": [
            {"table": {"catalog": c, "schemaTable": {"schema": s, "table": t}}}
            for c, s, t in tables
        ],
        "outputTable": None,
    })


@pytest.fixture
def env_setup(monkeypatch):
    db.init()
    folders.init()
    marks.init()
    audit.init()
    products.init()
    ag.init()
    recycle.init()
    db.x("delete from agents")
    db.x("delete from item_marks")
    db.x("delete from audit")
    db.x("delete from product_versions")
    db.x("delete from products")
    monkeypatch.setattr(ag.lakefiles, "project_of", lambda c: "w" if c == "lh" else "other")
    monkeypatch.setattr(marks.lakefiles, "project_of", lambda c: "w" if c == "lh" else "other")
    return "w"


def test_certification_status_table_product_semantic_and_expired(env_setup):
    pid = env_setup
    # 1. Direct certified table (valid)
    marks.save(pid, "table:lh.gold.invoices", "certified", [], "admin", True, reason="GL reconciled", until="2099-12-31")
    # 2. Direct certified table (expired -> uncertified!)
    db.x("insert or replace into item_marks (project_id, ref, state, tags, who, at, reason, until) values (?,?,?,?,?,?,?,?)",
         pid, "table:lh.gold.stale", "certified", "[]", "admin", 1.0, "old", "2020-01-01")
    # 3. Certified published Data Product owning lh.gold.arr_bridge (and versioned view lh.product_arr_bridge.arr_bridge__v1_0)
    prod_id = db.x(
        "insert into products (slug, name, project_id, catalog, description, owner_sub, owner_name, tables, status, created_at, updated_at) "
        "values (?,?,?,?,?,?,?,?,?,?,?)",
        "arr_bridge", "ARR Bridge", pid, "lh", "Official ARR", "u1", "Owner",
        json.dumps([{"schema": "gold", "table": "arr_bridge"}]), "published", 1.0, 1.0,
    )
    db.x(
        "insert into product_versions (product_id, version, major, minor, patch, tables, at) "
        "values (?,?,?,?,?,?,?)",
        prod_id, "1.0.0", 1, 0, 0, json.dumps([{"schema": "gold", "table": "arr_bridge"}]), 1.0,
    )
    marks.save(pid, f"product:{prod_id}", "certified", [], "steward", True, reason="Finance approved", until="2099-06-30", product_ok=True)
    # 4. Certified Semantic Model owning lh.gold.customers
    model = {"id": 7, "project_id": pid, "name": "Revenue Model", "definition": {"tables": [{"name": "c", "table": "lh.gold.customers"}]}}
    marks.save(pid, "semantic:7", "certified", [], "steward", True, reason="Board KPIs", until="2099-06-30")

    status = ag.certification_status(
        pid,
        ["lh.gold.invoices", "lh.gold.stale", "lh.gold.arr_bridge", "lh.product_arr_bridge.arr_bridge__v1_0", "lh.gold.customers", "lh.raw.scratch"],
        model=model,
    )
    assert status["lh.gold.invoices"]["certified"] is True and status["lh.gold.invoices"]["source"] == "table"
    assert status["lh.gold.stale"]["certified"] is False and status["lh.gold.stale"]["source"] == "uncertified"
    assert status["lh.gold.arr_bridge"]["certified"] is True and status["lh.gold.arr_bridge"]["source"] == "product"
    assert status["lh.product_arr_bridge.arr_bridge__v1_0"]["certified"] is True and status["lh.product_arr_bridge.arr_bridge__v1_0"]["source"] == "product"
    assert "ARR Bridge" in status["lh.gold.arr_bridge"]["label"]
    assert status["lh.gold.customers"]["certified"] is True and status["lh.gold.customers"]["source"] == "semantic"
    assert status["lh.raw.scratch"]["certified"] is False


def test_extract_assumptions_and_build_drill_through(env_setup):
    pid = env_setup
    cert_map = {"lh.gold.invoices": {"certified": True, "source": "table", "label": "Certified table", "who": "admin", "until": ""}}
    sql = (
        "SELECT region, SUM(amount) AS rev FROM lh.gold.invoices "
        "WHERE region = 'EMEA' AND invoice_date >= DATE '2026-07-01' "
        "GROUP BY region ORDER BY rev DESC LIMIT 10"
    )
    a = ag.extract_assumptions(sql, ["lh.gold.invoices"], cert_map, asked="rev by region", dates={"lh.gold.invoices": ("2026-01-01", "2026-09-30")})
    assert a["certified"] is True
    assert a["uncertified_tables"] == []
    assert any("EMEA" in f for f in a["filters"]) and any("invoice_date" in f for f in a["filters"])
    assert a["group_by"] == ["region"]
    assert "invoice_date" in a["date_columns"]
    assert a["limit"] == 10
    assert "2026-09-30" in a["data_coverage"]

    drill = ag.build_drill_through(pid, sql, ["lh.gold.invoices"], limit=200)
    assert drill is not None
    assert drill["catalog"] == "lh"
    assert "SELECT *" in drill["sql"].upper()
    assert "GROUP BY" not in drill["sql"].upper()
    assert "EMEA" in drill["sql"] and "invoice_date" in drill["sql"]
    assert "LIMIT 200" in drill["sql"].upper()
    assert drill["url"].startswith(f"/w/{pid}/lh/lh?sql=") and drill["url"].endswith("&lens=sql")
    parsed_qs = urllib.parse.parse_qs(urllib.parse.urlparse(drill["url"]).query)
    assert parsed_qs["sql"][0] == drill["sql"]

    # Non-aggregated query preserves columns and adds LIMIT if missing
    row_sql = "SELECT invoice_id, amount FROM lh.gold.invoices WHERE region = 'EMEA'"
    drill2 = ag.build_drill_through(pid, row_sql, ["lh.gold.invoices"], limit=150)
    assert "invoice_id" in drill2["sql"] and "LIMIT 150" in drill2["sql"].upper()

    # Empty tables / bad pid returns None
    assert ag.build_drill_through("", sql, ["lh.gold.invoices"]) is None
    assert ag.build_drill_through(pid, sql, []) is None


def test_certified_only_enforcement_provenance_and_audit_ledger(env_setup, monkeypatch):
    pid = env_setup
    marks.save(pid, "table:lh.gold.invoices", "certified", [], "admin", True, reason="GL reconciled", until="2099-12-31")
    aid = ag.save(pid, None, "Finance Agent", ["lh.gold.invoices", "lh.raw.scratch"], "Report EMEA revenue.", "", U, certified_only=True)
    agent = ag.get(pid, aid)
    assert agent["certified_only"] is True

    async def fake_run_sql(user, sql, catalog=None, limit=None, **kw):
        if sql.startswith("EXPLAIN"):
            if "scratch" in sql:
                return ["p"], [[_plan(("lh", "raw", "scratch"))]]
            return ["p"], [[_plan(("lh", "gold", "invoices"))]]
        if "information_schema" in sql:
            return [], [
                ("gold", "invoices", "invoice_date", "date"),
                ("gold", "invoices", "region", "varchar"),
                ("gold", "invoices", "amount", "double"),
                ("raw", "scratch", "id", "bigint"),
            ]
        return ["region", "rev"], [("EMEA", 42000.0)]

    monkeypatch.setattr(svc, "run_sql", fake_run_sql)
    monkeypatch.setattr(aiconfig, "model_for", lambda role, with_key=False: {"provider": "ollama", "model": "qwen2.5:14b"})

    # 1. Direct query() blocks uncertified table under certified_only=True, allows certified table
    allowed = run(ag.allowed_tables(U, agent))
    cmap = ag.certification_status(pid, sorted(allowed))
    blocked = run(ag.query(U, agent, "SELECT count(*) FROM lh.raw.scratch", allowed, cert_map=cmap, certified_only=True))
    assert "Certified-only AI mode is active" in blocked["error"] and blocked["uncertified_tables"] == ["lh.raw.scratch"]

    ok_q = run(ag.query(U, agent, "SELECT region, SUM(amount) AS rev FROM lh.gold.invoices WHERE region = 'EMEA' GROUP BY region",
                        allowed, cert_map=cmap, certified_only=True))
    assert ok_q["certified"] is True and ok_q["tables"] == ["lh.gold.invoices"]
    assert ok_q["drill_through"]["url"].startswith(f"/w/{pid}/lh/lh?sql=")

    # 2. Full ask() streams certified query + provenance on done + writes immutable AI audit entry
    async def chat_certified(conn, system, msgs, tools, call):
        assert "Certified-only mode is ON" in system
        yield {"t": "tool", "name": "query", "args": {}}
        # First attempt touches uncertified table -> refused; second touches certified table -> succeeds
        res_bad = json.loads(await call("query", {"sql": "SELECT * FROM lh.raw.scratch"}))
        assert "Certified-only AI mode is active" in res_bad["error"]
        await call("query", {"sql": "SELECT region, SUM(amount) AS rev FROM lh.gold.invoices WHERE region = 'EMEA' GROUP BY region"})
        yield {"t": "text", "v": "EMEA revenue is $42,000."}
        yield {"t": "done"}

    monkeypatch.setattr(aiproviders, "chat", chat_certified)

    async def run_ask(cert_override=None, via="studio"):
        return [json.loads(x) async for x in ag.ask(U, pid, agent, "What was EMEA revenue?", [], certified_only=cert_override, via=via)]

    events = run(run_ask(via="mcp"))
    done_ev = events[-1]
    assert done_ev["t"] == "done"
    prov = done_ev["provenance"]
    assert prov["certified"] is True
    assert prov["certified_only"] is True
    assert prov["queries_count"] == 1 and prov["rows_returned"] == 1
    assert prov["model"] == "ollama/qwen2.5:14b"
    assert prov["sources"][0]["name"] == "lh.gold.invoices"
    assert len(prov["drill_through"]) == 1 and "SELECT *" in prov["drill_through"][0]["sql"].upper()

    # Verify immutable audit ledger captured the AI turn
    rows = db.q("select * from audit where action='Asked a data agent' order by id desc")
    assert len(rows) == 1
    rec = rows[0]
    assert rec["who"] == "hannah" and rec["sub"] == "u-fpa" and rec["via"] == "mcp" and rec["target"] == "Finance Agent"
    det = json.loads(rec["detail"])
    assert det["tables"] == "lh.gold.invoices" and det["certified"] == "True" and det["model"] == "ollama/qwen2.5:14b"
    assert det["rows"] == "1" and len(det["sql_hashes"]) == 12

    # 3. Opting out (certified_only=False) allows uncertified table AND visibly stamps certified=False
    async def chat_uncert(conn, system, msgs, tools, call):
        yield {"t": "tool", "name": "query", "args": {}}
        await call("query", {"sql": "SELECT * FROM lh.raw.scratch"})
        yield {"t": "text", "v": "Scratch has 1 row."}
        yield {"t": "done"}

    monkeypatch.setattr(aiproviders, "chat", chat_uncert)
    ev_uncert = run(run_ask(cert_override=False, via="studio"))
    prov2 = ev_uncert[-1]["provenance"]
    assert prov2["certified"] is False
    assert prov2["uncertified_tables"] == ["lh.raw.scratch"]

    # 4. Agent with zero certified tables refuses immediately in certified_only=True mode
    aid_raw = ag.save(pid, None, "Raw Agent", ["lh.raw.scratch"], "", "", U, certified_only=True)
    raw_agent = ag.get(pid, aid_raw)
    ev_err = run(asyncio.sleep(0)) or [json.loads(x) for x in run(_collect(ag.ask(U, pid, raw_agent, "Count?", [])))]
    assert ev_err[0]["t"] == "error" and "none of this agent's tables" in ev_err[0]["v"]


async def _collect(gen):
    return [x async for x in gen]


def test_mcp_ask_data_agent_returns_provenance_and_absolute_drill_url(env_setup, monkeypatch):
    from app import config, mcp_server as ms
    pid = env_setup
    marks.save(pid, "table:lh.gold.invoices", "certified", [], "admin", True, reason="GL reconciled", until="2099-12-31")
    monkeypatch.setattr(config, "PUBLIC_URL", "https://studio.example.test")
    monkeypatch.setattr(ms, "me", lambda: U)
    async def _ws(w):
        return {"project-id": pid, "project-name": "Finance"}
    monkeypatch.setattr(ms, "_ws", _ws)
    monkeypatch.setattr(ms, "_writer", _ws)
    monkeypatch.setattr(aiconfig, "allowed", lambda u: True)
    monkeypatch.setattr(aiconfig, "model_for", lambda role, with_key=False: {"provider": "ollama", "model": "qwen2.5:14b"})

    async def fake_run_sql(user, sql, catalog=None, limit=None, **kw):
        if sql.startswith("EXPLAIN"):
            return ["p"], [[_plan(("lh", "gold", "invoices"))]]
        if "information_schema" in sql:
            return [], [("gold", "invoices", "region", "varchar"), ("gold", "invoices", "amount", "double")]
        return ["region", "rev"], [("EMEA", 42000.0)]

    async def fake_chat(conn, system, msgs, tools, call):
        yield {"t": "tool", "name": "query", "args": {}}
        await call("query", {"sql": "SELECT region, SUM(amount) AS rev FROM lh.gold.invoices WHERE region = 'EMEA' GROUP BY region"})
        yield {"t": "text", "v": "EMEA revenue is $42,000."}
        yield {"t": "done"}

    monkeypatch.setattr(svc, "run_sql", fake_run_sql)
    monkeypatch.setattr(aiproviders, "chat", fake_chat)

    saved = run(ms.save_data_agent("Finance", "Board Agent", ["lh.gold.invoices"], "EMEA only.", certified_only=True))
    assert saved["id"] > 0
    listed = run(ms.list_data_agents("Finance"))["agents"]
    assert listed[0]["certified_only"] is True

    ans = run(ms.ask_data_agent("Finance", "Board Agent", "What was EMEA revenue?"))
    assert "42,000" in ans["answer"]
    assert ans["provenance"]["certified"] is True
    assert ans["provenance"]["drill_through"][0]["url"].startswith("https://studio.example.test/w/w/lh/lh?sql=")
    assert ans["queries"][0]["drill_through"]["url"].startswith("https://studio.example.test/w/w/lh/lh?sql=")

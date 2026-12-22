"""Admin → Observatory (observatory.py): what each source turns into, that showcase screens get no names, the fixed layout."""
import asyncio
import json
import time

from app import audit, db, observatory as ob

run = asyncio.run


def fresh():
    ob._ring.clear()
    ob._subs.clear()


def test_audited_change_is_an_event_with_its_record(monkeypatch):
    db.init(); audit.init(); fresh()
    monkeypatch.setattr(audit, "_touched", lambda *a: None)
    audit.record("ann", "s1", "studio", "Certified a table", "w1", "lh_a.dbo.sales", detail={"table": "dbo.sales"})
    e = ob.recent()[-1]
    assert e["kind"] == "govern" and e["actor"] == "person" and e["who"] == "ann" and e["ws"] == "w1"
    assert "tbl:lh_a.dbo.sales" in e["nodes"] and "ws:w1" in e["nodes"]
    assert e["source"]["audit"] > 0


def test_tool_calls_come_once_as_agent_events(monkeypatch):
    """The MCP wrapper reports a call (reads too); the audit log's copy of the same call isn't a second event."""
    db.init(); audit.init(); fresh()
    monkeypatch.setattr(audit, "_touched", lambda *a: None)

    class U:
        username, sub, kind = "bot", "s9", "user"
    t = audit.VIA.set("mcp")
    try:
        audit.tool(U(), "run_pipeline", False, {"pipeline": 7})
        ob.tool_called(U(), "run_pipeline", {"pipeline": 7, "workspace": "0" * 8 + "-0000-0000-0000-" + "0" * 12}, True, 0.25)
    finally:
        audit.VIA.reset(t)
    evs = ob.recent()
    assert len(evs) == 1
    e = evs[0]
    assert e["actor"] == "agent" and e["tool"] == "run_pipeline" and e["area"] == "Pipelines" and e["ms"] == 250
    assert "pl:7" in e["nodes"] and e["agent"] == "agent:s9"


def test_kinds_and_areas():
    assert ob.kind_of_action("Uploaded a file") == "ingest"
    assert ob.kind_of_action("Downloaded a file") == "export"
    assert ob.kind_of_action("Ran a pipeline") == "transform"
    assert ob.kind_of_tool("run_sql") == "query"
    assert ob.kind_of_tool("create_automl") == "train"
    assert ob.area_of("run_sql") == "SQL"
    assert ob.area_of("certify_table") == "Governance"
    assert ob.area_of("send_events") == "Real-time"
    assert ob.area_of("something_new") == "Admin"
    assert ob.actor_of("api") == "agent" and ob.actor_of("studio") == "person" and ob.actor_of("pipelines") == "system"


def test_tool_arguments_shown_are_names_only():
    shown = ob._args_shown({"lakehouse": "sales", "sql": "select * from secret", "workspace": "1b2c3d4e-0000-0000-0000-000000000000",
                            "table": "dbo.orders", "text": "x" * 500})
    assert shown == "lakehouse=sales, table=dbo.orders"


def test_put_never_raises_and_the_ring_is_bounded(monkeypatch):
    fresh()
    ob.put({"nodes": None})                  # a bad event: dropped, not raised
    monkeypatch.setattr(ob, "_ring", __import__("collections").deque(maxlen=5))
    for i in range(20):
        ob.put({"label": str(i)})
    assert len(ob._ring) == 5 and ob._ring[-1]["label"] == "19"


def test_subscribers_get_events_and_a_slow_one_is_not_waited_for():
    fresh()
    q = ob.subscribe()
    for i in range(2100):
        ob.put({"label": str(i)})
    assert q.qsize() == 2000                 # (full: the rest isn't queued for it, nothing blocks)
    ob.unsubscribe(q)
    assert not ob._subs


def test_showcase_has_no_names_targets_or_args():
    e = {"id": 1, "t": 1.0, "kind": "query", "actor": "person", "who": "ann.smith", "label": "Ran SQL on finance.payroll",
         "target": "finance.dbo.payroll", "args": "table=payroll", "nodes": ["tbl:fin.dbo.payroll"], "ws": "w1", "via": "studio"}
    s = ob.showcase_event(e)
    text = json.dumps(s)
    assert "ann" not in text and "payroll" not in text and "fin" not in text and "target" not in s and "args" not in s
    assert s["who"] in ob.ROLES and s["label"] == "a query"
    a = ob.showcase_event({**e, "actor": "agent", "agent": "agent:sub-1", "tool": "run_sql"})
    assert a["who"] == "an agent" and a["agent"] != "agent:sub-1" and a["agent"] == ob.showcase_event({**e, "actor": "agent", "agent": "agent:sub-1"})["agent"]


def test_showcase_graph_labels_are_pseudonyms_and_stable():
    g = {"nodes": [{"id": "ws:w1", "kind": "workspace", "label": "Finance"}, {"id": "tbl:fin.dbo.payroll", "kind": "table", "label": "dbo.payroll"},
                   {"id": "pl:3", "kind": "pipeline", "label": "payroll nightly"}], "edges": []}
    s = ob.showcase_graph(g)
    labels = [n["label"] for n in s["nodes"]]
    dumped = json.dumps(s)
    assert labels[0].startswith("Workspace ") and "Finance" not in dumped and "payroll" not in dumped and "fin." not in dumped
    assert all(n["id"].split(":")[0] in ("ws", "tbl", "pl") for n in s["nodes"])
    assert ob.showcase_graph(g)["nodes"] == s["nodes"]


def test_showcase_ids_match_between_graph_and_events_and_pseudonyms_dont_collide():
    g = {"nodes": [{"id": "ws:w1", "kind": "workspace", "label": "A", "ws": "w1"}, {"id": "tbl:x.dbo.t", "kind": "table", "label": "dbo.t", "ws": "w1"}]
         + [{"id": f"ws:w{i}", "kind": "workspace", "label": f"Team {i}", "ws": f"w{i}"} for i in range(2, 60)], "edges": [{"from": "ws:w1", "to": "tbl:x.dbo.t", "kind": "holds"}]}
    s = ob.showcase_graph(g)
    e = ob.showcase_event({"id": "b.1", "t": 1.0, "kind": "query", "actor": "agent", "nodes": ["tbl:x.dbo.t", "ws:w1"], "ws": "w1"})
    assert e["nodes"][0] == s["nodes"][1]["id"] == s["edges"][0]["to"] and e["ws"] == s["nodes"][1]["ws"] == s["nodes"][0]["ws"]
    ws_labels = [n["label"] for n in s["nodes"] if n["kind"] == "workspace"]
    assert len(ws_labels) == len(set(ws_labels))


def test_layout_is_fixed_by_stage_lane_and_hash():
    nodes = {
        "ws:a": {"id": "ws:a", "kind": "workspace", "ws": "a", "busy": 0},
        "lh:x": {"id": "lh:x", "kind": "lakehouse", "ws": "a", "busy": 3},
        "pl:1": {"id": "pl:1", "kind": "pipeline", "ws": "a", "busy": 0},
        "sm:1": {"id": "sm:1", "kind": "model", "ws": "b", "busy": 0},
        "src:a/h": {"id": "src:a/h", "kind": "source", "ws": "a", "busy": 0},
    }
    ob._place(nodes)
    assert [nodes[k]["stage"] for k in ("src:a/h", "lh:x", "pl:1", "sm:1")] == [0, 2, 3, 4]
    assert nodes["lh:x"]["lane"] == 0 and nodes["sm:1"]["lane"] == 1          # the busier workspace in front
    again = {k: dict(v) for k, v in nodes.items()}
    ob._place(again)
    assert all(again[k]["slot"] == nodes[k]["slot"] for k in nodes)


def test_graph_from_the_registry(monkeypatch):
    db.init(); fresh()
    from app import datagov, recycle, semantic
    semantic.init()
    db.x("delete from lakehouses where catalog in ('obs_lh')")
    db.x("insert or replace into lakehouses (catalog, project_id) values ('obs_lh', 'wobs')")
    db.x("insert or replace into lineage_writes (out_catalog, out_schema, out_table, src_kind, src, via_kind, via, who, engine, last_seen, runs) "
         "values ('obs_lh', 'dbo', 'daily', 'table', 'obs_lh.dbo.raw', 'sql', 'q', 'ann', 'trino', ?, 3)", time.time())

    async def names(pid=None):
        return {"wobs": "Obs test"}
    monkeypatch.setattr(datagov, "workspace_names", names)
    monkeypatch.setattr(recycle, "workspaces", lambda: set())
    g = run(ob.graph())                                   # (the tables grouped in their lakehouse)
    ids = {n["id"]: n for n in g["nodes"]}
    assert "ws:wobs" in ids and "lh:obs_lh" in ids and not any(i.startswith("tbl:obs_lh.") for i in ids)
    assert ids["lh:obs_lh"]["table_count"] == 2 and {t["id"] for t in ids["lh:obs_lh"]["tables"]} == {"tbl:obs_lh.dbo.daily", "tbl:obs_lh.dbo.raw"}
    assert not ids["lh:obs_lh"]["open"] and not any("tbl:" in e["from"] + e["to"] for e in g["edges"])
    g = run(ob.graph(open_=("lh:obs_lh",)))               # (opened: one by one)
    ids = {n["id"]: n for n in g["nodes"]}
    assert "tbl:obs_lh.dbo.daily" in ids and "tbl:obs_lh.dbo.raw" in ids and ids["lh:obs_lh"]["open"]
    flows = [e for e in g["edges"] if e["from"] == "tbl:obs_lh.dbo.raw" and e["to"] == "tbl:obs_lh.dbo.daily"]
    assert flows and flows[0]["observed"] and flows[0]["w"] == 3
    assert ids["tbl:obs_lh.dbo.daily"]["stage"] == 2 and g["stages"][0] == "sources"
    db.x("delete from lineage_writes where out_catalog='obs_lh'"); db.x("delete from lakehouses where catalog='obs_lh'")


def test_ids_carry_the_boot_and_the_hour_is_counted_beyond_the_ring(monkeypatch):
    fresh()
    monkeypatch.setattr(ob, "_minutes", type(ob._minutes)())
    monkeypatch.setattr(ob, "_ring", __import__("collections").deque(maxlen=3))
    for i in range(10):
        ob.put({"actor": "agent" if i % 2 else "person", "phase": "start" if i == 0 else None})
    assert ob._ring[-1]["id"].startswith(ob.BOOT + ".")
    h = ob.hour()
    assert h["events"] == 10 and h["agents"] == 5 and h["people"] == 5 and h["runs"] == 1


def test_hooks_never_raise(monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("x")
    monkeypatch.setattr(ob, "put", boom)
    ob.audited("a", "s", "studio", "Did", "w", "t", True, {})
    ob.queried({"tables": "a.b.c"})
    ob.run_started("w", {"id": 1, "name": "p", "steps": []}, "r", "manual", "ann")
    ob.run_ended("w", {"id": 1, "name": "p"}, "r", "SUCCESS", 3)
    ob.tool_called(None, "run_sql", {}, True, 0.1)


def test_stats_share():
    fresh()
    for actor in ("agent", "agent", "agent", "person", "system"):
        ob.put({"actor": actor, "kind": "query", "rows": 10})
    s = ob.stats(60)
    assert s["events"] == 5 and s["agents"] == 3 and s["people"] == 1 and s["rows"] == 50 and s["agent_share"] == 0.6


def test_picture_counts_and_showcase_has_no_names(monkeypatch):
    fresh()
    monkeypatch.setitem(ob._wsn, "names", {"w1": "Finance"})
    ob.put({"actor": "agent", "kind": "query", "who": "bot", "tool": "run_sql", "agent": "agent:s1", "ws": "w1", "nodes": ["tbl:fin.dbo.pay"]})
    ob.put({"actor": "person", "kind": "govern", "who": "ann", "label": "Certified a table", "ws": "w1", "ok": False})
    ob.put({"actor": "system", "kind": "transform", "phase": "start", "label": "Run started: nightly", "ws": "w1"})
    p = ob.picture(600)
    assert p["events"] == 3 and p["by_actor"] == {"agent": 1, "person": 1, "system": 1} and p["agents"] == 1 and p["people"] == 1
    assert p["top_tools"] == [("run_sql", 1)] and p["runs"]["started"] == 1 and p["workspaces"][0]["name"] == "Finance"
    assert "fin.dbo.pay" in p["busiest_items"]
    s = json.dumps(ob.picture(600, showcase=True))
    assert "Finance" not in s and "ann" not in s and "fin.dbo" not in s and "nightly" not in s and "Certified" not in s


def test_ask_needs_a_model_and_only_runs_its_own_tools(monkeypatch):
    from app import aiconfig, aiproviders
    fresh()

    async def collect(**kw):
        return [e async for e in ob.ask(None, **kw)]
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: None)
    assert run(collect(question="hi", showcase=False))[0]["t"] == "error"
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"provider": "ollama", "model": "m", "options": {}})
    asked = {}

    async def chat(conn, system, msgs, tools, call):
        asked["tools"] = [t["name"] for t in tools]
        asked["system"] = system
        asked["refused"] = await call("delete_workspace", {"workspace": "x"})
        yield {"t": "tool", "name": "list_workspaces", "args": {}}
        yield {"t": "text", "v": "Two agents ran queries."}
        yield {"t": "done"}
    monkeypatch.setattr(aiproviders, "chat", chat)

    async def specs():
        return [{"name": n, "description": "", "parameters": {}} for n in ("list_workspaces", "describe_table")]
    monkeypatch.setattr(ob, "_tool_specs", specs)
    out = run(collect(question="what's up?", showcase=False))
    assert [e["t"] for e in out] == ["tool", "text", "done"] and out[0]["area"] == "Admin"
    assert asked["tools"] == ["list_workspaces", "describe_table"] and asked["refused"] == "That tool isn't available here."
    run(collect(question="what's up?", showcase=True))
    assert asked["tools"] == []                       # (a showcase screen: no tools, they'd say names)
    assert not ob._model_lock.locked()


def test_narration_skips_when_the_model_is_busy(monkeypatch):
    from app import aiconfig
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"provider": "ollama", "model": "m", "options": {}})

    async def go():
        async with ob._model_lock:
            return await ob.narrate_once(False)
    assert run(go()) is None


def test_the_day_from_the_audit_log(monkeypatch):
    db.init(); audit.init(); fresh()
    monkeypatch.setattr(audit, "_touched", lambda *a: None)
    db.x("delete from audit where project_id='wday'")
    monkeypatch.setitem(ob._wsn, "names", {"wday": "Daytime"})
    audit.record("ann", "s1", "studio", "Created a lakehouse", "wday", "x")
    audit.record("bot", "s2", "mcp", "Run sql", "wday", "")
    audit.record("bot", "s2", "api", "Uploaded a file", "wday", "y")
    d = ob.day()
    w = next(x for x in d["actions_per_workspace"] if x["workspace"] == "Daytime")
    assert w["actions_by_agents"] == 2 and w["actions_by_people"] == 1
    assert d["latest"][0]["by"].startswith("bot (agent")
    s = json.dumps(ob.day(showcase=True))
    assert "Daytime" not in s and "ann" not in s and "bot" not in s and "Created a lakehouse" not in s
    db.x("delete from audit where project_id='wday'")


def test_demo_menu_follows_what_exists_and_the_limits(monkeypatch):
    from app import observatory_demo as d
    db.init(); d.init()
    db.x("delete from observatory_demo")
    assert d._menu(set()) == ["load_orders", "stream_bikes"]
    m = d._menu({"orders"})
    assert "build_sales" in m and "train_returns" in m and "certify" not in m
    d._set("trained", time.time())
    d._set("streaming_until", time.time() + 600)
    m = d._menu({"orders", "daily_sales"})
    assert "certify" in m and "ask_agent" in m and "train_returns" not in m and "stream_bikes" not in m
    db.x("delete from observatory_demo")


def test_demo_choice_falls_back_when_the_model_answers_off_menu(monkeypatch):
    from app import aiconfig, aiproviders, observatory_demo as d
    db.init(); d.init(); db.x("delete from observatory_demo")
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"provider": "ollama", "model": "m", "options": {}})

    def says(text):
        async def chat(*a, **k):
            yield {"t": "text", "v": text}
        return chat
    monkeypatch.setattr(aiproviders, "chat", says('{"task": "drop_everything", "why": "x"}'))
    assert run(d.choose({"orders"}))["task"] in d._menu({"orders"})
    monkeypatch.setattr(aiproviders, "chat", says('Sure! {"task": "explore", "why": "I\'ll look at revenue by region."}'))
    p = run(d.choose({"orders"}))
    assert p == {"task": "explore", "why": "I'll look at revenue by region."}


def test_demo_uses_only_the_workspace_it_made(monkeypatch):
    from app import lakefiles, observatory_demo as d, recycle
    db.init(); d.init(); db.x("delete from observatory_demo")
    monkeypatch.setattr(recycle, "workspaces", lambda: set())
    d._set("pid", "wdemo"); d._set("lakehouse", "showcase_abc")
    monkeypatch.setattr(lakefiles, "project_of", lambda lh: "wdemo")
    db.x("insert or replace into lakehouses (catalog, project_id) values ('showcase_abc', 'wdemo')")
    assert not d.valid()                       # (not marked as its own: never adopted)
    d._set("owned", "wdemo")
    assert d.valid()
    monkeypatch.setattr(recycle, "workspaces", lambda: {"wdemo"})
    assert not d.valid()                       # (in the recycle bin)
    monkeypatch.setattr(recycle, "workspaces", lambda: set())
    monkeypatch.setattr(lakefiles, "project_of", lambda lh: "elsewhere")
    assert not d.valid()                       # (its lakehouse isn't in it any more)
    db.x("delete from lakehouses where catalog='showcase_abc'"); db.x("delete from observatory_demo")


def test_demo_choice_has_its_own_deadline_and_needs_an_object(monkeypatch):
    from app import aiconfig, aiproviders, observatory_demo as d
    db.init(); d.init(); db.x("delete from observatory_demo")
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"provider": "ollama", "model": "m", "options": {}})

    async def listy(*a, **k):
        yield {"t": "text", "v": '[{"task": "explore"}]'}
    monkeypatch.setattr(aiproviders, "chat", listy)
    assert run(d.choose({"orders"}))["task"] in d._menu({"orders"})
    assert not ob._model_lock.locked()


def test_a_run_is_somebodys_only_when_somebody_launched_it():
    fresh()
    ob.run_started("w", {"id": 1, "name": "p", "steps": []}, "r1", "file", "lh/Files/drop/b.csv")
    ob.run_started("w", {"id": 1, "name": "p", "steps": []}, "r2", "pipeline", "first 6064cb")
    ob.run_started("w", {"id": 1, "name": "p", "steps": []}, "r3", "manual", "ann", person=True)
    a, b, c = list(ob._ring)[-3:]
    assert a["actor"] == b["actor"] == "system" and not a["who"] and a["why"] == "lh/Files/drop/b.csv"
    assert c["actor"] == "person" and c["who"] == "ann"


def test_machine_keeps_the_last_15_minutes():
    t = [1000 + 5 * i for i in range(400)]                  # (33 minutes of 5-second samples)
    host = {"cpu": {"n": 8}, "history": {"t": t, "cpu": [float(i % 100) for i in range(400)], "iowait": [1.0] * 400, "mem": [55.0] * 400,
                                         "rx": [10.0] * 400, "tx": [20.0] * 400, "read": [3.0] * 400, "write": [4.0] * 400}}
    v = ob.machine_view(host, now=t[-1])
    assert v["t"][0] >= t[-1] - 900 and v["t"][-1] == t[-1] and len(v["t"]) == 181
    assert len(v["cpu"]) == len(v["rx"]) == len(v["write"]) == len(v["mem"]) == 181 and v["mem"][0] == 55.0 and v["cores"] == 8 and v["window"] == 900
    assert ob.machine_view({}, now=5)["t"] == []


def test_people_by_display_name(monkeypatch):
    """The Observatory names a person by their display name; by their username only when they have none."""
    from app import observatory as o
    monkeypatch.setattr(o, "_full", {})
    monkeypatch.setattr(o, "_full_at", 1e18)                          # (no Keycloak in tests)
    o.saw_name("sub-ann", "Ann Example")
    assert o.who_of("sub-ann", "ann") == "Ann Example"
    o.saw_name("sub-bob", "  ")
    assert o.who_of("sub-bob", "bob") == "bob"
    assert o.who_of("", "service-account-x") == "a workspace identity"


def test_a_run_someone_started_shows_their_display_name(monkeypatch):
    from app import observatory as o
    monkeypatch.setattr(o, "_full", {}); monkeypatch.setattr(o, "_full_at", 1e18)
    o.saw_name("sub-ada", "Ada Lovelace")
    got = []
    monkeypatch.setattr(o, "put", lambda e: got.append(e))
    o.run_started("p1", {"id": 3, "name": "nightly"}, "r1", "manual", "ada", person=True, sub="sub-ada")
    assert got and got[-1]["who"] == "Ada Lovelace"


def test_an_apps_reads_land_on_the_app(monkeypatch):
    """An app reading data is about the app (its id isn't a pipeline's), and apps are items on the stage, in Serve."""
    from app import apps
    db.init(); audit.init(); apps.init(); fresh()
    monkeypatch.setattr(audit, "_touched", lambda *a: None)
    db.x("delete from apps where project_id='w-app'")
    db.x("insert into apps (project_id, name, code) values ('w-app', 'Sales app', '')")
    aid = db.q("select id from apps where project_id='w-app'")[0]["id"]
    audit.record("ann", "s1", "app", "Read data in an app", "w-app", str(aid), detail={"sql": "select 1"})
    e = ob.recent()[-1]
    assert e["nodes"][0] == f"app:{aid}" and not any(n.startswith("pl:") for n in e["nodes"])
    assert ob.STAGE_OF["app"] == 4


def test_load_follows_who_a_container_works_for(monkeypatch):
    # heat by load: a run's container heats its pipeline, a co-editing server its workspace, a notebook server its person;
    # the platform's own containers and idle ones nothing. CPU % is of one core.
    from app import collab, db, observatory as ob
    db.init(); collab.init()
    monkeypatch.setitem(ob._runs, "run-1", ("p1", 7, "Nightly load", 0))
    monkeypatch.setattr(collab, "project_of", lambda name: "p2" if name == "poldrix-ws-abc" else None)
    monkeypatch.setattr(ob, "who_of", lambda sub, username: f"<{username}>")
    got = ob.load_from([
        {"name": "x", "state": "running", "cpu": 150.0, "labels": {"poldrix.run_id": "run-1"}},
        {"name": "poldrix-nb-poldrix-2dws-2dabc", "state": "running", "cpu": 50.0, "labels": {}},
        {"name": "poldrix-nb-jan-2dpiet", "state": "running", "cpu": 20.0, "labels": {}},
        {"name": "poldrix-nb-ann-5fx-40example-2ecom", "state": "running", "cpu": 30.0, "labels": {}},   # (ann_x@example.com)
        {"name": "poldrix-trino-1", "state": "running", "cpu": 300.0, "labels": {}},
        {"name": "poldrix-nb-idle", "state": "running", "cpu": 0.1, "labels": {}},
        {"name": "y", "state": "running", "cpu": 90.0, "labels": {"poldrix.run_id": "unknown-run"}},
    ], 10)
    assert [(e["ws"] if "ws" in e else e["who"], e["cpu"]) for e in got] == [("p1", 15.0), ("p2", 5.0), ("<jan-piet>", 2.0),
                                                                                    ("<ann_x@example.com>", 3.0)]
    assert got[0]["nodes"] == ["pl:7"] and all(e["kind"] == "load" for e in got)


def test_load_samples_are_heat_not_events():
    from app import observatory as ob
    before = ob.hour()["events"]
    ob.put({"kind": "load", "actor": "system", "ws": "p9", "cpu": 3.0})
    ob.put({"kind": "query", "actor": "person", "ws": "p9", "cpu": 0.2})
    assert ob.hour()["events"] == before + 1
    assert [e["kind"] for e in ob.recent(5)][-1] == "query" and "load" in [e["kind"] for e in ob.recent(5, load=True)]


def test_a_lakehouses_tables_are_grouped_in_it():
    def graph():
        n = lambda i, k, **kw: (i, {"id": i, "kind": k, "label": i.split(":", 1)[1], "ws": "a", "busy": 0, **kw})   # noqa: E731
        nodes = dict([n("ws:a", "workspace"), n("lh:bronze", "lakehouse", busy=1), n("lh:gold", "lakehouse"),
                      n("tbl:bronze.erp.orders", "table", rows=100, bytes=10, busy=5), n("tbl:bronze.erp.lines", "table", rows=50, bytes=5, busy=2),
                      n("tbl:gold.dbo.sales", "table", rows=7, busy=1), n("tbl:other.dbo.x", "table"), n("pl:1", "pipeline"), n("rep:1", "report")])
        e = lambda a, b, k, w=1, o=False: ((a, b, k), {"from": a, "to": b, "kind": k, "w": w, "observed": o})   # noqa: E731
        edges = dict([e("ws:a", "lh:bronze", "holds"), e("lh:bronze", "tbl:bronze.erp.orders", "holds"),
                      e("tbl:bronze.erp.orders", "tbl:bronze.erp.lines", "flows", 2, True),          # (within bronze: dropped)
                      e("tbl:bronze.erp.orders", "tbl:gold.dbo.sales", "flows", 3, True), e("tbl:bronze.erp.lines", "tbl:gold.dbo.sales", "flows", 4),
                      e("pl:1", "tbl:bronze.erp.orders", "flows"), e("pl:1", "tbl:bronze.erp.lines", "flows"), e("tbl:gold.dbo.sales", "rep:1", "serves")])
        return nodes, edges
    nodes, edges = graph()
    ob.group_tables(nodes, edges, set())
    assert sorted(nodes) == ["lh:bronze", "lh:gold", "pl:1", "rep:1", "tbl:other.dbo.x", "ws:a"]     # (a table whose lakehouse isn't shown stays)
    b = nodes["lh:bronze"]
    assert b["busy"] == 8 and b["rows"] == 150 and b["bytes"] == 15 and b["table_count"] == 2 and not b["open"]
    assert [t["id"] for t in b["tables"]] == ["tbl:bronze.erp.orders", "tbl:bronze.erp.lines"]          # (the busiest first)
    assert edges[("lh:bronze", "lh:gold", "flows")] == {"from": "lh:bronze", "to": "lh:gold", "kind": "flows", "w": 7, "observed": True}
    assert edges[("pl:1", "lh:bronze", "flows")]["w"] == 2 and ("lh:gold", "rep:1", "serves") in edges
    assert not any(a == b for a, b, _ in edges) and ("ws:a", "lh:bronze", "holds") in edges
    nodes, edges = graph()
    ob.group_tables(nodes, edges, {"lh:gold"})                                                       # (gold opened)
    assert "tbl:gold.dbo.sales" in nodes and nodes["lh:gold"]["open"] and nodes["lh:gold"]["table_count"] == 1
    assert ("lh:bronze", "tbl:gold.dbo.sales", "flows") in edges and ("tbl:gold.dbo.sales", "rep:1", "serves") in edges
    nodes, edges = graph()
    ob.group_tables(nodes, edges, {ob.opaque("lh:gold")})                                            # (a showcase screen's id for it)
    assert "tbl:gold.dbo.sales" in nodes
    s = ob.showcase_graph({"nodes": list(nodes.values()), "edges": list(edges.values())})
    lh = next(n for n in s["nodes"] if n["id"] == ob.opaque("lh:bronze"))
    assert lh["tables"][0]["id"] == ob.opaque("tbl:bronze.erp.orders") and "orders" not in json.dumps(s) and "erp" not in json.dumps(s)


def test_the_screen_folds_a_grouped_tables_events_into_its_lakehouse():
    """A source-text guard: observatory.js has no tests of its own, so this checks the code that does it is there."""
    from pathlib import Path
    js = (Path(ob.__file__).parent / "static" / "observatory.js").read_text()
    assert "groupOf.set(t.id, n.id)" in js and '"&open="' in js                     # (from the graph's lakehouses; opened ones asked for)
    for use in ("[...new Set(own.map(fold))]", "map(fold))) bump(items", "fold(x) === n.id"):    # (targets, heat and ranks, the panel)
        assert use in js
    assert "Show its tables" in js and "Group its tables" in js


def _side(showcase=False):
    """The right column of the rendered page, with its sections' keys, toggles and lists."""
    import re
    from pathlib import Path
    import jinja2
    env = jinja2.Environment(loader=jinja2.FileSystemLoader(str(Path(ob.__file__).parent / "templates")), autoescape=True)
    html = env.get_template("observatory.html").render(static_v="1", showcase=showcase, tools={"count": 3}, me="me", theme="")
    side = html[html.index('<aside class="obs-side"'):]
    side = side[:side.index("</aside>")]
    secs = re.findall(r'<section class="(obs-rank[^"]*)" data-sec="(\w+)"><h3><button type="button" class="obs-sec" aria-expanded="(true|false)" '
                      r'aria-controls="([\w-]+)">(.*?)</button></h3><ol[^>]* id="([\w-]+)"( hidden)?>', side)
    return side, secs


def test_the_right_column_has_five_collapsible_sections_in_order():
    for showcase in (False, True):
        side, secs = _side(showcase)
        assert [s[1] for s in secs] == ["ws", "items", "who", "own", "now"]
        titles = ["Busiest workspaces", "Busiest items", "Who's active", "On their own", "Just now"]
        for (cls, key, expanded, controls, inner, ol, hidden), title in zip(secs, titles):
            assert title in inner
            assert controls == ol                                              # (the toggle names its list)
            shut = key == "own"                                                # ("On their own" collapsed to start)
            assert (expanded == "false") == shut and bool(hidden) == shut and ("shut" in cls) == shut
            assert '<span class="first">' in inner                             # (collapsed: its #1 after the title)
        assert ('id="obs-ask"' in side) != showcase and side.count("<section") == 5 + (0 if showcase else 1)


def test_the_right_column_fits_the_window():
    """A source-text guard (observatory.js and .css have no tests of their own): the ranks are computed long enough, and
    fitSide shows what fits the window, on resize, with the sections' open or shut state kept."""
    from pathlib import Path
    static = Path(ob.__file__).parent / "static"
    js, css = (static / "observatory.js").read_text(), (static / "observatory.css").read_text()
    assert "RANK_MAX = 10" in js and "RANK_BASE = 3, NOW_MIN = 5" in js
    for n in ("top(ranks.ws, RANK_MAX)", "top(ranks.items, RANK_MAX)", "top(ranks.who, RANK_MAX)", "top(ranks.own || new Map(), RANK_MAX)"):
        assert n in js                                                         # (computed enough; fitSide shows what fits)
    assert "new ResizeObserver(fitSoon)" in js and "requestAnimationFrame(() => { fitFrame = 0; fitSide(); })" in js
    assert 'li.classList.toggle("cut", i >= show.get(s))' in js and "getBoundingClientRect().height" in js
    assert 'setAttribute("aria-expanded", String(!on))' in js and "ol.hidden = on" in js
    assert 'const SHUT_KEY = "obs.shut"' in js and "localStorage.setItem(SHUT_KEY" in js and "localStorage.getItem(SHUT_KEY)" in js
    assert "function closeAnswer()" in js and 'e.key === "Escape"' in js     # (the answer: open only while there is one)
    assert "el.title = `The Observatory · AI" in js                            # (the narration: one line, all of it on hover)
    assert ".obs-rank li.row.cut { display: none; }" in css and ".obs-side .obs-ticker li:nth-child(n+7) { display: none; }" not in css
    assert ".obs-side > .obs-now { flex: 1 1 0; min-height: 0;" in css and "overflow: hidden auto" in css
    assert ".obs-rank.shut .obs-sec .first { display: block; }" in css


def test_observatory_js_parses():
    import shutil
    import subprocess
    from pathlib import Path
    import pytest
    node = shutil.which("node")
    if not node:
        pytest.skip("no node here")
    r = subprocess.run([node, "--check", str(Path(ob.__file__).parent / "static" / "observatory.js")], capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr


def test_what_is_kept_of_accounts_has_a_limit(monkeypatch):
    """A long-running Studio sees service accounts come and go: it keeps the most recently seen, not all of them."""
    monkeypatch.setattr(ob._Recent, "MOST", 3)
    d = ob._Recent()
    for k in "abcd":
        d[k] = k
    assert list(d) == ["b", "c", "d"]
    d["b"] = "again"                                  # (seen again: kept longest)
    d["e"] = "e"
    assert list(d) == ["d", "b", "e"]
    assert all(isinstance(x, ob._Recent) for x in (ob._full, ob._names, ob._agent_at, ob._unknown))

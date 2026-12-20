"""Pipeline settings: parameters and templates, step retry/timeout settings, the Web step,
run notifications (formats, once per run, public addresses only)."""
import asyncio
import json

import httpx
import pytest

from app import db, pipelines as pl
from app.services import ApiError
from support import REPO, repo_path, runner_functions


def test_settings_and_templates():
    from app import pipeline_templates as T
    s = pl.settings_clean({"parameters": [{"name": "region", "default": "EU"}, {"name": "", "default": "x"}],
                           "notify": {"url": "https://ntfy.example.com/t", "on": "always"}})
    assert s == {"parameters": [{"name": "region", "default": "EU"}], "notify": {"url": "https://ntfy.example.com/t", "on": "always"}, "parallel": 2, "overlap": "skip"}
    for bad in ({"parameters": [{"name": "run_date"}]}, {"parameters": [{"name": "a b"}]}, {"parameters": [{"name": "steps"}]},
                {"parameters": [{"name": "x"}, {"name": "x"}]}, {"notify": {"url": "ftp://x"}}):
        with pytest.raises(ApiError):
            pl.settings_clean(bad)
    ctx = {"region": "O'Hare", "run_date": "2026-11-23", "pipeline": "P", "steps": {"last": {"value": 7, "rows": [{"id": 1}, {"id": 2}]}},
           "vars": {"v": "x"}}
    steps = [{"kind": "sql", "lakehouse": "lh", "sql": "DELETE FROM t WHERE region = {{ region | sql }} AND d = '{{ run_date }}' AND n > {{ steps.last.value }}"},
             {"kind": "notebook", "notebook": "a.ipynb", "parameters": json.dumps({"r": "{{ region }}", "n": 5})},
             {"kind": "web", "method": "POST", "source_url": "https://api.x/{{ vars.v }}", "body": '{{ steps.last.rows | json }}'}]
    out = [T.render_step(st, ctx, f"s{i}") for i, st in enumerate(steps)]
    assert out[0]["sql"] == "DELETE FROM t WHERE region = 'O''Hare' AND d = '2026-11-23' AND n > 7"
    assert json.loads(out[1]["parameters"]) == {"r": "O'Hare", "n": 5}
    assert out[2]["source_url"] == "https://api.x/x" and json.loads(out[2]["body"]) == [{"id": 1}, {"id": 2}]
    with pytest.raises(T.TemplateProblem, match="undefined"):
        T.render_step({"kind": "sql", "sql": "SELECT {{ typo }}"}, ctx, "s")
    with pytest.raises(T.TemplateProblem):                                  # the sandbox: no attribute tricks
        T.render_step({"kind": "sql", "sql": "{{ ''.__class__.__mro__ }}"}, ctx, "s")
    assert T.secrets_used('{"A": "Bearer {{ secret(\'key-1\') }}"}') == {"key-1"}
    with pytest.raises(T.TemplateProblem):
        T.secrets_used("{{ secret(vars.x) }}")                               # literal names only


def test_check_templates_rules(monkeypatch):
    from app import connections
    st = {"parameters": [{"name": "region", "default": "EU"}]}
    ok = [{"kind": "lookup", "name": "last", "lakehouse": "lh", "sql": "SELECT 1"},
          {"kind": "set", "variable": "v", "value": "{{ steps.last.value }}-{{ region }}"},
          {"kind": "sql", "lakehouse": "lh", "sql": "SELECT {{ vars.v | sql }}, {{ steps.step2.value }}"}]
    pl.validate("w", [dict(x) for x in ok], "", st)
    for steps, msg in (
            ([{"kind": "sql", "lakehouse": "lh", "sql": "SELECT {{ regoin }}"}], "unknown name"),
            ([{"kind": "sql", "lakehouse": "lh", "sql": "SELECT {{ steps.later.value }}"},
              {"kind": "lookup", "name": "later", "lakehouse": "lh", "sql": "SELECT 1"}], "isn't a step before"),
            ([{"kind": "sql", "lakehouse": "lh", "sql": "SELECT {{ secret('k') }}"}], "Web step"),
            ([{"kind": "sql", "name": "a", "lakehouse": "lh", "sql": "x"}, {"kind": "sql", "name": "a", "lakehouse": "lh", "sql": "y"}], "Two steps"),
            ([{"kind": "set", "variable": "1x", "value": "a"}], "variable name"),
            ([{"kind": "lookup", "lakehouse": "lh", "sql": "x", "mode": "some"}], "first row or all")):
        with pytest.raises(ApiError, match=msg):
            pl.validate("w", steps, "", st)
    monkeypatch.setattr(connections, "get", lambda pid, name, with_secret=False: {"kind": "postgres" if name == "db" else "secret", "host": "api.x"})
    pl.validate("w", [{"kind": "web", "method": "GET", "source_url": "https://api.x/", "headers": '{"K": "{{ secret(\'k\') }}"}'}], "", st)
    with pytest.raises(ApiError, match="isn't a secret"):
        pl.validate("w", [{"kind": "web", "method": "GET", "source_url": "https://api.x/", "headers": '{"K": "{{ secret(\'db\') }}"}'}], "", st)
    assert connections.steps_use([{"kind": "web", "headers": '{"K": "{{ secret(\'k\') }}"}'}], "k")
    assert not connections.steps_use([{"kind": "sql", "sql": "{{ secret('k') }}"}], "k")


def test_the_template_module_has_one_source():
    """The pipelines image gets Studio's file at build time; nobody keeps a second copy in step by hand."""
    assert not (REPO / "images/pipelines/poldrix_pipelines/templates.py").exists()
    dockerfile = repo_path("images/pipelines/Dockerfile").read_text()
    assert "COPY --from=studio-app --chown=${NB_UID}:${NB_GID} pipeline_templates.py /opt/poldrix/poldrix_pipelines/templates.py" in dockerfile
    assert "--build-context studio-app=" in repo_path("scripts/build-on-host.sh").read_text()


def test_validate_step_settings_and_web():
    s = {"parameters": [{"name": "host", "default": "api.example.com"}]}
    steps = [{"kind": "web", "method": "POST", "source_url": "https://{{ host }}/x", "headers": '{"A": "b"}',
              "retries": "2", "retry_wait": "10", "timeout": "5"}]
    pl.validate("w", steps, "", s)
    assert steps[0]["retries"] == "2"
    for bad in ({"retries": "9"}, {"timeout": "-1"}, {"retries": "x"}, {"method": "TRACE"}, {"headers": "[1]"},
                {"source_url": "ftp://x"}):
        with pytest.raises(ApiError):
            pl.validate("w", [{**steps[0], **bad}], "", s)


def test_launch_spec_keeps_templates_and_passes_values(monkeypatch):
    monkeypatch.setattr(pl, "identity", lambda pid: {"client_id": "x"})
    p = {"id": 7, "project_id": "w1", "name": "Nightly", "steps": [
        {"kind": "web", "method": "GET", "source_url": "https://{{ host }}/ping", "retries": "1"}],
        "settings": {"parameters": [{"name": "host", "default": "a.example"}], "notify": {}}}
    spec = pl.launch_spec(p, "manual", "alice", {"host": "b.example"})
    step = spec["steps"][0]
    assert step["source_url"] == "https://{{ host }}/ping" and step["name"] == "step1"         # filled in by the run
    assert step["retries"] == 1 and step["timeout"] == 0 and step["retry_wait"] == 30
    assert json.loads(spec["tags"]["poldrix/params"]) == {"host": "b.example"} and spec["tags"]["poldrix/pipeline-name"] == "Nightly"
    row = db.q("select steps, params from run_nonces order by created_at desc limit 1")[0]
    assert json.loads(row["params"]) == {"host": "b.example"}
    pl.launch_spec(p, "schedule", "schedule")
    assert json.loads(db.q("select params from run_nonces order by created_at desc limit 1")[0]["params"]) == {"host": "a.example"}
    with pytest.raises(ApiError, match="Unknown parameter"):
        pl.launch_spec(p, "manual", "alice", {"nope": "1"})


def test_a_scheduled_launch_has_the_name(monkeypatch):
    """A scheduled launch carries the pipeline's name (without it the launch answers 500)."""
    import datetime as dt
    from zoneinfo import ZoneInfo
    from app import runs, schedules
    runs.init()
    monkeypatch.setattr(pl, "identity", lambda pid: {"client_id": "x"})
    db.x("delete from pipelines where project_id='wsched'")
    pid = db.x("insert into pipelines (project_id, name, steps, schedule, created_by, created_at) values (?,?,?,?,?,?)",
               "wsched", "Refresh views", json.dumps([{"kind": "sql", "lakehouse": "lh", "sql": "SELECT 1"}]), "0 7 * * *", "a", 0)
    every = pl.all_specs
    monkeypatch.setattr(pl, "all_specs", lambda: [p for p in every() if p["id"] == pid])
    at = lambda h, m, s=0: dt.datetime(2026, 6, 1, h, m, s, tzinfo=ZoneInfo(schedules.TZ)).timestamp()   # noqa: E731
    asyncio.run(runs.tick(at(6, 50)))
    asyncio.run(runs.tick(at(7, 0, 5)))
    got = runs.find(pipeline_id=pid)
    assert len(got) == 1 and got[0]["status"] == "QUEUED"
    assert got[0]["tags"]["poldrix/pipeline-name"] == "Refresh views" and got[0]["tags"]["poldrix/trigger"] == "schedule"
    db.x("delete from runs where pipeline_id=?", pid)
    db.x("delete from schedule_ticks where pipeline_id=?", pid)


def test_notification_once_and_formats(monkeypatch):
    from app import notify, monitor
    db.x("delete from run_notified")
    db.x("delete from pipelines where project_id='wn'")
    pid = db.x("insert into pipelines (project_id, name, steps, schedule, created_by, created_at, settings) values (?,?,?,?,?,?,?)",
               "wn", "Load", "[]", None, "a", 0, json.dumps({"notify": {"url": "https://ntfy.example.com/topic", "on": "failure"}}))
    run = {"status": "FAILURE", "startTime": 100.0, "endTime": 190.0,
           "tags": {"poldrix/workspace": "wn", "poldrix/pipeline": str(pid), "poldrix/trigger": "schedule", "poldrix/by": "schedule"}}

    async def fake_run(run_id): return dict(run)
    async def errors(run_id): return ["step 2/3 (sql) failed: table not found"]
    sent = []

    async def post(url, msg, payload):
        sent.append((url, msg, payload)); return 200
    monkeypatch.setattr(notify, "_run", fake_run)
    monkeypatch.setattr(monitor, "run_error", errors)
    monkeypatch.setattr(notify, "_post", post)
    rid = "11111111-2222-3333-4444-555555555555"
    asyncio.run(notify.run_finished(rid)); asyncio.run(notify.run_finished(rid))
    assert len(sent) == 1                                                  # once per run
    url, msg, payload = sent[0]
    assert msg["title"] == "Load: failed" and "1 min 30 s" in msg["text"] and "table not found" in msg["text"]
    assert payload["status"] == "failure" and payload["url"].endswith(f"/pipelines/{pid}/runs/{rid}")
    run["status"] = "SUCCESS"
    asyncio.run(notify.run_finished("21111111-2222-3333-4444-555555555555"))
    assert len(sent) == 1                                                  # successes only with "always"


def test_notify_refuses_private_addresses():
    from app import netguard, notify
    msg = {"title": "t", "text": "x", "link": "https://c/x", "ok": False}
    with pytest.raises(netguard.Refused):
        asyncio.run(notify._post("http://127.0.0.1:8000/hook", msg, {}))
    with pytest.raises(netguard.Refused):
        asyncio.run(notify._post("http://169.254.169.254/latest", msg, {}))


def test_the_webhook_kind_goes_by_the_host_name():
    from app import notify
    for url, kind in (("https://ntfy.sh/my-alerts", "ntfy"), ("https://ntfy.example.com/team", "ntfy"),
                      ("https://hooks.slack.com/services/T/B/x", "slack"),
                      ("https://discord.com/api/webhooks/1/x", "discord"), ("https://discordapp.com/api/webhooks/1/x", "discord"),
                      ("https://acme.webhook.office.com/webhookb2/x", "teams"), ("https://prod-1.westeurope.logic.azure.com/w/x", "teams"),
                      ("https://example.com/hooks/ntfy-bridge?x=1", "json"),                # (words in the path or query don't count)
                      ("https://example.com/in?next=hooks.slack.com", "json"), ("https://discord.com/channels/1", "json"),
                      ("https://hooks.slack.com.example.org/x", "json"), ("https://notwebhook.office.com.example.org/x", "json")):
        assert notify.flavour(url) == kind, url


def test_ntfy_gets_a_title_in_any_language(monkeypatch):
    """HTTP headers are ASCII: a pipeline called "Verkoop België" or "daily – sales" still gets its alert (RFC 2047)."""
    import base64
    from app import netguard, notify
    sent = []

    async def resolve(url, allow="public"):
        return httpx.URL(url), {"Host": "ntfy.sh"}, {}
    monkeypatch.setattr(netguard, "resolve", resolve)

    def handler(req):
        req.read()
        sent.append(req)
        return httpx.Response(200, stream=httpx.ByteStream(b"ok"))
    real = httpx.AsyncClient
    monkeypatch.setattr(notify.httpx, "AsyncClient", lambda *a, **k: real(*a, transport=httpx.MockTransport(handler), **k))
    msg = {"title": "Verkoop België – daily: failed", "text": "Pipeline Verkoop België failed.", "link": "https://c/x", "ok": False}
    assert asyncio.run(notify._post("https://ntfy.sh/alerts", msg, {})) == 200
    title = sent[0].headers["title"]
    assert title.isascii() and title.startswith("=?UTF-8?B?")
    assert base64.b64decode(title.removeprefix("=?UTF-8?B?").removesuffix("?=")).decode() == msg["title"]
    assert sent[0].content.decode() == msg["text"]
    sent.clear()
    asyncio.run(notify._post("https://ntfy.sh/alerts", {**msg, "title": "Load: failed"}, {}))
    assert sent[0].headers["title"] == "Load: failed"                       # (plain ASCII stays as it is)


def test_notify_never_calls_the_platforms_own_services_even_when_private_is_allowed(monkeypatch):
    """POLDRIX_NOTIFY_ALLOW_PRIVATE opens the LAN, not the platform: Studio is on the docker network, and a webhook to
    http://docker-guard:2375/containers/x/stop would stop other people's notebook servers and runs at each run end."""
    import ipaddress
    import socket
    from app import connections, netguard, notify
    monkeypatch.setattr(notify, "ALLOW_PRIVATE", True)
    monkeypatch.setattr(connections, "_local_networks", lambda: [ipaddress.ip_network("172.18.0.0/16")])
    where = {"docker-guard": "172.18.0.5", "nas.home": "192.168.1.20", "localhost": "127.0.0.1"}
    monkeypatch.setattr(socket, "getaddrinfo", lambda host, port, **kw: [(2, 1, 6, "", (where[host], port))])
    msg = {"title": "t", "text": "x", "link": "https://c/x", "ok": False}
    for url in ("http://docker-guard:2375/containers/nb-alice/stop", "http://localhost:8000/x"):
        with pytest.raises(netguard.Refused, match="platform's own"):
            asyncio.run(notify._post(url, msg, {}))
    target, headers, _ = asyncio.run(netguard.resolve("http://nas.home:8123/hook", "not_ours"))
    assert target.host == "192.168.1.20" and target.port == 8123 and headers == {"Host": "nas.home:8123"}


def test_dependencies_layout_and_rules():
    steps = [{"kind": "lookup", "name": "check", "lakehouse": "lh", "sql": "SELECT count(*) FROM t"},
             {"kind": "if", "name": "any", "condition": "steps.check.value > 0"},
             {"kind": "sql", "name": "load", "lakehouse": "lh", "sql": "INSERT …", "after": json.dumps([{"step": "any", "on": "true"}])},
             {"kind": "fail", "name": "none", "value": "nothing on {{ run_date }}", "after": json.dumps([{"step": "any", "on": "false"}])},
             {"kind": "web", "name": "tell", "method": "POST", "source_url": "https://x.example/",
              "after": json.dumps([{"step": "load", "on": "completion"}])},
             {"kind": "wait", "value": "5", "after": "[]"}]
    assert pl.deps(steps[1], 2, steps) == [{"step": "check", "on": "success"}]          # default: the previous step
    assert pl.deps(steps[5], 6, steps) == []                                             # [] = at the start
    assert pl.layout(steps) == [[1, 6], [2], [3, 4], [5]]
    pl.validate("w", [dict(s) for s in steps], "", {})
    bad = [
        (dict(steps[2], after=json.dumps([{"step": "tell", "on": "success"}])), "isn't a step before"),   # later step
        (dict(steps[2], after=json.dumps([{"step": "check", "on": "true"}])), "isn't one"),              # true needs an If
        (dict(steps[2], after=json.dumps([{"step": "any", "on": "sometimes"}])), "on success, failure"),
        (dict(steps[2], after="not json"), "runs after"),
    ]
    for step, msg in bad:
        with pytest.raises(ApiError, match=msg):
            pl.validate("w", [dict(s) for s in steps[:2]] + [step] + [dict(s) for s in steps[3:]], "", {})
    for s, msg in (({"kind": "if", "condition": ""}, "condition"), ({"kind": "wait", "value": "0"}, "Wait"),
                   ({"kind": "fail", "value": ""}, "message"), ({"kind": "if", "condition": "nope > 1"}, "unknown name")):
        with pytest.raises(ApiError, match=msg):
            pl.validate("w", [s], "", {})


def test_step_states_from_markers():
    steps = [{"kind": "lookup", "name": "a"}, {"kind": "if", "name": "b"}, {"kind": "sql", "name": "c"}, {"kind": "fail", "name": "d"}]
    ev = [{"message": "running as workspace identity ws-x"},
          {"message": "step 1/4 (lookup): state success"},
          {"message": "step 2/4 (if): steps.a.value > 0 → true"}, {"message": "step 2/4 (if): state success"},
          {"message": "step 3/4 (sql): state failed", "level": "INFO"},
          {"message": "boom", "level": "ERROR"},
          {"message": "step 4/4 (fail): state skipped (runs after b on false; it was success, true)"}]
    st = pl.step_states(steps, "SUCCESS", ev, [])
    assert [x["state"] for x in st] == ["success", "success", "failed", "skipped"]
    assert st[2]["error"] == "boom"
    running = pl.step_states(steps, "STARTED", ev[:3], [])
    assert [x["state"] for x in running] == ["success", "running", "pending", "pending"]


def test_for_each_rules_and_launch(monkeypatch):
    from app import bundle, connections
    inner = [{"kind": "web", "name": "send", "method": "POST", "source_url": "https://api.x/{{ item.region }}/{{ index }}",
              "headers": '{"K": "{{ secret(\'k\') }}"}', "retries": 2},
             {"kind": "sql", "lakehouse": "lh", "sql": "INSERT INTO t VALUES ({{ steps.send.status }}, {{ steps.list.count }});"}]
    steps = [{"kind": "lookup", "name": "list", "lakehouse": "lh", "sql": "SELECT region FROM r", "mode": "all"},
             {"kind": "foreach", "name": "each", "items": "steps.list.rows", "inner": json.dumps(inner), "on_error": "continue"},
             {"kind": "set", "variable": "n", "value": "{{ steps.each.count }}"}]
    monkeypatch.setattr(connections, "get", lambda pid, name, with_secret=False: {"kind": "secret", "host": "api.x"})
    ok = [dict(s) for s in steps]
    pl.validate("w", ok, "", {})
    saved = pl.inner_steps(ok[1])
    assert [x["name"] for x in saved] == ["send", "step2_2"] and saved[0]["retries"] == "2" and not saved[1]["sql"].endswith(";")
    assert connections.steps_use(ok, "k") and [s["kind"] for s in pl.all_steps(ok)] == ["lookup", "foreach", "web", "sql", "set"]
    moved = pl.map_steps(ok, lambda s: bundle._rewrite_step(s, {"lh": "lh2"}))
    assert moved[0]["lakehouse"] == "lh2" and pl.inner_steps(moved[1])[1]["lakehouse"] == "lh2"
    each = lambda **kw: [dict(steps[0]), {**steps[1], **kw}]
    web = lambda **kw: json.dumps([{"kind": "web", "method": "GET", "source_url": "https://x/", **kw}])
    for bad, msg in ((each(items=""), "need a list"), (each(inner="[]"), "at least one"), (each(inner="nope"), "list of steps"),
                     (each(inner=json.dumps([{"kind": "foreach"}])), "can't be used inside"), (each(inner=json.dumps([{"kind": "if"}])), "can't be used inside"),
                     (each(inner=web(name="list")), "Two steps"), (each(inner=web(body="{{ typo }}")), "unknown name"),
                     (each(inner=web(body="{{ steps.each.count }}")), "isn't a step before"), (each(on_error="maybe"), "stop or continue"),
                     (each(items="nope.rows"), "unknown name"), (each(inner=web(retries="9")), "inner step 1"),
                     ([{"kind": "set", "variable": "a", "value": "{{ item }}"}], "only inside a For each"),
                     (each() + [{"kind": "set", "variable": "a", "value": "{{ steps.send.status }}"}], "isn't a step before")):
        with pytest.raises(ApiError, match=msg):
            pl.validate("w", bad, "", {})
    monkeypatch.setattr(pl, "identity", lambda pid: {"client_id": "x"})
    spec = pl.launch_spec({"id": 9, "project_id": "w", "name": "P", "steps": ok, "settings": {}}, "manual", "a")
    got = spec["steps"][1]
    run_inner = json.loads(got["inner"])
    assert got["items"] == "steps.list.rows" and got["on_error"] == "continue" and run_inner[0]["retries"] == 2 and run_inner[1]["name"] == "step2_2"
    assert "inner" in spec["steps"][0]
    assert pl.step_summary(ok[1]) == ("For each steps.list.rows", "2 steps per item")


def test_for_each_renders_read_only():
    from app.main import tpl
    s = {"kind": "foreach", "items": "steps.l.rows", "inner": json.dumps([{"kind": "web", "name": "call", "method": "POST",
         "source_url": "https://x/", "headers": '{"Authorization": "Bearer abc"}'}])}
    html = tpl.env.from_string('{% from "_canvas.html" import step_view with context %}{{ step_view(s, "w") }}').render(s=s)
    assert "steps.l.rows" in html and "call" in html and "Authorization" in html and "Bearer abc" not in html


def test_copy_upsert_rules_and_merge():
    import ast
    from app import openlineage as ol
    base = {"kind": "copy", "lakehouse": "lh", "source_url": "https://x/f.csv", "target": "dbo.orders", "mode": "upsert"}
    pl.validate("w", [{**base, "keys": "Order ID, line"}], "", {})
    blank = [{**base, "mode": ""}]
    pl.validate("w", blank, "", {})
    assert blank[0]["mode"] == "overwrite"
    for bad, msg in (({}, "key columns"), ({"keys": " , "}, "key columns"), ({"keys": "id", "target": "Files/raw"}, "not into Files"),
                     ({"keys": "id", "mode": "merge"}, "overwrite, append or upsert")):
        with pytest.raises(ApiError, match=msg):
            pl.validate("w", [{**base, **bad}], "", {})
    src = repo_path("images/pipelines/poldrix_pipelines/__init__.py").read_text()
    ns = {"re": __import__("re"), "NUMBERS": ("BIGINT", "DOUBLE")}
    fns = [n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name in ("_sql_q", "_merge_sql", "_lossy_sql", "_csv_types", "_padded_sql", "_col")]
    exec(compile(ast.Module(body=fns, type_ignores=[]), "m", "exec"), ns)
    sql = ns["_merge_sql"]('"dbo"."t"', '"dbo"."s"', ["id"], [("id", "bigint", "bigint"), ("amount", "decimal(12,2)", "double")])
    assert 'ON t."id" = s."id"' in sql and 't."amount" IS DISTINCT FROM CAST(s."amount" AS decimal(12,2))' in sql
    assert 'UPDATE SET "amount" = CAST(s."amount" AS decimal(12,2))' in sql and 'INSERT ("id", "amount")' in sql
    only = ns["_merge_sql"]("t", "s", ["id"], [("id", "bigint", "bigint")])
    assert "WHEN MATCHED" not in only and "WHEN NOT MATCHED THEN INSERT" in only
    assert ns["_csv_types"](["Order ID", "Item", "n"], {"order_id": "string", "item": "string", "n": "long"}) == {"Order ID": "VARCHAR", "Item": "VARCHAR"}
    assert [c for c, _ in ns["_lossy_sql"]([("a", "bigint", "double"), ("b", "date", "timestamp(6)"), ("c", "double", "bigint"),
                                            ("d", "decimal(12,2)", "double"), ("e", "varchar", "bigint")])] == ["a", "b"]
    ns["AS_NUMBER"] = {"long": "BIGINT"}
    # (text to the reader is a candidate too: DuckDB 2 reads 01234 as text; the query tells whether it's all whole numbers)
    assert ns["_padded_sql"](["Zip", "name"], ["VARCHAR", "VARCHAR"], {"zip": "long", "name": "string"})[0] == ["Zip", "name"]
    nums, sql = ns["_padded_sql"](["zip", 'a"b', "name", "n", "at"], ["BIGINT", "DOUBLE", "VARCHAR", "DECIMAL(18,3)", "DATE"], None)
    assert nums == ["zip", 'a"b', "name", "n"] and 'trim("a""b")' in sql and "all_varchar" in sql and '"at"' not in sql
    lhs = {"lh": {}}
    assert ol.dataset({"namespace": "poldrix", "name": "lh.dbo._upsert_7_1_ab"}, lhs) is None
    assert ol.dataset({"namespace": "poldrix", "name": "lh.dbo.orders"}, lhs) == ("table", "lh.dbo.orders")


def test_padded_sql_against_a_real_csv(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    ns = runner_functions(("_sql_q", "_merge_sql", "_lossy_sql", "_csv_types", "_padded_sql", "_col"),
                          {"re": __import__("re"), "NUMBERS": ("BIGINT", "DOUBLE"), "AS_NUMBER": {"long": "BIGINT"}})
    f = str(tmp_path / "x.csv")
    (tmp_path / "x.csv").write_text("id,zip,name,code\n1,01234,ann,007\n2,99999,bob,x1\n3,,cy,\n")
    rel = duckdb.sql(f"SELECT * FROM read_csv('{f}', header = true)")
    nums, sql = ns["_padded_sql"](rel.columns, rel.types, None)
    found = dict(zip(nums, duckdb.execute(sql, {"p": f, "d": ","}).fetchall()[0]))
    assert found["zip"] and not found["name"] and not found["code"] and not found["id"]     # (code: 007 but also x1, so text)


def test_step_error_is_the_reason_not_the_wrapper():
    ev = [{"level": "INFO", "message": "step 1/1 (sql): on lh"}, {"level": "ERROR", "message": "step 1/1 (sql): Schema 'dbo' does not exist"},
          {"level": "INFO", "message": "step 1/1 (sql): state failed"}, {"level": "ERROR", "message": "error: step 1/1 (sql): Schema 'dbo' does not exist"}]
    assert "Schema 'dbo'" in pl.step_states([{"kind": "sql"}], "FAILURE", ev, [])[0]["error"]


def test_failures_read_well():
    from app import pipelines as pl
    t = 'step 2/3 (sql): step 2/3 (sql): TrinoUserError(type=USER_ERROR, name=COLUMN_NOT_FOUND, message="line 1:8: Column \'amont\' cannot be resolved. Did you mean \'amount\'?", query_id=20261126_x)'
    assert pl.readable("error: " + t) == "line 1:8: Column 'amont' cannot be resolved. Did you mean 'amount'?"
    assert pl.readable("step 2/3 (notebook): step 2/3 (notebook): can't read notebook 'Daily totals': 404").startswith("There's no notebook called Daily totals")
    assert pl.readable("plain") == "plain"
    assert pl.internal("debug: signed in") and pl.internal("debug:")
    for x in ("step 1/2 (sql): on lh: select 1", "error: boom", "Loading file from s3://x/y.csv", "Execution of step 2 took 3 s"):
        assert not pl.internal(x)                             # (a run's own lines, whatever words they start with)
    assert pl.word("SUCCESS") == "succeeded" and pl.word("pending") == "waiting" and pl.word("CANCELED") == "canceled" and pl.word(None) == "unknown"
    ev = [{"message": "step 1/2 (wait): waiting 60 s", "level": "INFO"}, {"message": "step 2/2 (sql): state skipped (runs after step1 on success; it was not run)", "level": "INFO"}]
    assert [x["state"] for x in pl.step_states([{"kind": "wait"}, {"kind": "sql"}], "CANCELED", ev, [])] == ["canceled", "skipped"]


def test_save_names_the_step(monkeypatch):
    import asyncio
    from app import nbstore, pipelines as pl
    from app.services import ApiError
    with pytest.raises(pl.StepError) as e:
        pl.validate("p", [{"kind": "sql", "lakehouse": "x", "sql": "select 1"}, {"kind": "sql", "lakehouse": "x", "sql": " "}], "")
    assert e.value.step == 2 and str(e.value).startswith("Step 2:")
    with pytest.raises(pl.StepError) as e:
        pl.validate("p", [{"kind": "sql", "lakehouse": "x", "sql": "select 1"}], "every minute")
    assert e.value.step == 0

    async def files(pid):
        return [{"name": "Daily totals.ipynb"}, {"name": "load.py"}]
    monkeypatch.setattr(nbstore, "list_files", files)
    steps = [{"kind": "notebook", "notebook": "Daily totals"}, {"kind": "script", "script": "load.py"}, {"kind": "notebook", "notebook": "{{ which }}"}]
    asyncio.run(pl.check_files("p", steps))
    assert steps[0]["notebook"] == "Daily totals.ipynb"
    with pytest.raises(pl.StepError, match="Step 2: there's no script called gone.py") as e:
        asyncio.run(pl.check_files("p", [{"kind": "sql"}, {"kind": "script", "script": "gone.py"}]))
    loop = [{"kind": "foreach", "items": "[1]", "inner": '[{"kind": "notebook", "notebook": "Daily totals"}]'}]
    asyncio.run(pl.check_files("p", loop))
    assert json.loads(loop[0]["inner"])[0]["notebook"] == "Daily totals.ipynb"                  # (into what's saved)
    marked = asyncio.run(pl.mark_missing("p", {"steps": [{"kind": "foreach", "inner": '[{"kind": "notebook", "notebook": "Gone.ipynb"}]'}]}))
    assert json.loads(marked["steps"][0]["inner"])[0]["_missing"] is True

    async def down(pid):
        raise OSError("s3")
    monkeypatch.setattr(nbstore, "list_files", down)
    asyncio.run(pl.check_files("p", [{"kind": "notebook", "notebook": "Anything"}]))         # (can't tell: not refused)
    monkeypatch.setattr(nbstore, "list_files", files)
    inner = [{"kind": "foreach", "items": "[1]", "inner": '[{"kind": "notebook", "notebook": "Nope"}]'}]
    with pytest.raises(pl.StepError, match="no notebook called Nope"):
        asyncio.run(pl.check_files("p", inner))
    assert issubclass(pl.StepError, ApiError)


def test_the_error_without_the_steps_name():
    from app import pipelines as pl
    st = pl.step_states([{"kind": "sql", "name": "load"}], "FAILURE", [{"message": "step 1/1 (sql): on lh", "level": "INFO"}, {"message": "error: load: line 1:8: no", "level": "ERROR"}], [])
    assert st[0]["error"] == "line 1:8: no"
    assert pl.step_states([{"kind": "sql"}], "FAILURE", [{"message": "step 1/1 (sql): on lh", "level": "INFO"}, {"message": "error: step1: bad", "level": "ERROR"}], [])[0]["error"] == "bad"


def test_copy_leading_zeros_is_text_or_number():
    """A Copy of CSV into a table keeps zero-padded values as text unless leading_zeros is "number" (pipelines' Step reads it)."""
    base = {"kind": "copy", "lakehouse": "lh", "source_url": "https://x.test/a.csv", "target": "bronze.a", "mode": "overwrite"}
    for v in ("", "text", "number"):
        pl.validate("w", [{**base, "leading_zeros": v}], "", {})
    with pytest.raises(ApiError, match="leading zeros"):
        pl.validate("w", [{**base, "leading_zeros": "numbers"}], "", {})
    assert "leading_zeros" in pl.STEP_KEYS and "leading_zeros" in pl.INNER_KEYS
    import ast
    src = repo_path("images/pipelines/poldrix_pipelines/__init__.py").read_text()
    step = next(n for n in ast.parse(src).body if isinstance(n, ast.ClassDef) and n.name == "StepConfig")
    assert "leading_zeros" in {t.target.id for t in step.body if isinstance(t, ast.AnnAssign)}


def test_runs_after_takes_a_bare_step_name_and_refuses_other_shapes():
    web = {"kind": "web", "method": "GET", "source_url": "https://api.example.com/x"}
    steps = [{**web, "name": "ask"}, {**web, "name": "then", "after": ["ask"]}]
    pl.validate("w", steps, "", {})
    assert json.loads(steps[1]["after"]) == [{"step": "ask", "on": "success"}]
    for bad in ([1], [["ask"]], [None]):
        with pytest.raises(ApiError):                      # (a clear answer, not an internal error)
            pl.validate("w", [{**web, "name": "ask"}, {**web, "name": "then", "after": bad}], "", {})

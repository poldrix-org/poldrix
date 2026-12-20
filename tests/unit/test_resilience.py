"""Pipeline runs ride out passing engine errors (poldrix_pipelines/transient.py: statements tried again when that's safe), and a
For each whose items failed names them and a rerun from the failed step does only those (the incident of run e174d72b: one
block's score_txs failed with "table reader closed" while RisingWave was short of open files)."""
import ast
import importlib.util
import json
import sys
import types

import pytest

from app import db, pipelines as pl
from app.auth import User
from app.services import ApiError
from support import repo_path

PKG = repo_path("images/pipelines/poldrix_pipelines")


def _transient():
    spec = importlib.util.spec_from_file_location("poldrix_transient_under_test", PKG / "transient.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


T = _transient()


# ── which errors are transient, which statements may run again ──
@pytest.mark.parametrize("engine,error", [
    ("eventhouse", "2: table reader closed"),
    ("eventhouse", 'read failed Unexpected (temporary) at read, context: { timeout: 30 }'),
    ("eventhouse", "connection reset by peer"), ("eventhouse", "Connection closed"),
    ("eventhouse", "The cluster is under recovery, please wait"), ("eventhouse", "502 Bad Gateway"),
    ("eventhouse", "<html>Service Unavailable</html> (HTTP 503)"),
    ("trino", "Communications link failure"), ("trino", "TrinoQueryError(type=INSUFFICIENT_RESOURCES, name=QUERY_QUEUE_FULL)"),
    ("trino", "Encountered too many errors talking to a worker node. The node may have crashed or be under too much load. "
              "This is probably a transient issue, so please retry your query in a few minutes. worker 10.0.0.4 is unreachable"),
    ("trino", "TrinoQueryError(type=INTERNAL_ERROR, name=GENERIC_INTERNAL_ERROR, message=\"… please retry\")"),
    ("trino", "HttpError: error 502: b'Bad Gateway'"), ("trino", "('Connection aborted.', RemoteDisconnected('closed'))"),
])
def test_transient_errors(engine, error):
    assert T.is_transient(engine, error) and T.is_transient(engine, RuntimeError(error))


@pytest.mark.parametrize("engine,error", [
    ("eventhouse", 'sql parser error: Expected an expression, found: FROM'), ("eventhouse", "table or source not found: blocks"),
    ("eventhouse", "item 502, score_txs: division by zero"),                 # (a number in a label isn't an HTTP status)
    ("trino", "TrinoUserError(type=USER_ERROR, name=COLUMN_NOT_FOUND)"), ("trino", "Access Denied"),
    ("trino", "TrinoQueryError(type=INTERNAL_ERROR, name=GENERIC_INTERNAL_ERROR, message=\"NullPointerException\")"),
])
def test_other_errors_are_not(engine, error):
    assert not T.is_transient(engine, error)


def test_the_label_is_not_matched_when_the_error_names_its_own_text():
    e = RuntimeError("Block 777 (table reader closed) item 3, score_txs (eventhouse): column x not found")
    e.transient_text = "column x not found"
    assert not T.is_transient("eventhouse", e)


@pytest.mark.parametrize("sql", ["SELECT 1", "  -- a comment\n select * from t", "(SELECT 1) UNION (SELECT 2)",
                                 "WITH a AS (SELECT 1) SELECT * FROM a", "SHOW TABLES", "EXPLAIN SELECT 1", "FLUSH",
                                 "REFRESH MATERIALIZED LAKE VIEWS", "DELETE FROM scores WHERE block = 5", "describe t", "VALUES (1)",
                                 "SELECT 'insert into x' AS s", "EXPLAIN ANALYZE SELECT 1"])
def test_safe_to_repeat(sql):
    assert T.safe_to_repeat(sql)


@pytest.mark.parametrize("sql", ["INSERT INTO scores SELECT * FROM txs", "UPDATE t SET a = 1", "MERGE INTO t USING s ON …",
                                 "CREATE TABLE t AS SELECT 1", "DROP TABLE t", "ALTER TABLE t ADD COLUMN c int",
                                 "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x", "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d",
                                 "SELECT * INTO newt FROM t", "EXPLAIN ANALYZE INSERT INTO t VALUES (1)", "CALL system.flush()", ""])
def test_not_safe_to_repeat_unless_idempotent(sql):
    assert not T.safe_to_repeat(sql) and T.safe_to_repeat(sql, idempotent=True)


def _flaky(errors):
    calls = []

    def fn():
        calls.append(1)
        if errors:
            raise errors.pop(0)
        return "ok"
    return fn, calls


def test_retries_twice_with_backoff_and_logs():
    slept, logged = [], []
    fn, calls = _flaky([RuntimeError("2: table reader closed"), RuntimeError("connection reset")])
    assert T.run(fn, engine="eventhouse", sql="SELECT 1", log=logged.append, label="score_txs", sleep=slept.append) == "ok"
    assert len(calls) == 3 and slept == [3, 10]
    assert logged == ["score_txs: retried after: RuntimeError: 2: table reader closed (attempt 2 of 3)",
                      "score_txs: retried after: RuntimeError: connection reset (attempt 3 of 3)"]


def test_gives_up_after_three_tries():
    slept = []
    fn, calls = _flaky([RuntimeError("table reader closed")] * 5)
    with pytest.raises(RuntimeError, match="reader closed"):
        T.run(fn, engine="eventhouse", sql="DELETE FROM t", sleep=slept.append)
    assert len(calls) == 3 and slept == [3, 10]


def test_no_retry_for_other_errors_or_unsafe_statements():
    slept = []
    fn, calls = _flaky([RuntimeError("syntax error")])
    with pytest.raises(RuntimeError):
        T.run(fn, engine="eventhouse", sql="SELECT 1", sleep=slept.append)
    assert len(calls) == 1
    fn, calls = _flaky([RuntimeError("table reader closed")])
    with pytest.raises(RuntimeError):
        T.run(fn, engine="eventhouse", sql="INSERT INTO s SELECT * FROM t", sleep=slept.append)
    assert len(calls) == 1 and slept == []
    for flag in (True, "true", "True"):                                    # the step says it's safe
        fn, calls = _flaky([RuntimeError("table reader closed")])
        assert T.run(fn, engine="eventhouse", sql="INSERT INTO s SELECT * FROM t", idempotent=flag, sleep=slept.append) == "ok"
        assert len(calls) == 2
    fn, calls = _flaky([RuntimeError("table reader closed")])              # (not Trino's list)
    with pytest.raises(RuntimeError):
        T.run(fn, engine="trino", sql="SELECT 1", sleep=slept.append)


def test_the_runner_uses_it_for_its_statements():
    src = (PKG / "__init__.py").read_text()
    for fn in ("_run_eventhouse", "_run_statement", "_run_lookup", "_run_alert"):
        body = ast.get_source_segment(src, next(n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name == fn))
        assert "_again(" in body, fn
    assert "idempotent: str" in src


# ── For each: the failed items, named and kept for a rerun of only those ──
class _Failure(Exception):
    def __init__(self, description=None):
        super().__init__(description)
        self.description = description


def _each_runner(monkeypatch, fails):
    """The runner's _run_each (from its source) with a fake _one_item that fails for the items in `fails`."""
    src = (PKG / "__init__.py").read_text()
    want = {"_run_each", "_ItemsFailed", "_failed_items_text", "_shown", "_at_once", "_ItemFailed", "_recorded_items"}
    body = [n for n in ast.parse(src).body if isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name in want
            or isinstance(n, ast.Assign) and any(getattr(t, "id", "") in ("MAX_ITEMS", "MAX_RECORD") for t in n.targets)]
    ran, logs = [], []
    ns = {"Failure": _Failure, "json": json, "_redact": lambda s: s, "_SECRETS": set(),
          "_time_limit": types.SimpleNamespace(check=lambda: None)}
    exec(compile(ast.Module(body=body, type_ignores=[]), "runner", "exec"), ns)

    def one_item(context, config, token, i, inner, ctx, k, item, label):
        ran.append((k, item))
        if item in fails:
            raise ns["_ItemFailed"](f"item {k} ({ns['_shown'](item)}), score_txs: 2: table reader closed")
        return {"item": item, "value": f"score {item}"}
    ns["_one_item"] = one_item
    import jinja2
    fake_t = types.SimpleNamespace(evaluate=lambda expr, ctx, label: ctx["trigger_events"], TemplateProblem=ValueError)
    monkeypatch.setitem(sys.modules, "poldrix_pipelines", types.SimpleNamespace(templates=fake_t))
    monkeypatch.setitem(sys.modules, "poldrix_pipelines.templates", fake_t)
    assert jinja2
    context = types.SimpleNamespace(log=types.SimpleNamespace(info=logs.append, warning=logs.append))
    run = lambda step, ctx: ns["_run_each"](context, None, "tok", 1, step, "step 1/1 (foreach)", ctx, {"inner": "[]"})
    return run, ran, ns, logs


def _step(**k):
    return types.SimpleNamespace(**{"name": "score_each", "items": "trigger_events", "at_once": "", "on_error": "continue", **k})


def test_for_each_names_failed_items_and_reruns_only_those(monkeypatch):
    run, ran, ns, logs = _each_runner(monkeypatch, fails={"b", "d"})
    with pytest.raises(ns["_ItemsFailed"]) as e:
        run(_step(), {"trigger_events": ["a", "b", "c", "d"]})
    assert str(e.value).startswith('step 1/1 (foreach): 2 of 4 items failed: item 2 ("b"), item 4 ("d"); first error: item 2')
    again = e.value.rerun
    assert again == {"items": [[2, "b"], [4, "d"]], "failed": [2, 4], "count": 4,
                     "done": [[1, {"item": "a", "value": "score a"}], [3, {"item": "c", "value": "score c"}]]}
    # the rerun: only items 2 and 4, with their values then and their own indexes (whatever trigger_events is now)
    run, ran, ns, logs = _each_runner(monkeypatch, fails=set())
    out = run(_step(), {"trigger_events": [], "_rerun": {"score_each": json.loads(json.dumps(again))}})
    assert ran == [(2, "b"), (4, "d")]
    assert out == {"count": 4, "results": [{"item": x, "value": f"score {x}"} for x in "abcd"]}
    assert any("rerun of the items that failed: 2, 4 (of 4" in m for m in logs)
    # another For each of the run isn't affected
    run, ran, ns, logs = _each_runner(monkeypatch, fails=set())
    run(_step(name="other"), {"trigger_events": ["x"], "_rerun": {"score_each": again}})
    assert ran == [(1, "x")]


def test_for_each_that_stops_keeps_the_undone_items_too(monkeypatch):
    run, ran, ns, logs = _each_runner(monkeypatch, fails={"b"})
    with pytest.raises(ns["_ItemsFailed"]) as e:
        run(_step(on_error="stop"), {"trigger_events": ["a", "b", "c"]})
    assert ran == [(1, "a"), (2, "b")] and "(1 item(s) not started)" in str(e.value)
    assert e.value.rerun["items"] == [[2, "b"], [3, "c"]] and e.value.rerun["failed"] == [2]


def test_failed_items_too_large_to_keep(monkeypatch):
    run, ran, ns, logs = _each_runner(monkeypatch, fails=set())
    ctx = types.SimpleNamespace(log=types.SimpleNamespace(warning=logs.append))
    small = {"items": [[1, "x"]], "failed": [1], "done": [[2, {"v": 1}]], "count": 2}
    assert ns["_recorded_items"](ctx, "l", small) == {"items": small}
    assert ns["_recorded_items"](ctx, "l", None) == {}
    big_done = {**small, "done": [[2, {"v": "x" * 1_100_000}]]}
    assert ns["_recorded_items"](ctx, "l", big_done) == {"items": {**small, "done": []}}
    assert ns["_recorded_items"](ctx, "l", {**small, "items": [[1, "x" * 1_100_000]]}) == {} and "every item again" in logs[-1]
    ns["_SECRETS"].add("hunter22")
    assert ns["_recorded_items"](ctx, "l", {**small, "items": [[1, "hunter22"]]}) == {}


# ── Studio: the rerun of only the failed items ──
U = User(sid="", sub="u", username="u", name="", token="")
INNER = json.dumps([{"kind": "eventhouse", "name": "score_txs", "sql": "INSERT INTO scores SELECT 1", "idempotent": "True"}])


@pytest.fixture
def each():
    pl.init()
    db.x("delete from pipelines")
    db.x("delete from run_nonces where run_id like 'eachrun%'")
    db.x("delete from run_records where run_id like 'eachrun%'")
    steps = [{"kind": "foreach", "name": "score_each", "items": "trigger_events", "on_error": "continue", "inner": INNER},
             {"kind": "set", "name": "after", "variable": "v", "value": "1"}]
    i = pl.create("w", "Score each block", steps, "", U, None)
    p = pl.get("w", i)
    db.x("insert into run_nonces (nonce, pipeline_id, created_at, steps, params, run_id) values ('eachn1', ?, ?, ?, ?, 'eachrun1')",
         i, __import__("time").time(), json.dumps(pl.launch_steps(p["steps"])), json.dumps({"trigger_events": [{"height": 1}, {"height": 2}]}))
    yield p
    db.x("delete from run_nonces where run_id like 'eachrun%'")           # (other tests use run ids like these)
    db.x("delete from run_records where run_id like 'eachrun%'")
    db.x("delete from pipelines")


def test_idempotent_field_is_stored_and_launched_only_when_set(each):
    inner = json.loads(each["steps"][0]["inner"])
    assert inner[0]["idempotent"] == "true"
    launched = pl.launch_steps(each["steps"])
    assert json.loads(launched[0]["inner"])[0]["idempotent"] == "true" and "idempotent" not in launched[1]
    steps = [{"kind": "eventhouse", "sql": "SELECT 1", "idempotent": "no"}, {"kind": "wait", "value": "1", "idempotent": "true"},
             {"kind": "sql", "lakehouse": "lh", "sql": "INSERT INTO t SELECT 1", "idempotent": True}]
    for s in steps:
        pl._normalize(s, "Step")
    assert "idempotent" not in steps[0] and "idempotent" not in steps[1] and steps[2]["idempotent"] == "true"


def test_rerun_of_a_failed_for_each_does_only_its_failed_items(each, monkeypatch):
    items = {"items": [[2, {"height": 2}]], "failed": [2], "done": [[1, {"item": {"height": 1}}]], "count": 2}
    pl.save_record("eachrun1", {"score_each": {"state": "failed", "items": items}})
    assert pl.resumable(["eachrun1"]) == {"eachrun1"}                              # (no step before it to keep, still a rerun)
    r = pl.resume_of(each, "eachrun1")
    assert r["kept"] == {} and r["items"] == {"score_each": items} and r["params"]["trigger_events"][1] == {"height": 2}
    assert pl.failed_items("eachrun1") == {"score_each": {"failed": [{"index": 2, "value": '{"height": 2}'}], "more": 0, "rerun": 1, "count": 2}}
    launched = {}

    async def run_status(run_id):
        return "FAILURE"

    async def launch(p, user, values=None, extra=None, tags=None, resume=None, **k):
        launched.update(resume=resume, extra=extra, tags=tags)
        return "eachrun2"
    monkeypatch.setattr(pl, "run_status", run_status)
    monkeypatch.setattr(pl, "launch", launch)
    import asyncio
    assert asyncio.run(pl.rerun_failed(each, "eachrun1", U)) == "eachrun2"
    assert launched["resume"] == {"run": "eachrun1", "kept": {}, "items": {"score_each": items}}
    assert launched["extra"]["trigger_events"] == [{"height": 1}, {"height": 2}] and launched["tags"] == {"poldrix/continues": "eachrun1"}
    # the inner steps may have been fixed since: still only the failed items
    pl.update("w", each["id"], "Score each block", [{**each["steps"][0], "inner": INNER.replace("SELECT 1", "SELECT 2")},
                                                  each["steps"][1]], "")
    assert pl.resume_of(pl.get("w", each["id"]), "eachrun1")["items"] == {"score_each": items}


def test_other_failures_resume_as_before(each):
    pl.save_record("eachrun1", {"score_each": {"state": "failed"}})           # (an older runner, or items too large to keep)
    assert pl.resumable(["eachrun1"]) == set() and pl.failed_items("eachrun1") == {}
    with pytest.raises(ApiError, match="No finished step"):
        pl.resume_of(each, "eachrun1")

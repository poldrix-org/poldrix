"""Streaming jobs: a Spark job definition in streaming mode, started once and kept running (streamjobs.py), its
supervisor in the run (images/notebook/poldrix_sparkjob.stream_main) and the run process's part (poldrix_pipelines._run_streaming)."""
import ast
import asyncio
import importlib
import json
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from app import crypto, db, pipelines as pl
from app.services import ApiError
from support import repo_path

NB = repo_path("images/notebook")
PIPES = repo_path("images/pipelines/poldrix_pipelines")
U = SimpleNamespace(username="ann", sub="s-ann")
run = asyncio.run
REAL_LAUNCH = pl.launch


def job(**k):
    return {"kind": "script", "name": "job", "script": "stream.py", "lakehouse": "sales",
            "parameters": {"args": [], "conf": {}, "mode": "streaming", "eventstreams": ["orders"], **k}}


@pytest.fixture
def ws(monkeypatch):
    from app import alerts, kafkakeys, lakefiles, mailer, recycle, streamjobs, subs, triggers, variables
    db.init(); pl.init(); recycle.init(); variables.init(); triggers.init(); mailer.init(); alerts.init(); subs.init(); streamjobs.init(); kafkakeys.init()
    db.x("delete from stream_jobs")
    db.x("delete from kafka_keys")
    monkeypatch.setattr(lakefiles, "project_of", lambda lh: "p" if lh == "sales" else None)
    monkeypatch.setattr(pl, "identity", lambda pid: {"client_id": "ws-p"})
    launched, canceled, status = [], [], {}

    async def launch(p, user, values=None, trigger="manual", by="", **kw):
        assert trigger == "streaming"
        launched.append(p["id"])
        return f"run-{len(launched)}"

    async def cancel(run_id):
        canceled.append(run_id)

    async def run_status(run_id):
        return status.get(run_id, "STARTED")
    monkeypatch.setattr(pl, "launch", launch)
    monkeypatch.setattr(pl, "cancel", cancel)
    monkeypatch.setattr(pl, "run_status", run_status)
    from app import realtime as rt
    monkeypatch.setattr(rt, "info", lambda pid: {"prefix": "ws.t1.", "bootstrap": "kafka.poldrix.test:9093", "tag": "t1"})

    async def topics(pid):
        return [{"name": "ws.t1.orders", "short": "orders", "partitions": 1}, {"name": "ws.t1.clicks", "short": "clicks", "partitions": 1}]
    monkeypatch.setattr(rt, "topics", topics)
    made, revoked = [], []

    async def create(pid, stream, label, user):
        kid = f"k{len(made) + 1}"
        made.append((stream, label))
        db.x("insert into kafka_keys (id, project_id, stream, label, username, created_by, created_sub, created_at, shown) values (?,?,?,?,?,?,?,?,?)",
             kid, pid, stream, label, f"wsk-t1-{kid}", user.username, user.sub, time.time(), crypto.seal("pw-" + kid))
        return f"wsk-t1-{kid}", "pw-" + kid

    async def revoke(pid, kid):
        revoked.append(kid)
        db.x("delete from kafka_keys where id=?", kid)
    monkeypatch.setattr(kafkakeys, "create", create)
    monkeypatch.setattr(kafkakeys, "revoke", revoke)
    yield SimpleNamespace(launched=launched, canceled=canceled, status=status, made=made, revoked=revoked)
    for p in pl.list_for("p"):
        pl.delete("p", p["id"])
    db.x("delete from stream_jobs")


def test_a_streaming_jobs_settings_are_checked():
    out = json.loads(pl.spark_job_json({"args": [], "conf": {}, "mode": "streaming", "eventstreams": "orders, clicks"}))
    assert out == {"args": [], "conf": {}, "mode": "streaming", "eventstreams": ["clicks", "orders"], "max_failures": 5, "failure_window": 30}
    assert json.loads(pl.spark_job_json({"args": ["a"], "conf": {}})) == {"args": ["a"], "conf": {}}           # (batch: as before)
    for bad, says in [({"mode": "always"}, "batch or streaming"), ({"mode": "streaming", "eventstreams": ["Bad Name"]}, "by name"),
                      ({"mode": "streaming", "max_failures": 0}, "1 to 20"), ({"mode": "streaming", "failure_window": 2}, "5 to 1440"),
                      ({"mode": "streaming", "conf": {"spark.driver.memory": "3g"}}, "at most 2g"),
                      ({"mode": "streaming", "conf": {"spark.master": "local[*]"}}, "local\\[1\\] or local\\[2\\]")]:
        with pytest.raises(ApiError, match=says):
            pl.spark_job_json(bad)


def test_a_streaming_job_is_started_not_scheduled(ws):
    with pytest.raises(ApiError, match="leave the schedule"):
        pl.create("p", "Orders stream", [job()], "0 * * * *", U, {"spark_job": True})
    with pytest.raises(ApiError, match="restarts itself"):
        pl.create("p", "Orders stream", [{**job(), "retries": "2"}], "", U, {"spark_job": True})
    pid = pl.create("p", "Orders stream", [job()], "", U, {"spark_job": True})
    p = pl.get("p", pid)
    assert pl.streaming_of(p)["eventstreams"] == ["orders"] and pl.streaming_of(p)["lakehouse"] == "sales"
    spec = pl.launch_spec({**p, "project_id": "p"}, "streaming", "ann")
    assert spec["tags"]["poldrix/streaming"] == "1" and "poldrix/batch" not in spec["tags"]          # (a slot of its own: runs.LIMITS)
    batch = pl.create("p", "Batch", [{**job(), "parameters": {"args": [], "conf": {}}}], "", U, {"spark_job": True})
    assert pl.launch_spec({**pl.get("p", batch), "project_id": "p"}, "manual", "ann")["tags"]["poldrix/batch"] == "1"
    with pytest.raises(ApiError, match="A streaming job isn't run"):                       # (Run now, run_pipeline: refused)
        run(REAL_LAUNCH({**p, "project_id": "p"}, U))


def test_start_report_stop(ws):
    from app import streamjobs as sj
    pid = pl.create("p", "Orders stream", [job()], "", U, {"spark_job": True})
    p = pl.get("p", pid)
    st = run(sj.start(U, "p", p))
    assert st["state"] == "starting" and st["running"] and ws.launched == [pid] and ws.made == [("orders", "Streaming job Orders stream")]
    assert db.q("select shown from kafka_keys")[0]["shown"] is None                       # (nobody is shown the job's key)
    k = sj.kafka_for_run("run-1", pid)
    assert k["password"] == "pw-k1" and k["eventstreams"] == {"orders": "ws.t1.orders"} and k["group_prefix"] == f"ws.t1.sparkjob-{pid}"
    with pytest.raises(ApiError):
        sj.kafka_for_run("run-other", pid)
    assert run(sj.start(U, "p", p))["running"] and ws.launched == [pid]                   # (already running: nothing new)
    t0 = time.time()
    assert sj.report("run-1", pid, {"state": "running", "since": t0, "restarts": 2, "error": "query orders: boom",
                                    "queries": [{"name": "orders", "batch": 7, "rows": 1234, "rows_per_second": 41.5, "at": "2026-11-29T10:00:00Z"}, "junk"]}) == {"stop": False}
    st = sj.status(pid)
    assert st["state"] == "running" and st["running_since"] == t0 and st["restarts"] == 2 and st["last_error"] == "query orders: boom"
    assert st["queries"] == [{"name": "orders", "batch": 7.0, "rows": 1234.0, "rows_per_second": 41.5, "duration_ms": None, "at": "2026-11-29T10:00:00Z"}]
    assert sj.report("run-old", pid, {"state": "running"}) == {"stop": True}              # (an old run of the job)
    assert sj.status(pid, now=time.time() + 3600)["warning"].startswith("No word from the job")
    st = run(sj.stop("p", p))
    assert not st["running"] and st["state"] == "stopped" and ws.canceled == ["run-1"]
    assert sj.report("run-1", pid, {"state": "running"}) == {"stop": True}


def test_one_streaming_job_at_once_on_the_platform(ws):
    from app import streamjobs as sj
    a = pl.get("p", pl.create("p", "A", [job(eventstreams=[])], "", U, {"spark_job": True}))
    b = pl.get("p", pl.create("p", "B", [job(eventstreams=["orders", "clicks"])], "", U, {"spark_job": True}))
    run(sj.start(U, "p", a))
    assert ws.made == []                                                                  # (no eventstreams: no key)
    with pytest.raises(ApiError, match="1 streaming job at once"):
        run(sj.start(U, "p", b))
    run(sj.stop("p", a))
    run(sj.start(U, "p", b))
    assert ws.made == [("", "Streaming job B")]                                           # (two streams: the workspace's key)
    c = pl.get("p", pl.create("p", "C", [job(eventstreams=["nope"])], "", U, {"spark_job": True}))
    run(sj.stop("p", b))
    with pytest.raises(ApiError, match="no eventstream nope"):
        run(sj.start(U, "p", c))
    assert not sj.status(c["id"])["running"]
    with pytest.raises(ApiError, match="streaming mode"):
        run(sj.start(U, "p", {**a, "steps": [{**a["steps"][0], "parameters": "{}"}]}))


def test_the_keeper_restarts_gives_up_and_cleans_up(ws):
    from app import streamjobs as sj
    pid = pl.create("p", "Orders stream", [job(max_failures=3, failure_window=10)], "", U, {"spark_job": True})
    p = pl.get("p", pid)
    run(sj.start(U, "p", p))
    now = time.time()
    assert run(sj.keep_once(now)) == []                                                   # (its run runs)
    ws.status["run-1"] = "FAILURE"                                                        # (the container went, say)
    assert "a new one in 30 s" in run(sj.keep_once(now))[0] and sj.status(pid)["state"] == "restarting"
    assert run(sj.keep_once(now + 10)) == [] and ws.launched == [pid]                     # (not before its pause)
    assert "new run run-2" in run(sj.keep_once(now + 31))[0] and sj.status(pid)["state"] == "starting"
    ws.status["run-2"] = "FAILURE"
    assert "a new one in 60 s" in run(sj.keep_once(now + 40))[0]
    run(sj.keep_once(now + 101))
    ws.status["run-3"] = "FAILURE"
    assert run(sj.keep_once(now + 120)) == [f"{pid}: gave up"]                            # (3 within 10 minutes)
    st = sj.status(pid)
    assert st["state"] == "failed" and not st["running"] and st["restarts"] == 2 and "3 times within 10 minutes" in st["last_error"]
    [(key, level, text)] = sj.gave_up()                                                   # (a platform warning while it stays so)
    assert key == f"stream:{pid}" and level == "warn" and "gave up" in text and "3 times within 10 minutes" in text
    run(sj.start(U, "p", p))                                                              # (started again: counted anew)
    assert sj.gave_up() == []
    assert sj.report("run-4", pid, {"state": "failed", "error": "query orders: bad"}) == {"stop": False}
    assert sj.status(pid)["state"] == "failed" and not sj.status(pid)["running"]          # (the run gave up itself)
    run(sj.start(U, "p", p))
    ws.status["run-5"] = "CANCELED"                                                       # (canceled from Monitor: stopped)
    run(sj.keep_once(now + 200))
    assert sj.status(pid)["state"] == "stopped" and not sj.status(pid)["running"]
    run(sj.start(U, "p", p))
    ws.status["run-6"] = "SUCCESS"
    run(sj.keep_once(now + 300))
    assert sj.status(pid)["state"] == "ended"
    run(sj.start(U, "p", p))
    key = db.q("select kafka_key from stream_jobs where pipeline_id=?", pid)[0]["kafka_key"]
    pl.delete("p", pid)                                                                   # (deleted while running)
    assert run(sj.keep_once(now + 400)) == [f"{pid}: cleaned up"] and "run-7" in ws.canceled and ws.revoked == [key]
    assert not db.q("select 1 from stream_jobs where pipeline_id=?", pid)


def test_the_backoff():
    from app import streamjobs as sj
    assert [sj.backoff(n) for n in (1, 2, 3, 6, 10)] == [30, 60, 120, 600, 600]


# ── in the run: poldrix_sparkjob.stream_main ──────────────────────────────────────
class Query:
    def __init__(self, name, fail_after=None, clock=None):
        self.name, self.id, self.isActive, self.clock = name, f"id-{name}", True, clock
        self.fail_at = clock() + fail_after if fail_after is not None else None
        self.lastProgress = {"batchId": 3, "numInputRows": 10, "processedRowsPerSecond": 2.5, "timestamp": "t", "durationMs": {"triggerExecution": 400}}
        self.stopped = False

    def exception(self):
        return RuntimeError("Kafka went away\nat ...") if self.fail_at is not None and self.clock() >= self.fail_at else None

    def tick(self):
        if self.fail_at is not None and self.clock() >= self.fail_at:
            self.isActive = False

    def stop(self):
        self.isActive, self.stopped = False, True


class Streams:
    def __init__(self, spark):
        self.spark = spark

    @property
    def active(self):
        for q in self.spark.queries:
            q.tick()
        return [q for q in self.spark.queries if q.isActive]

    def awaitAnyTermination(self, timeout):
        self.spark.seen = getattr(self.spark, "seen", set())
        for q in self.spark.queries:
            q.tick()
            if not q.isActive and q.name not in self.spark.seen and q.exception() is not None:
                raise RuntimeError(f"[STREAM_FAILED] Query [id = {q.id}] terminated with exception: {q.exception()}")
        return any(not q.isActive for q in self.spark.queries)

    def resetTerminated(self):
        self.spark.seen = {q.name for q in self.spark.queries if not q.isActive}


class Spark:
    def __init__(self, factory=None):
        self.queries, self.stopped, self.factory = [], False, factory
        self.streams = Streams(self)

    def stop(self):
        self.stopped = True


@pytest.fixture
def runner(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(NB))
    monkeypatch.setitem(sys.modules, "poldrix", SimpleNamespace(lakehouse=lambda n: None))
    mod = importlib.import_module("poldrix_sparkjob")
    importlib.reload(mod)
    t = {"now": 1000.0}
    clock = lambda: t["now"]                                                       # noqa: E731

    def sleep(s):
        t["now"] += max(s, 0.01)
    monkeypatch.setattr(mod, "Thread", Inline)
    return SimpleNamespace(mod=mod, clock=clock, sleep=sleep, t=t, tmp=tmp_path)


class Inline:
    """The file's thread, run at once (the fakes don't block)."""
    def __init__(self, target, args=(), **kw):
        self.target, self.args = target, args

    def start(self):
        self.target(*self.args)

    def is_alive(self):
        return False


def _cfg(r, body, **k):
    f = r.tmp / "stream.py"
    f.write_text(body)
    return {"lakehouse": "sales", "main": "stream.py", "path": str(f), "mode": "streaming", "job": "job-7", "workdir": str(r.tmp), **k}


def test_a_failing_query_restarts_then_gives_up(runner, capsys):
    r = runner
    sessions = []

    def new_session():
        s = Spark(lambda: Query("orders", fail_after=12, clock=r.clock))
        sessions.append(s)
        return "lh", s
    cfg = _cfg(r, "spark.queries.append(spark.factory())\n", max_failures=3, failure_window=10)
    assert r.mod.stream_main(cfg, r.clock, r.sleep, new_session) == 1
    out = [json.loads(l[len("POLDRIX-STREAM "):]) for l in capsys.readouterr().out.splitlines() if l.startswith("POLDRIX-STREAM ")]
    states = [o["state"] for o in out]
    assert states.count("restarting") == 2 and states[-1] == "failed" and "running" in states
    assert out[-1]["error"] == "query orders: Kafka went away" and len(sessions) == 3 and all(s.stopped for s in sessions)
    running = next(o for o in out if o["state"] == "running")
    assert running["queries"] == [{"name": "orders", "id": "id-orders", "batch": 3, "rows": 10, "rows_per_second": 2.5, "duration_ms": 400, "at": "t"}]


def test_a_query_that_fails_at_once_is_a_failure_not_an_end(runner, capsys):
    r = runner                                               # (seen live: a restart's first batch failed before the first look)
    hidden = lambda: Query("orders", fail_after=0, clock=r.clock)                          # noqa: E731
    cfg = _cfg(r, "spark.queries.append(spark.factory())\n", max_failures=1)
    assert r.mod.stream_main(cfg, r.clock, r.sleep, lambda: ("lh", Spark(hidden))) == 1
    assert "Kafka went away" in capsys.readouterr().out


def test_sessions_are_renewed_and_a_stop_file_stops(runner, capsys):
    r = runner
    sessions = []

    def new_session():
        s = Spark()
        s.queries.append(Query("orders", clock=r.clock))
        sessions.append(s)
        if len(sessions) == 3:
            (r.tmp / "stop").write_text("")
        return "lh", s
    cfg = _cfg(r, "pass\n", refresh=60)
    assert r.mod.stream_main(cfg, r.clock, r.sleep, new_session) == 0
    assert len(sessions) == 3 and sessions[0].queries[0].stopped and sessions[1].stopped
    assert json.loads(capsys.readouterr().out.strip().splitlines()[-1][len("POLDRIX-STREAM "):])["state"] == "stopped"


def test_a_file_that_starts_nothing_ends_and_a_bad_file_fails(runner, capsys):
    r = runner
    assert r.mod.stream_main(_cfg(r, "x = 1\n"), r.clock, r.sleep, lambda: ("lh", Spark())) == 0
    assert '"state": "ended"' in capsys.readouterr().out
    assert r.mod.stream_main(_cfg(r, "raise ValueError('no schema')\n", max_failures=1), r.clock, r.sleep, lambda: ("lh", Spark())) == 1
    out = capsys.readouterr()
    assert "gave up after 1 failures" in out.err and "ValueError (at stream.py line 1): no schema" in out.out


def test_the_session_is_small_and_checkpoints_in_files(runner):
    lh = SimpleNamespace(files=lambda p: f"s3a://b/lh/Files/{p}")
    conf = runner.mod.stream_conf(lh, {"job": "job-7", "conf": {"spark.sql.shuffle.partitions": "2"}})
    assert conf == {"spark.master": "local[2]", "spark.driver.memory": "1g", "spark.sql.shuffle.partitions": "2",
                    "spark.sql.streaming.checkpointLocation": "s3a://b/lh/Files/_checkpoints/job-7"}


def test_read_eventstream_uses_the_jobs_key(monkeypatch):
    monkeypatch.syspath_prepend(str(NB))
    src = (NB / "poldrix.py").read_text()
    fns = [n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name in ("read_eventstream", "_token_file", "_exp")]
    ns = {"os": __import__("os"), "json": json, "base64": __import__("base64")}
    exec(compile(ast.Module(body=fns, type_ignores=[]), "poldrix", "exec"), ns)
    monkeypatch.delenv("POLDRIX_KAFKA", raising=False)
    with pytest.raises(RuntimeError, match="streaming Spark job definition"):
        ns["read_eventstream"](None, "orders")
    monkeypatch.setenv("POLDRIX_KAFKA", json.dumps({"bootstrap": "kafka.x:9093", "username": "wsk-a", "password": "pw", "group_prefix": "ws.a.sparkjob-1",
                                                 "eventstreams": {"orders": "ws.a.orders"}}))
    with pytest.raises(LookupError, match="it reads: orders"):
        ns["read_eventstream"](None, "clicks")
    opts = {}

    class R:
        def format(self, f):
            opts["format"] = f
            return self

        def option(self, k, v):
            opts[k] = v
            return self

        def load(self):
            return SimpleNamespace(select=lambda *a: ("selected", len(a)))
    fake_f = SimpleNamespace(col=lambda c: SimpleNamespace(cast=lambda t: SimpleNamespace(alias=lambda a: a)), lit=lambda v: SimpleNamespace(alias=lambda a: a))
    monkeypatch.setitem(sys.modules, "pyspark", SimpleNamespace())
    monkeypatch.setitem(sys.modules, "pyspark.sql", SimpleNamespace(functions=fake_f))
    assert ns["read_eventstream"](SimpleNamespace(readStream=R()), "orders") == ("selected", 6)
    assert opts["format"] == "kafka" and opts["subscribe"] == "ws.a.orders" and opts["groupIdPrefix"] == "ws.a.sparkjob-1"
    assert 'username="wsk-a" password="pw"' in opts["kafka.sasl.jaas.config"] and opts["kafka.security.protocol"] == "SASL_SSL"
    import base64

    def tok(exp):
        return "h." + base64.urlsafe_b64encode(json.dumps({"exp": exp}).encode()).decode().rstrip("=") + ".s"
    f = Path(ns["os"].environ.get("TMPDIR", "/tmp")) / f"poldrix-token-{time.time_ns()}"
    f.write_text(tok(2000))
    monkeypatch.setenv("POLDRIX_TOKEN_FILE", str(f))
    monkeypatch.setenv("POLDRIX_TOKEN", tok(1000))
    assert ns["_token_file"]() == tok(2000)                                       # (the renewed one)
    monkeypatch.setenv("POLDRIX_TOKEN", tok(3000))
    assert ns["_token_file"]() == ""                                              # (older than the start's: not used)
    f.unlink()


# ── the run process: poldrix_pipelines._run_streaming ─────────────────────────────
def test_the_run_process_passes_status_renews_and_stops(monkeypatch, tmp_path):
    import subprocess
    src = (PIPES / "__init__.py").read_text()
    names = ("_place", "_write_token", "_stream_kafka", "_stream_report", "_run_streaming")
    tree = ast.parse(src)
    fns = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
    consts = [n for n in tree.body if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") in ("STREAM_RENEW", "STREAM_REPORT", "STREAM_LOG")]
    posted, logs = [], []

    class Resp:
        def __init__(self, code, body):
            self.status_code, self._b, self.text = code, body, json.dumps(body)

        def json(self):
            return self._b

    def to_studio(method, url, **kw):
        if url.endswith("/stream-kafka"):
            return Resp(200, {"bootstrap": "kafka.x:9093", "username": "u", "password": "sekrit-pass", "group_prefix": "g", "eventstreams": {"orders": "t"}})
        posted.append(kw["json"])
        return Resp(200, {"stop": len(posted) >= 2})
    secrets_ = set()
    ns = {"json": json, "os": __import__("os"), "sys": sys, "time": time, "tempfile": __import__("tempfile"), "requests": __import__("requests"),
          "_to_studio": to_studio, "STUDIO": "https://s/api/v1", "_CONNECTION_KEY": "ck", "_SECRETS": secrets_, "_SIGNIN": {},
          "_redact": lambda t: t.replace("sekrit-pass", "•••"), "_short": str, "_fresh": lambda c, t: "tok-" + t,
          "Failure": RuntimeError}
    envs = {}

    def sandbox(d, extra=None):
        envs.update(extra or {})
        return str(tmp_path / "env.json")
    ns["_sandbox"] = sandbox
    exec(compile(ast.Module(body=consts + fns, type_ignores=[]), "m", "exec"), ns)
    ns["STREAM_REPORT"] = 0
    script = tmp_path / "fake.py"
    script.write_text("import json, os, sys, time\n"
                      "d = sys.argv[1]\n"
                      "print('hello from the job', flush=True)\n"
                      "print('POLDRIX-STREAM ' + json.dumps({'state': 'running', 'queries': [], 'error': 'saw sekrit-pass'}), flush=True)\n"
                      "for _ in range(400):\n"
                      "    if os.path.exists(os.path.join(d, 'stop')):\n"
                      "        print('POLDRIX-STREAM ' + json.dumps({'state': 'stopped', 'queries': []}), flush=True); sys.exit(0)\n"
                      "    print('POLDRIX-STREAM ' + json.dumps({'state': 'running', 'queries': []}), flush=True)\n"
                      "    time.sleep(0.05)\n"
                      "sys.exit(3)\n")
    real = subprocess.Popen
    monkeypatch.setattr(subprocess, "Popen", lambda cmd, **kw: real([sys.executable, str(script), str(tmp_path)], **kw))
    ctx = SimpleNamespace(run_id="r1", log=SimpleNamespace(info=logs.append, warning=logs.append, error=logs.append))
    step = SimpleNamespace(parameters=json.dumps({"mode": "streaming", "eventstreams": ["orders"]}), lakehouse="sales", script="stream.py")
    cfg = SimpleNamespace(pipeline_id=7, workspace_id="p")
    ns["_run_streaming"](ctx, cfg, "t0", step, "step 1/1 (job)", str(tmp_path), str(script), json.loads(step.parameters))
    assert (tmp_path / "token").read_text() == "tok-t0" and envs["POLDRIX_TOKEN_FILE"] == str(tmp_path / "token")
    assert json.loads(envs["POLDRIX_KAFKA"])["password"] == "sekrit-pass" and "sekrit-pass" in secrets_
    assert "  | hello from the job" in logs and not any("sekrit-pass" in str(x) for x in logs + posted)
    assert (tmp_path / "stop").exists() and any("Studio says stop" in x for x in logs) and logs[-1].endswith("stopped")
    spec = json.loads((tmp_path / "spark-job.json").read_text())
    assert spec["mode"] == "streaming" and spec["job"] == "job-7" and spec["workdir"] == str(tmp_path) and spec["max_failures"] == 5


def test_the_queue_gives_streaming_a_slot_of_its_own():
    from app import runs, streamjobs, wslimits
    assert runs.LIMITS["poldrix/batch"] == wslimits.SLOTS and runs.LIMITS["poldrix/streaming"] == streamjobs.MAX
    assert runs.LIMITS["runs"] == wslimits.SLOTS + streamjobs.MAX
    batch = [{"poldrix/batch": "1"}] * wslimits.SLOTS
    assert runs.blocked({"poldrix/batch": "1"}, batch) and not runs.blocked({"poldrix/streaming": "1"}, batch)
    jars = (NB / "jars.sha256").read_text()
    assert "spark-sql-kafka-0-10_2.13-4.1.3.jar" in jars and "kafka-clients-3.9.1.jar" in jars and "commons-pool2-2.12.1.jar" in jars


def test_the_pages_show_a_streaming_job():
    from starlette.requests import Request
    from app import folders, items, marks, pipelinegrants
    for m in (folders, items, marks, pipelinegrants):
        m.init()
    from app.main import tpl
    req = Request({"type": "http", "path": "/w/p/sparkjobs/new", "query_string": b"mode=streaming", "headers": [], "scheme": "https",
                   "server": ("poldrix", 443), "method": "GET"})
    h = tpl.get_template("sparkjob_edit.html").render(request=req, user=None, nav_workspaces=[], ws={"project-id": "p", "project-name": "W"}, p=None,
                                                      v={"name": "", "script": "s.py", "lakehouse": "sales", "args": [], "conf": {}, "retries": "0", "timeout": "0",
                                                         "schedule": "", "mode": "streaming", "eventstreams": ["orders"], "max_failures": "5", "failure_window": "30"},
                                                      scripts=["s.py"], endpoints=["sales"], error="")
    assert 'value="streaming" checked' in h and ">orders</textarea>" in h and 'class="sj-batch" hidden' in h
    p = {"id": 9, "name": "Orders stream", "schedule": None, "project_id": "p", "settings": {"spark_job": True},
         "steps": [{"kind": "script", "name": "job", "script": "s.py", "lakehouse": "sales", "parameters": "{}"}]}
    stream = {"state": "running", "words": "running", "running": True, "run_id": "r" * 36, "running_since": 1795948598.0, "restarts": 1234,
              "last_error": "query orders: boom", "last_error_at": 1795948500.0, "next_try": None, "warning": "",
              "queries": [{"name": "orders", "batch": 12.0, "rows": 1234567.0, "rows_per_second": 41.5, "at": "2026-11-29T10:00:00Z"}],
              "cfg": {"max_failures": 5, "failure_window": 30, "eventstreams": ["orders"]}}
    ctx = dict(user=None, nav_workspaces=[], ws={"project-id": "p", "project-name": "W"}, p=p, can_write=True, enabled=True, runs=[], handled={},
               stream=stream, request=type("R", (), {"url": type("U", (), {"path": "/"})(), "query_params": {}})())
    h = tpl.env.get_template("pipeline.html").render(**ctx)
    assert "/sparkjobs/9/stop" in h and 'action="/w/p/pipelines/9/run"' not in h and "restarted 1,234 times" in h and "1,234,567" in h and "query orders: boom" in h
    assert "Reads orders with a Kafka key of its own" in h
    h = tpl.env.get_template("pipeline.html").render(**{**ctx, "stream": {**stream, "running": False, "state": "stopped", "words": "stopped", "queries": []}})
    assert "/sparkjobs/9/start" in h


def test_mlflow_defaults_to_the_notebooks_own_workspace(monkeypatch):
    """A notebook that moves between stages leaves workspace= out: it tracks to its own workspace (Fabric's default), even
    when its reader sees several (naming its production workspace would fail in a dev stage that can't reach it)."""
    import sys, types
    src = (NB / "poldrix.py").read_text()
    fns = [n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name == "mlflow"]
    fake = types.SimpleNamespace(set_tracking_uri=lambda u: None, set_experiment=lambda e: None)
    monkeypatch.setitem(sys.modules, "mlflow", fake)
    wss = [{"id": "dev", "name": "Sales [dev]"}, {"id": "prod", "name": "Sales"}]
    here = {"v": {"id": "dev", "name": "Sales [dev]"}}
    ns = {"os": __import__("os"), "threading": __import__("threading"), "_mlflow_refresher": object(), "STUDIO_URL": "x",
          "token": lambda: "t", "_get": lambda url: wss, "current_workspace": lambda: here["v"], "_mlflow_compat": lambda m: None}
    exec(compile(ast.Module(body=fns, type_ignores=[]), "poldrix", "exec"), ns)
    monkeypatch.setenv("MLFLOW_WORKSPACE", "")
    ns["mlflow"]("forecast")
    assert __import__("os").environ["MLFLOW_WORKSPACE"] == "ws-dev"
    ns["mlflow"]("forecast", workspace="Sales")
    assert __import__("os").environ["MLFLOW_WORKSPACE"] == "ws-prod"
    here["v"] = None
    with pytest.raises(LookupError, match="pass workspace="):
        ns["mlflow"]("forecast")

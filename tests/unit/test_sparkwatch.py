"""Spark's JVM stopped under a notebook (images/notebook/poldrix_sparkwatch.py): noticed, explained, and the next use starts anew."""
import importlib
import subprocess
import sys
import types

import pytest
from support import repo_path

G = 2**30


@pytest.fixture
def watch(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(repo_path("images/notebook")))
    monkeypatch.setenv("POLDRIX_SHARED_SPARK_DIR", str(tmp_path / "shared"))
    monkeypatch.delenv("POLDRIX_RUN_ID", raising=False)
    css = importlib.reload(importlib.import_module("poldrix_shared_spark"))
    monkeypatch.setattr(css, "CGROUP", str(tmp_path))
    (tmp_path / "memory.max").write_text(str(2 * G))
    (tmp_path / "memory.events").write_text("oom 0\noom_kill 0\n")
    fake = types.SimpleNamespace(_shared_state=[None], stopped=[], _Placeholder=lambda n: f"<{n}>")
    fake._stop_local_spark = lambda: fake.stopped.append(1)
    monkeypatch.setitem(sys.modules, "poldrix", fake)
    w = importlib.reload(importlib.import_module("poldrix_sparkwatch"))
    w.fake, w.events = fake, tmp_path / "memory.events"
    return w


def jvm(monkeypatch, *cmd):
    p = subprocess.Popen(cmd)
    ctx = types.SimpleNamespace(SparkContext=types.SimpleNamespace(_gateway=types.SimpleNamespace(proc=p)))
    monkeypatch.setitem(sys.modules, "pyspark.context", ctx)
    return p


class Shell:
    def __init__(self, ns):
        self.user_ns, self.hooks = ns, {}
        self.events = types.SimpleNamespace(register=self.hooks.__setitem__)


def test_a_killed_jvm_is_explained_once_and_spark_starts_anew(watch, monkeypatch, capsys):
    p = jvm(monkeypatch, "sleep", "30")
    session = type("SparkSession", (), {})()
    ip = Shell({"spark": session, "rows": 3})
    watch.register(ip)
    ip.hooks["pre_run_cell"]()
    assert watch.gone() == "" and capsys.readouterr().err == ""                  # running: nothing said
    p.kill()
    watch.events.write_text("oom 1\noom_kill 1\n")
    err = type("Py4JNetworkError", (Exception,), {})()
    ip.hooks["post_run_cell"](types.SimpleNamespace(error_in_exec=err))
    said = capsys.readouterr().err
    assert "Spark ran out of memory (this server has 2.0 GB)" in said and "starts a new session" in said and "Run as a job" in said
    assert ip.user_ns == {"spark": "<spark>", "rows": 3} and watch.fake.stopped == [1]


def test_stopped_without_a_memory_shortage_is_not_called_one(watch, monkeypatch):
    jvm(monkeypatch, "true").wait()
    assert watch.gone() == "own"
    said = watch.let_go("own")
    assert said.startswith("Spark has stopped.") and "memory" not in said


def test_the_shared_session_gone_or_started_over(watch):
    watch.fake._shared_state[0] = {"pid": 2**22 + 99}
    assert watch.gone() == "shared"
    assert "your notebooks share has stopped" in watch.let_go("shared") and watch.fake._shared_state == [None] and watch.gone() == ""


def test_a_stopped_process_not_collected_yet_is_not_alive(watch):
    import poldrix_shared_spark as css
    p = subprocess.Popen(["sleep", "30"])
    assert css._alive(p.pid)
    p.kill()
    for _ in range(100):
        if not css._alive(p.pid):
            break
        import time
        time.sleep(0.02)
    assert not css._alive(p.pid)
    p.wait()


def test_a_session_that_likely_wont_fit_is_warned_about(watch):
    assert watch.tight("1024m", int(0.3 * G), 2 * G, []) == "" and watch.tight("1024m", None, None, []) == ""
    said = watch.tight("1024m", int(1.4 * G), 2 * G, [{"rss": G}])
    assert "0.6 GB of 2.0 GB is free" in said and "1 other Spark session in this server uses 1.0 GB" in said


def test_sparks_own_full_heap_counts_as_out_of_memory(watch, monkeypatch):
    jvm(monkeypatch, "sh", "-c", "exit 52").wait()
    assert "ran out of memory" in watch.let_go(watch.gone())


def test_a_shared_server_that_is_gone_is_not_asked_for_minutes(watch, monkeypatch):
    import poldrix_shared_spark as css
    policy = types.SimpleNamespace(can_retry=lambda e: e == "unavailable")
    now = [{"pid": 7}]
    monkeypatch.setattr(css, "state", lambda: now[0])
    watch.stop_asking_when_gone(types.SimpleNamespace(_retry_policies=[policy]), {"pid": 7})
    assert policy.can_retry("unavailable") and not policy.can_retry("other")
    now[0] = None
    assert not policy.can_retry("unavailable")


def test_the_old_servers_client_is_forgotten(watch, monkeypatch):
    cls = type("SparkSession", (), {"_default_session": "old", "_active_session": types.SimpleNamespace(session="old")})
    monkeypatch.setitem(sys.modules, "pyspark.sql.connect.session", types.SimpleNamespace(SparkSession=cls))
    watch.forget_client()
    assert cls._default_session is None and cls._active_session.session is None

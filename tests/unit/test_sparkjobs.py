"""Spark job definitions: a script step run with Spark (arguments, Spark settings, its lakehouse), kept as a pipeline item."""
import asyncio
import json
import sys
from types import SimpleNamespace

import pytest

from app import db, pipelines as pl
from app.services import ApiError
from support import repo_path


@pytest.fixture
def ws(monkeypatch):
    from app import alerts, lakefiles, mailer, subs, triggers, variables
    db.init(); pl.init(); variables.init(); triggers.init(); mailer.init(); alerts.init(); subs.init()
    monkeypatch.setattr(lakefiles, "project_of", lambda lh: "p" if lh == "sales" else "other" if lh == "theirs" else None)
    return "p"


def test_arguments_and_settings_are_checked():
    assert json.loads(pl.spark_job_json({"args": ["--day", 5], "conf": {"spark.sql.shuffle.partitions": 8}})) == \
        {"args": ["--day", "5"], "conf": {"spark.sql.shuffle.partitions": "8"}}
    assert json.loads(pl.spark_job_json("")) == {"args": [], "conf": {}}
    for bad, says in [({"conf": {"hadoop.x": "1"}}, "start with spark"), ({"args": "x"}, "100 arguments"), ({"other": 1}, "nothing else"),
                      ("{nope", "JSON"), ({"args": ["x"] * 101}, "100 arguments"), ({"conf": {"spark.a": "x" * 1001}}, "too long")]:
        with pytest.raises(ApiError, match=says):
            pl.spark_job_json(bad)


def test_a_spark_job_is_a_pipeline_item(ws):
    step = {"kind": "script", "name": "job", "script": "agg.py", "lakehouse": "sales", "parameters": {"args": ["a"], "conf": {}}}
    U = SimpleNamespace(username="ann")
    pid = pl.create("p", "Aggregates", [dict(step)], "", U, {"spark_job": True})
    p = pl.get("p", pid)
    assert pl.is_spark_job(p) and json.loads(p["steps"][0]["parameters"]) == {"args": ["a"], "conf": {}}
    assert pl.launch_steps(p["steps"])[0]["lakehouse"] == "sales"                      # (the run gets it)
    with pytest.raises(ApiError, match="isn't one of this workspace's lakehouses"):
        pl.create("p", "Theirs", [{**step, "lakehouse": "theirs"}], "", U, {"spark_job": True})
    pl.update("p", pid, "Aggregates", p["steps"] + [{"kind": "wait", "value": "1", "name": "w"}], "", None)
    assert not pl.is_spark_job(pl.get("p", pid))                                       # more steps: a plain pipeline now
    pl.delete("p", pid)
    plain = pl.create("p", "Plain script", [{"kind": "script", "script": "x.py"}], "", U, {"spark_job": True})
    assert not pl.is_spark_job(pl.get("p", plain))                                     # (no lakehouse: not a Spark job)
    pl.delete("p", plain)


def test_the_runner_gives_the_file_spark_and_its_arguments(tmp_path, monkeypatch):
    root = repo_path("images/notebook")
    monkeypatch.syspath_prepend(str(root))
    seen = {}

    class Spark:
        def stop(self):
            seen["stopped"] = True

    class LH:
        def spark(self, app_name, conf):
            seen.update(app=app_name, conf=conf)
            return Spark()
    monkeypatch.setitem(sys.modules, "poldrix", SimpleNamespace(lakehouse=lambda name: seen.update(lh=name) or LH()))
    main = tmp_path / "job.py"
    main.write_text("import sys\nRESULT = (sys.argv[1:], type(spark).__name__, lh is not None)\nopen(sys.argv[2], 'w').write(repr(RESULT))\n")
    out = tmp_path / "out.txt"
    cfg = tmp_path / "spark-job.json"
    cfg.write_text(json.dumps({"lakehouse": "sales", "main": "job.py", "path": str(main), "app": "job", "args": ["--out", str(out)],
                               "conf": {"spark.sql.shuffle.partitions": "4"}}))
    import importlib
    runner = importlib.import_module("poldrix_sparkjob")
    runner.main(str(cfg))
    assert out.read_text() == repr((["--out", str(out)], "Spark", True))
    assert seen == {"lh": "sales", "app": "job", "conf": {"spark.sql.shuffle.partitions": "4"}, "stopped": True}
    main.write_text("raise SystemExit(3)\n")
    seen.clear()
    with pytest.raises(SystemExit):
        runner.main(str(cfg))
    assert seen.get("stopped")                                                          # stopped also when the file fails


def test_the_editor_renders(ws):
    from starlette.requests import Request
    from app.main import tpl
    req = Request({"type": "http", "path": "/w/p/sparkjobs/new", "query_string": b"", "headers": [], "scheme": "https", "server": ("poldrix", 443), "method": "GET"})
    h = tpl.get_template("sparkjob_edit.html").render(request=req, user=None, nav_workspaces=[], ws={"project-id": "p", "project-name": "W"}, p=None,
                                                      v={"name": "", "script": "agg.py", "lakehouse": "sales", "args": ["--day"], "conf": {"spark.a": "1"},
                                                         "retries": "1", "timeout": "0", "schedule": ""},
                                                      scripts=["agg.py"], endpoints=["sales"], error="")
    assert "Create Spark job" in h and "spark.a = 1" in h and "--day" in h


def test_platform_settings_and_plain_scripts():
    for k in ("spark.sql.catalog.sales.token", "spark.hadoop.fs.s3a.bucket.lakehouse.access.key", "spark.sql.extensions", "spark.ui.enabled"):
        with pytest.raises(ApiError, match="set by the platform"):
            pl.spark_job_json({"conf": {k: "x"}})
    assert json.loads(pl.spark_job_json({"conf": {"spark.driver.memory": "2g"}}))["conf"] == {"spark.driver.memory": "2g"}
    s = {"kind": "script", "script": "x.py", "parameters": '{"anything": 1}'}
    pl._normalize(s, "Step 1")
    assert "parameters" not in s                                   # a plain script step: no arguments to keep


def test_the_form_reads_settings_and_arguments():
    from app.main import _spark_form_values

    class F(dict):
        def get(self, k, d=None):
            return super().get(k, d)
    v = _spark_form_values(F(name=" Job ", script="a.py", lakehouse="sales", args="--day\n\n2026-11-01\n",
                             conf="# tuning\nspark.sql.shuffle.partitions = 8\nspark.x = a=b\n", retries="2", timeout="", schedule=""))
    assert v["args"] == ["--day", "2026-11-01"] and v["conf"] == {"spark.sql.shuffle.partitions": "8", "spark.x": "a=b"} and v["name"] == "Job"
    with pytest.raises(ApiError, match="name = value"):
        _spark_form_values(F(conf="spark.sql.shuffle.partitions 8"))


def test_the_runner_says_where_it_failed(tmp_path, monkeypatch, capsys):
    root = repo_path("images/notebook")
    monkeypatch.syspath_prepend(str(root))

    class LH:
        def spark(self, app_name, conf):
            return SimpleNamespace(stop=lambda: None)
    monkeypatch.setitem(sys.modules, "poldrix", SimpleNamespace(lakehouse=lambda name: LH()))
    main = tmp_path / "agg.py"
    main.write_text("x = 1\nraise ValueError('no such column: amont\\nmore lines')\n")
    cfg = tmp_path / "c.json"
    cfg.write_text(json.dumps({"lakehouse": "sales", "main": "agg.py", "path": str(main), "args": [], "conf": {}}))
    import importlib
    with pytest.raises(SystemExit) as e:
        importlib.import_module("poldrix_sparkjob").main(str(cfg))
    assert e.value.code == 1
    assert capsys.readouterr().err.strip().splitlines()[-1] == "The Spark job failed (at agg.py line 2): ValueError: no such column: amont"

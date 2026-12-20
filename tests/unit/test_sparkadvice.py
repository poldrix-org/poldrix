"""The Spark advisor and run series: measures from Spark's status API and rule-based hints
(images/notebook/poldrix_advisor.py), kept per run by Studio (sparkadvice.py) and lined up over time."""
import ast
import importlib
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from app import db, sparkadvice as sa
from support import repo_path

NB = repo_path("images/notebook")
PIPES = repo_path("images/pipelines/poldrix_pipelines")
MB = 2**20


@pytest.fixture
def adv(monkeypatch):
    monkeypatch.syspath_prepend(str(NB))
    return importlib.import_module("poldrix_advisor")


def stage(i, name="save at x", tasks=12, **k):
    base = {"stageId": i, "attemptId": 0, "status": "COMPLETE", "name": name, "numTasks": tasks, "executorRunTime": 1000, "inputBytes": 0,
            "inputRecords": 0, "outputBytes": 0, "outputRecords": 0, "shuffleReadBytes": 0, "shuffleWriteBytes": 0, "diskBytesSpilled": 0,
            "memoryBytesSpilled": 0, "resultSize": 0}
    return {**base, **k}


def api(jobs, stages, sql=(), summaries=None):
    """Spark's status API as seen in Spark 4.1.2 (paths and field names checked against a live driver)."""
    def get(path):
        if path == "/jobs":
            return jobs
        if path == "/stages":
            return stages
        if path.startswith("/sql"):
            return list(sql)
        if "/taskSummary" in path:
            sid = int(path.split("/")[2])
            return (summaries or {}).get(sid) or {"executorRunTime": [10.0, 20.0]}
        raise AssertionError(path)
    return get


def test_sizes_and_counts_as_spark_shows_them(adv):
    assert adv.size_of("2.1 MiB") == int(2.1 * MB) and adv.size_of("total (min, med, max (stageId: taskId))\n9.2 MiB (781.2 KiB, 1.0 MiB)") == int(9.2 * MB)
    assert adv.size_of("1416432") == 1416432 and adv.size_of("1,203.5 KiB") == int(1203.5 * 1024) and adv.size_of("") is None
    assert adv.count_of("400,000") == 400000 and adv.count_of("x") is None
    assert adv.human(0) == "0 B" and adv.human(1536) == "1.5 KB" and adv.human(3 * 2**30) == "3.0 GB"


def test_a_cell_is_measured_from_its_own_jobs(adv):
    jobs = [{"jobId": 0, "stageIds": [0, 1], "status": "SUCCEEDED", "submissionTime": "t0"}, {"jobId": 1, "stageIds": [2], "status": "SUCCEEDED"}]
    stages = [stage(0, inputBytes=10 * MB, inputRecords=1000), stage(1, outputBytes=2 * MB, outputRecords=500, shuffleReadBytes=3 * MB),
              stage(1, attemptId=1, outputBytes=4 * MB, outputRecords=500), stage(2, inputRecords=99)]
    sql = [{"id": 1, "successJobIds": [0], "nodes": [
        {"nodeId": 0, "nodeName": "Execute InsertIntoHadoopFsRelationCommand", "metrics": [{"name": "number of written files", "value": "40"},
                                                                                        {"name": "written output", "value": "2.1 MiB"},
                                                                                        {"name": "number of output rows", "value": "400,000"}]}], "edges": []},
           {"id": 2, "successJobIds": [1], "nodes": [{"nodeId": 0, "nodeName": "AppendData", "metrics": [{"name": "number of added data files", "value": "30"}]}], "edges": []}]
    m = adv.measure(None, {0}, get=api(jobs, stages, sql), shuffle_partitions=200)
    assert m["jobs"] == 1 and m["read_rows"] == 1000 and m["read_bytes"] == 10 * MB and m["written_bytes"] == 4 * MB    # (the stage's last attempt)
    assert m["writes"] == [{"files": 40, "bytes": int(2.1 * MB), "rows": 400000, "node": "Execute InsertIntoHadoopFsRelationCommand"}]
    assert adv.summary(m) == "read 1,000 rows (10.0 MB), wrote 500 rows (4.0 MB)" and adv.summary({"read_rows": 3}) == "read 3 rows"
    assert adv.measure(None, {7}, get=api(jobs, stages)) == {}
    assert adv.measure(None, None, get=api(jobs, stages, sql))["jobs"] == 2


def test_the_rules(adv):
    # (the numbers of a probe on Spark 4.1.2: 80 % of the rows on one key, a 31 KB side of a sort-merge join, 40 small parquet files,
    #  a sort spilling 638 MB, toPandas of 2,000,000 rows bringing 26 MB)
    jobs = [{"jobId": 0, "stageIds": [0, 1, 2, 3, 4], "status": "SUCCEEDED"}]
    stages = [stage(0, name="toPandas at nb:9", resultSize=150 * MB), stage(1, tasks=200, shuffleReadBytes=2407012, executorRunTime=90_000),
              stage(2, tasks=2, diskBytesSpilled=668656237, shuffleReadBytes=3 * 2**30), stage(3, tasks=40, outputBytes=2155383)]
    sql = [{"id": 2, "successJobIds": [0], "edges": [{"fromId": 1, "toId": 0}, {"fromId": 2, "toId": 0}, {"fromId": 3, "toId": 1}, {"fromId": 4, "toId": 2},
                                                     {"fromId": 5, "toId": 9}],
            "nodes": [{"nodeId": 0, "nodeName": "SortMergeJoin", "metrics": [{"name": "number of output rows", "value": "400,000"}]},
                      {"nodeId": 1, "nodeName": "Sort", "metrics": []}, {"nodeId": 2, "nodeName": "Sort", "metrics": []},
                      {"nodeId": 3, "nodeName": "Exchange", "metrics": [{"name": "data size", "value": "total (min, med, max (stageId: taskId))\n31.3 KiB (2.6 KiB, 2.6 KiB)"}]},
                      {"nodeId": 4, "nodeName": "Exchange", "metrics": [{"name": "data size", "value": "total (min, med, max (stageId: taskId))\n9.2 MiB (781.2 KiB, 1 MiB)"}]},
                      {"nodeId": 5, "nodeName": "Execute InsertIntoHadoopFsRelationCommand", "metrics": [{"name": "number of written files", "value": "40"},
                                                                                                        {"name": "written output", "value": "2.1 MiB"}]}]}]
    m = adv.measure(None, None, get=api(jobs, stages, sql, {1: {"executorRunTime": [55.0, 30_383.0], "shuffleReadMetrics": {"readBytes": [3513.0, 1631625.0]}}}),
                    shuffle_partitions=200)
    got = {h["rule"]: h["text"] for h in adv.hints(m)}
    assert set(got) == {"skew", "spill", "small_files", "collect", "partitions", "broadcast"}
    assert "slowest task took 30.4 s, the middle one 0.1 s" in got["skew"] and "Spilled 637.7 MB" in got["spill"]
    assert "Wrote 40 files of 53.8 KB on average" in got["small_files"] and "brought 150.0 MB into Python" in got["collect"]
    assert "200 tasks" in got["partitions"] and "now 200" in got["partitions"] and "31.3 KB side next to a 9.2 MB one" in got["broadcast"]
    quiet = adv.measure(None, None, get=api(jobs, [stage(0, tasks=8, shuffleReadBytes=64 * MB)]))
    assert adv.hints(quiet) == [] and adv.hints({}) == []                          # (nothing stands out: nothing said)
    big = adv.measure(None, None, get=api(jobs, [stage(0, tasks=4, shuffleReadBytes=4 * 2**30)]))
    assert "in only 4 tasks" in adv.hints(big)[0]["text"]


def test_the_advice_file_and_what_studio_keeps(adv, tmp_path):
    db.init(); sa.init()
    db.x("delete from spark_advice")
    f = tmp_path / "advice.jsonl"
    m = {"jobs": 2, "read_rows": 10, "written_rows": 5, "spill_bytes": 100 * MB, "stage_list": [{"id": 1, "name": "s", "tasks": 2, "shuffle_read": 0}], "writes": [], "joins": []}
    adv.write(str(f), m, "cell 3")
    adv.write(str(f), {}, "cell 4")                                                  # (nothing measured: no line)
    lines = [json.loads(l) for l in f.read_text().splitlines()]
    assert len(lines) == 1 and "stage_list" not in lines[0]["measure"] and lines[0]["hints"][0]["rule"] == "spill"
    owner = {"pipeline_id": 7, "project_id": "p"}
    assert sa.save("run-1", owner, "nb", lines + [{"label": "evil", "measure": {"read_rows": "x", "other": 5}, "hints": [{"rule": "nope", "text": "x"}]}, "junk"]) == 1
    got = sa.for_run("run-1")
    assert got["totals"] == {"jobs": 2, "read_rows": 10, "written_rows": 5, "spill_bytes": 100 * MB}
    assert got["hints"][0]["where"] == "nb · cell 3" and got["hints"][0]["rule"] == "spill" and sa.for_run("run-2") is None


def test_the_run_series_marks_the_unusual(adv):
    db.init(); sa.init()
    db.x("delete from spark_advice")
    owner = {"pipeline_id": 7, "project_id": "p"}
    runs = []
    for i, (secs, read, wrote) in enumerate([(60, 100, 50), (62, 110, 52), (58, 90, 48), (200, 400, 10), (61, 100, 50)]):
        runs.append({"id": f"r{i}", "status": "SUCCESS", "start": 1000.0 + i * 3600, "end": 1000.0 + i * 3600 + secs, "trigger": "schedule"})
        sa.save(f"r{i}", owner, "job", [{"label": "x", "measure": {"read_bytes": read, "read_rows": read, "written_rows": wrote}, "hints": []}])
    runs.append({"id": "r9", "status": "STARTED", "start": 99999.0, "end": None, "trigger": "manual"})
    s = sa.series(list(reversed(runs)))
    assert [r["id"] for r in s["runs"]] == ["r0", "r1", "r2", "r3", "r4", "r9"] and s["median"]["seconds"] == 61 and s["finished"] == 5
    odd = s["runs"][3]
    assert odd["outliers"] == ["took 3.3× the usual time", "read 4.0× the usual", "wrote under half the usual rows"]
    assert all(not r["outliers"] for r in s["runs"] if r["id"] != "r3") and s["runs"][-1]["seconds"] is None and not s["runs"][-1]["measured"]
    assert sa.series(runs[:2])["runs"][0]["outliers"] == []                            # (too few runs to say what's usual)


def test_runs_turn_the_ui_on_on_the_loopback_only(monkeypatch):
    src = (NB / "poldrix.py").read_text()
    fn = [n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name == "_spark_ui"]
    ns = {"os": __import__("os")}
    exec(compile(ast.Module(body=fn, type_ignores=[]), "poldrix", "exec"), ns)

    class B:
        def __init__(self):
            self.c = {}

        def config(self, k, v):
            self.c[k] = v
            return self
    monkeypatch.delenv("JUPYTERHUB_SERVICE_PREFIX", raising=False)
    monkeypatch.delenv("POLDRIX_ADVICE_FILE", raising=False)
    monkeypatch.delenv("SPARK_LOCAL_IP", raising=False)
    monkeypatch.setenv("POLDRIX_RUN_ID", "r1")
    assert ns["_spark_ui"](B()).c == {"spark.ui.enabled": "false"}
    monkeypatch.setenv("POLDRIX_ADVICE_FILE", "/tmp/x")
    assert ns["_spark_ui"](B()).c["spark.ui.enabled"] == "true" and __import__("os").environ["SPARK_LOCAL_IP"] == "127.0.0.1"


def test_a_job_writes_its_advice_and_the_run_hands_it_on(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(NB))
    seen = {}
    monkeypatch.setitem(sys.modules, "poldrix_advisor", SimpleNamespace(measure=lambda sc: {"jobs": 1}, write=lambda p, m, l: seen.update(p=p, m=m, l=l)))

    class Spark:
        sparkContext = "sc"

        def stop(self):
            pass
    monkeypatch.setitem(sys.modules, "poldrix", SimpleNamespace(lakehouse=lambda n: SimpleNamespace(spark=lambda app_name, conf: Spark())))
    runner = importlib.reload(importlib.import_module("poldrix_sparkjob"))
    main = tmp_path / "job.py"
    main.write_text("x = 1\n")
    cfg = tmp_path / "spark-job.json"
    cfg.write_text(json.dumps({"lakehouse": "sales", "main": "job.py", "path": str(main), "args": [], "conf": {}, "advice_file": str(tmp_path / "a.jsonl")}))
    runner.main(str(cfg))
    assert seen == {"p": str(tmp_path / "a.jsonl"), "m": {"jobs": 1}, "l": "job.py"}
    src = (PIPES / "__init__.py").read_text()
    fn = [n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name == "_hand_advice"]
    posted = []
    ns = {"json": json, "os": __import__("os"), "STUDIO": "https://s/api/v1", "_CONNECTION_KEY": "ck", "requests": __import__("requests"),
          "_read_regular": lambda p, limit=0: Path(p).read_bytes() if Path(p).exists() else None, "_short": str,
          "_to_studio": lambda m, url, **kw: posted.append((url, kw["json"])) or SimpleNamespace(status_code=200)}
    exec(compile(ast.Module(body=fn, type_ignores=[]), "m", "exec"), ns)
    (tmp_path / "a.jsonl").write_text(json.dumps({"label": "cell 1", "measure": {"jobs": 1}, "hints": []}) + "\nnot json\n")
    ctx = SimpleNamespace(run_id="r1", log=SimpleNamespace(warning=print, info=print))
    ns["_hand_advice"](ctx, "step 1 (nb)", str(tmp_path / "a.jsonl"))
    assert posted == [("https://s/api/v1/pipelines/runs/r1/spark-advice", {"step": "step 1 (nb)", "lines": [{"label": "cell 1", "measure": {"jobs": 1}, "hints": []}]})]
    ns["_hand_advice"](ctx, "x", str(tmp_path / "none.jsonl"))
    assert len(posted) == 1


def test_the_hints_under_a_notebook_cell(monkeypatch, adv):
    prog = importlib.import_module("poldrix_progress")
    monkeypatch.setattr(adv, "for_cell", lambda sc, ids: ({"read_rows": 1200, "read_bytes": 0, "written_rows": 5, "written_bytes": 2048},
                                                         [{"rule": "spill", "text": "Spilled 1.0 GB to disk: <tasks>"}]))
    what, tips = prog._advice({1, 2})
    assert what == "read 1,200 rows, wrote 5 rows (2.0 KB)" and tips[0]["rule"] == "spill"
    out = prog._render({"jobs": [{"id": 1, "status": "SUCCEEDED", "done": 1500, "total": 1500, "active": 0}]}, 0, True, None, (what, tips))
    assert "1,500 tasks" in out["text/plain"] and "read 1,200 rows" in out["text/plain"] and "Spark advisor: Spilled 1.0 GB" in out["text/plain"]
    assert "&lt;tasks&gt;" in out["text/html"]


def test_the_run_page_and_the_series_page(adv):
    from app import folders, items, marks, triggers
    for m in (folders, items, marks, triggers):
        m.init()
    from app.main import tpl
    db.init(); sa.init()
    db.x("delete from spark_advice")
    owner = {"pipeline_id": 7, "project_id": "p"}
    sa.save("r1" * 18, owner, "step 1/1 (nb)", [{"label": "cell 2", "measure": {"jobs": 3, "read_rows": 1234567, "read_bytes": 5 * MB, "written_rows": 10},
                                                 "hints": [{"rule": "small_files", "text": "Wrote 80 files of 5.7 KB on average"}]}])
    ws = {"project-id": "p", "project-name": "W"}
    p = {"id": 7, "name": "Nightly", "schedule": None, "steps": [{"kind": "notebook", "notebook": "a.ipynb"}], "settings": {}}
    req = type("R", (), {"url": type("U", (), {"path": "/"})(), "query_params": {}})()
    h = tpl.env.get_template("_run_state.html").render(user=None, ws=ws, p=p, run_id="r1" * 18, status="SUCCESS", events=[], info={"params": {}}, outputs=[],
                                                       states=[], setup=[], can_write=True, request=req, advice=sa.for_run("r1" * 18))
    assert "Spark advisor" in h and "1,234,567 rows" in h and "step 1/1 (nb) · cell 2" in h and "Wrote 80 files" in h
    runs = [{"id": f"run{i:032d}", "status": "SUCCESS", "start": 1795900000.0 + i * 3600, "end": 1795900000.0 + i * 3600 + (300 if i == 3 else 60), "trigger": "schedule"}
            for i in range(5)]
    h = tpl.env.get_template("pipeline_series.html").render(user=None, nav_workspaces=[], ws=ws, p=p, s=sa.series(runs), request=req)
    assert h.count("<title>20") == 5 and "took 5.0× the usual time" in h and 'class="outlier"' in h and "Run series" in h


def test_mcp_run_series_and_get_run(monkeypatch):
    import asyncio
    from app import mcp_server as m, pipelines as pl
    db.init(); sa.init(); pl.init()
    db.x("delete from spark_advice")
    async def ws(name):
        return {"project-id": "p", "project-name": "W"}
    monkeypatch.setattr(m, "_ws", ws)
    monkeypatch.setattr(m, "_pipeline_by", lambda pid, x: {"id": 7, "name": "Nightly"})
    async def runs(pid, limit=20):
        return [{"id": "a" * 36, "status": "SUCCESS", "start": 10.0, "end": 70.0, "trigger": "schedule"}]
    monkeypatch.setattr(pl, "runs", runs)
    sa.save("a" * 36, {"pipeline_id": 7, "project_id": "p"}, "job", [{"label": "s.py", "measure": {"written_rows": 9}, "hints": []}])
    out = asyncio.run(m.run_series.__wrapped__("W", pipeline="Nightly")) if hasattr(m.run_series, "__wrapped__") else asyncio.run(m.run_series("W", pipeline="Nightly"))
    assert out["of"] == "Nightly" and out["runs"][0]["seconds"] == 60 and out["runs"][0]["written_rows"] == 9
    src = Path(m.__file__).read_text()
    assert 'out["spark"] = {"totals"' in src

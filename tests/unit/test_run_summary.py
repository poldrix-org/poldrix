"""What a run page says first: what the copies brought in, and a failed notebook's error in its parts."""
import json

from app import db, pipelines as pl, runs

STEPS = [{"kind": "copy", "name": "a", "connection": "erp", "lakehouse": "lh", "target": "bronze.a"},
         {"kind": "copy", "name": "b", "connection": "erp", "lakehouse": "lh", "target": "bronze.b"}, {"kind": "notebook", "name": "nb"}]
line = lambda m, level="INFO": {"message": m, "level": level}                                                 # noqa: E731


def test_nothing_new_is_said_in_words():
    got = pl.moved(STEPS, [line("step 1/3 (copy): 1200 rows -> lh.bronze.a (upsert on id: 0 changed or new, 1200 already up to date)"),
                           line("step 2/3 (copy): the source has no rows; nothing to update")])
    assert [(t["step"], t["into"], t["rows"], t["changed"]) for t in got] == [(1, "bronze.a", 1200, 0), (2, "bronze.b", 0, 0)]
    assert pl.moved_words(got) == {"what": "Nothing new arrived", "where": "in 2 tables from erp"}


def test_a_whole_copy_isnt_counted_as_new():
    got = pl.moved(STEPS, [line("step 1/3 (copy): 5 rows -> lh.bronze.a (append)"), line("step 2/3 (copy): 9 rows -> lh.bronze.b (overwrite)")])
    assert [t["changed"] for t in got] == [5, None]
    assert pl.moved_words(got) == {"what": "5 new or changed rows", "where": "in 1 table, 1 table copied whole from erp"}
    assert pl.moved_words(got[1:])["what"] == "9 rows copied"


def test_only_the_runners_own_lines_count():
    assert pl.moved(STEPS, [line("step 3/3 (notebook) step 1/3 (copy): 5 rows -> lh.bronze.a (append)"), line("5 rows -> lh.bronze.a (append)")]) == []


def test_kept_with_the_run():
    runs.init()
    db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created) values ('rm1', 1, 'p', 'SUCCESS', '{}', 1)")
    db.x("insert into run_nonces (nonce, run_id, steps, created_at) values ('nm1', 'rm1', ?, 1)", json.dumps(STEPS))
    runs.add_log("rm1", [line("step 1/3 (copy): 5 rows -> lh.bronze.a (append)")])
    runs._keep_moved("rm1")
    db.x("delete from run_logs where run_id='rm1'")
    assert runs.moved(runs.get("rm1"))[0]["changed"] == 5 and runs.moved({}) == []


ERROR = "HTTPError: 404 Client Error (cell 2, line 8: rr.raise_for_status())"


def test_a_cells_error_in_its_parts():
    events = [line(f"step 1/1 (notebook): try {n} of 3 failed (step 1/1 (notebook): {ERROR}); trying again in 30 s", "WARNING") for n in (1, 2)]
    events += [line(f"step 1/1 (notebook): {ERROR}", "ERROR"), line("step 1/1 (notebook): state failed"), line(f"error: nb: {ERROR}", "ERROR")]
    st = pl.step_states([{"name": "nb"}], "FAILURE", events, [])[0]
    assert st["error"] == ERROR
    assert pl.error_parts(st) == {"type": "HTTPError", "message": "404 Client Error", "cell": "2", "line": "8", "code": "rr.raise_for_status()", "tries": 3, "same": True}
    st["lines"][0]["message"] = st["lines"][0]["message"].replace("404", "503")
    assert pl.error_parts(st)["same"] is False


def test_another_error_stays_as_it_is():
    assert pl.error_parts({"error": "no such table", "lines": []}) == {"type": "", "message": "no such table", "cell": None, "line": None, "code": "", "tries": 1, "same": False}
    assert pl.error_parts({"error": None}) is None


def test_the_runs_last_line_doesnt_replace_a_steps_error():
    """Of an error of several lines the run's summary has only the last: the step keeps the whole of it."""
    st = pl.step_states([{"name": "q"}], "FAILURE", [line("step 1/1 (sql): line 1:8: no column x\nin the SELECT", "ERROR"), line("error: in the SELECT", "ERROR")], [])
    assert st[0]["error"] == "line 1:8: no column x\nin the SELECT"

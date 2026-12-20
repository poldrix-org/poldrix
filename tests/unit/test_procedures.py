"""Stored procedures: saved queries with parameters, EXEC, and pipelines."""
import json

import pytest

from app import db, items as itm, pipelines as pl, procedures as pr
from app.auth import User
from app.services import ApiError

U = User(sid="s", sub="u", username="ann", name="Ann", token="t")
BODY = "DELETE FROM dbo.sales WHERE region = {{ region }} AND day < {{ since }};\nINSERT INTO dbo.log SELECT {{ region }}, {{ n }}"


@pytest.fixture
def proc():
    itm.init()
    db.x("delete from queries where project_id='P'")
    params = [{"name": "region", "type": "text"}, {"name": "since", "type": "date", "default": "2024-01-01"}, {"name": "n", "type": "integer", "default": "5"}]
    qid = itm.save_query("P", None, "Clean sales", "lakehouse:lh", BODY, U, params)
    return itm.get_query("P", qid)


def test_values_are_literals_of_their_type(proc):
    assert [p["name"] for p in pr.params_of(proc)] == ["region", "since", "n"]
    sql = pr.render(proc, {"region": "it's north"})
    assert "region = 'it''s north' AND day < DATE '2024-01-01'" in sql and "SELECT 'it''s north', 5" in sql
    for v, why in (({"region": "x", "n": "5; DROP TABLE t"}, "whole number"), ({"region": "x", "since": "soon"}, "a date"), ({}, "Give a value for region")):
        with pytest.raises(ApiError, match=why):
            pr.render(proc, v)
    assert pr.literal("number", "12.50") == "DECIMAL '12.50'" and pr.literal("number", "7") == "7" and pr.literal("boolean", "yes") == "true"


def test_exec(proc):
    out = pr.expand("P", "SELECT 1; EXEC clean_sales('south', since => DATE '2023-05-01')", "lh")
    parts = out.split(";\n")
    assert parts[0] == "SELECT 1" and "region = 'south' AND day < DATE '2023-05-01'" in parts[1] and parts[2].endswith("'south', 5")
    assert "'x'" in pr.expand("P", "EXEC \"Clean sales\" @region = 'x', @n = 7", "lh") and ", 7" in pr.expand("P", "exec clean_sales 'x', '2024-02-02', 7", "lh")
    for sql, why in (("EXEC nope(1)", "no saved query"), ("EXEC clean_sales('a', '2024-01-01', 1, 2)", "takes 3 values"), ("EXEC clean_sales(@bad = 1)", "no parameter bad"),
                     ("EXEC clean_sales(region)", "takes values")):
        with pytest.raises(ApiError, match=why):
            pr.expand("P", sql, "lh")
    with pytest.raises(ApiError, match="runs on lakehouse lh"):
        pr.expand("P", "EXEC clean_sales('a')", "other")
    with pytest.raises(ApiError, match="not \\{\\{"):
        pr.expand("P", "EXEC clean_sales({{ item }})", "lh")


def test_in_a_pipeline(proc):
    steps = [{"kind": "foreach", "items": "['a']", "inner": json.dumps([{"kind": "sql", "lakehouse": "lh", "sql": "EXEC clean_sales({{ item }}, n => {{ index }})"}])}]
    sql = json.loads(pr.in_steps("P", steps)[0]["inner"])[0]["sql"]
    assert "region = {{ (item) | string | sql }}" in sql and "{{ (index) | int }}" in sql
    assert "DATE '2024-01-01'" in sql
    from app import pipeline_templates as pt
    assert "region = 'n''o'" in pt.render(sql, {"item": "n'o", "index": 3}) and pt.render(sql, {"item": "a", "index": "3"}).endswith("'a', 3")


def test_what_a_procedure_may_say(proc):
    for sql, why in (("SELECT {{ x | upper }}", "written"), ("SELECT {% if 1 %}1{% endif %}", "written"), ("SELECT {{ x }}; EXEC clean_sales('a')", "can't EXEC")):
        with pytest.raises(ApiError, match=why):
            itm.save_query("P", None, "Bad", "lakehouse:lh", sql, U)
    with pytest.raises(ApiError, match="whole number"):
        itm.save_query("P", proc["id"], "Clean sales", "lakehouse:lh", BODY, U, [{"name": "n", "type": "integer", "default": "many"}])
    itm.save_query("P", proc["id"], "Clean sales", "lakehouse:lh", BODY + " -- tidy", U)                 # (no parameters given: kept)
    assert pr.params_of(itm.get_query("P", proc["id"]))[2] == {"name": "n", "type": "integer", "default": "5"}


def test_no_way_around_the_values(proc):
    for sql in ("SELECT * FROM t WHERE r = '{{ region }}'", "SELECT 1 -- {{ region }}", "SELECT \"{{ region }}\" FROM t", "SELECT /* {{ region }} */ 1"):
        with pytest.raises(ApiError, match="without quotes"):
            itm.save_query("P", None, "Q", "lakehouse:lh", sql, U)
    for v in ("in_{{ trigger_file }}", "{{ a }}{{ b }}", "{% if 1 %}x{% endif %}"):
        with pytest.raises(ApiError, match="one \\{\\{"):
            pr.expand("P", f"EXEC clean_sales('{v}')", "lh", templates=True)
    for v in ("1,000", "1e3", "12,5"):
        with pytest.raises(ApiError, match="with a point"):
            pr.literal("number", v)
    q = itm.save_query("P", None, "Nightly", "lakehouse:lh", "EXEC clean_sales('a'); SELECT 1", U)     # (a script of EXECs: fine)
    with pytest.raises(ApiError, match="EXECs another"):
        pr.expand("P", "EXEC nightly", "lh")
    assert q

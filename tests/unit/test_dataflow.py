"""Dataflows: steps compiled into one query; run on SQLite (transpiled) to check what they give; what's refused."""
import sqlite3

import pytest
import sqlglot

from app import dataflow as df, dataflows
from app.services import ApiError

COLS = [("id", "integer"), ("region", "varchar"), ("amount", "double"), ("day", "date")]
ROWS = [(1, "north", 10.0, "2026-11-01"), (2, "south", 20.0, "2026-11-02"), (3, "north", None, "2026-11-03"), (4, "east", 40.0, "2026-11-03")]
REGIONS = [("north", "N. Holland"), ("south", "Limburg")]


def run(steps, upto=None):
    other = lambda lh, t: [("code", "varchar"), ("province", "varchar")]   # noqa: E731
    q, cols = df.compile({"steps": steps}, COLS, '"src"', other, upto)
    q = q.replace('"lh"."dim"."regions"', '"regions"')
    con = sqlite3.connect(":memory:")
    con.create_function("split_part", 3, dataflows._split_part)
    con.execute("create table src (id integer, region text, amount real, day text)")
    con.executemany("insert into src values (?,?,?,?)", ROWS)
    con.execute("create table regions (code text, province text)")
    con.executemany("insert into regions values (?,?)", REGIONS)
    sql = sqlglot.transpile(q, read="trino", write="sqlite")[0]
    return [c for c, _ in cols], con.execute(sql).fetchall()


def test_filter_fill_type_add_sort_top():
    cols, rows = run([{"op": "fill", "column": "amount", "value": "0"},
                      {"op": "filter", "conditions": [{"column": "region", "compare": "=", "value": "north"}, {"column": "amount", "compare": ">", "value": "30"}], "match": "any"},
                      {"op": "add", "name": "double_amount", "expression": "amount * 2"},
                      {"op": "sort", "columns": [{"column": "amount", "desc": True}]},
                      {"op": "top", "n": 2}])
    assert cols == ["id", "region", "amount", "day", "double_amount"] and [r[0] for r in rows] == [4, 1] and rows[0][4] == 80.0


def test_select_rename_group():
    cols, rows = run([{"op": "rename", "columns": {"region": "area"}},
                      {"op": "group", "by": ["area"], "measures": [{"fn": "count"}, {"fn": "sum", "column": "amount", "as": "total"}]},
                      {"op": "sort", "column": "area"}])
    assert cols == ["area", "rows", "total"] and rows == [("east", 1, 40.0), ("north", 2, 10.0), ("south", 1, 20.0)]


def test_join_and_append_and_distinct():
    cols, rows = run([{"op": "join", "lakehouse": "lh", "table": "dim.regions", "kind": "left", "on": [{"left": "region", "right": "code"}]},
                      {"op": "select", "columns": ["id", "province"]}, {"op": "sort", "column": "id"}])
    assert cols == ["id", "province"] and rows == [(1, "N. Holland"), (2, "Limburg"), (3, "N. Holland"), (4, None)]
    cols, rows = run([{"op": "distinct", "columns": ["region"]}, {"op": "select", "columns": ["region"]}, {"op": "sort", "column": "region"}])
    assert [r[0] for r in rows] == ["east", "north", "south"]


def test_preview_up_to_a_step():
    cols, rows = run([{"op": "filter", "column": "region", "value": "north"}, {"op": "top", "n": 1}], upto=1)
    assert len(rows) == 2


@pytest.mark.parametrize("steps, why", [
    ([{"op": "filter", "column": "nope", "value": "1"}], "no column"),
    ([{"op": "filter", "column": "amount", "compare": ">", "value": "1; drop table x"}], "isn't a number"),
    ([{"op": "add", "name": "x", "expression": "(select 1)"}], "not a query"),
    ([{"op": "add", "name": "x", "expression": "system_user()"}], "isn't one of the functions"),
    ([{"op": "add", "name": "x", "expression": "other.col + 1"}], "no table before"),
    ([{"op": "add", "name": "Bad Name", "expression": "1"}], "lowercase name"),
    ([{"op": "group", "by": ["region"], "measures": [{"fn": "sum", "column": "region"}]}], "isn't a number"),
    ([{"op": "rename", "columns": {"id": "region"}}], "same name"),
    ([{"op": "remove", "columns": ["id", "region", "amount", "day"]}], "no columns"),
    ([{"op": "explode"}], "not a step"),
    ([{"op": "join", "lakehouse": "lh", "table": "dim.regions", "on": [{"left": "region", "right": "nope"}]}], "no column"),
])
def test_refused(steps, why):
    with pytest.raises(ApiError, match=why):
        df.compile({"steps": steps}, COLS, '"src"', lambda lh, t: [("code", "varchar")])


def test_text_values_stay_literals():
    q, _ = df.compile({"steps": [{"op": "filter", "column": "region", "value": "x' OR '1'='1"}]}, COLS, '"src"')
    assert "'x'' OR ''1''=''1'" in q


def test_source_and_destination_checked():
    ok = {"source": {"kind": "table", "lakehouse": "lh", "table": "dbo.orders"}, "destination": {"lakehouse": "lh", "table": "silver.orders"}}
    df.validate(ok)
    for bad, why in (({**ok, "source": {"kind": "file", "lakehouse": "lh", "path": "Files/../x.csv"}}, "data file"),
                     ({**ok, "destination": {"lakehouse": "lh", "table": "dataflow_staging.x"}}, "Studio's own"),
                     ({**ok, "source": {"kind": "connection", "connection": "c"}}, "query"),
                     ({**ok, "destination": {"lakehouse": "lh", "table": "x"}}, "schema")):
        with pytest.raises(ApiError, match=why):
            df.validate(bad)
    assert "CREATE OR REPLACE TABLE \"lh\".\"silver\".\"orders\" AS SELECT 1" in df.write_sql(ok, "SELECT 1")


def test_review_fixes():
    # one expression only: no statement after a ;
    with pytest.raises(ApiError, match="one expression|not a query"):
        df.compile({"steps": [{"op": "add", "name": "x", "expression": "1; DELETE FROM lh.s.v; 1"}]}, COLS, '"src"')
    # functions sqlglot renames are allowed (lpad, date_trunc)
    df.compile({"steps": [{"op": "add", "name": "x", "expression": "lpad(region, 8, '*')"}, {"op": "add", "name": "m", "expression": "date_trunc('month', day)"}]}, COLS, '"src"')
    # a sort on a column a later step removes is dropped, renamed with it, and used for distinct
    q, _ = df.compile({"steps": [{"op": "sort", "column": "amount"}, {"op": "remove", "columns": ["amount"]}]}, COLS, '"src"')
    assert "ORDER BY" not in q
    q, _ = df.compile({"steps": [{"op": "sort", "column": "amount", "desc": True}, {"op": "rename", "columns": {"amount": "amt"}}]}, COLS, '"src"')
    assert q.endswith('ORDER BY "amt" DESC')
    cols, rows = run([{"op": "sort", "columns": [{"column": "amount", "desc": True}]}, {"op": "distinct", "columns": ["region"]}, {"op": "sort", "column": "region"}])
    assert [(r[1], r[2]) for r in rows] == [("east", 40.0), ("north", 10.0), ("south", 20.0)]   # (north: 10, its highest; 30 is None)
    # a full join keeps the right-only key; names never collide
    cols, rows = run([{"op": "join", "lakehouse": "lh", "table": "dim.regions", "kind": "left", "on": [{"left": "region", "right": "code"}], "columns": ["province", "province"]}])
    assert len(set(cols)) == len(cols)
    # wrong shapes say so
    for bad in ({"op": "rename", "columns": ["a"]}, {"op": "sort", "columns": ["amount"]}, "filter"):
        with pytest.raises(ApiError):
            df.compile({"steps": [bad]}, COLS, '"src"')
    with pytest.raises(ApiError, match="at most 500"):
        df.compile({"steps": [{"op": "filter", "column": "id", "compare": "in", "value": ",".join(str(i) for i in range(501))}]}, COLS, '"src"')
    # appending names its columns
    w = df.write_sql({"destination": {"lakehouse": "lh", "table": "s.t", "mode": "append"}}, "SELECT 1 AS a", ["a"])
    assert 'INSERT INTO "lh"."s"."t" ("a") SELECT "a" FROM (SELECT 1 AS a) AS r' in w


def test_pivot():
    cols, rows = run([{"op": "select", "columns": ["day", "region", "amount"]},
                      {"op": "pivot", "column": "region", "values": "north, south", "fn": "sum", "value": "amount"}, {"op": "sort", "column": "day"}])
    assert cols == ["day", "north", "south"]
    assert rows == [("2026-11-01", 10.0, None), ("2026-11-02", None, 20.0), ("2026-11-03", None, None)]
    cols, rows = run([{"op": "select", "columns": ["region"]}, {"op": "pivot", "column": "region", "values": ["north", "east", "1 x"], "fn": "count"}])
    assert cols == ["north", "east", "region_1_x"] and rows == [(2, 1, 0)]
    cols, _ = run([{"op": "pivot", "column": "region", "values": ["north"], "fn": "max", "value": "amount", "names": {"north": "top_north"}}])
    assert cols == ["id", "day", "top_north"]


def test_unpivot():
    cols, rows = run([{"op": "add", "name": "fee", "expression": "amount / 10"}, {"op": "type", "column": "fee", "to": "double"}, {"op": "unpivot", "columns": ["amount", "fee"], "name": "kind"},
                      {"op": "sort", "columns": [{"column": "id"}, {"column": "kind"}]}])
    assert cols == ["id", "region", "day", "kind", "value"]
    assert [(r[0], r[3], r[4]) for r in rows][:3] == [(1, "amount", 10.0), (1, "fee", 1.0), (2, "amount", 20.0)]
    assert not any(r[0] == 3 for r in rows)                        # (empty values aren't rows, as in Power Query)
    cols, rows = run([{"op": "unpivot", "keep": ["id"]}, {"op": "filter", "column": "id", "value": "4"}])
    assert cols == ["id", "attribute", "value"] and sorted(r[1] for r in rows) == ["amount", "day", "region"]   # (mixed types: as text)


def test_split():
    cols, rows = run([{"op": "split", "column": "day", "delimiter": "-", "n": 3, "names": ["y", "m"]}, {"op": "sort", "column": "id"}])
    assert cols == ["id", "region", "amount", "y", "m", "day_3"] and rows[0][3:] == ("2026", "11", "01")
    q, cols = df.compile({"steps": [{"op": "split", "column": "region", "delimiter": ", ", "into": "rows", "trim": True}]}, COLS, '"src"')
    assert "CROSS JOIN UNNEST(COALESCE(split(CAST(p.\"region\" AS varchar), ', '), ARRAY[CAST(NULL AS varchar)])) AS __x(__v)" in q
    assert "trim(__x.__v) AS \"region\"" in q and [c for c, _ in cols] == ["id", "region", "amount", "day"]
    sqlglot.parse_one(q, read="trino")


def test_join_a_staged_file():
    staged = lambda st: ([("code", "varchar"), ("province", "varchar")], '"lh"."dataflow_staging"."df_1_abc"')   # noqa: E731
    q, cols = df.compile({"steps": [{"op": "join", "source": "file", "lakehouse": "lh", "path": "Files/regions.csv", "kind": "left",
                                     "on": [{"left": "region", "right": "code"}]}]}, COLS, '"src"', None, None, staged)
    assert '"lh"."dataflow_staging"."df_1_abc" AS r' in q and [c for c, _ in cols][-1] == "province"
    with pytest.raises(ApiError, match="data file"):
        df.compile({"steps": [{"op": "append", "source": "file", "lakehouse": "lh", "path": "Files/../x.csv"}]}, COLS, '"src"', None, None, staged)
    with pytest.raises(ApiError, match="stages them"):
        df.compile({"steps": [{"op": "append", "connection": "c", "sql": "SELECT 1"}]}, COLS, '"src"')


@pytest.mark.parametrize("steps, why", [
    ([{"op": "pivot", "column": "region", "fn": "sum", "value": "amount"}], "values"),
    ([{"op": "pivot", "column": "region", "values": "a", "fn": "sum", "value": "region"}], "another column"),
    ([{"op": "pivot", "column": "region", "values": "a", "fn": "sum", "value": "day"}], "isn't a number"),
    ([{"op": "pivot", "column": "region", "values": "a", "fn": "sum"}], "column whose values"),
    ([{"op": "pivot", "column": "region", "values": "id", "fn": "count"}], "same name"),
    ([{"op": "pivot", "column": "amount", "values": "1; drop", "fn": "count"}], "isn't a number"),
    ([{"op": "pivot", "column": "region", "values": ",".join(f"v{i}" for i in range(101)), "fn": "count"}], "at most 100"),
    ([{"op": "unpivot", "columns": ["nope"]}], "no column"),
    ([{"op": "unpivot", "keep": ["id", "region", "amount", "day"]}], "which columns"),
    ([{"op": "unpivot", "columns": ["amount"], "name": "id"}], "same name"),
    ([{"op": "split", "column": "region", "delimiter": ""}], "delimiter"),
    ([{"op": "split", "column": "region", "delimiter": ",", "n": 99}], "2 to 50"),
    ([{"op": "split", "column": "region", "delimiter": ",", "names": ["id", "x"]}], "same name"),
    ([{"op": "split", "column": "region", "delimiter": ",", "into": "cells"}], "into columns or into rows"),
])
def test_new_steps_refused(steps, why):
    with pytest.raises(ApiError, match=why):
        df.compile({"steps": steps}, COLS, '"src"')


def test_text_values_in_new_steps_stay_literals():
    q, _ = df.compile({"steps": [{"op": "pivot", "column": "region", "values": ["x' OR '1'='1"], "fn": "count", "names": {"x' OR '1'='1": "x"}},
                                 {"op": "split", "column": "x", "delimiter": "'"}]}, COLS, '"src"')
    assert "\"region\" = 'x'' OR ''1''=''1'" in q and "split_part(CAST(\"x\" AS varchar), '''', 1)" in q


def test_joined_files_and_connections_are_staged_by_the_run():
    spec = {"source": {"kind": "table", "lakehouse": "lh", "table": "dbo.orders"}, "destination": {"lakehouse": "gold", "table": "s.t"},
            "steps": [{"op": "join", "source": "file", "lakehouse": "lh", "path": "Files/regions.csv", "on": [{"left": "region", "right": "code"}]},
                      {"op": "append", "connection": "erp", "sql": "SELECT * FROM more"},
                      {"op": "append", "source": "file", "lakehouse": "lh", "path": "Files/regions.csv"}]}
    a, b = dataflows.step_stage(spec, spec["steps"][0], 7), dataflows.step_stage(spec, spec["steps"][1], 7)
    assert a[0] == "lh" and b[0] == "gold" and a[1].startswith("df_7_") and a != b
    assert dataflows.step_stage(spec, spec["steps"][2], 7) == a                      # (the same file: staged once)
    steps = dataflows._pipeline_steps(spec, 7, "SELECT 1")
    assert [s["kind"] for s in steps] == ["copy", "copy", "sql"]
    assert steps[0] == {"kind": "copy", "name": f"stage {a[1]}", "lakehouse": "lh", "source_url": "Files/regions.csv",
                        "target": f"dataflow_staging.{a[1]}", "mode": "overwrite"}
    assert steps[1]["connection"] == "erp" and steps[1]["lakehouse"] == "gold" and steps[1]["sql"] == "SELECT * FROM more"


def test_editor_forms_make_the_new_steps():
    from starlette.datastructures import FormData
    from app.main import _df_describe, _df_step
    f = FormData([("pv_col", "region"), ("pv_values", "north, south"), ("pv_fn", "sum"), ("pv_value", "amount")])
    st = _df_step(f, "pivot")
    assert st == {"op": "pivot", "column": "region", "values": "north, south", "fn": "sum", "value": "amount"}
    assert _df_describe(st) == "Pivot region (north, south): sum(amount)"
    st = _df_step(FormData([("up_mode", "keep"), ("up_cols", "id")]), "unpivot")
    assert st["keep"] == ["id"] and _df_describe(st) == "Unpivot all but id"
    st = _df_step(FormData([("sp_col", "tags"), ("sp_delim", " "), ("sp_into", "rows")]), "split")
    assert st["delimiter"] == " " and "n" not in st and _df_describe(st) == "Split tags by ' ' into rows"
    st = _df_step(FormData([("other", "file"), ("lakehouse", "lh"), ("path", "Files/r.csv"), ("kind", "left"), ("left", "region"), ("right", "code")]), "join")
    assert st["source"] == "file" and st["on"] == [{"left": "region", "right": "code"}] and _df_describe(st) == "Left join Files/r.csv"
    for st in (_df_step(f, "pivot"), {"op": "split", "column": "day", "delimiter": "-"}, {"op": "unpivot", "columns": ["amount"]}):
        df.compile({"steps": [st]}, COLS, '"src"')

"""No-code stream transformations: choices become checked SQL; nothing but the source's columns gets in."""
import pytest

from app import rttransform as rx
from app.services import ApiError

COLS = [{"name": "id", "type": "integer"}, {"name": "item", "type": "character varying"}, {"name": "amount", "type": "double precision"},
        {"name": "ts", "type": "timestamp with time zone"}]


def test_filter_and_fields():
    q = rx.build({"source": "orders", "filters": [{"column": "amount", "op": ">", "value": "100"}, {"column": "item", "op": "contains", "value": "50%_x"}],
                  "fields": [{"column": "item", "as": "product"}, {"column": "amount"}]}, COLS)
    assert q == r"""SELECT "item" AS product, "amount" FROM "orders" WHERE "amount" > 100 AND "item"::varchar LIKE '%50\%\_x%'"""


def test_per_window_and_group():
    q = rx.build({"source": "orders", "filters": [{"column": "item", "op": "=", "value": "pear"}],
                  "aggregate": {"time": "ts", "window": "1 minute", "group_by": ["item"], "measures": [{"fn": "count"}, {"fn": "sum", "column": "amount", "as": "total"}]}}, COLS)
    assert q == ("""SELECT window_start, window_end, "item", count(*) AS events, sum("amount") AS total FROM TUMBLE("orders", "ts", INTERVAL '1 MINUTE') """
                 """WHERE "item" = 'pear' GROUP BY window_start, window_end, "item\"""")


@pytest.mark.parametrize("spec, why", [
    ({"source": "o", "filters": [{"column": "nope", "op": "=", "value": "1"}]}, "no column"),
    ({"source": "o", "filters": [{"column": "amount", "op": "=", "value": "1; drop table x"}]}, "isn't a number"),
    ({"source": "o", "filters": [{"column": "id", "op": "union", "value": "1"}]}, "isn't a comparison"),
    ({"source": "o", "fields": [{"column": "item", "as": "Bad Name"}]}, "lowercase name"),
    ({"source": "o", "aggregate": {"window": "1 minute", "time": "item"}}, "time column"),
    ({"source": "o", "aggregate": {"measures": [{"fn": "sum", "column": "item"}]}}, "isn't a number"),
])
def test_refused(spec, why):
    with pytest.raises(ApiError, match=why):
        rx.build(spec, COLS)


def test_text_values_are_literals():
    q = rx.build({"source": "o", "filters": [{"column": "item", "op": "=", "value": "x' OR '1'='1"}]}, COLS)
    assert q.endswith("""WHERE "item" = 'x'' OR ''1''=''1'""")


OTHERS = {"orders_us": COLS + [{"name": "extra", "type": "integer"}], "orders_text": [{"name": "id", "type": "character varying"}],
          "customers": [{"name": "id", "type": "integer"}, {"name": "item", "type": "character varying"}, {"name": "name", "type": "character varying"}],
          "pays": [{"name": "oid", "type": "integer"}, {"name": "paid", "type": "double precision"}, {"name": "pts", "type": "timestamp with time zone"}]}
LINES = COLS + [{"name": "lines", "type": "jsonb"}, {"name": "tags", "type": "character varying[]"}, {"name": "raw", "type": "character varying"}]


def test_union_keeps_the_common_fields():
    q = rx.build({"source": "orders", "union": ["orders_us"], "aggregate": {"time": "ts", "window": "1 minute", "measures": [{"fn": "count"}]}}, COLS, OTHERS)
    assert q == ('WITH "__union" AS (SELECT "id", "item", "amount", "ts" FROM "orders" UNION ALL SELECT "id", "item", "amount", "ts" FROM "orders_us") '
                 """SELECT window_start, window_end, count(*) AS events FROM TUMBLE("__union", "ts", INTERVAL '1 MINUTE') GROUP BY window_start, window_end""")


def test_expand_a_json_array_and_its_keys():
    q = rx.build({"source": "orders", "expand": {"column": "lines", "as": "line", "fields": [{"key": "sku"}, {"key": "qty", "type": "integer"}]},
                  "filters": [{"column": "qty", "op": ">", "value": "1"}], "fields": [{"column": "id"}, {"column": "sku"}, {"column": "qty"}]}, LINES)
    assert q == ('WITH "__expand" AS (SELECT "id", "item", "amount", "ts", jsonb_array_elements("lines") AS "line", "tags", "raw" FROM "orders"), '
                 """"__fields" AS (SELECT *, ("line" ->> 'sku')::varchar AS "sku", ("line" ->> 'qty')::bigint AS "qty" FROM "__expand") """
                 'SELECT "id", "sku", "qty" FROM "__fields" WHERE "qty" > 1')
    assert 'unnest("tags") AS "tags"' in rx.build({"source": "orders", "expand": {"column": "tags"}}, LINES)
    assert 'jsonb_array_elements("raw"::jsonb) AS "raw"' in rx.build({"source": "orders", "expand": {"column": "raw"}}, LINES)


def test_join_a_lookup_and_a_stream_within_a_time():
    q = rx.build({"source": "orders", "join": {"with": "customers", "kind": "left", "on": [{"left": "id", "right": "id"}]}}, COLS, OTHERS)
    assert q == ('WITH "__join" AS (SELECT l."id", l."item", l."amount", l."ts", r."item" AS "customers_item", r."name" FROM "orders" AS l '
                 'LEFT JOIN "customers" AS r ON l."id" = r."id") SELECT * FROM "__join"')
    q = rx.build({"source": "orders", "join": {"with": "pays", "on": [{"left": "id", "right": "oid"}], "columns": ["paid"], "within": "5 minutes",
                                               "time": "ts", "other_time": "pts"}}, COLS, OTHERS)
    assert """ON l."id" = r."oid" AND r."pts" BETWEEN l."ts" - INTERVAL '5 MINUTES' AND l."ts" + INTERVAL '5 MINUTES')""" in q
    assert rx.names_used({"union": ["a"], "join": {"with": "b"}}) == ["a", "b"]


@pytest.mark.parametrize("spec, why", [
    ({"source": "orders", "union": ["nope"]}, "no table or materialized view"),
    ({"source": "orders", "union": ["orders"]}, "once"),
    ({"source": "orders", "union": ["pays"]}, "no field in common"),
    ({"source": "orders", "union": ["orders_text"]}, "is integer in orders but character varying in orders_text"),
    ({"source": "orders", "expand": {"column": "amount"}}, "not a list"),
    ({"source": "orders", "expand": {"column": "tags", "fields": [{"key": "x"}]}}, "plain values"),
    ({"source": "orders", "expand": {"column": "lines", "as": "id"}}, "already"),
    ({"source": "orders", "expand": {"column": "lines", "fields": [{"key": "x", "type": "blob"}]}}, "type is one of"),
    ({"source": "orders", "expand": {"column": "lines", "fields": [{"key": "Bad Key"}]}}, "lowercase name"),
    ({"source": "orders", "join": {"with": "customers", "on": [{"left": "id", "right": "nope"}]}}, "no column"),
    ({"source": "orders", "join": {"with": "customers"}}, "at least one"),
    ({"source": "orders", "join": {"with": "customers", "kind": "cross", "on": [{"left": "id", "right": "id"}]}}, "inner, left"),
    ({"source": "orders", "join": {"with": "pays", "on": [{"left": "id", "right": "oid"}], "within": "5 minutes", "time": "item"}}, "time field"),
    ({"source": "orders", "join": {"with": "pays", "on": [{"left": "id", "right": "oid"}], "within": "1 week", "time": "ts"}}, "one of"),
])
def test_combining_refused(spec, why):
    with pytest.raises(ApiError, match=why):
        rx.build(spec, LINES if spec.get("expand") else COLS, OTHERS)


def test_keys_are_literals():
    q = rx.build({"source": "orders", "expand": {"column": "lines", "fields": [{"key": "x'); drop table t; --", "as": "x"}]}}, LINES)
    assert """("lines" ->> 'x''); drop table t; --')::varchar AS "x\"""" in q


def test_the_page_forms_make_the_combine_part():
    import json
    from starlette.datastructures import FormData
    from app.main import _transform_combine, _transform_spec
    c = _transform_combine(FormData([("union", "orders_us"), ("ex_col", "lines"), ("ex_as", "line"), ("ex0_key", "sku"), ("ex0_type", "text"),
                                     ("jn_with", "pays"), ("jn0_left", "id"), ("jn0_right", "oid"), ("jn_cols", "paid, pts"),
                                     ("jn_within", "5 minutes"), ("jn_time", "ts"), ("jn_other_time", "pts")]))
    assert c == {"union": ["orders_us"], "expand": {"column": "lines", "as": "line", "fields": [{"key": "sku", "as": "", "type": "text"}]},
                 "join": {"with": "pays", "kind": "inner", "on": [{"left": "id", "right": "oid"}], "columns": ["paid", "pts"],
                          "within": "5 minutes", "time": "ts", "other_time": "pts"}}
    spec = _transform_spec(FormData([("source", "orders"), ("name", "x"), ("combine", json.dumps({**c, "source": "evil"}))]))
    assert spec["source"] == "orders" and spec["join"]["with"] == "pays" and spec["union"] == ["orders_us"]
    assert _transform_combine(FormData([])) == {} and "union" not in _transform_spec(FormData([("combine", "not json")]))

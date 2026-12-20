"""Query Studio, SQL into steps: every step kind there and back (compile -> pretty SQL -> from_sql), edited CTEs, and
hand-written queries, each checked on SQLite (transpiled) to give the same rows; what's kept as SQL; bad input."""
import sqlite3

import pytest
import sqlglot
from sqlglot import exp

from app import dataflow as df, dataflows, stepsql as ss
from app.services import ApiError

COLS = [("id", "integer"), ("region", "varchar"), ("amount", "double"), ("day", "date"), ("customer_id", "integer")]
ROWS = [(1, "north", 10.0, "2026-11-01", 1), (2, "south", 20.0, "2026-11-02", 2), (3, "north", None, "2026-11-03", 1),
        (4, "east", 40.0, "2026-11-03", 3), (5, "south_x", 25.0, "2026-11-04", 9)]
TABLES = {
    "dbo.src": (COLS, ROWS),
    "dim.regions": ([("code", "varchar"), ("province", "varchar")], [("north", "N. Holland"), ("south", "Limburg"), ("west", "Zeeland")]),
    "dbo.customers": ([("id", "integer"), ("name", "varchar"), ("region", "varchar")],
                      [(1, "Ada", "north"), (2, "Bob", "south"), (3, "Cy", "west"), (4, "Di", "east")]),
}
SRC = {"kind": "table", "lakehouse": "lh", "table": "dbo.src"}


def con():
    c = sqlite3.connect(":memory:")
    c.create_function("split_part", 3, dataflows._split_part)
    for name, (cols, rows) in TABLES.items():
        t = name.split(".")[1]
        c.execute(f"create table {t} ({', '.join(n for n, _ in cols)})")
        c.executemany(f"insert into {t} values ({', '.join('?' * len(cols))})", rows)
    return c


def lite(sql: str) -> str:
    """Trino SQL for SQLite: lh.<schema>.<table> is the table."""
    tree = sqlglot.parse_one(sql, read="trino")
    for t in tree.find_all(exp.Table):
        if t.args.get("db"):
            t.set("catalog", None)
            t.set("db", None)
    return tree.sql(dialect="sqlite")


def query(c, sql):
    cur = c.execute(lite(sql))
    return [d[0] for d in cur.description], cur.fetchall()


def build(spec, c=None):
    """compile() of a spec as the server would (a SQL source and SQL steps: their columns looked up first)."""
    c = c or con()
    src, found = spec["source"], {}
    if src["kind"] == "table":
        cols, ref = TABLES[src["table"]][0], f'"lh".{".".join(df.q(p) for p in src["table"].split("."))}'
    else:
        cols, ref = [(n, "") for n in query(c, f"SELECT * FROM ({src['sql']}) AS src LIMIT 0")[0]], f"({src['sql']}) AS src"
    while True:
        stats = {}
        try:
            q, out = df.compile(spec, cols, ref, lambda lh, t: TABLES[t][0], None, None, found.get, stats)
            return q, out, stats
        except df.NeedColumns as e:
            found[e.key] = [(n, "") for n in query(c, e.query + " LIMIT 0")[0]]


def run(spec):
    c = con()
    q, _, _ = build(spec, c)
    return query(c, q)


def same(a, b, ordered):
    (ca, ra), (cb, rb) = a, b
    assert ca == cb or len(set(ca)) < len(ca)               # (SQLite renames a name a query has twice: id, id:1)
    if ordered:
        assert ra == rb
    else:
        assert sorted(ra, key=repr) == sorted(rb, key=repr)


def J(kind, **kw):
    return {"op": "join", "source": "table", "lakehouse": "lh", "table": "dim.regions", "kind": kind, "on": [{"left": "region", "right": "code"}], **kw}


# (steps, read back by pattern without `known`: True; kept as a SQL step: False; can't run on SQLite: None)
KINDS = [
    ([{"op": "filter", "conditions": [{"column": "region", "compare": "=", "value": "north"}]}], True),
    ([{"op": "filter", "conditions": [{"column": "region", "compare": "=", "value": "north"}, {"column": "amount", "compare": ">", "value": "30"}], "match": "any"}], True),
    ([{"op": "filter", "conditions": [{"column": "amount", "compare": ">=", "value": "10"}, {"column": "id", "compare": "!=", "value": "2"}]}], True),
    ([{"op": "filter", "column": "region", "compare": "in", "value": "north, east"}], True),
    ([{"op": "filter", "conditions": [{"column": "id", "compare": "in", "value": ["1", "4"]}]}], True),
    ([{"op": "filter", "conditions": [{"column": "region", "compare": "contains", "value": "h_"}]}], True),
    ([{"op": "filter", "conditions": [{"column": "region", "compare": "starts with", "value": "so"}]}], True),
    ([{"op": "filter", "conditions": [{"column": "region", "compare": "ends with", "value": "th"}]}], True),
    ([{"op": "filter", "conditions": [{"column": "amount", "compare": "is empty"}]}], True),
    ([{"op": "filter", "conditions": [{"column": "amount", "compare": "is not empty"}, {"column": "day", "compare": ">", "value": "2026-11-01"}]}], True),
    ([{"op": "filter", "conditions": [{"expression": "amount * 2 > 30 OR id = 1"}, {"column": "region", "compare": "!=", "value": "east"}]}], True),
    ([{"op": "select", "columns": ["region", "id"]}], True),
    ([{"op": "remove", "columns": ["day"]}], True),
    ([{"op": "rename", "columns": {"region": "area", "id": "order_id"}}], True),
    ([{"op": "type", "column": "amount", "to": "text"}], False),
    ([{"op": "add", "name": "double_amount", "expression": "amount * 2"}, {"op": "add", "name": "r", "expression": "upper(region)"}], True),
    ([{"op": "fill", "column": "amount", "value": "0"}], False),
    ([{"op": "replace", "column": "region", "find": "north", "with": "noord"}], False),
    ([{"op": "sort", "columns": [{"column": "amount", "desc": True}, {"column": "id"}]}], True),
    ([{"op": "sort", "column": "id", "desc": True}, {"op": "top", "n": 2}], True),
    ([{"op": "top", "n": 3}, {"op": "sort", "column": "id"}], True),
    ([{"op": "select", "columns": ["region"]}, {"op": "distinct"}], True),
    ([{"op": "sort", "column": "id"}, {"op": "distinct", "columns": ["region"]}], False),
    ([{"op": "group", "by": ["region"], "measures": [{"fn": "count"}, {"fn": "sum", "column": "amount", "as": "total"},
                                                     {"fn": "count distinct", "column": "customer_id"}, {"fn": "avg", "column": "amount"},
                                                     {"fn": "min", "column": "day", "as": "first_day"}, {"fn": "max", "column": "id"}]}], True),
    ([{"op": "group", "by": ["region", "customer_id"], "measures": [{"fn": "expression", "expression": "sum(amount) - min(amount)", "as": "spread"}]}], True),
    ([{"op": "group", "measures": [{"fn": "count"}]}], True),
    ([{"op": "pivot", "column": "region", "values": "north, south", "fn": "sum", "value": "amount"}], True),
    ([{"op": "select", "columns": ["region"]}, {"op": "pivot", "column": "region", "values": ["north", "east"], "fn": "count"}], True),
    ([{"op": "unpivot", "columns": ["id", "customer_id"], "name": "kind"}], False),
    ([{"op": "split", "column": "day", "delimiter": "-", "n": 3, "names": ["y", "m"]}], True),
    ([{"op": "split", "column": "region", "delimiter": "_", "into": "rows", "trim": True}], None),
    ([J("inner")], True),
    ([J("left", columns=["province"])], True),
    ([J("right")], True),
    ([J("full")], True),
    ([J("left", dedupe=True)], False),
    ([{"op": "join", "source": "table", "lakehouse": "lh", "table": "dbo.customers", "kind": "left", "on": [{"left": "customer_id", "right": "id"}]}], True),
    ([{"op": "append", "source": "table", "lakehouse": "lh", "table": "dbo.src"}], False),
    ([{"op": "sql", "sql": "SELECT region, count(*) AS n FROM input GROUP BY region"}], True),
    ([{"op": "sql", "sql": "SELECT id, row_number() OVER (ORDER BY id DESC) AS rn FROM input"}], False),
    ([{"op": "filter", "column": "region", "value": "north"}, {"op": "rename", "columns": {"amount": "amt"}}, {"op": "sort", "column": "amt"},
      {"op": "group", "by": ["region"], "measures": [{"fn": "sum", "column": "amt", "as": "total"}]}, {"op": "sort", "column": "total", "desc": True}], True),
]


@pytest.mark.parametrize("steps, by_pattern", KINDS)
def test_every_step_kind_there_and_back(steps, by_pattern):
    spec = {"source": SRC, "steps": steps}
    q, _, stats = build(spec)
    pretty = ss.pretty_sql(q)
    assert ss.normalize(pretty) == ss.normalize(q)
    # with what each CTE came from: exactly the same steps
    got = ss.from_sql(pretty, "lh", ss.known_steps(steps, stats))
    assert got["source"] == SRC and got["steps"] == steps and got["notes"] == []
    # without: steps of patterns, or SQL steps, that give the same rows
    got = ss.from_sql(pretty, "lh")
    assert got["source"] == SRC
    kept = [st for st in got["steps"] if st["op"] == "sql"]
    if by_pattern:
        assert not kept, got
    else:
        assert kept and got["notes"]
    if by_pattern is None:                                  # (UNNEST: Trino only; it still compiles)
        q2, _ = df.compile(got, COLS, '"src"', None, None, None, lambda k: COLS)
        assert "UNNEST" in q2
        return
    ordered = any(st["op"] == "sort" for st in steps[-1:])
    same(run(spec), run(got), ordered)
    same(run(spec), query(con(), pretty), ordered)          # (the pretty SQL is the same query)


def test_renamed_ctes_and_an_edited_one():
    steps = [{"op": "filter", "conditions": [{"column": "region", "compare": "=", "value": "north"}]},
             {"op": "pivot", "column": "region", "values": "north, south", "fn": "sum", "value": "amount"},
             {"op": "fill", "column": "north", "value": "0"}]
    q, _, stats = build({"source": SRC, "steps": steps})
    known = ss.known_steps(steps, stats)
    pretty = ss.pretty_sql(q)
    edited = pretty.replace("'north'\n", "'south'\n", 1)
    assert edited != pretty
    got = ss.from_sql(edited, "lh", known)
    assert got["steps"] == [{"op": "filter", "conditions": [{"column": "region", "compare": "=", "value": "south"}]}] + steps[1:]
    # CTEs renamed by hand: followed by what each reads
    renamed = pretty
    for a, b in (("s0", "base"), ("s1", "northern"), ("s2", "pivoted"), ("s3", "filled")):
        renamed = renamed.replace(a, b)
    assert ss.from_sql(renamed, "lh", known)["steps"] == steps


def test_known_keys_ignore_numbering_and_spelling():
    a = ss.cte_key('SELECT * FROM s3 WHERE ("Region" = \'x\')', "s3")
    assert a == ss.cte_key("select *\n from S7 where (region = 'x')", "s7")
    assert a != ss.cte_key("SELECT * FROM s3 WHERE (region = 'y')", "s3")
    assert ss.normalize("SELECT  A FROM t") == ss.normalize('select "a" from T')


HAND = [
    ("SELECT id, amount FROM lh.dbo.src WHERE region = 'north' ORDER BY id", True),
    ("SELECT o.id, c.name AS customer, o.amount FROM lh.dbo.src AS o JOIN lh.dbo.customers AS c ON o.customer_id = c.id "
     "WHERE o.amount > 15 ORDER BY o.id", True),
    ("SELECT o.region, c.region AS cust_region, count(*) AS n FROM lh.dbo.src o LEFT JOIN lh.dbo.customers c ON o.customer_id = c.id "
     "GROUP BY o.region, c.region ORDER BY 1, 2", True),
    ("SELECT region, sum(amount) AS total, count(DISTINCT customer_id) AS customers FROM lh.dbo.src GROUP BY region "
     "HAVING sum(amount) > 15 ORDER BY total DESC", True),
    ("SELECT region AS area, max(amount) AS top_amount FROM lh.dbo.src GROUP BY region HAVING top_amount > 15 OR region = 'east' ORDER BY area", True),
    ("SELECT *, amount * 2 AS double_amount FROM lh.dbo.src WHERE amount IS NOT NULL ORDER BY id LIMIT 3", True),
    ("SELECT DISTINCT region FROM lh.dbo.src ORDER BY region", True),
    ("SELECT id, upper(region) AS region_up, coalesce(amount, 0) AS amount0 FROM lh.dbo.src s WHERE s.region LIKE 'n%' OR s.region IN ('east') ORDER BY id", True),
    ("SELECT o.id, r.province, r.code FROM lh.dbo.src AS o FULL JOIN lh.dim.regions AS r ON o.region = r.code", True),
    ("SELECT c.name, sum(o.amount) AS total FROM lh.dbo.src o JOIN lh.dbo.customers c ON o.customer_id = c.id "
     "JOIN lh.dim.regions r ON c.region = r.code GROUP BY c.name ORDER BY total DESC, c.name", True),
    ("SELECT region, count(*) AS n FROM lh.dbo.src GROUP BY 1", True),
    ("SELECT id AS n, region FROM src WHERE amount BETWEEN 10 AND 30 AND day >= DATE '2026-11-02'", True),
    ("SELECT region FROM lh.dbo.src GROUP BY region, customer_id", True),
    ("SELECT o.id, c.region FROM lh.dbo.src o JOIN lh.dbo.customers c ON o.customer_id = c.id WHERE (o.amount > 15 OR c.name = 'Ada') AND o.id <> 4", True),
    ("SELECT b.region AS a, b.id AS b FROM lh.dbo.src AS b ORDER BY a DESC LIMIT 2", True),
    ("SELECT region, count(*) FROM lh.dbo.src GROUP BY region", False),                       # (a column without a name)
    ("SELECT id, row_number() OVER (ORDER BY amount) AS rn FROM lh.dbo.src ORDER BY rn", False),
    ("SELECT id FROM lh.dbo.src UNION ALL SELECT id FROM lh.dbo.customers", False),
    ("SELECT id FROM lh.dbo.src WHERE customer_id IN (SELECT id FROM lh.dbo.customers)", False),
    ("SELECT * FROM lh.dbo.src o JOIN lh.dbo.customers c ON o.customer_id = c.id", False),
    ("SELECT name, amount FROM lh.dbo.src o JOIN lh.dbo.customers c ON o.customer_id = c.id", False),
    ("SELECT upper(region) AS r, count(*) AS n FROM lh.dbo.src GROUP BY upper(region)", False),
    ("SELECT o.customer_id, c.name FROM lh.dbo.src o RIGHT JOIN lh.dbo.customers c ON o.customer_id = c.id", False),
    ("SELECT id, region || '!' AS region FROM lh.dbo.src", False),
    ("WITH a AS (SELECT id FROM lh.dbo.src), b AS (SELECT id FROM lh.dbo.customers) SELECT * FROM a JOIN b ON a.id = b.id", False),
    ("SELECT id FROM lh.dbo.src ORDER BY amount NULLS FIRST", False),
    ("SELECT id FROM lh.dbo.src LIMIT 2 OFFSET 1", False),
]


@pytest.mark.parametrize("sql, steps", HAND)
def test_hand_written_queries(sql, steps):
    got = ss.from_sql(sql, "lh")
    if steps:
        assert got["steps"] and got["notes"] == [] and not any(st["op"] == "sql" for st in got["steps"]), got
    else:
        assert got["source"]["kind"] == "sql" and got["notes"], got
        assert all(st["op"] in ("sort", "top") for st in got["steps"])
    same(query(con(), sql), run(got), "ORDER BY" in sql and "NULLS" not in sql)


def test_hand_written_shapes():
    got = ss.from_sql("SELECT o.region, c.region AS cust_region, count(*) AS n FROM lh.dbo.src o "
                      "LEFT JOIN lh.dbo.customers c ON o.customer_id = c.id GROUP BY o.region, c.region", "lh")
    assert got["source"] == SRC
    assert got["steps"] == [
        {"op": "select", "columns": ["region", "customer_id"]},
        {"op": "join", "source": "table", "lakehouse": "lh", "table": "dbo.customers", "kind": "left", "on": [{"left": "customer_id", "right": "id"}],
         "columns": ["region"]},
        {"op": "group", "by": ["region", "customers_region"], "measures": [{"fn": "count", "as": "n"}]},
        {"op": "rename", "columns": {"customers_region": "cust_region"}}]
    got = ss.from_sql("SELECT * FROM other.sales.orders WHERE status IN ('open', 'late') AND total >= 100", "lh")
    assert got["source"] == {"kind": "table", "lakehouse": "other", "table": "sales.orders"}
    assert got["steps"] == [{"op": "filter", "conditions": [{"column": "status", "compare": "in", "value": ["open", "late"]},
                                                            {"column": "total", "compare": ">=", "value": "100"}]}]
    # a window function: the query kept as SQL, its order kept as a step
    got = ss.from_sql("SELECT id, rank() OVER (ORDER BY amount) AS rk FROM lh.dbo.src ORDER BY rk DESC LIMIT 2", "lh")
    assert got["source"]["kind"] == "sql" and "ORDER BY rk" not in got["source"]["sql"]
    assert got["steps"] == [{"op": "sort", "columns": [{"column": "rk", "desc": True}]}, {"op": "top", "n": 2}]


def test_pretty_sql():
    q, _, _ = build({"source": SRC, "steps": [{"op": "rename", "columns": {"region": "order"}}, {"op": "group", "by": ["order"]}]})
    p = ss.pretty_sql(q)
    assert '"order"' in p and "\n    region AS" in p and "\n" in p and ss.normalize(p) == ss.normalize(q)
    assert ss.pretty_sql("not sql ((") == "not sql (("
    assert "Name" in ss.pretty_sql('SELECT "Name" FROM t')


@pytest.mark.parametrize("bad", ["", "   ", "DROP TABLE x", "SELECT 1; SELECT 2", "garbage ((", "INSERT INTO t VALUES (1)", None])
def test_not_one_select_is_refused(bad):
    with pytest.raises(ApiError):
        ss.from_sql(bad, "lh")


@pytest.mark.parametrize("odd", ["SELECT 1", "SELECT * FROM a, b", "WITH a AS (SELECT 1) SELECT * FROM a", "SELECT * FROM (SELECT 1) t",
                                 "WITH RECURSIVE a(n) AS (SELECT 1) SELECT * FROM a", "SELECT x FROM t TABLESAMPLE BERNOULLI (5)",
                                 "WITH s0 AS (SELECT * FROM lh.dbo.src), s1 AS (SELECT * FROM s0), s2 AS (SELECT * FROM s0) SELECT * FROM s2",
                                 "SELECT a.b.c.d FROM t", "SELECT count(*) AS n FROM t WHERE x = TRUE", "SELECT ? FROM t"])
def test_odd_queries_never_raise(odd):
    got = ss.from_sql(odd, "lh")
    assert set(got) == {"source", "steps", "notes"}
    assert ss.normalize(odd) and ss.pretty_sql(odd)
    assert ss.normalize("((") == "(("

"""Control flow in procedures: IF/ELSE, WHILE with BREAK, variables bound as literals; SQLite stands in for the engine."""
import asyncio
import sqlite3

import pytest

from app import procflow
from app.services import ApiError, split_sql


def run(text: str, setup: str = ""):
    c = sqlite3.connect(":memory:")
    c.executescript("create table t (n integer, note text);" + setup)
    ran = []

    async def execute(sql):
        ran.append(sql)
        cur = c.execute(sql)
        return [d[0] for d in cur.description or []], cur.fetchall()
    last = asyncio.run(procflow.run(split_sql(text), execute))
    return c, last, ran


def test_if_else_and_variables():
    c, _, _ = run("""DECLARE @n = (SELECT count(*) FROM t);
IF @n = 0 THEN
    INSERT INTO t VALUES (1, 'was empty');
ELSE
    INSERT INTO t VALUES (2, 'had rows');
END IF;""")
    assert c.execute("select n, note from t").fetchall() == [(1, "was empty")]


def test_tsql_begin_end_and_elseif():
    c, _, _ = run("""DECLARE @n int = 5;
IF @n > 10 BEGIN INSERT INTO t VALUES (10, 'big'); END ELSE IF @n > 3 BEGIN INSERT INTO t VALUES (5, 'middle'); END ELSE BEGIN INSERT INTO t VALUES (0, 'small'); END""")
    assert c.execute("select note from t").fetchall() == [("middle",)]


def test_while_set_break_continue():
    c, last, _ = run("""SET @i = 0;
WHILE @i < 10 DO
    SET @i = @i + 1;
    IF @i = 2 THEN CONTINUE; END IF;
    IF @i = 5 THEN BREAK; END IF;
    INSERT INTO t VALUES (@i, 'round');
END WHILE;
SELECT count(*) AS n FROM t;""")
    assert [r[0] for r in c.execute("select n from t order by n")] == [1, 3, 4] and last[1] == [(3,)]


def test_values_are_literals_not_sql():
    c, _, ran = run("""DECLARE @x = (SELECT note FROM t LIMIT 1);
INSERT INTO t VALUES (9, @x);""", "insert into t values (1, ''');DROP TABLE t;--');")
    assert c.execute("select count(*) from t").fetchone()[0] == 2 and "''');DROP TABLE t;--'" in ran[-1]


def test_case_inside_a_condition():
    c, _, _ = run("""IF (CASE WHEN 1 = 1 THEN 1 ELSE 0 END) = 1 THEN INSERT INTO t VALUES (1, 'case ok'); END IF;""")
    assert c.execute("select note from t").fetchall() == [("case ok",)]


@pytest.mark.parametrize("text, why", [
    ("IF 1 = 1 THEN INSERT INTO t VALUES (1, 'x');", "no END IF"),
    ("END IF;", "without an IF"),
    ("INSERT INTO t VALUES (@nope, 'x');", "isn't declared"),
    ("BREAK;", "outside a WHILE"),
    ("SET @i = 0; WHILE 1 = 1 DO SET @i = @i + 1; END WHILE;", "more than 1,000 times"),
])
def test_refused(text, why):
    with pytest.raises(ApiError, match=why):
        run(text)


def test_plain_scripts_are_not_flow():
    assert not procflow.has_flow(split_sql("SELECT 1; SET SESSION query_max_run_time = '1h'; INSERT INTO t VALUES (1)"))


def test_bound_values_cant_turn_into_comments_or_sql():
    from app import procflow as pf
    assert pf.bind("DELETE FROM t WHERE x > 10-@n AND region = 'eu'", {"n": -1}) == "DELETE FROM t WHERE x > 10-(-1) AND region = 'eu'"
    import pytest
    from app.services import ApiError
    with pytest.raises(ApiError):
        pf.bind("SELECT @x", {"x": float("nan")})
    with pytest.raises(ApiError):
        pf.bind("SELECT @x", {"x": [1, 2]})
    assert pf.tokens(["IF /* then */ @a = 1 THEN"])[0][:2] == ("if", "/* then */ @a = 1")


def test_long_texts_are_read_once():
    import time
    from app import procedures
    t = time.process_time()
    with pytest.raises(ApiError, match="deep"):
        procflow.tree(procflow.tokens(["IF 1=1 THEN " * 20_000]))
    assert len(procflow.tokens(["WHILE 1=1 DO SELECT 1 END IF " * 10_000])) == 30_000
    procedures.check_text("select " + "{{ a }}'' " * 20_000)
    names = " ".join("{{ a%d }}" % i for i in range(18_000))
    procedures.check_text(names)
    assert len(procedures.placeholders(names)) == 18_000
    assert time.process_time() - t < 6
    with pytest.raises(ApiError, match="without quotes"):
        procedures.check_text("select '' , 'x {{ a }}'")
    with pytest.raises(ApiError, match="Too long"):
        procflow.tokens(["select 1 " * 100_000])


def test_values_put_in_are_counted_first():
    with pytest.raises(ApiError, match="Too long"):
        procflow.bind("select " + ",".join(["length(@a)"] * 400), {"a": "x" * 1_000_000})
    assert procflow.bind("select @a, @a, '@a'", {"a": "it's"}) == "select 'it''s', 'it''s', '@a'"


def test_blocks_on_one_piece():
    assert procflow.tokens(["IF (1=1) AND 'THEN' <> '' THEN  SELECT 1 END ELSE IF x BEGIN SELECT 2 END IF"]) == [
        ("if", "(1=1) AND 'THEN' <> ''", "then"), ("sql", "SELECT 1"), ("end",), ("elif", "x", "begin"), ("sql", "SELECT 2"), ("end",)]
    assert procflow.tokens(["SELECT CASE WHEN a THEN 1 ELSE 2 END", "BEGIN", "set @x = 1"]) == [("sql", "SELECT CASE WHEN a THEN 1 ELSE 2 END"), ("set", "x", "1")]
    assert procflow.tokens(["SELECT the_end, weekend FROM t END WHILE", "BREAK "]) == [("sql", "SELECT the_end, weekend FROM t"), ("end",), ("break",)]

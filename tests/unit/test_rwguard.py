"""The eventhouse's cluster-wide system views (other workspaces' event logs, databases, users, jobs) are
refused in people's SQL, in Studio and in the reports service (which keeps an identical copy)."""
import ast
import re

import pytest

from app import rwguard
from app.services import ApiError
from support import repo_path

SUPERSET = repo_path("images/superset/superset_config.py")


@pytest.mark.parametrize("sql", [
    "SELECT * FROM rw_catalog.rw_event_logs",
    "select * from RW_EVENT_LOGS",
    'SELECT * FROM "rw_event_logs"',
    'SELECT * FROM rw_catalog."rw_event_logs" LIMIT 5',
    "SELECT name FROM rw_databases",
    "SELECT * FROM pg_catalog.pg_user",
    "SELECT usename FROM pg_stat_activity",
    "CREATE MATERIALIZED VIEW x AS SELECT * FROM rw_streaming_jobs",
    "SELECT * FROM rw_catalog.rw_something_new_in_rw_4",
    'SELECT * FROM U&"\\0072w_event_logs"',
    "SELECT pg_get_viewdef(1234)",
])
def test_refused(sql):
    assert rwguard.blocked(sql)


@pytest.mark.parametrize("sql", [
    "SELECT * FROM sensor_readings ORDER BY reading_at DESC LIMIT 10",
    "SELECT name FROM rw_catalog.rw_sinks",
    "SELECT name FROM rw_relations WHERE schema_id = 1",
    "SELECT table_name, column_name FROM information_schema.columns",
    "SELECT * FROM pg_catalog.pg_class",
    "CREATE MATERIALIZED VIEW users_5min AS SELECT window_start, count(*) AS n FROM TUMBLE(events, ts, INTERVAL '5 minutes') GROUP BY 1",
    "SELECT tables, columns FROM my_rw_users_copy",
])
def test_allowed(sql):
    assert rwguard.blocked(sql) is None


def test_learned_names_only_risingwaves_own():
    rwguard.learn(["rw_brand_new_view", "columns", "tables", "rw_sinks"])
    try:
        assert rwguard.blocked("SELECT * FROM rw_brand_new_view") == "rw_brand_new_view"
        assert rwguard.blocked("SELECT columns FROM t") is None
        assert rwguard.blocked("SELECT * FROM rw_sinks") is None
    finally:
        rwguard._extra.clear()


_COPIED = ("STARTS", "SHOWS", "_FIRST", "CLUSTER", "started", "blocked", "_COMMENT", "_TEXT", "_nested", "_PIECE", "_ESCAPED", "_EDGE", "_scan", "readings")


def _named(src: str, names) -> dict:
    out = {}
    for n in ast.parse(src).body:
        name = n.name if isinstance(n, ast.FunctionDef) else getattr(getattr(n, "target", None) or getattr(n, "targets", [None])[0], "id", "")
        if name in names:
            out.setdefault(name, []).append(n)
    return out


def _superset_namespace():
    import functools
    got = _named(SUPERSET.read_text(), ("RW_ALLOWED", "RW_BLOCKED", "RW_OUTBOUND", "_WORD", "_extra", *_COPIED))
    ns = {"re": re, "functools": functools, "frozenset": frozenset, "set": set}
    body = sorted((n for ns_ in got.values() for n in ns_), key=lambda n: n.lineno)
    exec(compile(ast.Module(body=body, type_ignores=[]), "superset_config", "exec"), ns)
    ns["ALLOWED"], ns["BLOCKED"] = ns["RW_ALLOWED"], ns["RW_BLOCKED"]
    return ns


def test_supersets_copy_is_the_same_code():
    from pathlib import Path
    here, there = (_named(x, _COPIED) for x in (Path(rwguard.__file__).read_text(), SUPERSET.read_text()))
    assert set(here) == set(_COPIED)
    for k in _COPIED:
        assert [ast.dump(n) for n in here[k]] == [ast.dump(n) for n in there[k]], k


@pytest.mark.parametrize("sql", ["show processlist", "kill '1'", "show databases"])
def test_dollar_quotes_are_told_apart_by_case(sql):
    for q in (f"select $A$ ' $a$ $A$; {sql}; select $a$ ' $a$", f"select $a$ ' $A$ $a$; {sql}; select $A$ ' $A$", f"select E'\\''; {sql}; select '", f"select $$ ' $$; {sql}; select $$ ' $$"):
        assert rwguard.blocked(q) == rwguard.CLUSTER and _superset_namespace()["blocked"](q), q


def test_eventhouse_sql_has_a_longest(monkeypatch):
    import asyncio
    from app import realtime as rt
    monkeypatch.setattr(rt, "info", lambda pid: pytest.fail("no query may reach RisingWave"))
    with pytest.raises(ApiError, match="at most"):
        asyncio.run(rt.sql("p", False, "/*a*/" * 200_000))


def test_superset_copy_is_identical():
    ns = _superset_namespace()
    assert ns["RW_ALLOWED"] == rwguard.ALLOWED
    assert ns["RW_BLOCKED"] == rwguard.BLOCKED and ns["RW_OUTBOUND"] == rwguard.OUTBOUND
    for sql in ("SELECT * FROM rw_event_logs", "SELECT * FROM rw_catalog.rw_sinks", 'SELECT * FROM U&"x"', "SELECT 1",
                "SELECT * FROM file_scan('parquet', 's3', 'r', 'a', 's', 's3://b/x', 'http://seaweed-filer:8888')"):
        assert ns["blocked"](sql) == rwguard.blocked(sql)
    assert "def SQL_QUERY_MUTATOR" in SUPERSET.read_text()


def test_eventhouse_sql_refuses(monkeypatch):
    import asyncio
    from app import realtime as rt
    monkeypatch.setattr(rt, "info", lambda pid: pytest.fail("no query may reach RisingWave"))
    with pytest.raises(ApiError, match="other workspaces"):
        asyncio.run(rt.sql("p", False, "SELECT * FROM rw_catalog.rw_event_logs"))


@pytest.mark.parametrize("sql", [
    "CREATE SOURCE s WITH (connector='iceberg', database.name='hr', table.name='salaries', catalog.credential = secret workspace_identity)",
    'create source s with (connector = \'iceberg\', catalog.credential=SECRET "workspace_identity")',
    "CREATE SOURCE s WITH (catalog.credential = /* x */ secret\n  workspace_identity)",
    "ALTER SOURCE s CONNECTOR WITH (properties.sasl.password = secret kafka_password)",
    "CREATE SECRET mine WITH (backend = 'meta') AS 'x'",
    "DROP SECRET workspace_identity",
    "SELECT '/*'; DROP SECRET workspace_identity",
    "SELECT '--'; DROP SECRET workspace_identity",
    "SELECT '/*'; DROP /* */ SECRET kafka_password",
])
def test_eventhouse_sql_keeps_studios_secrets(monkeypatch, sql):
    """People's SQL runs as the login that owns the workspace identity's secret, so a source made
    with it would read a table past its rules and show it to every eventhouse reader: statements naming a secret are refused."""
    import asyncio
    from app import realtime as rt
    monkeypatch.setattr(rt, "info", lambda pid: pytest.fail("no query may reach RisingWave"))
    with pytest.raises(ApiError, match="secrets|connectors"):          # (refused by either guard)
        asyncio.run(rt.sql("p", True, sql))


@pytest.mark.parametrize("sql", ["SELECT secret, id FROM t", "SELECT * FROM t WHERE note = 'secret workspace' -- secret kafka", "CREATE MATERIALIZED VIEW secrets_seen AS SELECT 1"])
def test_a_word_secret_is_still_fine(sql):
    from app import realtime as rt
    assert not rt.uses_secret(sql)


# ── nothing in people's SQL reaches another server (connectors, file_scan…: RisingWave sits on the platform's networks) ──
@pytest.mark.parametrize("sql", [
    "SELECT * FROM file_scan('parquet', 's3', 'us-east-1', 'ak', 'sk', 's3://b/x.parquet', 'http://studio:8000')",
    'SELECT * FROM "File_Scan"(\'csv\', \'gcs\', \'c\', \'gs://b/x\')',
    "SELECT * FROM postgres_query('sqldb', '5432', 'u', 'p', 'd', 'select 1')",
    "SELECT * FROM mysql_query('10.0.0.5', '3306', 'u', 'p', 'd', 'select 1')",
])
def test_outbound_table_functions_refused_for_everyone(sql):
    assert rwguard.blocked(sql) in rwguard.OUTBOUND and "other servers" in rwguard.message(rwguard.blocked(sql))


@pytest.mark.parametrize("sql", [
    "CREATE SOURCE x (v varchar) WITH (connector='posix_fs', posix_fs.root='/data', match_pattern='*') FORMAT PLAIN ENCODE CSV (without_header='true')",
    "CREATE SOURCE s (v varchar) WITH (CONNECTOR = 's3', s3.endpoint_url = 'http://seaweed-filer:8888')",
    'CREATE TABLE t (a int) WITH ("connector" = \'kafka\', properties.bootstrap.server = \'kafka:9092\')',
    "CREATE SINK s FROM m WITH (connector = 'iceberg', catalog.uri = 'http://studio:8000/api')",
    "create sink s as select 1 as a with (connector='http', url='http://traefik')",
    "ALTER SINK s_to_x CONNECTOR WITH (catalog.uri = 'http://studio:8000')",
    "CREATE CONNECTION c WITH (type = 'kafka', properties.bootstrap.server = 'kafka:9092')",
    "ALTER SECRET kafka_password WITH (backend = 'meta') AS 'x'",
    "CREATE SECRET s WITH (backend = 'hashicorp_vault', addr = 'http://studio:8000') AS 'x'",
    "ALTER TABLE orders FORMAT PLAIN ENCODE PROTOBUF (message = 'm', schema.location = 'file:///proc/1/environ')",
    "ALTER SOURCE src FORMAT UPSERT ENCODE AVRO (schema.registry = 'http://studio:8000')",
    "CREATE FUNCTION f(int) RETURNS int AS f USING LINK 'http://studio:8000'",
    "CREATE FUNCTION f(x int) RETURNS int LANGUAGE javascript AS $$ export function f(x) { return x } $$",
    "create function f(x int) returns int language Python as $$ def f(x): return x $$",
    "CREATE TABLE t (a int) ENGINE = iceberg",
    'SELECT 1 FROM U&"\\0066ile_scan"(1)',
])
def test_outbound_statements_refused_for_writers(sql):
    assert rwguard.blocked(sql) or rwguard.outbound(sql)


@pytest.mark.parametrize("sql", [
    "CREATE MATERIALIZED VIEW m AS SELECT window_start, count(*) FROM TUMBLE(events, ts, INTERVAL '5 minutes') GROUP BY 1",
    "CREATE TABLE notes (id int PRIMARY KEY, body varchar)",
    "CREATE FUNCTION twice(x int) RETURNS int LANGUAGE sql AS 'select x * 2'",
    "SELECT encode(payload, 'base64'), connector_id, file_name FROM events",
    "CREATE SINK s INTO notes FROM m",
    "DROP SOURCE old_feed",
    "INSERT INTO notes VALUES (1, 'a connector to the ERP')",
])
def test_ordinary_streaming_sql_still_goes(sql):
    assert rwguard.blocked(sql) is None
    assert rwguard.outbound(sql) is None or "connector" in sql.lower()      # (a word in a string: refused, the safe side)


def test_eventhouse_sql_refuses_outbound_for_writers_and_readers(monkeypatch):
    import asyncio
    from app import realtime as rt
    monkeypatch.setattr(rt, "info", lambda pid: pytest.fail("no query may reach RisingWave"))
    for can_write in (True, False):
        with pytest.raises(ApiError, match="other servers"):
            asyncio.run(rt.sql("p", can_write, "SELECT * FROM file_scan('parquet', 's3', 'r', 'a', 's', 's3://b/x', 'http://10.0.0.5:9000')"))
    with pytest.raises(ApiError, match="connectors"):
        asyncio.run(rt.sql("p", True, "CREATE SOURCE s (v int) WITH (connector = 's3', s3.endpoint_url = 'http://seaweed-filer:8888')"))


@pytest.mark.parametrize("sql", ["CREATE/**/CONNECTION c WITH (type = 'kafka')", "CREATE /* /* a */ */ CONNECTION c", "CREATE FUNCTION f() RETURNS int LANGUAGE/**/python AS 'x'",
                                 "CREATE FUNCTION f() RETURNS int USING -- x\n LINK 'http://studio:8000'", "CREATE TABLE t (a int) ENGINE/**/= iceberg",
                                 "SELECT '/*'; CREATE /**/ CONNECTION c"])
def test_comments_hide_nothing_that_goes_outside(sql):
    assert rwguard.outbound(sql)


@pytest.mark.parametrize("what", ["connection c with (type = 'kafka')", "function f() returns int language /*x*/ python as 'x'",
                                  "function f() returns int using /*x*/ link 'http://studio:8000'", "table t (a int) engine /*x*/ = iceberg", "secret s"])
@pytest.mark.parametrize("before", ["-- /*\ncreate /* /* */ */ ", "select '--', $$ /* $$; create /* /* */ */ ", "select e'\\'' /*'; create /**/ ",
                                    "select e'\\' /*'; create /* /* */ */ ", "select $a$ ' /* $a$; create/* ' */ ", 'select 1 as "/*"; create -- */\n ', "/* -- */ create /* ' */ "])
def test_no_mix_of_comments_and_texts_hides_anything(before, what):
    assert rwguard.outbound(before + what)
    assert rwguard.blocked(before + "view v as select * from rw_catalog /* /* */ */ . /*x*/ rw_new_in_4")


def test_ordinary_words_go():
    for sql in ("select language from t", "select engine = 'x' from t", "select count(*) /* by language */ from t -- engine = 1",
                "create function f(x int) returns int language sql as 'select 1'"):
        assert rwguard.outbound(sql) is None


def test_reading_long_texts_is_quick():
    import time
    t = time.process_time()
    for sql in ("/*" * 50_000, "$a$" * 50_000 + "/*", "$" * 100_000 + "--", "e'" * 50_000 + "/*", "'" * 99_999 + "--", '"' * 99_999 + "--", "a " * 50_000 + "--"):
        rwguard.outbound(sql)
    assert time.process_time() - t < 8


@pytest.mark.parametrize("sql", ["SHOW PROCESSLIST", "show jobs", "SHOW DATABASES", "show cluster", "show all", "show parameters", "KILL '1:2'", "select 1; /* x */ kill 1",
                                 "CANCEL JOBS 12", "-- a\ncancel job 1", "$$a$$; show jobs", "recover", "alter system set x = 1", 'show "processlist"'])
def test_statements_about_the_whole_cluster(sql):
    assert rwguard.blocked(sql) == rwguard.CLUSTER and "other workspaces" in rwguard.message(rwguard.CLUSTER)


@pytest.mark.parametrize("sql", ["SHOW TABLES", "show materialized views", "SHOW CREATE SINK a", "select '; kill 1'", "(select 1)", "-- x\nselect 1;", "", "select show, kill from t",
                                 "create function f() returns int language sql as $$ select 1; select 2 $$", "insert into t values (1, 'a;b')", "explain select 1", "flush"])
def test_statements_about_ones_own_database(sql):
    assert rwguard.blocked(sql) is None and rwguard.outbound(sql) is None


@pytest.mark.parametrize("sql", ["CREATE TEMP CONNECTION c WITH (type='schema_registry')", "create temporary secret s with (backend='meta') as 'x'", "create or replace temp connection c",
                                 'create function f(x int) returns int language"javascript" as $$ 1 $$', 'create"connection"c with (a=1)'])
def test_nothing_between_the_words_hides_them(sql):
    assert rwguard.outbound(sql)


def test_a_secret_right_before_its_quotes():
    from app import realtime
    assert realtime.uses_secret('create table t (a int) with (x = secret"workspace_identity")')


def test_supersets_copy_refuses_the_same_statements():
    ns = _superset_namespace()
    for sql in ("show processlist", "select 1; kill 1", "/* x */ cancel jobs 1", "select '; kill 1'", "select 1", "show tables"):
        assert bool(ns["blocked"](sql)) == bool(rwguard.blocked(sql)), sql


@pytest.mark.parametrize("sql", ["{}kill '1:6'", "select 1;{}kill '1:6'", "show{}processlist", "{}show databases", "describe fragment 1", "desc{}fragment 2", "explain fragment 1"])
def test_space_hides_nothing_and_fragments_are_everybodys(sql):
    assert rwguard.blocked(sql.replace("{}", " \n" * 3000)) == rwguard.CLUSTER


@pytest.mark.parametrize("sql", ["create function f(a int) returns int language sql as $$ select a+1; $$", "show search_path", "show server_version", "show transaction isolation level",
                                 "show cursors", "show subscription cursors", "show function f", "refresh table t", "describe t", "explain select 1"])
def test_more_ordinary_statements(sql):
    assert rwguard.blocked(sql) is None and rwguard.outbound(sql) is None


def test_supersets_copy_reads_comments_in_comments():
    ns = _superset_namespace()
    for sql in ("/* /* */ */ show processlist", "/* a /* b */ c */ show databases", "show/**/jobs", "select 1; kill '1'"):
        assert ns["blocked"](sql), sql
    for sql in ("select show, kill from t", "select 'show jobs'||'; kill 1'", "/* x */ select a*/*b*/2 from t"):
        assert ns["blocked"](sql) == rwguard.blocked(sql), sql
    for sql in ("select * from t where label = 'Show all'", "select 'please show jobs'"):
        assert ns["blocked"](sql) is None, sql

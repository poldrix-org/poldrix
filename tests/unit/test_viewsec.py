"""Views made with SQL run as their reader unless they say otherwise, and SECURITY INVOKER sticks on a replace."""
import asyncio

import pytest
import trino

from app import services as svc, viewsec
from support import repo_path


@pytest.mark.parametrize("sql, want", [
    ("CREATE VIEW s.v AS SELECT 1", "CREATE VIEW s.v SECURITY INVOKER AS SELECT 1"),
    ("create or replace view v as select 1", "create or replace view v SECURITY INVOKER as select 1"),
    ("-- note\n/* x */ CREATE OR REPLACE VIEW \"lh\".\"s\".\"v\" COMMENT 'it''s AS here' AS SELECT 1",
     "-- note\n/* x */ CREATE OR REPLACE VIEW \"lh\".\"s\".\"v\" COMMENT 'it''s AS here' SECURITY INVOKER AS SELECT 1"),
    ("CREATE VIEW s.v WITH (location = 's3://x/(as)') AS SELECT 1", "CREATE VIEW s.v SECURITY INVOKER WITH (location = 's3://x/(as)') AS SELECT 1"),
    ("CREATE VIEW s.v COMMENT 'c'\nAS\nSELECT 1", "CREATE VIEW s.v COMMENT 'c' SECURITY INVOKER AS\nSELECT 1"),
])
def test_invoker_by_default(sql, want):
    v = viewsec.parse(sql)
    assert v and v.sql == want and v.security == "INVOKER" and v.defaulted


@pytest.mark.parametrize("sql, mode", [
    ("CREATE VIEW s.v SECURITY DEFINER AS SELECT 1", "DEFINER"),
    ("CREATE OR REPLACE VIEW s.v COMMENT 'c' security invoker AS SELECT 1", "INVOKER"),
])
def test_an_explicit_mode_is_kept(sql, mode):
    v = viewsec.parse(sql)
    assert v.sql == sql and v.security == mode and not v.defaulted


@pytest.mark.parametrize("sql", [
    "SELECT 'CREATE VIEW x AS SELECT 1'", "CREATE MATERIALIZED VIEW s.v AS SELECT 1", "CREATE TABLE s.v AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW s.v AS SELECT 1", "DROP VIEW s.v", "CREATE VIEW s.v COMMENT 'open AS SELECT 1",
])
def test_other_statements_are_left_alone(sql):
    assert viewsec.parse(sql) is None


def test_names_and_body():
    v = viewsec.parse('CREATE OR REPLACE VIEW Sales."Big ""One""" AS\n  SELECT * FROM t')
    assert v.name == ["sales", 'Big "One"'] and v.replace and v.body == "SELECT * FROM t"
    assert viewsec.qualified(v, "lh", "dbo") == ["lh", "sales", 'Big "One"']
    assert viewsec.qualified(viewsec.parse("CREATE VIEW v AS SELECT 1"), "lh", "dbo") == ["lh", "dbo", "v"]
    assert viewsec.qualified(viewsec.parse("CREATE VIEW s.v AS SELECT 1"), None, None) is None


class U:
    token = "t"


def _fake_trino(monkeypatch, views: dict, fail_create=False):
    """A Trino of views by name -> SHOW CREATE VIEW text; records what ran."""
    ran = []

    def fake_run(token, query, catalog, schema, limit):
        ran.append(query)
        if query.startswith("SHOW CREATE VIEW"):
            name = query.split(" ", 3)[3]
            if name not in views:
                raise trino.exceptions.TrinoQueryError({"message": f"View '{name}' does not exist", "errorName": "TABLE_NOT_FOUND"})
            return ["Create View"], [[views[name]]]
        if query.startswith("DROP VIEW"):
            views.pop(query.split(" ", 2)[2])
            return [], []
        if query.startswith(("CREATE OR REPLACE VIEW", "CREATE VIEW")) and fail_create and "DEFINER" not in query:
            raise trino.exceptions.TrinoQueryError({"message": "Column 'x' cannot be resolved", "errorName": "COLUMN_NOT_FOUND"})
        return [], []
    monkeypatch.setattr(svc, "_run_sql", fake_run)
    return ran


NAME = '"lh"."executive"."kpi_vs_target"'
DEFINER = f"CREATE VIEW {NAME} SECURITY DEFINER AS\nSELECT * FROM lh.executive.kpi_monthly"


def test_run_sql_writes_invoker_in(monkeypatch):
    ran = _fake_trino(monkeypatch, {})
    asyncio.run(svc.run_sql(U(), "CREATE VIEW executive.v AS SELECT 1", "lh"))
    assert ran == ["CREATE VIEW executive.v SECURITY INVOKER AS SELECT 1"]


def test_replacing_a_definer_view_drops_it_first(monkeypatch):
    """Iceberg's REST view replace keeps trino.run-as-owner: the view would stay DEFINER."""
    views = {NAME: DEFINER}
    ran = _fake_trino(monkeypatch, views)
    asyncio.run(svc.run_sql(U(), "CREATE OR REPLACE VIEW executive.kpi_vs_target AS SELECT * FROM executive.kpi_monthly", "lh"))
    assert ran == [f"SHOW CREATE VIEW {NAME}", "EXPLAIN (TYPE VALIDATE) SELECT * FROM executive.kpi_monthly", f"DROP VIEW {NAME}",
                   f"SHOW CREATE VIEW {NAME}",
                   "CREATE OR REPLACE VIEW executive.kpi_vs_target SECURITY INVOKER AS SELECT * FROM executive.kpi_monthly"]


def test_an_invoker_view_is_replaced_in_place(monkeypatch):
    ran = _fake_trino(monkeypatch, {NAME: f"CREATE VIEW {NAME} SECURITY INVOKER AS\nSELECT 1"})
    asyncio.run(svc.run_sql(U(), "CREATE OR REPLACE VIEW executive.kpi_vs_target SECURITY INVOKER AS SELECT 2", "lh"))
    assert ran == [f"SHOW CREATE VIEW {NAME}", "CREATE OR REPLACE VIEW executive.kpi_vs_target SECURITY INVOKER AS SELECT 2"]


def test_an_explicit_definer_replace_is_left_to_trino(monkeypatch):
    ran = _fake_trino(monkeypatch, {NAME: DEFINER})
    asyncio.run(svc.run_sql(U(), "CREATE OR REPLACE VIEW executive.kpi_vs_target SECURITY DEFINER AS SELECT 2", "lh"))
    assert ran == ["CREATE OR REPLACE VIEW executive.kpi_vs_target SECURITY DEFINER AS SELECT 2"]


def test_the_old_view_is_put_back_when_making_it_fails(monkeypatch):
    views = {NAME: DEFINER}
    ran = _fake_trino(monkeypatch, views, fail_create=True)
    with pytest.raises(svc.ApiError, match="cannot be resolved"):
        asyncio.run(svc.run_sql(U(), "CREATE OR REPLACE VIEW executive.kpi_vs_target AS SELECT x FROM t", "lh"))
    assert ran[-1] == DEFINER and f"DROP VIEW {NAME}" in ran


def test_a_query_that_doesnt_work_leaves_the_old_view(monkeypatch):
    views = {NAME: DEFINER}

    def fake_run(token, query, catalog, schema, limit):
        if query.startswith("SHOW CREATE VIEW"):
            return ["Create View"], [[views[NAME]]]
        if query.startswith("EXPLAIN"):
            raise trino.exceptions.TrinoQueryError({"message": "Table 'lh.executive.nope' does not exist", "errorName": "TABLE_NOT_FOUND"})
        raise AssertionError(query)
    monkeypatch.setattr(svc, "_run_sql", fake_run)
    with pytest.raises(svc.ApiError, match="does not exist"):
        asyncio.run(svc.run_sql(U(), "CREATE OR REPLACE VIEW executive.kpi_vs_target AS SELECT * FROM executive.nope", "lh"))
    assert views == {NAME: DEFINER}


def test_the_owner_refusal_is_explained():
    msg = ("Access Denied: View owner does not have sufficient privileges: View owner '8c3e7a10-0c10-4c10-8c10-00000000a001' "
           "cannot create view that selects from shop_executive.executive.kpi_monthly")
    out = svc.explain(msg, "shop_executive")
    assert "SECURITY INVOKER" in out and "shop_executive.executive.kpi_monthly" in out and svc.ACCESS_HINT not in out
    assert viewsec.is_definer(DEFINER) and not viewsec.is_definer(f"CREATE VIEW {NAME} SECURITY INVOKER AS\nSELECT 'SECURITY DEFINER'")


def test_copies_in_the_images_are_the_same():
    """Notebooks (lh.sql) and pipeline SQL steps talk to Trino themselves: they carry this file."""
    src = repo_path("studio/app/viewsec.py").read_text()
    assert repo_path("images/notebook/poldrix_viewsec.py").read_text() == src, \
        "the copies differ: edit studio/app/viewsec.py and copy it to images/notebook/poldrix_viewsec.py"
    assert repo_path("images/pipelines/poldrix_pipelines/viewsec.py").read_text() == src, \
        "the copies differ: edit studio/app/viewsec.py and copy it to images/pipelines/poldrix_pipelines/viewsec.py"


def test_run_view_without_studio():
    from app import viewsec
    views = {'"lh"."s"."v"': 'CREATE VIEW lh.s.v SECURITY DEFINER AS\nSELECT 1'}
    ran = []

    def run(q):
        ran.append(q)
        if q.startswith("SHOW CREATE VIEW"):
            name = q.split("VIEW ", 1)[1]
            if name not in views:
                raise RuntimeError("not there")
            return [[views[name]]]
        if q.startswith("CREATE OR REPLACE VIEW s.bad"):
            raise RuntimeError("bad query")
        return [[True]]
    assert viewsec.run_view(run, "SELECT 1", "lh", "dbo") == [[True]] and ran == ["SELECT 1"]
    ran.clear()
    viewsec.run_view(run, "CREATE VIEW s.n AS SELECT 1", "lh", "dbo")
    assert ran == ["CREATE VIEW s.n SECURITY INVOKER AS SELECT 1"]                    # (a new view: the default written in)
    ran.clear()
    viewsec.run_view(run, "CREATE OR REPLACE VIEW s.v AS SELECT 2", "lh", "dbo")
    assert ran == ['SHOW CREATE VIEW "lh"."s"."v"', "EXPLAIN (TYPE VALIDATE) SELECT 2", 'DROP VIEW "lh"."s"."v"',
                   "CREATE OR REPLACE VIEW s.v SECURITY INVOKER AS SELECT 2"]          # (DEFINER before: dropped, made again)
    ran.clear()
    views['"lh"."s"."bad"'] = 'CREATE VIEW lh.s.bad SECURITY DEFINER AS\nSELECT 1'
    import pytest
    with pytest.raises(RuntimeError):
        viewsec.run_view(run, "CREATE OR REPLACE VIEW s.bad AS SELECT x", "lh", "dbo")
    assert ran[-1] == 'CREATE VIEW lh.s.bad SECURITY DEFINER AS\nSELECT 1'            # (put back)

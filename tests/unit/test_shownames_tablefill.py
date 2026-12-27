"""Names in place of sign-in names and ids, and which pipeline fills a table."""
import asyncio
import json
import time

import pytest

from app import db, lakefiles, people, shownames, tablefill


@pytest.fixture(autouse=True)
def _clean(fresh_db, monkeypatch):
    shownames.forget()
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "w1" if c == "sales" else None)


def _people(monkeypatch, rows=(), fail=False):
    async def get():
        if fail:
            raise RuntimeError("away")
        return list(rows)
    monkeypatch.setattr(people, "people", get)


def test_people_show_by_name_and_pipelines_by_workspace(monkeypatch):
    _people(monkeypatch, [{"sub": "s1", "username": "ada@example.com", "email": "ada@example.com", "name": "Ada Vos"}])
    db.x("insert into identities (project_id, client_id, sa_user_id) values ('w1', 'ws-1', 'sa1')")
    got = asyncio.run(shownames.of(["s1", "Ada@example.com", "sa1", "service-account-ws-1", "x9", None], {"w1": "Sales"}))
    assert got == {"s1": "Ada Vos", "Ada@example.com": "Ada Vos", "sa1": "Pipelines of Sales",
                   "service-account-ws-1": "Pipelines of Sales", "x9": "x9"}
    # someone who doesn't see that workspace doesn't learn its name
    assert asyncio.run(shownames.of(["sa1"], {}))["sa1"] == "Pipelines of another workspace"


def test_names_from_sign_ins_when_keycloak_is_away(monkeypatch):
    _people(monkeypatch, fail=True)
    db.x("insert into sessions (id, sub, username, name, created_at) values ('a', 's2', 'bo', 'Bo Lind', 1)")
    assert asyncio.run(shownames.of(["s2", "bo"])) == {"s2": "Bo Lind", "bo": "Bo Lind"}


def _pipeline(name, steps, schedules=(), pid="w1"):
    with db.conn() as c:
        return c.execute("insert into pipelines (project_id, name, steps, settings) values (?,?,?,?)",
                         (pid, name, json.dumps(steps), json.dumps({"schedules": list(schedules)}))).lastrowid


COPY = {"kind": "copy", "name": "c", "lakehouse": "sales", "target": "bronze_erp.orders"}


def test_the_pipeline_that_copies_a_table_and_its_state():
    i = _pipeline("pl_orders", [COPY], [{"cron": "0 3 * * *"}])
    db.x("insert into runs (id, pipeline_id, workspace_id, status, created, started, ended) values ('r1',?,'w1','FAILURE',1,2,3)", i)
    db.x("insert into runs (id, pipeline_id, workspace_id, status, created, started, ended) values ('r2',?,'w1','SUCCESS',5,6,7)", i)
    f = tablefill.of("sales", "bronze_erp", "orders")
    assert (f["name"], f["run"], f["status"], f["at"]) == ("pl_orders", "r2", "SUCCESS", 7) and f["next"]
    assert tablefill.of("sales", "bronze_erp", "other") is None and tablefill.of("elsewhere", "a", "b") is None


def test_no_next_run_while_the_schedule_is_off():
    _pipeline("pl_orders", [COPY], [{"cron": "0 3 * * *", "on": False}])
    f = tablefill.of("sales", "bronze_erp", "orders")
    assert f["next"] is None and f["run"] is None and f["status"] is None


def test_a_pipeline_run_by_another_shows_as_the_one_that_starts_it():
    i = _pipeline("pl_orders", [COPY])
    _pipeline("pl_nightly", [{"kind": "pipeline", "name": "p", "target": str(i)}], [{"cron": "0 3 * * *"}])
    assert tablefill.of("sales", "bronze_erp", "orders")["name"] == "pl_nightly"


def test_lake_views_and_notebooks():
    db.x("insert into lake_views (catalog, schema_name, name) values ('sales', 'silver', 'orders')")
    _pipeline("pl_refresh", [{"kind": "refresh", "name": "r", "lakehouse": "sales"}])
    n = _pipeline("pl_book", [{"kind": "notebook", "name": "n", "notebook": "shared/x/nb_gold.ipynb"}])
    for t, kind, via in (("a", "notebook", "shared/x/nb_gold.ipynb"), ("b", "pipeline", f"{n}:nb_gold.ipynb"), ("c", "sql", "Studio")):
        db.x("insert into lineage_writes (out_catalog, out_schema, out_table, src_kind, src, via_kind, via, last_seen) "
             "values ('sales','gold',?,'table','x',?,?,?)", t, kind, via, time.time())
    m = {k: p["name"] for k, p in tablefill.of_lakehouse("sales").items()}
    assert m == {("silver", "orders"): "pl_refresh", ("gold", "a"): "pl_book", ("gold", "b"): "pl_book"}

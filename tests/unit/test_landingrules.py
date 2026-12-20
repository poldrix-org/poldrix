"""A landing carries the rules of what it copies (landingrules.py): a copy of a governed source lands with its masks and
filters, before its first row, without overwriting rules of its own or carrying people of another workspace."""
import json

import pytest

from app import audit, db, landingrules as lr, pipelines as pl, services as svc, tablesecurity

ERP = ("mssql", "erp.test", "1433", "shopdb")
SQL = "SELECT * FROM [Lake].[Purchasing_Suppliers]"
TYPES = {"supplier_id": "integer", "supplier_name": "varchar", "region": "varchar"}


class U:
    username, sub, name = "admin", "s-admin", "Admin"


def copy(lh, target, sql=SQL, conn="shop_erp"):
    return {"kind": "copy", "name": "t_" + target.split(".")[-1], "connection": conn, "sql": sql, "lakehouse": lh, "target": target}


@pytest.fixture
def w(monkeypatch):
    tablesecurity.init()
    pl.init()
    for t in ("table_security", "pipelines"):
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog in ('bronze', 'team', 'other')")
    for cat, pid in (("bronze", "dit"), ("team", "purch"), ("other", "sales")):
        db.x("insert into lakehouses (catalog, project_id) values (?, ?)", cat, pid)
    servers = {"shop_erp": ERP, "erp_copy": ERP, "crm": ("postgres", "crm.test", "5432", "crm")}
    monkeypatch.setattr(lr, "_server", lambda pid, name: servers.get(name))
    opa = []
    monkeypatch.setattr(svc, "write_opa_data", lambda: opa.append(1))
    monkeypatch.setattr(audit, "record", lambda *a, **k: None)
    db.x("insert into pipelines (project_id, name, steps, created_by, created_at) values (?,?,?,?,?)",
         "dit", "Bronze - ERP Purchasing", json.dumps([copy("bronze", "purchasing.suppliers")]), "admin", db.now())
    rules = {"rows": [{"people": ["group:Purchasing"], "filter": "region = 'EU'"}, {"people": ["oidc~someone"], "filter": "true"}],
             "columns": [{"column": "supplier_name", "mask": "redact", "except": ["oidc~someone", "group:Finance"]}]}
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types, resolved, changed_by, changed) "
         "values (?,?,?,?,?,?,?,?,?)", "dit", "bronze", "purchasing", "suppliers", json.dumps(rules), json.dumps(TYPES), "{}", "admin", 0)
    return opa


def rules_of(cat, sch, tbl):
    r = db.q("select * from table_security where catalog=? and schema_name=? and table_name=?", cat, sch, tbl)
    return (json.loads(r[0]["definition"]), json.loads(r[0]["types"]), r[0]["resolved"], r[0]["project_id"]) if r else None


def test_a_copy_of_a_governed_source_lands_with_its_rules(w):
    # the same source, written another way (case, quoting, spacing), through a connection to the same server
    done = lr.carry("purch", [copy("team", "erp.suppliers", sql="select *  from Lake.Purchasing_Suppliers;", conn="erp_copy")], "priya")
    assert done == ["team.erp.suppliers: the rules of bronze.purchasing.suppliers (a copy of the same source)"]
    d, types, resolved, pid = rules_of("team", "erp", "suppliers")
    # groups and everyone go along; a person of the other workspace doesn't (their rule goes, their exception too)
    assert d == {"rows": [{"people": ["group:Purchasing"], "filter": "region = 'EU'"}],
                 "columns": [{"column": "supplier_name", "mask": "redact", "except": ["group:Finance"]}]}
    assert types == TYPES and resolved == "" and pid == "purch"           # (stored before the table exists; closed until worked out)
    assert w == [1]                                                       # the permission service hears of it
    assert lr.carry("purch", [copy("team", "erp.suppliers")]) == []      # once


def test_nothing_is_overwritten_or_carried_where_it_does_not_belong(w):
    mine = {"rows": [], "columns": [{"column": "region", "mask": "null", "except": []}]}
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types, resolved, changed_by, changed) "
         "values (?,?,?,?,?,?,?,?,?)", "purch", "team", "erp", "suppliers", json.dumps(mine), json.dumps(TYPES), "{}", "elena", 0)
    assert lr.carry("purch", [copy("team", "erp.suppliers")]) == [] and rules_of("team", "erp", "suppliers")[0] == mine
    assert lr.carry("purch", [copy("team", "erp.people", sql="SELECT * FROM [Lake].[Application_People]")]) == []   # another source
    assert lr.carry("purch", [copy("team", "erp.crm_suppliers", conn="crm")]) == []                               # another server
    assert lr.carry("purch", [copy("other", "erp.suppliers")]) == []      # another workspace's lakehouse: not this pipeline's to govern
    assert lr.carry("purch", [copy("team", "Files/erp/suppliers")]) == []  # files, not a table
    assert w == []


def test_rules_for_people_only_close_the_rows_rather_than_open_them(w):
    only = {"rows": [{"people": ["oidc~someone"], "filter": "true"}], "columns": []}
    db.x("update table_security set definition=? where catalog='bronze'", json.dumps(only))
    lr.carry("purch", [copy("team", "erp.suppliers")])
    assert rules_of("team", "erp", "suppliers")[0] == {"rows": [lr.CLOSED], "columns": []}


def test_saving_and_launching_a_pipeline_carry_them(w, monkeypatch):
    seen = []
    monkeypatch.setattr(lr, "carry", lambda pid, steps, by="": seen.append((pid, [s["target"] for s in steps])) or [])
    for f in ("validate", "check_calls", "_keep_job", "_no_schedule_if_streaming"):
        monkeypatch.setattr(pl, f, lambda *a, **k: None)
    from app import triggers
    triggers.init()
    i = pl.create("purch", "ERP landing", [copy("team", "erp.suppliers")], "", U, {})
    pl.update("purch", i, "ERP landing", [copy("team", "erp.suppliers"), copy("team", "erp.more")], "")
    assert seen == [("purch", ["erp.suppliers"]), ("purch", ["erp.suppliers", "erp.more"])]
    class Carried(Exception):
        pass

    def stop(pid, steps, by=""):
        seen.append((pid, [s["target"] for s in steps], by))
        raise Carried                                                    # (what comes after needs a platform)
    monkeypatch.setattr(lr, "carry", stop)
    monkeypatch.setattr(pl, "identity", lambda pid: {"sa_user_id": "sa"})
    from app import recycle
    monkeypatch.setattr(recycle, "workspaces", lambda: set())
    with pytest.raises(Carried):                                         # every run, scheduled ones too, goes through launch_spec
        pl.launch_spec({"id": i, "project_id": "purch", "steps": [copy("team", "erp.x")], "settings": {}}, "schedule", "schedule")
    assert seen[-1] == ("purch", ["erp.x"], "schedule")

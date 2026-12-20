"""Table rules and access: rules follow a renamed table (and a rename that would lose them is refused by the engine and the
catalog), OPA's file is written or retried, a product's owner decides only while still in the workspace."""
import asyncio
import json
import os

import pytest

from app import config, db, services as svc, tablesecurity
from support import repo_path


def run(c):
    return asyncio.run(c)


def test_a_rule_whose_write_failed_is_written_again_and_shown(monkeypatch):
    """F: a failed write of OPA's file used to wait for the next change; now every refresh tries again, and Status says so."""
    db.init()
    tablesecurity.init()
    svc.OPA_PUBLISHED.update(sha="", failed_since=0.0, error="")
    real = os.replace
    broken = {"v": True}

    def replace(a, b):
        if broken["v"]:
            raise OSError(28, "No space left on device")
        return real(a, b)
    monkeypatch.setattr(os, "replace", replace)
    with pytest.raises(OSError):
        svc.write_opa_data()
    assert svc.OPA_PUBLISHED["failed_since"] and "space" in svc.OPA_PUBLISHED["error"]
    broken["v"] = False
    db.x("delete from table_security")
    assert run(tablesecurity.refresh()) is False                  # (nothing changed in the database: written anyway)
    assert svc.OPA_PUBLISHED["failed_since"] == 0.0 and json.loads(open(config.OPA_DATA_FILE).read())["catalog_managers"]
    sha = svc.OPA_PUBLISHED["sha"]
    calls = []
    monkeypatch.setattr(os, "replace", lambda a, b: calls.append(1) or real(a, b))
    svc.write_opa_data(force=False)                               # (already there: not written again)
    assert calls == [] and svc.OPA_PUBLISHED["sha"] == sha


def test_a_rename_takes_the_rules_along(monkeypatch):
    """E: rules are kept by name; a renamed table was open under its new name."""
    from app import lakefiles
    db.init()
    tablesecurity.init()
    db.x("delete from table_security")
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types, resolved) values "
         "('p', 'lh', 'bronze', 't', '{\"rows\": [], \"columns\": []}', '{}', '{\"x\": 1}')")
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "p")
    from app import sharing
    sharing.init()
    seen = []

    async def refresh(pids=None):
        return False

    async def wait(c, s, t):
        seen.append(("opa has", c, s, t))
    monkeypatch.setattr(tablesecurity, "refresh", refresh)
    monkeypatch.setattr(tablesecurity, "_wait_opa", wait)
    assert tablesecurity.renamed_by("ALTER TABLE bronze.t RENAME TO silver.t", "lh", "dbo") == (("lh", "bronze", "t"), ("lh", "silver", "t"))
    assert tablesecurity.renamed_by("alter table lh.bronze.t rename to u", None, None) == (("lh", "bronze", "t"), ("lh", "bronze", "u"))
    assert tablesecurity.renamed_by("ALTER TABLE bronze.other RENAME TO silver.other", "lh", "dbo") is None     # (no rules: as it was)
    assert tablesecurity.renamed_by("ALTER TABLE bronze.t ADD COLUMN c int", "lh", "dbo") is None

    def names():
        return {(r["schema_name"], r["table_name"]) for r in db.q("select * from table_security")}

    async def ok():
        seen.append(("renamed", names()))
        return [], []
    run(tablesecurity.rename_with_rules(ok, ("lh", "bronze", "t"), ("lh", "silver", "t")))
    assert seen[0] == ("opa has", "lh", "silver", "t") and seen[1] == ("renamed", {("bronze", "t"), ("silver", "t")})
    assert names() == {("silver", "t")}                           # (after: only the new name, its rules as they were)
    assert json.loads(db.q("select resolved from table_security")[0]["resolved"]) == {"x": 1}

    async def fails():
        raise RuntimeError("Trino said no")
    with pytest.raises(RuntimeError):
        run(tablesecurity.rename_with_rules(fails, ("lh", "silver", "t"), ("lh", "gold", "t")))
    assert names() == {("silver", "t")}                           # (a rename that failed leaves them where they were)


def test_the_engine_and_the_catalog_refuse_renames_that_lose_rules():
    rego = repo_path("deploy/opa-security.rego").read_text()
    assert "rename_loses_rules if {" in rego and 'input.action.operation == "RenameTable"' in rego
    assert "not rename_loses_rules" in repo_path("deploy/opa-policies.sh").read_text()
    from app import catalogguard as cg
    wid = "0b5e4a3a-3c55-4d8a-9a43-2f6d3b1b8c01"
    d = {"security": {"lh": {"bronze": {"t": {"exempt": ["writer"]}}}}, "guard": {"warehouses": {wid: "lh"}, "services": ["trino"]}}
    import base64
    tok = "x." + base64.urlsafe_b64encode(json.dumps({"sub": "writer"}).encode()).decode().rstrip("=") + ".y"
    why = cg.refused(d, "POST", f"/catalog/v1/{wid}/tables/rename", [f"Bearer {tok}"])
    assert "rename with SQL" in why                               # (even a writer the rules don't limit: Spark can't take them along)
    t2 = "x." + base64.urlsafe_b64encode(json.dumps({"sub": "trino"}).encode()).decode().rstrip("=") + ".y"
    assert cg.refused(d, "POST", f"/catalog/v1/{wid}/tables/rename", [f"Bearer {t2}"]) == ""     # (Trino's own: OPA decided)
    assert cg.refused(d, "GET", f"/catalog/v1/{wid}/namespaces/bronze/tables/t", [f"Bearer {tok}"]) == ""


def test_a_rename_takes_the_tables_shares_along():
    from app import sharing
    sharing.init()
    db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, warehouse_id, table_id, policy) "
         "values ('p1','lh','dbo','t','p2','x',0,'wh','tid','within')")
    db.x("insert or ignore into table_grants values ('lh','dbo','t','wh','tid','oidc~a')")
    tablesecurity.follow_rename(("lh", "dbo", "t"), ("lh", "dbo", "t2"))
    assert db.q("select table_name from table_shares where catalog='lh'")[0]["table_name"] == "t2"
    assert db.q("select table_name from table_grants where catalog='lh'")[0]["table_name"] == "t2"


def test_a_product_owner_who_left_the_workspace_no_longer_decides(monkeypatch):
    """A product's owner approves requests, makes it public and hands it over only while they still
    have a role in the producing workspace; the domain's owners always may."""
    from app import auth, productsubs, productwarranty, products as pr
    p = {"id": 1, "project_id": "p", "owner_sub": "olga"}
    olga = auth.User(sid="s", sub="olga", username="olga", name="Olga", token="x")
    dom = auth.User(sid="s", sub="dora", username="dora", name="Dora", token="x")
    monkeypatch.setattr(pr, "_domain_roles", lambda user, p_: {"owner"} if user.sub == "dora" else set())
    left = {"v": False}

    async def owner_left(p_):
        return left["v"]
    monkeypatch.setattr(productwarranty, "owner_left", owner_left)
    assert run(productsubs.decides(olga, p)) and run(productsubs.decides(dom, p))
    left["v"] = True
    assert not run(productsubs.decides(olga, p)) and run(productsubs.decides(dom, p))

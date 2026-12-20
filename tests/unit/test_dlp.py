"""The private data policy: unmasked private columns can't leave a workspace when it blocks; masked or unnamed ones can."""
import json

import pytest

from app import datagov, db, dlp, privatedata
from app.services import ApiError


@pytest.fixture
def setup(monkeypatch):
    db.init(); dlp.init(); privatedata.init(); datagov.init()
    from app import shortcuts, tablesecurity
    tablesecurity.init(); shortcuts.init()           # (a person's masks look through shortcuts to the table underneath)
    for t in ("dlp_policy", "private_columns", "table_security"):
        db.x(f"delete from {t}")
    db.x("insert into private_columns values (?,?,?,?,?,?,?,?)", "lh", "crm", "people", "email", "email", 0.9, "", 0)
    db.x("insert into private_columns values (?,?,?,?,?,?,?,?)", "lh", "crm", "people", "phone", "phone", 0.9, "", 0)
    monkeypatch.setattr(datagov, "table_domain", lambda pid, ref: {"id": 7, "name": "Sales"})
    yield


def test_unmasked_minus_masks(setup):
    assert set(dlp.unmasked("lh", "crm", "people")) == {"email", "phone"}
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition) values (?,?,?,?,?)",
         "p", "lh", "crm", "people", json.dumps({"columns": [{"column": "email", "mask": "redact"}]}))
    assert set(dlp.unmasked("lh", "crm", "people")) == {"phone"}


def test_a_data_products_masks_count(setup):
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition) values (?,?,?,?,?)", "p", "lh", "crm", "people",
         json.dumps({"rows": [], "columns": [], "model": {"product": "P", "columns": [{"column": "phone", "mask": "last4", "except": [], "rule": "r"}]}}))
    assert set(dlp.unmasked("lh", "crm", "people", product=True)) == {"email"}          # (for its subscribers)
    assert set(dlp.unmasked("lh", "crm", "people")) == {"email", "phone"}              # (the table itself: its readers see the phone)
    dlp.set_level("domain:7", "block", "x")
    with pytest.raises(ApiError, match="phone"):
        dlp.check_download("p", "SELECT phone FROM crm.people", "lh", "crm")
    with pytest.raises(ApiError, match="phone"):
        dlp.check_share("p", "lh", "crm", "people")
    with pytest.raises(ApiError, match="email"):
        dlp.check_share("p", "lh", "crm", "people", product=True)
    assert dlp.check_download("p", "SELECT id FROM crm.people", "lh", "crm") == ""


def test_sharing_blocked_warned_or_free(setup):
    assert dlp.check_share("p", "lh", "crm", "people") == ""              # (off)
    dlp.set_level("platform", "warn", "x")
    assert "aren't masked" in dlp.check_share("p", "lh", "crm", "people")
    dlp.set_level("domain:7", "block", "x")                               # (the domain's is stricter: it holds)
    with pytest.raises(ApiError, match="private data policy"):
        dlp.check_share("p", "lh", "crm", "people")
    assert dlp.check_share("p", "lh", "crm", "orders") == ""              # (no private columns)


def test_downloads_by_the_columns_they_read(setup):
    dlp.set_level("platform", "block", "x")
    for sql in ("SELECT * FROM crm.people", "SELECT name, email FROM lh.crm.people", "SELECT p.phone FROM crm.people p JOIN crm.orders o ON o.id = p.id"):
        with pytest.raises(ApiError, match="downloaded"):
            dlp.check_download("p", sql, "lh")
    for sql in ("SELECT name, city FROM crm.people", "SELECT * FROM crm.orders", "SELECT count(*) FROM crm.people"):
        assert dlp.check_download("p", sql, "lh") == ""


def test_downloads_fail_closed_when_the_columns_cant_be_told(setup, monkeypatch):
    # what the parser can't follow (table functions, a star inside an expression, unreadable SQL) counts as reading every
    # private column of the workspace's tables: blocked, not let through
    monkeypatch.setattr(privatedata, "tables_with", lambda pid: ["lh.crm.people"])
    dlp.set_level("platform", "block", "x")
    for sql in ("SELECT * FROM TABLE(exclude_columns(input => TABLE(crm.people), columns => DESCRIPTOR(name)))",
                "SELECT row(p.*) FROM crm.people p", "SELECT FROM WHERE (("):
        with pytest.raises(ApiError, match="downloaded"):
            dlp.check_download("p", sql, "lh")
    assert dlp.check_download("p", "SELECT name FROM crm.people", "lh") == ""


def test_metadata_statements_hold_no_data(setup, monkeypatch):
    """SHOW SCHEMAS, DESCRIBE: names, no rows (seen refused: an admin listing a lakehouse's schemas). SHOW STATS shows a
    column's lowest and highest values, and a second statement could read anything: those stay checked."""
    monkeypatch.setattr(privatedata, "tables_with", lambda pid: ["lh.crm.people"])
    dlp.set_level("platform", "block", "x")
    for sql in ("SHOW SCHEMAS FROM lh", "  -- which?\nshow tables from lh.crm", "DESCRIBE crm.people", "SHOW CREATE VIEW crm.v",
                "show columns from crm.people;"):
        assert dlp.check_download("p", sql, "lh") == "", sql
    for sql in ("SHOW STATS FOR crm.people", "SHOW  STATS FOR (SELECT ssn FROM crm.people)", "SHOW\nSTATS FOR crm.people", "SHOW TABLES; SELECT * FROM crm.people", "SELECT * FROM crm.people -- show"):
        with pytest.raises(ApiError, match="downloaded"):
            dlp.check_download("p", sql, "lh")
    with pytest.raises(ApiError, match="downloaded"):
        dlp.check_download("p", "SHOW SCHEMAS", "lh", unknown=True)


def test_results_leaving_without_a_known_workspace(setup, monkeypatch):
    # MCP without a lakehouse, a Superset export it can't follow: what can't be told is checked against every private
    # table on the platform, and nothing is named; a query that reads no table at all reads nothing private
    from app import lakefiles
    monkeypatch.setattr(lakefiles, "project_of", lambda catalog: None)
    dlp.set_level("platform", "block", "x")
    for sql in ("SELECT 1", "SELECT current_date", "SELECT 1 UNION SELECT 2", "VALUES (1)"):
        assert dlp.check_download(None, sql, "") == ""
    with pytest.raises(ApiError) as e:
        dlp.check_download(None, "SELECT row(p.*) FROM other.people p", "")
    assert "crm" not in str(e.value) and "can't be told" in str(e.value)
    with pytest.raises(ApiError, match="can't be told"):
        dlp.check_download(None, "", "", unknown=True)                     # (Superset couldn't find what it exports)
    with pytest.raises(ApiError, match="crm.people"):
        dlp.check_download(None, "SELECT email FROM lh.crm.people", "")    # (named plainly: checked as such)
    assert dlp.check_download(None, "SELECT name FROM lh.crm.people", "") == ""
    db.x("delete from private_columns")
    assert dlp.check_download(None, "", "", unknown=True) == ""           # (no private data anywhere: nothing to stop)


def test_superset_exports_ask_studio(setup, monkeypatch):
    import asyncio
    from app import api, tenant
    tenant.init(); db.x("delete from tenant_settings")
    from app import lakefiles
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "p" if c == "lh" else None)
    check = lambda **b: asyncio.run(api.internal_superset_download_check(b))
    assert check(sql="SELECT email FROM crm.people", catalog="lh", schema="crm") == {"ok": True, "warning": ""}
    dlp.set_level("platform", "block", "x")
    r = check(sql="SELECT email FROM crm.people", catalog="lh", schema="crm", sub="s1")
    assert r["ok"] is False and "private data policy" in r["message"]
    assert check(sql="SELECT name FROM crm.people", catalog="lh", schema="crm")["ok"] is True
    assert check(sql="", unknown=True, catalog="", schema="")["ok"] is False                 # (can't tell: refused)
    assert check(sql="SELECT * FROM t", catalog="~eventhouse", schema="public")["ok"] is True  # (no private data scan there)
    tenant.set_("downloads", False, "x")
    r = check(sql="SELECT name FROM crm.people", catalog="lh", schema="crm")
    assert r["ok"] is False and "turned off" in r["message"]
    assert asyncio.run(api.internal_superset_downloads()) == {"on": False}


def test_mcp_rows_follow_the_downloads_switch(setup):
    from app import mcp_server, results, tenant
    tenant.init(); db.x("delete from tenant_settings")
    assert mcp_server._cap(2000) == 2000 and mcp_server._cap(9000) == 5000 and mcp_server._cap(2000, 1000) == 1000
    tenant.set_("downloads", False, "x")
    assert mcp_server._cap(2000) == results.SHOWN and mcp_server._cap(100) == 100 and mcp_server._cap(0) == 1


def test_a_mask_counts_only_for_whom_it_holds(setup):
    # (the query engine shows the workspace's writers and a mask's exceptions the raw values: what they take away isn't masked)
    from app import tablesecurity
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, resolved) values (?,?,?,?,?,?)",
         "p", "lh", "crm", "people", json.dumps({"rows": [], "columns": [{"column": "email", "mask": "redact", "except": ["oidc~ann"]},
                                                                          {"column": "phone", "mask": "last4", "except": []}]}),
         json.dumps({"exempt": ["writer"], "users": {"ann": {"rows": [], "masks": {"phone": "x"}},
                                                     "bob": {"rows": [], "masks": {"email": "x", "phone": "x"}}},
                     "default": {"rows": [], "masks": {"email": "x", "phone": "x"}}}))
    dlp.set_level("platform", "block", "x")
    assert dlp.check_download("p", "SELECT email, phone FROM crm.people", "lh", "crm") == ""                # (anybody: masked)
    assert dlp.check_download("p", "SELECT email, phone FROM crm.people", "lh", "crm", sub="bob") == ""     # (masked for bob)
    with pytest.raises(ApiError, match="email"):                                                           # (ann: the email raw)
        dlp.check_download("p", "SELECT email, phone FROM crm.people", "lh", "crm", sub="ann")
    assert dlp.check_download("p", "SELECT phone FROM crm.people", "lh", "crm", sub="ann") == ""
    with pytest.raises(ApiError, match="email.*phone|phone.*email"):                                       # (a writer: all raw)
        dlp.check_download("p", "SELECT email, phone FROM crm.people", "lh", "crm", sub="oidc~writer")
    assert set(tablesecurity.for_person("bob", "lh.crm.people")["masked"]) == {"email", "phone"}

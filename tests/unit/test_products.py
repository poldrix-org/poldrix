"""Data products (products.py, docs/data-products.md): drafts, the domain's review, versions as views."""
import asyncio
from types import SimpleNamespace as U

import pytest

from app import datagov, db, lakefiles, products as pr, shortcuts
from app.services import ApiError

PRIYA = U(sub="s-priya", username="priya", name="Priya", kind="user")      # drafts it (writes in the workspace)
DANA = U(sub="s-dana", username="dana", name="Dana", kind="user")          # the domain's owner
SAM = U(sub="s-sam", username="sam", name="Sam", kind="user")              # the domain's steward
EVE = U(sub="s-eve", username="eve", name="Eve", kind="user")              # nobody in particular


@pytest.fixture(autouse=True)
def setup(monkeypatch):
    db.init(); datagov.init(); pr.init(); shortcuts.init()
    for t in ("products", "product_versions", "domains", "domain_people", "workspace_domains", "table_columns"):
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog in ('sales_lh', 'other_lh')")
    db.x("insert into lakehouses (catalog, project_id, warehouse_id) values ('sales_lh', 'p-sales', 'wh1')")
    db.x("insert into lakehouses (catalog, project_id, warehouse_id) values ('other_lh', 'p-other', 'wh2')")
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"sales_lh": "p-sales", "other_lh": "p-other"}.get(c))
    datagov.remember_columns("sales_lh", "dbo", "orders", [("id", "bigint"), ("amount", "decimal(10,2)"), ("email", "varchar")])
    datagov.remember_columns("sales_lh", "dbo", "customers", [("id", "bigint"), ("name", "varchar")])
    did = datagov.save_domain(None, "Sales", "", "admin")
    datagov.set_person(did, {"sub": DANA.sub, "name": "Dana"}, "owner", True, "admin")
    datagov.set_person(did, {"sub": SAM.sub, "name": "Sam"}, "steward", True, "admin")
    db.x("insert into workspace_domains values ('p-sales', ?, 'admin', 0)", did)

    async def powers(user, pid, ref=None):
        w = user is PRIYA or user is DANA
        return {"member": w, "write": w, "admin": False, "domain": None, "domain_roles": set(), "platform_admin": False, "ws_domain": None}
    monkeypatch.setattr(datagov, "powers", powers)

    async def reload(*a):
        return True
    monkeypatch.setattr(datagov, "reload_columns", reload)
    ran = []

    async def run(p, user, sqls):
        ran.extend(sqls)
    monkeypatch.setattr(pr, "_run", run)
    yield ran


def _draft(**kw):
    return pr.create(PRIYA, "p-sales", "sales_lh", "Sales orders", description="Every order, for finance and sales.",
                     tables=kw.pop("tables", ["dbo.orders"]), terms="Internal reporting only.", tags=["internal"],
                     warranty={"fresh_by": "daily 07:00", "checks": "fresh, no_nulls", "support": "#sales-data"}, **kw)


def _p(user, p):
    return asyncio.run(pr.powers(user, pr.get(p["id"])))


def test_a_draft_goes_through_the_domains_review(setup):
    p = _draft()
    assert p["status"] == "draft" and p["slug"] == "sales_orders" and p["warranty"]["checks"] == ["fresh", "no_nulls"]
    assert _p(EVE, p)["see"] is False                                   # (a draft: the workspace's and the domain's)
    assert _p(SAM, p)["see"] and not _p(SAM, p)["review"]               # (not sent yet)
    p = pr.send(PRIYA, p)
    assert [x["name"] for x in pr.to_review(SAM)] == ["Sales orders"] and pr.to_review(PRIYA) == []
    assert _p(SAM, p)["review"] and not _p(PRIYA, p)["review"]
    p = pr.decline(SAM, p, "Say which currency amount is in.")
    assert p["status"] == "draft" and p["answer"].startswith("Say which")
    p = pr.update(PRIYA, pr.send(PRIYA, p), description="Every order (amounts in EUR).")
    assert p["status"] == "draft"                                       # (changed while in review: back to draft)
    p = pr.send(PRIYA, p)
    got = asyncio.run(pr.publish(SAM, p))
    assert got["published"] == "1.0.0" and got["status"] == "published"
    v = pr.latest(p["id"])
    assert v["reviewed_by"] == "Sam" and not v["self_published"]
    assert setup == ['CREATE SCHEMA IF NOT EXISTS "sales_lh"."product_sales_orders"',
                     'CREATE OR REPLACE VIEW "sales_lh"."product_sales_orders"."orders__v1_0" SECURITY DEFINER AS '
                     'SELECT "id", "amount", "email" FROM "sales_lh"."dbo"."orders"']      # (runs as the workspace: productdefiner.py)
    assert _p(EVE, p)["see"] and pr.out(pr.get(p["id"]))["warranty_status"]["state"] == "Stated, not yet measured"


def test_what_must_be_there_before_review():
    p = pr.create(PRIYA, "p-sales", "sales_lh", "Bare")
    for missing, fix in (("table", {"tables": ["dbo.orders"]}), ("Describe", {"description": "x"}), ("terms", {"terms": "y"})):
        with pytest.raises(ApiError, match=missing):
            pr.send(PRIYA, p)
        p = pr.update(PRIYA, p, **fix)
    db.x("delete from workspace_domains")
    with pytest.raises(ApiError, match="in a domain"):
        pr.send(PRIYA, p)


def test_a_domain_owners_own_draft_can_go_out_unreviewed(setup):
    p = pr.create(DANA, "p-sales", "sales_lh", "Customers", description="d", tables=["dbo.customers"], terms="t")
    assert _p(DANA, p)["self_publish"] and not _p(SAM, p)["self_publish"]
    assert not _p(DANA, _draft())["self_publish"]                       # (Priya's work: not Dana's to publish unreviewed)
    asyncio.run(pr.publish(DANA, p))
    v = pr.latest(p["id"])
    assert v["self_published"] and pr.out(pr.get(p["id"]))["version"]["reviewed_by"] == "published without review"


def test_versions_from_what_changed(setup):
    p = _draft(tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "amount"]}])
    asyncio.run(pr.publish(DANA, pr.send(DANA, p)))                       # (Dana sent it: hers, unreviewed; 1.0.0)
    p = pr.update(PRIYA, pr.get(p["id"]), warranty={"response": "1 working day"})
    assert pr.out(pr.get(p["id"]), see_draft=True)["draft"]["next"]["kind"] == "patch"
    setup.clear()
    assert asyncio.run(pr.publish(DANA, pr.send(DANA, p)))["published"] == "1.0.1" and setup == []     # (a patch: no view changes)
    p = pr.update(PRIYA, pr.get(p["id"]), tables=["dbo.orders", "dbo.customers"])                    # (more columns, a table more)
    assert asyncio.run(pr.publish(DANA, pr.send(DANA, p)))["published"] == "1.1.0"
    assert {s.split(".")[2].split(" ")[0] for s in setup if "VIEW" in s} == {'"orders__v1_1"', '"customers__v1_1"'}
    datagov.remember_columns("sales_lh", "dbo", "orders", [("id", "bigint"), ("amount", "varchar"), ("email", "varchar")])
    p = pr.update(PRIYA, pr.get(p["id"]), description="Amount now text.")
    got = asyncio.run(pr.publish(DANA, pr.send(DANA, p)))
    assert got["published"] == "2.0.0" and [v["version"] for v in pr.versions(p["id"])] == ["2.0.0", "1.1.0", "1.0.1", "1.0.0"]
    assert pr.bump(pr.latest(p["id"]), {"orders": [["id", "bigint"]]})[1] == ["orders.amount is gone", "orders.email is gone", "customers is gone"]


def test_unchanged_back_to_published_and_nothing_to_send():
    p = _draft()
    asyncio.run(pr.publish(DANA, pr.send(DANA, p)))
    p = pr.update(PRIYA, pr.get(p["id"]), terms="Changed.")
    assert p["status"] == "draft"
    p = pr.update(PRIYA, p, terms="Internal reporting only.")
    assert p["status"] == "published"
    with pytest.raises(ApiError, match="Nothing changed"):
        pr.send(PRIYA, p)


def test_what_isnt_taken():
    with pytest.raises(ApiError, match="lakehouse"):
        pr.create(PRIYA, "p-sales", "other_lh", "X")                     # (another workspace's lakehouse)
    with pytest.raises(ApiError, match="doesn't know"):
        pr.create(PRIYA, "p-sales", "sales_lh", "X", tables=["dbo.nope"])
    with pytest.raises(ApiError, match="No column"):
        pr.create(PRIYA, "p-sales", "sales_lh", "X", tables=[{"schema": "dbo", "table": "orders", "columns": ["nope"]}])
    with pytest.raises(ApiError, match="No tag"):
        pr.create(PRIYA, "p-sales", "sales_lh", "X", tags=["secret"])
    datagov.remember_columns("sales_lh", "fin", "orders", [("id", "bigint")])
    with pytest.raises(ApiError, match="Two tables named orders"):
        pr.create(PRIYA, "p-sales", "sales_lh", "X", tables=["dbo.orders", "fin.orders"])
    _draft()
    with pytest.raises(ApiError, match="already"):
        _draft()
    p = pr.create(PRIYA, "p-sales", "sales_lh", "Sales-orders!")
    assert p["slug"] == "sales_orders_2"
    pr.delete(p)
    q = pr.get("Sales orders")
    asyncio.run(pr.publish(DANA, pr.send(DANA, q)))
    with pytest.raises(ApiError, match="published product isn't deleted"):
        pr.delete(pr.get(q["id"]))


def test_a_shortcut_brings_another_workspaces_table_in(monkeypatch):
    datagov.remember_columns("other_lh", "gold", "fx", [("day", "date"), ("rate", "double")])
    monkeypatch.setattr(datagov, "shortcut_source", lambda c, s, t: ("p-other", ["other_lh", "gold", "fx"]) if (s, t) == ("dbo", "fx") else None)
    p = pr.create(PRIYA, "p-sales", "sales_lh", "Rates", tables=["dbo.fx"])
    assert pr.interface(p) == {"fx": [["day", "date"], ["rate", "double"]]}
    assert "another workspace's table" in pr.out(pr.get(p["id"]), see_draft=True)["draft"]["cant_subscribe"]   # (said before it's published)


def test_search_finds_published_products_by_words_anywhere():
    p = _draft()
    assert pr.search("orders") == []                                    # (drafts: not in the catalog)
    asyncio.run(pr.publish(DANA, pr.send(DANA, p)))
    assert [x["name"] for x in pr.search("orders email")] == ["Sales orders"]       # (a column name)
    assert [x["name"] for x in pr.search("internal")] == ["Sales orders"]           # (a tag)
    assert pr.search("customers") == []
    did = datagov.domains()[0]["id"]
    assert len(pr.search("", did)) == 1 and pr.search("", did + 1) == []
    assert [x["name"] for x in pr.search("orders", published_only=False)] == ["Sales orders"]

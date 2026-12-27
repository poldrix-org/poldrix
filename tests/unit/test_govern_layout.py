"""Governance's to-do and a domain: one line per table with one button, grouped by whose it is, filtered by domain."""
import re

import pytest

from app import datagov, db, waiting
from tablepages import SALES, web  # noqa: F401 — (the fixture)

ISSUE = {"private": "private data not masked", "quality": "quality checks fail", "undescribed": "no description", "owner": "no owner",
         "copied": "copied from somewhere", "asked": "Ann Bell asked for certification"}


def words(html):
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html))


def row(table, kinds, domain, own=False, role="steward", **more):
    return {"pid": SALES, "workspace": "Sales", "catalog": "sales_lh", "schema": "gold", "table": table, "kinds": list(kinds), "issues": [ISSUE[k] for k in kinds],
            "domain_id": domain, "owner_sub": "bob" if own else None, "steward_sub": None, "private": [], "copies": [], "why": "yours" if own else "your domain", "role": role, **more}


def test_one_button_per_table_for_the_most_pressing():
    t = row("customers", ["undescribed", "owner", "private", "copied"], 1, private=["email"], copies=["copy of WWI Orders"])
    got = datagov.shown(t)
    assert [n[0] for n in got["needs"]] == ["private data not masked", "copied data", "no description", "no owner"]       # (the most serious first)
    assert got["act"][0] == "Mask it" and got["act"][1].startswith(f"/w/{SALES}/lh/sales_lh?schema=gold&table=customers") and got["act"][1].endswith("#security")
    assert got["what"] == "Holds email addresses · copy of WWI Orders"
    got = datagov.shown(t, member=False)                       # (can't open the workspace: what they can do, on the governance page)
    assert got["act"] == ("Who can mask it", f"/governance/t/{SALES}/sales_lh/gold/customers#gov-facts")
    assert not any(h.startswith("/w/") for _, _, h in got["needs"])
    assert datagov.shown(row("x", ["quality"], 1), member=False)["act"][0] == "Who can fix it"


def test_a_copys_line_names_the_source_and_the_rules_it_lost():
    from app import copyflags
    assert copyflags.brief({"what": "the data product Orders (a.product_orders.x)", "short": "Orders", "lost": {}}) == "copy of Orders"
    assert copyflags.brief({"what": "a.b.c", "short": "a.b.c", "lost": {"rows": True}}) == "copy of a.b.c without its row rules"


def test_what_waits_for_an_answer_isnt_listed_twice():
    plain, bad, others = row("a", ["asked", "owner"], 1), row("b", ["private", "asked"], 1), row("c", ["asked"], 1)
    answers = [{"kind": "certification", "url": f"/governance/t/{SALES}/sales_lh/gold/{t}#gov-endorse"} for t in "ab"]
    got = datagov.listed([plain, bad, others], answers)
    assert [(r["table"], r["kinds"]) for r in got] == [("b", ["private"]), ("c", ["asked"])] and plain["kinds"] == ["asked", "owner"]
    assert got[0]["issues"] == ["private data not masked"]                                                 # (c: somebody else answers)


def test_an_owner_counts_what_no_steward_looks_after():
    ds = [{"id": 1, "name": "Sales", "stewards": [{"sub": "cleo", "name": "Cleo Diaz"}]}]
    rows = [row("a", ["owner"], 1, own=True), row("b", ["private"], 1, role="owner"), row("c", ["owner"], 1, role="owner")]
    assert datagov.theirs(rows, "bob", ds) == 1 and datagov.theirs(rows[1:], "cleo", ds) == 2


def test_an_owner_whose_domains_have_a_steward_starts_with_the_list_closed():
    ds = [{"id": 1, "name": "Sales", "stewards": [{"sub": "cleo", "name": "Cleo Diaz"}]}, {"id": 2, "name": "Stock", "stewards": []}]
    mine, theirs, admins = row("a", ["owner"], 1, own=True), row("b", ["private"], 1, role="owner"), row("c", ["copied"], None, role="admin")
    parts = datagov.todo_parts([mine, theirs, admins], "bob", ds)
    assert [(p["key"], p["n"], p["fold"]) for p in parts] == [("own", 1, ""), ("domain", 1, "Cleo Diaz"), ("admin", 1, "")]
    assert datagov.todo_parts([theirs], "cleo", ds)[0]["fold"] == ""                                      # (the steward's own work)
    assert datagov.todo_parts([theirs, row("d", ["owner"], 2, role="owner")], "bob", ds)[0]["fold"] == ""  # (one domain has nobody else)
    assert datagov.todo_parts([theirs], "bob", ds, fold=False)[0]["fold"] == ""                           # (a chip was chosen)


@pytest.fixture
def todo(web, monkeypatch):  # noqa: F811
    for t in ("domain_people", "domains"):
        db.x(f"delete from {t}")
    ids = [datagov.save_domain(None, n, "", "admin") for n in ("Sales", "Stock", "Quiet")]
    for i in ids:
        datagov.set_person(i, {"sub": "bob", "name": "Bob Lind"}, "steward", True, "admin")
    rows = [row("mine", ["asked"], ids[0], own=True), row("orders", ["private", "copied"], ids[0], private=["email"], copies=["copy of a.b.c"]),
            row("stock", ["undescribed"], ids[1]), row("bins", ["undescribed"], ids[1])]

    async def of(user, names, known=None):
        return rows

    async def none(user, names):
        return []

    async def health(did, names, known=None, only=None):
        ps = [r for r in rows if r["domain_id"] == did]
        return {SALES: {"tables": 4, "described": 2, "owned": 4, "certified": 1, "expired": 0, "problems": ps, "rows": []}}
    monkeypatch.setattr(datagov, "todo", of)
    monkeypatch.setattr(waiting, "for_person", none)
    monkeypatch.setattr(datagov, "domain_health", health)
    web.ids = ids
    return web


def test_the_to_do_in_order_and_per_domain(todo):
    page = todo.get("/governance").text
    text = words(page)
    assert "All domains 4" in text and "Sales 2" in text and "Stock 2" in text and "Quiet ✓ nothing to do" in text
    assert text.index("1 where you are owner or steward") < text.index("gold.mine") < text.index("3 more in the domains you look after") < text.index("gold.orders")
    assert "Your role" not in text and text.count("don't follow a copy") == 1
    page = todo.get(f"/governance?domain={todo.ids[1]}").text
    assert "gold.orders" not in page and "2 tables" in words(page) and "No description (2)" in words(page) and "Copied data" not in page
    page = todo.get(f"/governance?domain={todo.ids[0]}&issue=private").text
    assert "gold.orders" in page and "gold.mine" not in page and f"issue=private&domain={todo.ids[1]}" in page.replace("&amp;", "&")


def test_a_domains_numbers_are_a_line_and_its_links_tabs(todo):
    page = todo.get(f"/governance/domains/{todo.ids[0]}").text
    assert "4 tables · 50% described · 100% with an owner · 1 certified" in words(page)
    tabs = page.split('role="tablist"')[1].split("</nav>")[0]
    assert f'href="/governance/domains/{todo.ids[0]}/best-practices"' in tabs and f'href="/governance/domains/{todo.ids[0]}/demand"' in tabs
    for part in ("best-practices", "demand"):                                                              # (the same head and tabs, one of them chosen)
        there = todo.get(f"/governance/domains/{todo.ids[0]}/{part}").text
        assert "4 tables · 50% described" in words(there) and re.search(rf'aria-(selected="true"|current="page")[^>]*{part}|{part}"[^>]*aria-(selected="true"|current="page")', there), part
    assert "Mask it" in page and "Holds email addresses" in words(page)

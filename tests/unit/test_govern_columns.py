"""Columns and blocks only when they say something: a workspace's quality, storage, the demand map, the hand-over, the guide."""
import re

import pytest

from app import bestpractice, items, storageuse
from app.web import deployments

from tablepages import FINANCE, SALES, table_checks, web  # noqa: F401 — (the fixture)
from test_govern_layout import words


def heads(html, table):
    return [words(h).strip() for h in re.findall(r"<th[^>]*>(.*?)</th>", html.split(table)[1].split("</thead>")[0], re.S)]


@pytest.fixture
def lake(web, monkeypatch):  # noqa: F811
    async def catalog(user, pid=""):
        assert pid == SALES
        return [{"pid": pid, "endpoint": "sales", "schema": "gold", "name": n, "kind": k} for n, k in (("fact_sales", "table"), ("dim_date", "table"), ("v_sales", "view"))]
    monkeypatch.setattr(items, "catalog", catalog)
    return web


def test_quality_shows_whats_wrong_only_when_something_is(lake):
    table_checks("sales.gold.fact_sales", ("not_null", ["id"], {}, 1, "fail", {"pct": 100.0}))
    page = lake.get(f"/w/{SALES}/quality").text
    assert heads(page, 'class="items panel"') == ["Table", "State", "Checks pass", "Score", "Checked"]
    text = words(page)
    assert "1 of 1 table clean" in text and "1 of 1 checks pass" in text
    assert "1 table has no checks yet" in text and "sales.gold.dim_date" in text and "v_sales" not in text       # (a view isn't a table without checks)
    table_checks("sales.gold.customers", ("range", ["age"], {"min": "0"}, 0, "fail", {"pct": 90.0, "in_scope": 10, "passed": 9, "text": "1 of 10 rows fail"}))
    page = lake.get(f"/w/{SALES}/quality").text
    assert "What's wrong" in heads(page, 'class="items panel"') and "Schedule" not in heads(page, 'class="items panel"') and "1 failing" in words(page)


def test_the_quality_page_opens_when_the_tables_cant_be_listed(web, monkeypatch):  # noqa: F811
    async def down(user, pid=""):
        raise RuntimeError("the catalog is away")
    monkeypatch.setattr(items, "catalog", down)
    table_checks("sales.gold.fact_sales", ("not_null", ["id"], {}, 1, "fail", {"pct": 100.0}))
    r = web.get(f"/w/{SALES}/quality")
    assert r.status_code == 200 and "no checks yet" not in r.text


def report(files=0, folders=(), kept=160_000_000):
    now = {"at": 1.7e9, "files": files, "files_n": files and 3}
    lh = [{"catalog": "sales", "now": now, "current": 16_000_000, "kept": kept, "total": 180_000_000, "grew": 5_000_000, "days": []},
          {"catalog": "spare", "now": None, "current": None, "kept": None, "total": None, "grew": None, "days": []}]
    t = [{"catalog": "sales", "schema": "gold", "table": f"t{i}", "rows": 82853, "bytes": 3_600_000, "grew": 1000 * i} for i in range(6)]
    return {"lakehouses": lh, "tables": t, "grown": t[1:], "folders": list(folders), "total": 180_000_000}


def test_storage_says_what_is_kept_and_leaves_files_out_when_there_are_none(web, monkeypatch):  # noqa: F811
    monkeypatch.setattr(storageuse, "report", lambda pid: report())
    page = web.get(f"/w/{SALES}/storage").text
    assert "Most of it, 160.0 MB, is earlier states kept for the tables of sales" in words(page) and f'href="/w/{SALES}/lh/sales?pane=maintenance"' in page
    assert "Files" not in heads(page, 'id="st-lakehouses"') and "Largest folders" not in page and "Grew most in 30 days" in page
    monkeypatch.setattr(storageuse, "report", lambda pid: report(5000, [{"catalog": "sales", "folder": "raw", "n": 3, "bytes": 5000}], kept=1_000_000))
    page = web.get(f"/w/{SALES}/storage").text
    assert "1.0 MB of it is earlier states" in words(page) and "Files" in heads(page, 'id="st-lakehouses"') and "Largest folders in Files" in page


def test_earlier_hand_overs_show_a_count_and_three_names(web, monkeypatch):  # noqa: F811
    from app import handover
    old = {"id": 1, "at": 1.7e9, "by": "ann", "source_pid": SALES, "source_lh": "sales", "target_pid": SALES, "target_lh": "sales", "tables": [f"gold.t{i}" for i in range(9)]}
    moved = {**old, "id": 2, "target_pid": FINANCE, "target_lh": "finance", "tables": ["gold.a"]}
    monkeypatch.setattr(handover, "history", lambda pid: [old, moved])

    async def allowed(*a):
        return {"read_grants"}
    monkeypatch.setattr(deployments.svc, "allowed", allowed)
    page = web.get("/handover").text
    text = words(page)
    assert "9 tables gold.t0, gold.t1, gold.t2 and 6 more gold.t3" in text and "(new names)" in text and "1 table gold.a" in text and "sales → " in text
    assert re.search(r'<details class="ho-items">', page)


def test_the_guide_says_its_first_sentence_once():
    body, toc = bestpractice.guide_html()
    assert not body.startswith("<p>How to build on Poldrix") and "says why" in body[:400] and len(toc) > 5


def test_a_rule_template_is_made_from_one_button(web):  # noqa: F811
    from app import datagov, db
    db.x("delete from domains")
    did = datagov.save_domain(None, "Sales", "", "admin")
    datagov.set_person(did, {"sub": "bob", "name": "Bob Lind"}, "steward", True, "admin")
    page = web.get("/governance/quality").text
    assert page.count("New template</button>") == 1 and page.count('id="new-template"') == 1 and page.index('id="new-template"') < page.index("No templates yet")
    assert "New template" not in web.as_("cleo").get("/governance/quality").text


def test_a_workspaces_practices_say_where_they_are(web):  # noqa: F811
    page = web.get(f"/w/{SALES}/best-practices").text
    assert 'aria-current="page">Settings</a>' in page and words(page.split('<span class="here">Best practices')[0]).endswith("Workspaces / Sales / Settings / ")


def test_the_api_page_links_its_sections_and_folds_the_groups(web):  # noqa: F811
    page = web.get("/api").text
    ids = re.findall(r'<a class="chip" href="#(\w+)"', page)
    assert ids == ["cli", "rest", "livy", "endpoints"] and all(f'id="{i}"' in page for i in ids)
    assert page.count('<details class="api-group">') > 3 and 'class="api-group" open' not in page


def test_storage_opens_on_ten_tables_and_shows_the_rest_on_a_button(web, monkeypatch):  # noqa: F811
    def of(n):
        r = report()
        return {**r, "tables": [{**r["tables"][0], "table": f"t{i}"} for i in range(n)]}
    monkeypatch.setattr(storageuse, "report", lambda pid: of(23))
    page = web.get(f"/w/{SALES}/storage").text
    assert len(re.findall(r"<tr hidden>", page)) == 13 and "Show all 23</button>" in page
    monkeypatch.setattr(storageuse, "report", lambda pid: of(10))
    page = web.get(f"/w/{SALES}/storage").text
    assert "<tr hidden>" not in page and 'id="st-all"' not in page


def test_data_quality_starts_with_the_lowest_score(web, monkeypatch):  # noqa: F811
    from app import datagov, db, qualityscores
    db.x("delete from domains")
    ids = {datagov.save_domain(None, n, "", "admin"): s for n, s in (("Fine", 99.5), ("Unmeasured", None), ("Poor", 41.0))}
    for i in ids:
        datagov.set_person(i, {"sub": "bob", "name": "Bob Lind"}, "steward", True, "admin")
    monkeypatch.setattr(qualityscores, "domain", lambda did: {"score": ids[did], "tables": 1, "tables_passing": 0, "checks": 1, "passing": 0, "broken": 0,
                                                              "dimensions": {}, "trend": [], "worst": []})
    page = web.get("/governance/quality").text
    assert page.index(">Poor</a>") < page.index(">Fine</a>") < page.index(">Unmeasured</a>")


def test_the_products_list_marks_what_differs_from_the_usual_label(web, monkeypatch):  # noqa: F811
    from app import products, productscore, productsubs, productwarranty
    p = lambda i, name, *tags, public=False: {"id": i, "name": name, "owner_sub": "x", "owner_name": "Ann Bell", "project_id": SALES, "status": "published",     # noqa: E731
                                              "public": public, "domain": None, "version": {"version": "1.0.0", "tags": list(tags), "description": "", "warranty": {}, "tables": []}}
    ps = [p(1, "One", "internal"), p(2, "Two", "internal"), p(3, "Three"), p(4, "Four", public=True)]
    monkeypatch.setattr(products, "search", lambda *a, **k: ps)
    monkeypatch.setattr(products, "all_products", lambda *a, **k: [])
    monkeypatch.setattr(productsubs, "of_workspaces", lambda *a, **k: [])
    monkeypatch.setattr(products, "cert", lambda p: {"state": "certified", "tags": [], "expired": False})
    monkeypatch.setattr(productwarranty, "shown", lambda p: {"state": "kept", "label": "kept", "problems": [], "columns_only": True})
    monkeypatch.setattr(productscore, "in_list", lambda *a, **k: {})
    rows = web.get("/products").text.split('id="products"')[1].split("</table>")[0].split("<tr>")[2:]
    assert ["no use label" in r for r in rows] == [False, False, True, False] and products.TAGS["internal"] not in "".join(rows)
    ps[:] = [p(1, "One", "internal"), p(3, "Three"), p(5, "Five")]                                     # (no usual label: each says its own)
    page = web.get("/products").text
    assert "no use label" not in page and "All are for use inside" not in page and products.TAGS["internal"] in page

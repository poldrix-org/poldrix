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

"""Parts every page shares, and pages that say what to do next: best practices, write-backs, the recycle bin, subscriptions, query results."""
import html
import re

import pytest

from app import writeback
from app.auth import User
from app.web import common

KIM = User(sid="s", sub="kim", username="kim", name="Kim", token="t")
WS = {"project-id": "w", "project-name": "Sales"}


def shown(template, user=KIM, path="/", **ctx):
    request = type("R", (), {"url": type("U", (), {"path": path})(), "cookies": {}})()
    return common.tpl.get_template(template).render(request=request, user=user, ws=WS, theme="", account_kind="", nav_workspaces=[], pinned_ws=[], **ctx)


def words(page):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", page.split('id="content"')[-1])))


def check(label, passed, total, findings):
    return {"check": label, "label": label, "passed": passed, "total": total, "pct": round(100 * passed / total) if total else None, "findings": findings, "says": "",
            "items": [{"kind": "table", "id": f, "name": f, "url": None, "rest": "", "members": False} for f in findings]}


def practices(*checks):
    return shown("best_practices.html", title="Sales", back="/", score=50, workspaces=[{"pid": "w", "workspace": "Sales", "score": 50, "checks": list(checks)}])


def test_best_practices_lists_the_worst_first_and_folds_what_passes():
    page = practices(check("passes", 3, 3, []), check("nearly", 9, 10, ["n1"]), check("nothing", 0, 7, [f"z{i}" for i in range(7)]),
                     check("half", 2, 4, ["h1", "h2"]), check("not counted", 0, 0, []), check("most", 7, 9, ["m1", "m2"]))
    text = words(page)
    at = [text.index(x) for x in ("nothing", "half", "most", "nearly", "1 check passes completely")]
    assert at == sorted(at) and "not counted" not in text
    assert "z0 · z1 · z2 · z3 · z4 and 2 more z5 z6" in text and "h1 · h2" in text      # (the first two: up to five names)
    assert "m1 and 1 more m2" in text and "nearly n1 9 of 10" in text                    # (the others: one)


def test_best_practices_says_when_not_every_finding_is_listed():
    text = words(practices(check("names", 0, 30, [f"<i{i}>" for i in range(20)])))
    assert "and 25 more" in text and "The first 20 are listed." in text
    assert "<i0>" not in practices(check("names", 0, 1, ["<i0>"]))


def test_a_check_just_under_100_percent_still_shows_what_to_fix():
    text = words(practices(check("tables", 999, 1000, ["t1 is a copy"])))               # (rounds to 100%)
    assert "t1 is a copy" in text and "passes completely" not in text


def test_the_settings_card_lists_only_what_needs_work():
    text = lambda *c: words(common.tpl.get_template("_bp_card.html").render(pid="w", score=80, checks=list(c)))      # noqa: E731
    both = text(check("fine", 3, 3, []), check("nearly", 9, 10, ["x"]), check("bad", 1, 9, ["y"]))
    assert "1 of 3 checks pass fully; 2 have something to fix" in both and "fine" not in both and both.index("bad") < both.index("nearly")
    assert "1 of 1 checks pass fully." in text(check("fine", 3, 3, [])) and "See the checks" in text(check("fine", 3, 3, []))


def test_writebacks_has_a_filter_only_when_there_is_something_to_filter():
    page = lambda status: shown("writebacks.html", app=0, status=status, statuses=writeback.STATUSES, requests=[])      # noqa: E731
    assert "No write-backs yet" in page("") and 'name="status"' not in page("")
    assert "No write-backs with this status" in page("done") and 'name="status"' in page("done")      # (the way back)


@pytest.mark.parametrize("subs,notices", [([], 0), ([{"pipeline_id": 1, "to": ["a@example.com"], "note": "", "pipeline": {}, "format": "png", "owner_sub": "x"}], 1)])
def test_subscriptions_without_email_say_so_once(subs, notices):
    page = shown("report_subs.html", title="Report", dash_id=1, subs=subs, e=None, formats={"png": "Picture"}, mail=False, can_write=True, granted=True,
                 trigger_lines=lambda p: [])
    assert page.count("Email isn't set up") == 1 and page.count("Ask a platform admin to set it up") == 1
    assert ("<table" in page) == bool(subs) and page.count('class="notice') == notices


def test_query_results_align_columns_of_numbers():
    page = common.tpl.get_template("_results.html").render(cols=["name", "n", "flag", "empty"], rows=[["a", None, True, None], ["b", 5, False, None]])
    assert re.findall(r'<th( class="num")?>(\w+)', page) == [("", "name"), (' class="num"', "n"), ("", "flag"), ("", "empty")]
    assert '<td class="num">5</td>' in page and "<td>True</td>" in page


def test_a_page_has_one_main_area_the_skip_link_leads_to():
    page = shown("recycle.html", entries=[], tables=[], days=30)
    assert page.index('href="#content"') < page.index('id="nav-more"') and page.count("<main") == 1 and re.search(r'<main [^>]*id="content"', page)
    assert "Nothing was deleted in the last 30 days" in page

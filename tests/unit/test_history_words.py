"""A workspace's history in words: what older changes did, worked out once, and changes that undo each other in one line (real git)."""
import asyncio
import json
import re

import pytest

from app import db, definitions as df, gitcmd as gc, historywords as hw, localgit as lg, nbstore, shownames, services as svc

from tablepages import SALES, web  # noqa: F401
from test_table_pages import said

LH, run = "lakehouses/service.json", asyncio.run
V1, V2, RULE = "product_c360.customers__v1_0", "product_c360.customers__v2_0", {"rows": [{"people": ["*"], "filter": "secret = 1"}]}
ANN, BOB = ("ann+x", lg.email("ann")), ("bob", lg.email("bob"))


@pytest.fixture
def h(web, monkeypatch, tmp_path):  # noqa: F811
    monkeypatch.setattr(gc, "ROOT", str(tmp_path))
    shownames.forget()
    lg._locks.clear()
    lg._dirty.clear()
    web.files = {"workspace.json": b"{}\n"}
    web.at = 0

    async def export(user, pid, items_only=False):
        return dict(web.files), []

    async def no_files(*a):
        return []
    monkeypatch.setattr(df, "export", export)
    monkeypatch.setattr(nbstore, "list_files", no_files)
    monkeypatch.setattr(svc, "_ops", no_files)

    def commit(who=ANN, message="", **files):
        """A commit as it was before messages said what changed: "Change lakehouse service"."""
        web.files.update({k: v if isinstance(v, bytes) else json.dumps(v).encode() for k, v in files.items()})
        before = {p: 1 for p in web.was} if hasattr(web, "was") else {}
        web.was = dict(web.files)
        return run(lg.snapshot(SALES, [who], message or (lg.message_of({p: 1 for p in files}, [], before) if before else "")))
    web.commit = commit
    return web


def lakehouse(*on, **more):
    return {"security": {k: RULE for k in on}, "schemas": ["gold"], **more}


def listing(web, url=f"/w/{SALES}/history"):  # noqa: F811
    page = web.get(url).text
    body = page.split('id="commits"')[1].split("</table>")[0].split("<tbody>")[1]
    return [[said(td) for td in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)][:2] for tr in re.findall(r"<tr>(.*?)</tr>", body, re.S)], page


def test_an_older_change_gets_its_words_once_and_names_of_people(h, monkeypatch):
    h.commit(**{LH: lakehouse(V1, V2)})
    h.commit(BOB, **{LH: lakehouse(V1, descriptions={"gold.t": "secret words"})})
    rows, page = listing(h)
    assert rows[0] == ["Row and column rules removed from customers__v2_0; descriptions added to t Lakehouse service", "Bob Lind"]
    assert rows[1][1] == "Ann Bell"
    kept = db.q("select words from git_words")
    assert len(kept) == 1 and "secret" not in json.dumps(kept)
    monkeypatch.setattr(hw, "_touched", None)                                      # (a second view asks git nothing about them)
    assert listing(h)[0] == rows
    sha = re.search(r"/history/([0-9a-f]{40})", page)[1]
    assert "Row and column rules removed from customers__v2_0" in said(h.get(f"/w/{SALES}/history/{sha}").text)


def test_changes_that_undo_each_other_are_one_line(h):
    h.commit(**{LH: lakehouse(V1, V2, descriptions={"gold.t": "x"})})
    h.commit(**{LH: lakehouse(V1, V2)})                                            # (a description removed: not one of them)
    for who, on in ((ANN, ()), (BOB, (V1, V2)), (ANN, (V1,)), (BOB, ()), (ANN, (V1, V2))):
        h.commit(who, **{LH: lakehouse(*on)})
    rows, page = listing(h)
    assert len(rows) == 3
    assert rows[0][0].startswith("Rules of the customers product views taken off and put back, 5 changes customers__v1_0 and customers__v2_0. The rules are on now. Show the 5 changes")
    assert rows[0][1] == "Ann Bell and Bob Lind" and rows[1][0].startswith("Descriptions removed from t")
    assert page.count("/history/") >= 7 and "Row and column rules removed from customers__v1_0, customers__v2_0" in said(page)


def test_only_what_really_undoes_is_folded(h):
    h.commit(**{LH: lakehouse(V1, V2)})
    h.commit(**{LH: lakehouse(V2)})
    h.commit(**{LH: lakehouse()})                                                  # (V2 went off and never came back)
    h.commit(**{LH: {"security": {V1: {"rows": ["another rule"]}}, "schemas": ["gold"]}})   # (V1 came back otherwise)
    assert len(listing(h)[0]) == 4
    q = "queries/q.sql"
    h.commit(**{q: b"select 1"})
    h.commit(**{q: b"select 2"})
    h.commit(**{q: b"select 1"})
    h.commit(**{q: b"select 3"})
    rows = [r[0] for r in listing(h)[0]]
    assert rows[0] == "Change sql query q" and rows[1].startswith("SQL query q changed and changed back, 2 changes") and rows[2] == "Add sql query q"


def test_a_version_or_somebodys_own_words_stay_apart(h):
    h.commit(**{LH: lakehouse(V1)})
    h.commit(**{LH: lakehouse()})
    h.commit(message="Restored lakehouse service", **{LH: lakehouse(V1)})
    assert [r[0].split(" Lakehouse")[0] for r in listing(h)[0]][:2] == ["Restored lakehouse service", "Row and column rules removed from customers__v1_0"]


def test_a_view_reads_no_more_than_its_share(h, monkeypatch):
    h.commit(**{LH: lakehouse(V1)})
    h.commit(**{LH: lakehouse()})
    monkeypatch.setattr(hw, "BYTES", 10)
    assert listing(h)[0][0][0] == "Change lakehouse service"                       # (as it was written, and nothing kept: later it's worked out)
    monkeypatch.setattr(hw, "BYTES", 10_000)
    assert listing(h)[0][0][0].startswith("Row and column rules removed")


def test_the_words_go_with_the_history(h):
    h.commit(**{LH: lakehouse(V1)})
    h.commit(**{LH: lakehouse()})
    listing(h)
    assert db.q("select 1 from git_words")
    lg.forget_workspace(SALES)
    assert not db.q("select 1 from git_words")


def test_when_git_cant_say_the_list_still_shows(h, monkeypatch):
    h.commit(**{LH: lakehouse(V1)})
    h.commit(**{LH: lakehouse()})

    async def broken(*a):
        raise gc.GitError("no such object")
    monkeypatch.setattr(hw, "_touched", broken)
    assert listing(h)[0][0] == ["Change lakehouse service", "Ann Bell"]


def test_a_change_is_found_by_its_item_its_kind_or_who_made_it(h):
    h.commit(**{LH: lakehouse(V1)})
    for i in range(60):
        h.commit(**{"pipelines/pl_daily.json": {"n": i}})
    h.commit(BOB, **{"queries/orders.json": {"sql": "select 1"}})
    url = f"/w/{SALES}/history"
    rows, page = listing(h, f"{url}?q=PIPELINE+pl_daily")
    assert len(rows) == 50 and "60 about" in page and f'{url}?q=PIPELINE+pl_daily&amp;skip=50' in page.replace("&skip", "&amp;skip")
    assert len(listing(h, f"{url}?q=pipeline&skip=50")[0]) == 10
    assert [r[1] for r in listing(h, f"{url}?q=bob+lind")[0]] == ["Bob Lind"]
    page = h.get(f"{url}?q=<nothing>").text
    assert "No change is about “&lt;nothing&gt;”" in page and "<nothing>" not in page


def test_a_difference_is_a_row_with_its_first_lines(h):
    h.commit(**{"queries/orders.json": {"sql": "select 1"}})
    h.commit(**{"queries/orders.json": b"\n".join(b"line %d" % i for i in range(40)) + b"\n"})
    sha = re.search(r"/history/([0-9a-f]{40})", h.get(f"/w/{SALES}/history").text)[1]
    row = h.get(f"/w/{SALES}/history/{sha}/diff?path=queries/orders.json").text
    n = row.count("<span")
    assert row.startswith('<tr class="diff-row"><td colspan="4">') and row.count(" hidden>") == n - 16 and f"show all {n} lines" in row
    assert 'colspan="5"' in h.get(f"/w/{SALES}/history/{sha}/diff?to=now&path=queries/orders.json").text
    page = h.get(f"/w/{SALES}/history/{sha}").text
    assert "Try it apart" in page and "Back to this…" not in page                 # (nothing differs from it)


def test_history_opens_at_once_in_a_browser_and_asks_for_the_rest(web):  # noqa: F811
    url = f"/w/{SALES}/history"
    first = web.get(url + "?q=orders", headers={"sec-fetch-dest": "document"}).text
    assert "Loading…" in first and f'hx-get="{url}?q=orders"' in first and 'id="commits"' not in first and "whole=1" in first
    script = first[first.index('getElementById("later")'):]
    assert "x22" not in web.get(url + "?z=\\x22\\x3e", headers={"sec-fetch-dest": "document"}).text.split('getElementById("later")')[1]
    assert "whole=1" not in script                                              # (an address is never part of a script)
    assert "Loading…" not in web.get(url, headers={"hx-request": "true"}).text and 'id="content"' in web.get(url, headers={"hx-request": "true"}).text
    assert 'hx-select="#content"' not in web.get(url + "?whole=1", headers={"sec-fetch-dest": "document"}).text


def test_readers_get_no_report_definitions_from_the_history(h, monkeypatch):
    from app import dataroles
    role = ["reader"]

    async def role_of(user, pid):
        return role[0]
    monkeypatch.setattr(dataroles, "role_of", role_of)
    h.commit(**{"reports/Orders.json": {"charts": {"Margin": {}}}, "queries/orders.json": {"sql": "select 1"}})
    sha = re.search(r"/history/([0-9a-f]{40})", h.get(f"/w/{SALES}/history").text)[1]
    url = f"/w/{SALES}/history/{sha}/diff?path="
    assert "Margin" not in h.get(url + "reports/Orders.json").text and "select 1" in said(h.get(url + "queries/orders.json").text)
    role[0] = "viewer"
    assert "Margin" in h.get(url + "reports/Orders.json").text

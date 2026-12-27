"""A workspace's list: in groups once it's more than a screen, lakehouses first; what failed last time has a chip of its own."""
import datetime as dt
import time

from app import db, items as itm

from tablepages import SALES, pipeline, run, web  # noqa: F401


def item(type_, name, ref=""):
    return {"type": type_, "name": name, "url": f"/w/{SALES}/x/{name}", "ref": ref or f"{type_}:{name}", "detail": "", "modified": dt.datetime(2026, 12, 1)}


def test_a_screen_of_items_is_a_plain_list_and_more_go_in_groups():
    few = [item("report", "a"), item("lakehouse", "b"), item("connection", "C")]
    assert [(g, [i["name"] for i in its]) for g, its in itm.grouped(few)] == [("", ["a", "b", "C"])] and itm.grouped([]) == []
    many = few + [item("connection", f"c{i:02}") for i in range(14)] + [item("something new", "x"), item("lakehouse", "Alpha")]
    got = itm.grouped(many)
    assert [g for g, _ in got] == ["Data", "Reports & models", "Other"] and sum(len(its) for _, its in got) == len(many)
    assert [i["name"] for i in got[0][1]][:4] == ["Alpha", "b", "C", "c00"]


def nights(n, title="Nightly maintenance (sales)", status="failed", ago=3600):
    now = time.time()
    for i in range(n):
        db.x("insert into jobs (project_id, kind, title, url, status, message, who, started, finished) values (?,'maintenance',?,?,?,'no room','schedule',?,?)", SALES, title,
             f"/w/{SALES}/lh/sales?pane=maintenance", status, now - ago - i * 86400, now - ago - i * 86400 + 60)


def shows(monkeypatch, *its):
    async def workspace_items(*a):
        return list(its)
    monkeypatch.setattr(itm, "workspace_items", workspace_items)


SQL = [{"kind": "sql", "name": "a"}]


def test_failing_is_what_monitor_calls_still_failing_also_in_folders(web, monkeypatch):  # noqa: F811
    from app import folders, monitor
    bad, old, good = pipeline("bad", SQL), pipeline("old", SQL), pipeline("good", SQL)
    run("b", bad, "FAILURE"), run("o", old, "FAILURE", ended=time.time() - 20 * 86400), run("g", good)
    nights(3)
    lake = {**item("lakehouse", "sales"), "url": f"/w/{SALES}/lh/sales"}
    shows(monkeypatch, lake, *[item("pipeline", n, f"pipeline:{i}") for n, i in (("bad", bad), ("old", old), ("good", good))])
    page = web.get(f"/w/{SALES}").text
    assert "Failing 2" in page and page.count('data-failing="1"') == 2 == len(monitor.still_failing({SALES: "Sales"})["failing"])
    assert "maintenance, 3 nights in a row" in page and page.count('<span class="badge">failed</span>') == 1          # (the old one: grey)
    monkeypatch.setattr(folders, "all_for", lambda pid: {5: {"id": 5, "name": "Old", "parent_id": None}})
    monkeypatch.setattr(folders, "placement", lambda pid: {f"pipeline:{bad}": 5})
    assert "Failing 2" in web.get(f"/w/{SALES}").text                       # (one in the folder, one here)
    monkeypatch.setattr(folders, "placement", lambda pid: {})
    nights(1, "Maintain sales", "success", ago=60)                          # (maintained by hand since: fine)
    run("b2", bad)
    assert "Failing" not in web.get(f"/w/{SALES}").text


def test_what_fails_without_a_row_is_named_under_the_list(web, monkeypatch):  # noqa: F811
    nights(1, "Count storage")
    db.x("update jobs set url=?", f"/w/{SALES}/storage")
    shows(monkeypatch, item("report", "a"), item("report", "b"))
    page = web.get(f"/w/{SALES}").text
    assert "Failing 1" in page and "Failing too" in page and f'<a href="/w/{SALES}/storage">Count storage</a>' in page


def test_who_only_reads_sees_reports_and_apps_first(web, monkeypatch):  # noqa: F811
    bad = pipeline("bad", SQL)
    run("b", bad, "FAILURE")
    shows(monkeypatch, item("lakehouse", "sales"), item("notebook", "nb"), item("pipeline", "bad", f"pipeline:{bad}"), item("agent", "Helper"), item("app", "My Day"), item("report", "Zed"))
    page = web.as_("cleo").get(f"/w/{SALES}").text
    at = [page.index(f'data-name="{n}"') for n in ("Zed", "My Day", "Helper", "sales", "bad", "nb")]
    assert at == sorted(at) and "For builders" in page and "1 pipeline · 1 notebook" in page and "1 failing" in page
    assert page.count("data-builder hidden") == 2
    page = web.as_("bob").get(f"/w/{SALES}").text
    assert "For builders" not in page and page.index('data-name="bad"') < page.index('data-name="Zed"')
    assert itm.for_readers([item("notebook", "b"), item("notebook", "a")]) == (itm.grouped([item("notebook", "b"), item("notebook", "a")]), [])


def test_the_list_of_workspaces_counts_what_the_workspace_lists(web, monkeypatch):  # noqa: F811
    shows(monkeypatch, item("report", "a"), item("eventhouse", "e"), item("environment", "Environment"), item("shortcuts", "Shortcuts"), {**item("shortcut", "s"), "hidden": True})
    assert "4 items in Sales" in web.get("/workspaces").text and "4 items here" in web.get(f"/w/{SALES}").text


def test_a_connections_old_failure_is_not_called_failing(web):  # noqa: F811
    from app import connections
    db.x("insert into connections (project_id, name, kind, host, port, created_by, created_at) values (?,'erp','postgres','db',5432,'bob',1)", SALES)
    step = [{"kind": "copy", "name": "a", "connection": "erp"}]
    new, old = pipeline("p_new", step), pipeline("p_old", step)
    run("n", new, "FAILURE"), run("o", old, "FAILURE", ended=time.time() - 20 * 86400)
    try:
        assert {u["name"]: u["failing"] for u in connections.used_in(SALES)["erp"]["here"]} == {"p_new": True, "p_old": False}
        page = web.get(f"/w/{SALES}/connections").text
        assert page.count('<small class="error">failed</small>') == 1 and page.count('<span class="badge">failed</span>') == 1
    finally:
        db.x("delete from connections where project_id=?", SALES)

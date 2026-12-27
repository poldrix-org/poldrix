"""A workspace's list: in groups once it's more than a screen, lakehouses first; what failed last time has a chip of its own."""
import datetime as dt

from app import items as itm

from tablepages import SALES, web  # noqa: F401


def item(type_, name, ref=""):
    return {"type": type_, "name": name, "url": f"/w/{SALES}/x/{name}", "ref": ref or f"{type_}:{name}", "detail": "", "modified": dt.datetime(2026, 12, 1)}


def test_a_screen_of_items_is_a_plain_list_and_more_go_in_groups():
    few = [item("report", "a"), item("lakehouse", "b"), item("connection", "C")]
    assert [(g, [i["name"] for i in its]) for g, its in itm.grouped(few)] == [("", ["a", "b", "C"])] and itm.grouped([]) == []
    many = few + [item("connection", f"c{i:02}") for i in range(14)] + [item("something new", "x"), item("lakehouse", "Alpha")]
    got = itm.grouped(many)
    assert [g for g, _ in got] == ["Data", "Reports & models", "Other"] and sum(len(its) for _, its in got) == len(many)
    assert [i["name"] for i in got[0][1]][:4] == ["Alpha", "b", "C", "c00"]


def test_failing_counts_what_failed_last_time_also_in_folders(web, monkeypatch):  # noqa: F811
    from app import folders
    from app.web import workspaces
    its = [item("pipeline", f"p{i}", f"pipeline:{i}") for i in range(3)]

    async def workspace_items(*a):
        return its
    monkeypatch.setattr(itm, "workspace_items", workspace_items)
    monkeypatch.setattr(workspaces, "_last_runs", lambda *a: {"pipeline:0": {"status": "failed", "start": 1, "url": "/r"}, "pipeline:1": {"status": "success", "start": 1, "url": "/r"},
                                                              "pipeline:2": {"status": "failed", "start": 1, "url": "/r"}})
    page = web.get(f"/w/{SALES}").text
    assert "Failing 2" in page and page.count('data-failing="1"') == 2
    monkeypatch.setattr(folders, "all_for", lambda pid: {5: {"id": 5, "name": "Old", "parent_id": None}})
    monkeypatch.setattr(folders, "placement", lambda pid: {"pipeline:0": 5})
    assert "Failing 2" in web.get(f"/w/{SALES}").text                       # (one in the folder, one here)
    monkeypatch.setattr(workspaces, "_last_runs", lambda *a: None)
    assert "Failing" not in web.get(f"/w/{SALES}").text

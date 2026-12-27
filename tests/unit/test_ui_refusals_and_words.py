"""The UI's refusals and words: a refusal is a 403 that says so; pages don't link what the person can't open; times and counts
read as people say them."""
import asyncio
import base64
import json
import re
import time

import pytest

from app.auth import User
from app.services import ApiError, Forbidden


def _user(groups=()):
    claims = base64.urlsafe_b64encode(json.dumps({"groups": list(groups)}).encode()).decode().rstrip("=")
    return User(sid="s", sub="u1", username="ann", name="Ann", token=f"h.{claims}.s")


def _req(path="/x", headers=()):
    from starlette.requests import Request
    return Request({"type": "http", "path": path, "query_string": b"", "headers": list(headers), "scheme": "https",
                    "server": ("poldrix", 443), "method": "GET"})


# ── refusals: 403 "You don't have access"; other mistakes stay 400 "Something went wrong" ──
def test_a_refusal_is_a_403_page_and_a_mistake_a_400(monkeypatch):
    from app import main

    async def nobody(request):
        return None
    monkeypatch.setattr(main.auth, "current_user", nobody)
    r = asyncio.run(main._api_error(_req(), Forbidden("Platform admins only.")))
    body = r.body.decode()
    assert r.status_code == 403 and "You don't have access" in body and "Platform admins only." in body and "Something went wrong" not in body
    r = asyncio.run(main._api_error(_req(), ApiError("That isn't a number format.")))
    body = r.body.decode()
    assert r.status_code == 400 and "Something went wrong" in body and "You don't have access" not in body
    r = asyncio.run(main._api_error(_req(headers=[(b"hx-request", b"true")]), Forbidden("No.")))   # htmx: still a toast
    assert r.status_code == 200 and r.headers["HX-Reswap"] == "none"


def test_json_answers_tell_a_refusal_apart():
    from app.web.common import _json_error
    assert _json_error(Forbidden("You're a viewer in this workspace.")).status_code == 403
    assert _json_error(ApiError("Give it a name.")).status_code == 400


def test_the_access_checks_refuse_with_forbidden(monkeypatch):
    from app import nbstore, services as svc
    from app.web import common
    with pytest.raises(Forbidden, match="Platform admins only"):
        common._admin(_user(["poldrix-creators"]))

    async def allowed(user, project):
        return {"read"}
    monkeypatch.setattr(svc, "allowed", allowed)
    with pytest.raises(Forbidden, match="Only workspace admins"):
        asyncio.run(svc.require(_user(), "p", "read_grants", "see the audit log"))

    async def wss(user):
        return [{"project-id": "p", "project-name": "Sales"}]

    async def member(user, pid):
        return pid == "p"

    async def viewer(user, pid):
        return True, False
    monkeypatch.setattr(svc, "workspaces", wss)
    monkeypatch.setattr(svc, "in_workspace", member)
    monkeypatch.setattr(nbstore, "access", viewer)
    with pytest.raises(Forbidden, match="Workspace not found"):
        asyncio.run(common._workspace(_user(), "q"))
    with pytest.raises(Forbidden, match="viewer"):
        asyncio.run(common._writer(_user(), "p"))


# ── relative times and durations switch to days past 48 hours ──
def test_long_times_are_in_days():
    from app.web.common import _dur, _rel
    assert _dur(47 * 3600 + 120) == "47 h 2 min"
    assert _dur(48 * 3600) == "2 days"
    assert _dur(164 * 3600) == "6 days 20 h"
    assert _rel(time.time() - 164 * 3600 - 30) == "6 days ago"
    assert _rel(time.time() - 3 * 3600 - 30) == "3 h ago"
    assert _rel(time.time() + 3 * 86400 + 60) == "in 3 days"


# ── the workspace's item list: schedules in words, counts with the right plural ──
def test_item_details_say_schedules_in_words_and_count_properly():
    from app import items
    assert items._n(1, "step") == "1 step" and items._n(3, "step") == "3 steps" and items._n(0, "table") == "0 tables"
    assert items._when({"schedule": "", "settings": {}}) == "on demand"
    assert items._when({"schedule": "15 4 * * *", "settings": {}}) == "every day at 04:15 Europe/Amsterdam"
    two = {"schedule": "15 4 * * *", "settings": {"schedules": [{"cron": "15 4 * * *"}, {"cron": "0 12 * * *"}]}}
    assert items._when(two) == "every day at 04:15 Europe/Amsterdam and 1 more"


# ── pages don't link what the person can't open ──
def _tpl():
    from app.main import tpl
    return tpl


def _cat_row(pid, open_):
    return {"pid": pid, "workspace": "Sales", "lakehouse": "sales", "endpoint": "sales", "schema": "gold", "name": "orders", "kind": "table",
            "open": open_, "info": {"description": "", "owner_name": "", "domain_id": None}, "mark": None, "quality": "ok",
            "private": [], "limited": False, "uncertified": False, "facts": None, "domain": None, "contract_broken": True}


def test_the_catalog_links_only_the_persons_own_workspaces():
    html = _tpl().get_template("catalog.html").render(
        request=_req("/catalog"), user=None, nav_workspaces=[], tables=[_cat_row("mine", True), _cat_row("theirs", False)],
        all_domains=[], all_tags=[], q="", mark="", tag="", quality="", limited="", private="", dom_filter="", owner="", described="")
    rows = re.findall(r"<tr>.*?</tr>|<tr[^>]*>.*?</tr>", html.split("<tbody>")[1], re.S)
    mine, theirs = rows
    assert 'href="/w/mine/lh/sales?' in mine and 'href="/w/mine"' in mine and "/governance/t/mine/" in mine
    assert "/w/theirs" not in theirs and "/governance/t/theirs" not in theirs and "not your workspace" in theirs
    assert "gold.<wbr>orders" in theirs and "checks pass" in theirs and "contract broken" in theirs


def test_the_monitor_links_only_the_persons_own_workspaces():
    from datetime import datetime, timezone
    from app import monitor as mon
    t = datetime(2026, 11, 29, 9, 0, tzinfo=timezone.utc).timestamp()
    base = {"status": "failed", "type": "maintenance", "kind": "maintenance", "start": t, "end": t, "trigger": "schedule", "by": "",
            "exists": True, "run_id": "r1", "pipeline_id": 4, "message": ""}
    runs = [{**base, "name": "Ours", "pid": "mine", "workspace": "Sales", "url": "/w/mine/lh/sales?pane=maintenance"},
            {**base, "name": "Theirs", "pid": "theirs", "workspace": "Finance", "url": "/w/theirs/lh/fin?pane=maintenance"}]
    html = _tpl().get_template("monitor.html").render(
        request=_req("/monitor"), user=None, nav_workspaces=[], view="runs", runs=runs, total=2, all_runs=2, p=0, size=100, mine={"mine"},
        f={"status": "", "ws": "", "type": "", "range": "7d", "by": "", "q": ""}, workspaces={"mine": "Sales", "theirs": "Finance"},
        ranges=mon.RANGES, types=mon.TYPES, statuses=mon.STATUSES, counts={s: 0 for s in mon.STATUSES}, pages=1, writable=set(), resumable=set(),
        back="/monitor").split('class="items panel monitor-runs"')[1].split("</table>")[0]
    assert 'href="/w/mine/lh/sales?pane=maintenance"' in html and 'href="/w/mine"' in html and "pid=mine&" in html
    assert "/w/theirs" not in html and "pid=theirs" not in html and "not your workspace" in html and "Theirs" in html


def test_a_viewer_isnt_sent_to_the_external_repository():
    ws = {"project-id": "p", "project-name": "Sales"}
    for can_write in (True, False):
        html = _tpl().get_template("history.html").render(
            request=_req("/w/p/history"), user=None, nav_workspaces=[], ws=ws, rows=[], can_write=can_write, clone="https://x/git/p")
        assert ('href="/w/p/git"' in html) is can_write

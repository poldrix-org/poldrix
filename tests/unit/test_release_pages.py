"""The 2027.1 features through their pages, as a browser asks: who may, what's shown, and what the engine behind it did."""
import asyncio
import json

import pytest
from fastapi.testclient import TestClient

from app import (
    agents, aiconfig, aiproviders, audit, auth, config, db, definitions, folders, lakefiles, main, marks, nbstore, privatedata, quality,
    qualityincidents, reports, services as svc, tablesecurity)
from app.auth import User
from app.web import report_page

WRITER = User(sid="s", sub="cat", username="cat", name="Cat", token="t")
VIEWER = User(sid="s", sub="vic", username="vic", name="Vic", token="t")
run = asyncio.run


@pytest.fixture
def site(monkeypatch, tmp_path):
    """A workspace "w" (lakehouse lh) with a contributor and a viewer; the engines and Keycloak are faked, Studio isn't."""
    for m in (folders, marks, audit, agents, quality, privatedata, qualityincidents):
        m.init()
    for t in ("quality_results", "quality_checks", "quality_tables", "quality_incident_checks", "quality_incidents", "agents", "private_columns", "private_json_paths"):
        db.x(f"delete from {t}")
    s = type("S", (), {})()
    s.stages, s.who, s.cols = [("Won", 50), ("Lost", 50)], WRITER, [{"name": "stage", "type": "varchar"}, {"name": "payload", "type": "varchar"}, {"name": "email", "type": "varchar"}]

    async def workspaces(user):
        return [{"project-id": "w", "project-name": "Sales"}]

    async def yes(*a, **k):
        return True

    async def access(user, pid):
        return True, user is WRITER

    async def allowed(user, pid):
        return {"read_grants"} if user is WRITER else set()

    async def describe(user, *names):
        return s.cols

    async def sql(user, q, catalog=None, limit=None, **kw):
        return (["stage", "n"], s.stages) if "GROUP BY 1" in q else (["x"], [])

    async def none(*a, **k):
        return []

    async def roles(*a):
        return {"oidc~cat": "contributor", "oidc~vic": "viewer"}

    async def reader(pid, user):
        return user
    for n, f in (("workspaces", workspaces), ("my_workspaces", workspaces), ("in_workspace", yes), ("is_member", yes), ("allowed", allowed), ("describe", describe),
                 ("run_sql", sql), ("members", none), ("lakehouses", none), ("known_users", none), ("_ops", none), ("roles", roles)):
        monkeypatch.setattr(svc, n, f)
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(quality, "_reader", reader)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "w" if c == "lh" else None)
    monkeypatch.setattr(config, "OPA_DATA_FILE", str(tmp_path / "poldrix" / "data.json"))
    monkeypatch.setattr(qualityincidents, "_mail_soon", lambda *a: None)
    main.app.dependency_overrides[auth.current_user] = lambda: s.who
    s.http = TestClient(main.app, follow_redirects=False)
    yield s
    main.app.dependency_overrides.pop(auth.current_user, None)


# ── a picklist check: "These values are fine" ──
def _drifted(site):
    run(quality.save(WRITER, "w", "lh", "gold", "deals", [{"kind": "drift", "column": "stage"}]))
    t = quality.find("w", "lh", "gold", "deals")
    run(quality.run("w", t["id"], WRITER))
    site.stages = [("Won", 50), ("Paused <b>", 50)]
    assert run(quality.run("w", t["id"], WRITER))["state"] == "failing"
    return {"schema": "gold", "table": "deals", "check": t["checks"][0]["id"]}


def test_accepting_a_picklists_values_from_the_page(site):
    form, url = _drifted(site), "/w/w/lh/lh/table/quality"
    page = site.http.get(f"{url}/check", params=form)
    assert page.status_code == 200 and "These values are fine" in page.text and "What changed" in page.text
    assert "Paused &lt;b&gt;" in page.text and "Paused <b>" not in page.text
    after = site.http.post(f"{url}/accept-values", data=form)
    assert after.status_code == 200 and "These values are fine" not in after.text
    assert run(quality.run("w", quality.find("w", "lh", "gold", "deals")["id"], WRITER))["state"] == "ok"


def test_a_viewer_neither_sees_nor_accepts_the_values(site):
    form, url = _drifted(site), "/w/w/lh/lh/table/quality"
    site.who = VIEWER
    page = site.http.get(f"{url}/check", params=form)
    assert page.status_code == 200 and "Paused" not in page.text and "These values are fine" not in page.text and "1 unseen value" in page.text
    assert site.http.post(f"{url}/accept-values", data=form).status_code == 403
    assert run(quality.run("w", quality.find("w", "lh", "gold", "deals")["id"], WRITER))["state"] == "failing"


def test_accepting_for_a_check_that_isnt_there_says_so(site):
    r = site.http.post("/w/w/lh/lh/table/quality/accept-values", data={"schema": "gold", "table": "deals", "check": 999999})
    assert r.status_code == 200 and "there any more" in r.text


# ── the Security tab: what may hide a column with private data inside its JSON ──
def test_a_json_column_is_only_offered_masks_that_hide_all_of_it(site, monkeypatch):
    seen = {}
    from app.web import tables
    part = tables._part
    monkeypatch.setattr(tables, "_part", lambda request, name, user=None, **k: (seen.update(k), part(request, name, user, **k))[1])
    for col, kind in (("payload", "ssn"), ("email", "email")):
        db.x("insert into private_columns values ('lh','gold','people',?,?,1.0,'',1)", col, kind)
    db.x("insert into private_json_paths values ('lh','gold','people','payload',?)", json.dumps([{"path": "user.ssn", "kind": "ssn"}]))
    r = site.http.get("/w/w/lh/lh/table/security", params={"schema": "gold", "table": "people"})
    assert r.status_code == 200
    by = {c["column_name"]: c for c in seen["private"]}
    assert [k for k, _ in by["payload"]["masks"]] == list(tablesecurity.WHOLE_MASKS) and by["payload"]["suggest"] == "redact"
    assert "last4" in dict(by["email"]["masks"]) and by["email"]["suggest"] == "email"


# ── data agents ──
def test_an_agents_certified_only_setting_through_its_pages(site, monkeypatch):
    r = site.http.post("/w/w/agents", data={"name": "Board", "tables": ["lh.gold.deals"], "certified_only": "1"})
    assert r.status_code == 303, r.text[:300]
    aid = int(r.headers["location"].split("?")[0].rsplit("/", 1)[1])
    assert agents.get("w", aid)["certified_only"] is True
    assert "Certified sources only</span>" in site.http.get(f"/w/w/agents/{aid}").text
    monkeypatch.setattr(aiconfig, "allowed", lambda u: True)
    given = []

    async def ask(user, pid, a, question, msgs, *, certified_only=None, via=""):
        given.append((question, certified_only, via))
        yield '{"t": "done"}\n'
    monkeypatch.setattr(agents, "ask", ask)
    for sent in (True, False, "yes", None):
        assert site.http.post(f"/w/w/agents/{aid}/ask", json={"question": "How many?", "certified_only": sent}).text == '{"t": "done"}\n'
    assert [g[1] for g in given] == [True, False, None, None] and given[0][2] == "studio"
    assert site.http.post(f"/w/w/agents/{aid}/ask", json={"question": " "}).status_code == 400
    # the form without the tick turns it off; a viewer can't change it
    site.http.post(f"/w/w/agents/{aid}", data={"name": "Board", "tables": ["lh.gold.deals"]})
    assert agents.get("w", aid)["certified_only"] is False
    site.who = VIEWER
    assert site.http.post(f"/w/w/agents/{aid}", data={"name": "Mine", "tables": ["lh.gold.deals"]}).status_code == 403


def test_asking_from_the_page_cant_turn_certified_only_off(site, monkeypatch):
    aid = agents.save("w", None, "Board", ["lh.gold.deals"], "", "", WRITER, certified_only=True)
    monkeypatch.setattr(aiconfig, "allowed", lambda u: True)
    monkeypatch.setattr(aiconfig, "model_for", lambda role, with_key=False: {"provider": "p", "model": "m"})

    async def chat(*a):
        raise AssertionError("nothing certified: the model isn't asked")
        yield
    monkeypatch.setattr(aiproviders, "chat", chat)

    async def sql(user, q, catalog=None, limit=None, **kw):
        return [], [("gold", "deals", "stage", "varchar")]
    monkeypatch.setattr(svc, "run_sql", sql)
    r = site.http.post(f"/w/w/agents/{aid}/ask", json={"question": "How many?", "certified_only": False})
    assert json.loads(r.text.splitlines()[0])["t"] == "error" and "Certified-only" in r.text


def test_the_setting_goes_along_with_an_agents_definition(site):
    aid = agents.save("w", None, "Board", ["lh.gold.deals"], "", "", WRITER, certified_only=True)
    whole = {"tables": ["lh.gold.deals"], "instructions": "x"}
    apply = lambda d: run(definitions._one(WRITER, "w", "agents", "Board", json.dumps(d).encode()))       # noqa: E731
    apply(whole)                                          # (a file from before the setting was kept)
    assert agents.get("w", aid)["certified_only"] is True and agents.get("w", aid)["instructions"] == "x"
    apply({**whole, "certified_only": False})
    assert agents.get("w", aid)["certified_only"] is False


# ── a report's badge ──
@pytest.mark.parametrize("tables,badge", [({"lh.gold.deals"}, "Ready for meeting"), ({"lh.gold.deals", "lh.gold.other"}, "1 of 2 tables checked"), (set(), None)])
def test_a_reports_badge_counts_every_table_it_reads(site, monkeypatch, tables, badge):
    run(quality.save(WRITER, "w", "lh", "gold", "deals", [{"kind": "drift", "column": "stage"}]))
    run(quality.run("w", quality.find("w", "lh", "gold", "deals")["id"], WRITER))

    class Superset:
        def __init__(self, user): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *a): return False
        async def dashboard(self, i): return {"dashboard_title": "Monday", "json_metadata": "{}"}

    async def tables_of(user, i):
        return tables

    async def nothing(*a, **k):
        return None
    monkeypatch.setattr(reports, "Superset", Superset)
    monkeypatch.setattr(reports, "linked", lambda pid: [{"dashboard_id": 7, "title": "Monday"}])
    monkeypatch.setattr(reports, "tables_of", tables_of)
    monkeypatch.setattr(report_page, "_no_reader", nothing)
    monkeypatch.setattr(report_page, "_share_box", nothing)
    site.who = VIEWER
    r = site.http.get("/w/w/report/7")
    assert r.status_code == 200, r.text[:500]
    labels = ["Ready for meeting", "tables checked", "Data issue"]
    if badge:
        assert badge in r.text
    else:
        assert not any(x in r.text for x in labels)

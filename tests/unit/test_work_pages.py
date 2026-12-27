"""Smaller things on the pages people work in: deployments, the pipeline editor and a pipeline's runs, app rules, write-backs, settings."""
import importlib.util
import json
import re
import time

import pytest

from app import appguides, apppackages, db, deployments, pipelines as pl, runoutput
from support import repo_path
from tablepages import FINANCE, SALES, pipeline, run, web  # noqa: F401
from test_run_output_page import book


def deployment(name, *stages, by="bob"):
    deployments.init()
    return db.x("insert into deployments (name, stages, maps, created_by, at) values (?,?,'{}',?,1)", name, json.dumps([{"pid": p, "label": n} for p, n in stages]), by)


def test_a_deployment_opens_on_a_step_the_person_can_see(web, monkeypatch):  # noqa: F811
    from app.web import deployments as page
    asked = []

    async def mine(user, *a, **k):
        return [{"project-id": SALES, "project-name": "Sales"}, {"project-id": "test", "project-name": "Sales test"}]

    async def compare(user, did, step):
        asked.append(step)
        raise page.ApiError("compared")
    monkeypatch.setattr(deployments.svc, "my_workspaces", mine)
    monkeypatch.setattr(deployments, "compare", compare)
    did = deployment("Sales", (FINANCE, "Development"), ("test", "Test"), (SALES, "Production"))
    assert "compared" in web.get(f"/deployments/{did}").text and asked == [1]
    text = web.as_("ann").get(f"/deployments/{did}?step=0").text                             # (a step they can't see: said quietly, with who to ask)
    assert asked == [1] and "no role in the workspace of Development" in text and re.search("(Bob Lind|bob) made this", text) and "notice error" not in text
    assert "Finance" not in text


def test_a_new_deployment_pipeline_is_the_button(web):  # noqa: F811
    deployment("Sales", (SALES, "Test"), (FINANCE, "Production"))
    text = web.get("/deployments").text
    assert re.search(r'<button[^>]*data-opens="#new-deployment"', text) and re.search(r'id="new-deployment"[^>]* hidden', text)
    assert re.search(r'<a class="act-link" href="/handover"', text)
    db.x("delete from deployments")
    assert not re.search(r'id="new-deployment"[^>]* hidden', web.get("/deployments").text)


def test_what_uses_a_pipeline_is_one_line_in_its_editor(web):  # noqa: F811
    p = pipeline("pl_bronze_sales", [{"name": "load", "kind": "query", "sql": "select 1", "lakehouse": "sales"}])
    url = f"/w/{SALES}/pipelines/{p}/uses"
    assert '<details class="uses-line"><summary>Started by hand' in web.get(url + "?line=1").text and "uses-line" not in web.get(url).text


def test_a_series_says_from_when_to_when(web):  # noqa: F811
    p, now = pipeline("pl_bronze_sales", []), time.time()
    for i in range(4):
        run(f"r{i}", p, ended=now - 86400 * (4 - i))
    text = web.get(f"/w/{SALES}/pipelines/{p}/series").text
    days = re.findall(r"<span>(\d{4}-\d\d-\d\d)</span>", text[text.index("series-days"):])
    assert len(days) == 2 and days[0] < days[1]


def test_a_step_in_a_line():
    assert pl.step_line({"kind": "notebook", "notebook": "nb_load.ipynb", "retries": "2", "timeout": "30"}) == "nb_load, notebook · retries 2 times · stops after 30 min"
    assert pl.step_line({"kind": "copy", "connection": "erp", "mode": "append", "retries": "1"}) == "copies from erp, adds to what is there · retries once"


@pytest.fixture
def rules(web):  # noqa: F811
    appguides.init()
    apppackages.init()
    db.x("delete from app_guides")
    return web


def test_who_builds_apps_reads_the_rules_and_only_admins_change_them(rules):
    from app.auth import User
    appguides.put("safety", "# App safety\n\n## Data\n\nNo <script>alert(1)</script> [x](javascript:alert(2)) here.", "x")
    for name, status in (("scikit-learn", "ok"), ("badpkg", "failed")):
        db.x("insert into app_packages (name, version, modules, status, by, at) values (?, '1.5', '[\"sklearn\"]', ?, 'x', 1)", name, status)
    url = f"/w/{SALES}/apps/rules"
    text = rules.as_("bob").get(url).text
    assert "<h3>Data</h3>" in text and "&lt;script&gt;alert(1)" in text and "<script>alert(1)" not in text and 'href="javascript:' not in text
    assert "scikit-learn" in text and "badpkg" not in text
    main = text[text.index("App rules</h1>"):text.index('id="guidelines"')]
    assert "<form" not in main and "<textarea" not in main and "/admin/ai-apps" not in main
    assert rules.as_("cleo").get(url).status_code == 403                                             # (a viewer builds nothing)
    was = appguides.get("safety")
    for who in ("ann", "bob", "cleo"):                                                             # (a workspace's admin isn't the platform's)
        assert User.kind.fget(None) != "admin"
        assert rules.as_(who).get("/admin/ai-apps").status_code == 403
        assert rules.as_(who).post("/admin/ai-apps", {"what": "safety", "text": "anything goes"}).status_code == 403
        assert rules.as_(who).post("/admin/ai-apps/packages", {"name": "requests"}).status_code == 403
    assert appguides.get("safety") == was


def test_the_app_builder_links_to_them_and_folds_its_chat(rules):
    db.x("insert into apps (id, project_id, name, code, draft) values (4, ?, 'My Day', '', 'import streamlit')", SALES)
    text = rules.as_("bob").get(f"/w/{SALES}/apps/4/edit").text
    assert f'href="/w/{SALES}/apps/rules"' in text and re.search(r'id="ide-fold" aria-expanded="true" aria-controls="ide-chat"', text) and 'id="ide-chat"' in text


def test_members_are_left_out_of_add_someone(web, monkeypatch):  # noqa: F811
    from app import services as svc
    was = svc.lk

    async def lk(user, method, path, project=None, **k):
        return {"allowed-actions": ["read_grants"]} if path == "/project/actions" else await was(user, method, path, project, **k)
    monkeypatch.setattr(svc, "lk", lk)
    text = web.as_("ann").get(f"/w/{SALES}/settings").text
    skip = re.search(r'data-people-skip="([^"]*)"', text)[1]
    assert {"ann", "bob", "cleo"} <= set(skip.split(","))


def test_an_output_follows_the_dark_setting():
    show = lambda theme: runoutput.render(book(), name="nb", run_id="r1", started="", back="/b", here="/h", theme=theme)                      # noqa: E731
    assert "color-scheme: dark" not in show("light") and "prefers-color-scheme: dark" in show("")
    assert "color-scheme: dark" in show("dark") and "prefers-color-scheme: dark" not in show("dark")


def test_headline_numbers_of_apps_are_never_cut():
    spec = importlib.util.spec_from_file_location("apps_theme", repo_path("images/apps/theme.py"))
    theme = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(theme)
    page = theme.patched("<html><head></head><body></body></html>")
    assert "stMetricValue" in page and "stMetricLabel" in page and theme.patched(page) == page
    with pytest.raises(SystemExit):
        theme.patched("<html></html>")
    docker = repo_path("images/apps/Dockerfile").read_text()
    assert "theme.py /opt/apps/" in docker and "RUN python /opt/apps/theme.py" in docker

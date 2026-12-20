import asyncio
import json

from app import pipelines as pl, whyfailed


def test_context_has_the_failure_and_no_secrets(monkeypatch):
    p = {"id": 1, "name": "P", "steps": [
        {"kind": "web", "name": "call", "method": "POST", "source_url": "https://u:pw@api.x/v1?key=K1", "headers": '{"Authorization": "Bearer K2"}', "body": "K3"},
        {"kind": "alert", "lakehouse": "lh", "sql": "SELECT 1", "source_url": "https://ntfy.example.com/K4"},
        {"kind": "foreach", "items": "[1]", "inner": json.dumps([{"kind": "web", "name": "in", "source_url": "https://y/?t=K5", "headers": "K6"}])},
        {"kind": "sql", "lakehouse": "lh", "sql": "SELECT nope"}]}

    async def events(run_id, limit=0):
        return [{"level": "INFO", "message": "step 1/4 (web): ok"}, {"level": "ERROR", "message": "Column nope cannot be resolved"}]

    async def outputs(*a):
        return ["04-n.ipynb"]

    async def read(*a):
        return json.dumps({"cells": [{"cell_type": "code", "source": ["df.boom()"], "outputs": [
            {"output_type": "error", "ename": "AttributeError", "evalue": "boom"}]}]}).encode()
    for n, f in (("run_events", events), ("outputs", outputs), ("read_output", read)):
        monkeypatch.setattr(pl, n, f)
    text = asyncio.run(whyfailed.context("w", p, "r"))
    assert "Column nope cannot be resolved" in text and "df.boom()" in text and "AttributeError: boom" in text and "SELECT nope" in text
    assert "https://api.x/v1" in text and not any(k in text for k in ("K1", "K2", "K3", "K4", "K5", "K6", "pw@"))


def test_jobs_and_lake_views_have_a_context(monkeypatch):
    import pytest
    from app import db, jobs, lakeviews
    from app.services import ApiError
    db.init(); jobs.init(); lakeviews.init()
    j = db.x("insert into jobs (project_id, kind, title, status, message) values ('w','load','Load a.csv','failed','bad date')")
    pid, text = whyfailed.job_context(j)
    assert pid == "w" and "bad date" in text and "Load a.csv" in text
    db.x("insert or replace into lakehouses values ('lvx','w2','h','h','u',0)")
    r = db.x("insert into lake_view_runs (catalog, started, finished, status, who, trigger, detail) values ('lvx',1,2,'failed','u','manual',?)",
             json.dumps([{"view": "gold.v", "status": "failed", "message": "Column x missing"}]))
    pid, text = whyfailed.lakeview_context(r)
    assert pid == "w2" and "Column x missing" in text
    for f in (whyfailed.job_context, whyfailed.lakeview_context):
        with pytest.raises(ApiError):
            f(999999)


def test_empty_eventhouse_gets_no_invented_sql(monkeypatch):
    from app import aiconfig, aiproviders, sqlai

    async def none(*a):
        return {}

    async def chat(*a):
        raise AssertionError("the model shouldn't be asked")
        yield
    monkeypatch.setattr(sqlai, "tables_of", none); monkeypatch.setattr(aiproviders, "chat", chat)
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"options": {}})

    async def go():
        return [json.loads(x) async for x in sqlai.ask(None, "w", "eventhouse", "q", "", "", "", [])]
    out = asyncio.run(go())
    assert "no tables yet" in out[0]["v"] and out[-1]["t"] == "done"
    assert aiconfig.quick({"options": {"num_ctx": 1}})["options"] == {"num_ctx": 1, "think": False}

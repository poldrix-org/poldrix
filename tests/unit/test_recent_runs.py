"""Recent runs across a person's workspaces (home page, Observatory, MCP monitor_runs): one question per workspace (its
newest runs), not one per pipeline; only runs of that workspace's own pipelines, newest first, at most `limit`; only
workspaces the person belongs to (my_workspaces)."""
import asyncio

from app import items, monitor, pipelines as pl, services as svc


def test_runs_per_workspace(monkeypatch):
    async def workspaces(user):
        return [{"project-id": "w1", "project-name": "Sales"}, {"project-id": "w2", "project-name": "Ops"}, {"project-id": "w3", "project-name": "Empty"}]
    monkeypatch.setattr(svc, "my_workspaces", workspaces)
    monkeypatch.setattr(pl, "list_for", lambda pid: {"w1": [{"id": 1, "name": "Load", "project_id": "w1"}],
                                                     "w2": [{"id": 2, "name": "Clean", "project_id": "w2"}]}.get(pid, []))
    asked = []

    def run(rid, pipe, start, pid):
        return {"runId": rid, "status": "SUCCESS", "creationTime": start, "startTime": start, "endTime": start + 5,
                "tags": {"poldrix/pipeline": str(pipe), "poldrix/workspace": pid, "poldrix/trigger": "schedule"}}

    async def pipeline_runs(pid, since, limit=300):
        asked.append((pid, limit))
        return {"w1": [run("a", 1, 300, "w1"), run("b", 9, 250, "w1")],          # b: no pipeline of ours (left out)
                "w2": [run("c", 2, 400, "w2"), run("d", 1, 100, "w2")]}[pid]     # d: w1's pipeline id in w2's runs (left out)
    monkeypatch.setattr(monitor, "pipeline_runs", pipeline_runs)
    import app.jobs as jobs
    monkeypatch.setattr(jobs, "recent", lambda wss, limit: [])
    got = asyncio.run(items.monitor(object(), limit=8))
    pipeline_runs = [r for r in got if r["kind"] == "pipeline"]
    assert [(r["id"], r["pipeline"], r["workspace"]) for r in pipeline_runs] == [("c", "Clean", "Ops"), ("a", "Load", "Sales")]
    assert pipeline_runs[0]["url"] == "/w/w2/pipelines/2/runs/c" and pipeline_runs[1]["trigger"] == "schedule"
    assert sorted(p for p, _ in asked) == ["w1", "w2"]                            # (not w3: no pipelines; not per pipeline)

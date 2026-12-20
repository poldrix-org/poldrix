"""A run the platform started (a schedule, a trigger) reaches the Observatory with its workspace, label and run: the
Observatory's "on their own" group is made of these."""
from app import observatory as obs


def test_a_scheduled_run_keeps_its_workspace(monkeypatch):
    got = []
    monkeypatch.setattr(obs, "put", lambda e: got.append(e))
    monkeypatch.setattr(obs, "_pipeline_targets", lambda p: [])
    obs.run_started("pid-1", {"id": 7, "name": "Nightly load"}, "run-1", "schedule", "schedule 0 2 * * *")
    e = got[0]
    assert e["actor"] == "system" and e["ws"] == "pid-1" and e["label"] == "Run started: Nightly load" and e["run"] == "run-1"
    assert e["why"] == "schedule 0 2 * * *" and not e["who"]

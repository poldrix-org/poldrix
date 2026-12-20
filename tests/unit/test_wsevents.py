"""Workspace events into the eventstream workspace_events (wsevents.py): what's sent, when, and that nothing waits for it."""
import asyncio
import json
import time

from app import audit, db, realtime as rt, wsevents as we

run = asyncio.run


def setup(monkeypatch, on=("w1",), fail=()):
    db.init(); audit.init(); we.init()
    db.x("delete from workspace_events"); db.x("delete from workspace_events_runs")
    for p in on:
        db.x("insert into workspace_events values (?, 'ann', 0)", p)
    we._on["at"] = 0
    we._queue.clear(); we._resting.clear()
    sent = []
    monkeypatch.setattr(rt, "info", lambda pid: {"prefix": f"ws.{pid}."})
    monkeypatch.setattr(rt, "_client_conf", lambda r: {})
    monkeypatch.setattr(audit, "_touched", lambda *a: None)

    def send(pid, topic, conf, batch):
        if pid in fail:
            raise RuntimeError("unknown topic")
        sent.append((pid, topic, [json.loads(v) for v in batch]))
        return len(batch)
    monkeypatch.setattr(we, "_send", send)
    return sent


def test_audited_changes_go_out_in_batches(monkeypatch):
    sent = setup(monkeypatch)
    audit.record("ann", "s-ann", "studio", "Created a pipeline", "w1", "Nightly load", True, {"name": "Nightly load", "email": "x@y.z", "message": "secret"})
    audit.record("ann", "s-ann", "studio", "Uploaded files", "w1", "Files/in/a.csv", True)
    audit.record("ann", "s-ann", "studio", "Uploaded files", "w1", "Files/in/a.csv", True)      # (again: the log folds it, the stream doesn't)
    audit.record("bob", "s-bob", "mcp", "Created a pipeline", "w2", "Other", True)              # (w2 doesn't send its events)
    assert run(we.flush()) == 3
    pid, topic, events = sent[0]
    assert pid == "w1" and topic == "ws.w1.workspace_events"
    assert [(e["type"], e["action"], e["target"]) for e in events] == [("item", "Created a pipeline", "Nightly load"),
                                                                      ("file", "Uploaded files", "Files/in/a.csv"), ("file", "Uploaded files", "Files/in/a.csv")]
    assert events[0]["detail"] == {"name": "Nightly load"} and events[0]["at"].endswith("Z")      # (no e-mail, no message)
    assert run(we.flush()) == 0


def test_kinds():
    assert we._kind("Ran a pipeline") == "job" and we._kind("Stopped a query") == "job" and we._kind("Canceled a run") == "job"
    assert we._kind("Uploaded files") == "file" and we._kind("Saved a query over Files as a table") == "item"
    assert we._kind("Truncated a table") == "item"


def test_a_runs_end_is_sent_once(monkeypatch):
    sent = setup(monkeypatch)
    r = {"status": "CANCELED", "startTime": 100, "endTime": 181, "tags": {"poldrix/trigger": "schedule", "poldrix/by": "schedule"}}
    we.run_finished("w1", {"name": "Load", "id": 4}, "r1", r, "https://x/run")
    we.run_finished("w1", {"name": "Load", "id": 4}, "r1", r, "https://x/run")                 # (the sensor told twice)
    run(we.flush())
    assert len(sent[0][2]) == 1
    e = sent[0][2][0]
    assert e == {**e, "type": "job", "action": "Run finished", "target": "Load", "status": "CANCELED", "ok": False, "seconds": 81}


def test_one_broken_eventstream_holds_up_nobody(monkeypatch):
    sent = setup(monkeypatch, on=("w1", "w2"), fail=("w2",))
    we.put("w1", {"type": "item", "action": "a"})
    we.put("w2", {"type": "item", "action": "b"})
    assert run(we.flush()) == 1 and sent[0][0] == "w1"
    assert we._resting["w2"] > time.time() + 50                                                  # left alone for a minute
    we.put("w2", {"type": "item", "action": "c"})
    assert run(we.flush()) == 0 and len(sent) == 1
    for _ in range(we.MAX_QUEUED + 10):
        we.put("w2", {"type": "item"})
    assert len(we._queue["w2"]) == we.MAX_QUEUED                                                 # (bounded while it's away)


def test_switched_off_and_forgotten(monkeypatch):
    setup(monkeypatch)
    we.forget_workspace("w1")
    we.put("w1", {"type": "item"})
    assert not we._queue.get("w1")

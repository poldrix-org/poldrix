"""Approval steps: asked, answered by the right people, once; the run's end closes them."""
import asyncio
import json
import time

import pytest

from app import approvals as ap, db, mailer, pipelines as pl, services as svc
from app.auth import User
from app.services import ApiError

continue_paused_real = pl.continue_paused


@pytest.fixture
def run(monkeypatch):
    from app import runs
    runs.init()
    ap.init()
    db.x("delete from approvals")
    monkeypatch.setattr(pl, "get", lambda pid, i: {"id": i, "name": "Publish sales"})
    monkeypatch.setattr(mailer, "enabled", lambda: False)

    async def check(pid, to):
        if "outsider@x.example.org" in to:
            raise ApiError("Only members of this workspace can be mailed; not outsider@x.example.org.")
    monkeypatch.setattr(mailer, "check", check)

    async def ops():
        return None

    async def roles(user, pid):
        return {"oidc~ann": "admin", "oidc~vic": "viewer"}
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "roles", roles)
    monkeypatch.setattr(User, "claims", property(lambda self: {"email": f"{self.username}@x.example.org"}))
    return {"project_id": "P", "pipeline_id": 7}


def go(c):
    return asyncio.run(c)


def test_anyone_who_may(run):
    a = go(ap.ask(run, "r1", {"step": "approve", "hours": 2}, "bob"))
    assert a["subject"] == "Approve Publish sales?" and a["status"] == "waiting" and 7100 < a["deadline"] - time.time() <= 7200
    assert go(ap.ask(run, "r1", {"step": "approve", "hours": 2}, "bob"))["id"] == a["id"]          # (asked again: the same)
    vic = User(sid="s", sub="vic", username="vic", name="Vic", token="t")
    with pytest.raises(ApiError, match="admins and members"):
        go(ap.answer(vic, "P", a["id"], True))
    ann = User(sid="s", sub="ann", username="ann", name="Ann", token="t")
    with pytest.raises(ApiError, match="no such"):
        go(ap.answer(ann, "Q", a["id"], True))
    done = go(ap.answer(ann, "P", a["id"], False, "  numbers look off "))
    assert (done["status"], done["by"], done["comment"]) == ("rejected", "ann", "numbers look off")
    with pytest.raises(ApiError, match="rejected already"):
        go(ap.answer(ann, "P", a["id"], True))


def test_named_people_time_and_the_end(run):
    with pytest.raises(ApiError, match="outsider"):
        go(ap.ask(run, "r2", {"to": "outsider@x.example.org"}, "bob"))
    a = go(ap.ask(run, "r2", {"to": "Vic@x.example.org", "subject": "Go?", "hours": 0.05}, "bob"))
    ann = User(sid="s", sub="ann", username="ann", name="Ann", token="t")
    assert go(ap.may_answer(ann, a)) == "The step asks somebody else."
    vic = User(sid="s", sub="vic", username="vic", name="Vic", token="t")
    assert go(ap.may_answer(vic, a)) == ""
    db.x("update approvals set deadline=? where id=?", time.time() - 1, a["id"])
    assert ap.get(a["id"])["status"] == "expired" and not ap.waiting("P")
    b = go(ap.ask(run, "r3", {}, "bob"))
    ap.run_ended("r3")
    assert ap.get(b["id"])["status"] == "canceled"
    for h in ("0", "200", "soon"):
        with pytest.raises(ApiError):
            ap.hours(h)


def test_a_run_that_waits_gives_its_place_back(run, monkeypatch):
    """Unanswered after a few minutes, the run pauses (ends; the approval stays open); an answer, or the time running out,
    continues it from that step, once; the continued run's step finds the answer; cancelling a paused run ends its question."""
    a = go(ap.ask(run, "r5", {"step": "approve", "hours": 1}, "bob"))
    assert ap.pause("r5", a["id"]) and not ap.pause("r5", 9999)
    assert ap.paused_runs(["r5", "other"]) == {"r5": "WAITING"} and ap.waiting_runs(["r5"]) == {"r5"}
    ap.run_ended("r5")                                                        # (the paused run's end: its question stays)
    assert ap.get(a["id"])["status"] == "waiting"
    went = []

    async def continue_paused(p, run_id, user, tags=None):
        went.append((run_id, getattr(user, "username", None)))
        return f"{run_id}-next"
    monkeypatch.setattr(pl, "continue_paused", continue_paused)
    ann = User(sid="s", sub="ann", username="ann", name="Ann", token="t")
    done = go(ap.answer(ann, "P", a["id"], True, "ok"))
    assert done["status"] == "approved" and went == [("r5", "ann")] and ap.get(a["id"])["continued"] == "r5-next"
    assert ap.paused_runs(["r5"]) == {"r5": "CONTINUED"} and ap.went_on("r5") == "r5-next"   # (it went on)
    go(ap.tick())
    assert len(went) == 1                                                     # (once)
    monkeypatch.setattr(pl, "continues", lambda rid: "r5" if rid == "r5-next" else None)
    db.x("update approvals set continued=null where id=?", a["id"])             # (as before the new run's step asks)
    again = go(ap.ask(run, "r5-next", {"step": "approve"}, "bob"))
    assert again["id"] == a["id"] and again["run_id"] == "r5-next" and again["status"] == "approved"   # (the answer, in the new run)
    # nobody answers in time: the tick continues it, to the step's failure branch
    b = go(ap.ask(run, "r6", {"step": "approve", "hours": 0.05}, "bob"))
    ap.pause("r6", b["id"])
    go(ap.tick())
    assert went[-1] == ("r5", "ann") and ap.get(b["id"])["status"] == "waiting"   # (still in time: nothing yet)
    db.x("update approvals set deadline=? where id=?", time.time() - 1, b["id"])
    go(ap.tick())
    assert went[-1] == ("r6", None) and ap.get(b["id"])["status"] == "expired"
    # a run whose approval was its first step: nothing to keep, all again (with the answer), with the steps it was launched with
    c = go(ap.ask(run, "r7", {"step": "approve", "hours": 1}, "bob"))
    ap.pause("r7", c["id"])
    db.x("delete from run_nonces where run_id='r7'")
    db.x("insert into run_nonces (nonce, pipeline_id, created_at, run_id, steps, params) values (?,?,?,?,?,?)", "n-r7", 7, time.time(), "r7",
         json.dumps([{"kind": "approval", "name": "approve", "after": "[]"}, {"kind": "sql", "name": "publish", "sql": "select 1", "after": "[]"}]),
         json.dumps({"region": "north"}))
    launched = []

    async def launch(p, user, values, **kw):
        launched.append(kw)
        return "r7-next"
    monkeypatch.setattr(pl, "continue_paused", continue_paused_real)
    monkeypatch.setattr(pl, "launch", launch)
    go(ap.answer(ann, "P", c["id"], False, "no"))
    assert launched[0]["resume"] == {"run": "r7", "kept": {}} and ap.get(c["id"])["continued"] == "r7-next"
    assert [x["name"] for x in launched[0]["frozen"]["steps"]] == ["approve", "publish"] and launched[0]["frozen"]["params"] == {"region": "north"}
    assert launched[0]["tags"]["poldrix/approval"] == str(c["id"]) and launched[0]["tags"]["poldrix/continues"] == "r7"
    # someone cancels a paused run instead
    d = go(ap.ask(run, "r8", {"step": "approve", "hours": 1}, "bob"))
    ap.pause("r8", d["id"])
    assert ap.cancel_paused("r8") and ap.get(d["id"])["status"] == "canceled" and not ap.cancel_paused("r8")
    go(ap.tick())
    assert launched == [launched[0]] and ap.paused_runs(["r8"]) == {"r8": "CANCELED"}   # (a canceled one doesn't go on)
    # it can't go on (Studio no longer has its steps): said, and not tried every minute
    e = go(ap.ask(run, "r9", {"step": "approve", "hours": 1}, "bob"))
    ap.pause("r9", e["id"])
    tries = []

    async def changed(p, run_id, user, tags=None):
        tries.append(run_id)
        raise ApiError("This run can't be continued (Studio no longer has the steps it ran). Run the pipeline again instead.")
    monkeypatch.setattr(pl, "continue_paused", changed)
    go(ap.answer(ann, "P", e["id"], True))
    go(ap.tick())
    assert tries == ["r9"] and ap.get(e["id"])["continued"] == "unable" and ap.paused_runs(["r9"]) == {}   # (shown as failed)

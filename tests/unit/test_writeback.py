"""Governed write-back (writeback.py): once per key, somebody else approves, assistants only ask, and what was asked is what runs."""
import asyncio
import importlib.util
import json
import time

import pytest

from app import approvals, apps, appactions, audit, db, groups, mailer, mcp_server as m, pipelines as pl, runs as rq, services as svc, udf, writeback as wb
from app.auth import User
from app.services import ApiError, Forbidden
from support import repo_path

run = asyncio.run
PID = "wb-ws"
ROLE = {"alice": "admin", "dave": "admin", "bob": "contributor", "erin": "viewer", "carol": "viewer", "rita": "reader"}
SOURCE = '''import fabric.functions as fn
udf = fn.UserDataFunctions()

@udf.function()
def approve(rows: list) -> int:
    return len(rows)

@udf.function()
def book(rows: list, idempotency_key: str, requested_by: str, approved_by: str = "") -> str:
    return "ok"

@udf.function()
def other(name: str) -> str:
    return name

@udf.function()
def more(rows: list, ledger: str) -> str:
    return ledger
'''
ROWS = [{"id": "INV-1", "status": "approved"}]


class Person(User):
    @property
    def claims(self):
        return {"email": f"{self.username}@example.com"}


def who(name):
    return Person(sid="", sub=f"sub-{name}", username=name, name=name.title(), token="t")


@pytest.fixture
def ws(monkeypatch):
    db.init()
    for x in (audit, apps, pl, udf, groups, rq, approvals):
        x.init()
    for t in ("app_writebacks", "app_writeback_requests", "people_groups", "people_group_members"):
        db.x(f"delete from {t}")
    db.x("delete from approvals where project_id=?", PID)
    db.x("delete from runs where workspace_id=?", PID)
    for t in ("apps", "udfs", "pipelines"):
        db.x(f"delete from {t} where project_id=?", PID)
    now = 1.0
    ns = type("NS", (), {})()
    ns.app = db.x("insert into apps (project_id, name, code, updated_by, updated_at) values (?,?,?,?,?)", PID, "Invoices", "x", "alice", now)
    ns.fn = db.x("insert into udfs (project_id, name, source, functions, updated_by, updated_at) values (?,?,?,?,?,?)",
                 PID, "erp", SOURCE, json.dumps(udf.read(SOURCE)), "alice", now)
    ns.pl = db.x("insert into pipelines (project_id, name, steps, schedule, settings, created_by, created_at) values (?,?,?,?,?,?,?)",
                 PID, "post_journal", "[]", "", json.dumps({"parameters": [{"name": "rows", "default": "[]"}, {"name": "idempotency_key", "default": ""}]}), "alice", now)
    ns.calls, ns.runs, ns.answer = [], [], {"result": 1}

    async def require(user, pid, perm, what=""):
        if ROLE.get(user.username) != "admin":
            raise Forbidden(what)

    async def call(user, pid, item, function, args, via="", source=None):
        ns.calls.append((user.username, function, args))
        await asyncio.sleep(0)
        return ns.answer

    async def launch(p, user, values=None, trigger="", by="", **kw):
        ns.runs.append((p["name"], values, kw["tags"]))
        return a_run(f"run-{len(ns.runs)}", tags=kw["tags"])

    async def accounts(pid):
        return {f"{n}@example.com": (f"sub-{n}", r) for n, r in ROLE.items()}

    async def role(user, pid):
        return ROLE.get(user.username, "")
    monkeypatch.setattr(svc, "require", require)
    monkeypatch.setattr(udf, "run", call)
    monkeypatch.setattr(pl, "launch", launch)
    monkeypatch.setattr(mailer, "member_accounts", accounts)
    monkeypatch.setattr(mailer, "enabled", lambda: False)
    monkeypatch.setattr(apps, "_role", role)
    return ns


def a_run(rid, status="STARTED", tags=None):
    db.x("insert or replace into runs (id, pipeline_id, workspace_id, status, tags, created) values (?,1,?,?,?,?)", rid, PID, status, json.dumps(tags or {}), time.time())
    return rid


def ends(rid, status, error=""):
    db.x("update runs set status=?, error=? where id=?", status, error or None, rid)
    wb.run_ended(rid)


def define(ws, name="approve", kind="function", target="erp.approve", by="alice", **k):
    return run(wb.define(who(by), PID, ws.app, name, kind, target, **k))


def ask(ws, by="bob", rows=ROWS, key="k1", name="approve", **k):
    return run(wb.submit(who(by), ROLE[by], PID, ws.app, name, rows, key, **k))


def say(by, rid, yes=True, comment=""):
    return run(wb.answer(who(by), ROLE[by], PID, rid, yes, comment))


def test_only_an_admin_defines_one_and_the_target_must_take_rows(ws):
    with pytest.raises(Forbidden):
        define(ws, by="bob")
    for bad, says in (({"name": "no spaces"}, "name"), ({"kind": "connection", "target": "erp"}, "function or pipeline"), ({"who": "boss"}, "who"),
                      ({"max_rows": 0}, "max_rows"), ({"max_rows": 1001}, "max_rows"), ({"target": "erp"}, "target"), ({"target": "erp.nope"}, "no function"),
                      ({"target": "erp.other"}, "also needs name"), ({"target": "erp.more"}, "also needs ledger"), ({"approvers": ["nobody"]}, "no group"),
                      ({"approvers": ["x@outside.example"]}, "members of this workspace")):
        with pytest.raises(ApiError, match=says):
            define(ws, **bad)
    got = define(ws, fields="id, status", max_rows=2)
    assert got["target"] == "erp.approve" and got["fields"] == ["id", "status"] and not got["approval"]
    assert [a["name"] for a in wb.actions(ws.app)] == ["approve"]


def test_a_pipeline_without_a_rows_parameter_is_refused(ws):
    db.x("update pipelines set settings='{}' where id=?", ws.pl)
    with pytest.raises(ApiError, match="parameter called rows"):
        define(ws, kind="pipeline", target="post_journal")


def test_the_target_gets_only_what_it_takes(ws):
    """A function with just `rows` was called with four arguments, which the functions image refuses."""
    spec = importlib.util.spec_from_file_location("fn_child", repo_path("images/functions/child.py"))
    child = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(child)
    define(ws)
    define(ws, "book", target="erp.book")
    assert ask(ws)["status"] == "done" and ask(ws, name="book")["status"] == "done"
    assert ws.calls[0][2] == {"rows": ROWS}
    assert ws.calls[1][2] == {"rows": ROWS, "idempotency_key": "k1", "requested_by": "bob", "approved_by": ""}

    def approve(rows: list): return len(rows)
    assert child.arguments(approve, ws.calls[0][2]) == {"rows": ROWS}


def test_rows_are_checked(ws):
    define(ws, fields=["id", "status"], max_rows=2)
    for rows, says in (([], "list of objects"), ("x", "list of objects"), ([1], "Row 1"), ([{"id": "a"}], "no status"), ([{"id": " ", "status": "x"}], "no id"),
                       (ROWS * 3, "at most 2"), ([{"id": "a", "status": float("nan")}], "NaN"), ([{"id": "a", "status": "x" * 900_001}], "too large")):
        with pytest.raises(ApiError, match=says):
            ask(ws, rows=rows)
    with pytest.raises(ApiError, match="idempotency_key"):
        ask(ws, key=" ")
    with pytest.raises(Forbidden):
        ask(ws, by="erin")
    assert ask(ws, test=True)["test"] and ws.calls == [] and wb.requests(who("alice"), "admin", PID) == []


def test_the_same_key_writes_once(ws):
    define(ws)
    first, again = ask(ws), ask(ws)
    assert (first["repeated"], again["repeated"]) == (False, True) and first["request_id"] == again["request_id"] and len(ws.calls) == 1
    with pytest.raises(ApiError, match="other rows"):
        ask(ws, rows=[{"id": "INV-2"}])


def test_a_double_click_writes_once(ws):
    define(ws)

    async def both():
        return await asyncio.gather(*(wb.submit(who("bob"), "contributor", PID, ws.app, "approve", ROWS, "k1") for _ in range(5)))
    out = run(both())
    assert len(ws.calls) == 1 and len({r["request_id"] for r in out}) == 1


def test_a_failed_one_can_be_sent_again(ws):
    define(ws)
    ws.answer = {"error": "ERP is down"}
    bad = ask(ws)
    assert (bad["status"], bad["error"]) == ("failed", "ERP is down")
    ws.answer = {"result": 1}
    good = ask(ws)
    assert good["status"] == "done" and good["request_id"] == bad["request_id"] and good["error"] is None and len(ws.calls) == 2


def test_somebody_else_approves(ws):
    define(ws, "book", target="erp.book", approval=True)
    r = ask(ws, by="alice", name="book")
    assert r["status"] == "waiting" and ws.calls == []
    with pytest.raises(ApiError, match="you asked"):
        say("alice", r["request_id"])
    with pytest.raises(ApiError, match="somebody else"):
        say("bob", r["request_id"])
    done = say("dave", r["request_id"], comment="fine")
    assert (done["status"], done["decided_by"], done["comment"]) == ("done", "dave", "fine")
    assert ws.calls == [("dave", "book", {"rows": ROWS, "idempotency_key": "k1", "requested_by": "alice", "approved_by": "dave"})]
    with pytest.raises(ApiError, match="answered"):
        say("dave", r["request_id"], False)


def test_two_approvers_at_once_run_it_once(ws):
    define(ws, approval=True)
    rid = ask(ws)["request_id"]

    async def both():
        return await asyncio.gather(*(wb.answer(who(n), "admin", PID, rid, True) for n in ("alice", "dave")), return_exceptions=True)
    out = run(both())
    assert len(ws.calls) == 1 and sum(isinstance(x, ApiError) for x in out) == 1


def test_people_and_groups_named_approve_and_others_dont(ws):
    db.x("insert into people_groups (id, name) values ('g1', 'Finance leads')")
    db.x("insert into people_group_members (group_id, sub, email, name) values ('g1', 'sub-erin', 'erin@example.com', 'Erin')")
    got = define(ws, approvers=["Carol@example.com", "finance leads"])
    assert got["approval"] and got["approvers"] == ["carol@example.com", "Finance leads"]
    a, b, c = (ask(ws, key=k)["request_id"] for k in ("1", "2", "3"))
    assert say("carol", a)["status"] == "done" and say("erin", b, False, "no")["status"] == "rejected" and len(ws.calls) == 1
    with pytest.raises(ApiError, match="somebody else"):                 # (an admin who isn't named)
        say("alice", c)
    with pytest.raises(ApiError):                                        # (named once, no role in the workspace any more)
        run(wb.answer(who("carol"), "", PID, c, True))


def test_what_changed_since_it_was_asked_cant_be_approved(ws):
    define(ws, approval=True)
    rid = ask(ws)["request_id"]
    db.x("update udfs set source=? where id=?", SOURCE.replace("return len(rows)", "return 0"), ws.fn)
    with pytest.raises(ApiError, match="changed after"):
        say("dave", rid)
    assert ws.calls == [] and say("dave", rid, False)["status"] == "rejected"


def test_an_assistant_asks_and_a_person_confirms(ws, monkeypatch):
    define(ws)
    define(ws, "strict", approval=True)

    async def workspace(name):
        return {"project-id": PID, "project-name": name}

    async def named(pid, name):
        return apps.get(pid, ws.app)
    monkeypatch.setattr(m, "_ws", workspace)
    monkeypatch.setattr(m, "_app_named", named)
    with m.acting_as(who("bob")):
        easy = run(m.submit_app_writeback("w", "Invoices", "approve", ROWS, "a1", "because"))
        strict = run(m.submit_app_writeback("w", "Invoices", "strict", ROWS, "a2"))
        assert len(run(m.list_app_writeback_requests("w", status="waiting"))["requests"]) == 2
    assert easy["status"] == strict["status"] == "waiting" and ws.calls == [] and easy["via"] == "assistant" and "/writebacks#request-" in easy["url"]
    assert say("bob", easy["request_id"])["status"] == "done"            # (they could have pressed the button)
    with pytest.raises(ApiError, match="you asked"):
        say("bob", strict["request_id"])
    tools = {t.name for t in run(m.mcp.list_tools()) if "writeback" in t.name}
    assert tools == {"define_app_writeback", "remove_app_writeback", "submit_app_writeback", "list_app_writeback_requests"}


def test_studio_stopping_halfway_repeats_nothing_by_itself(ws):
    define(ws)
    rid = ask(ws)["request_id"]
    db.x("update app_writeback_requests set status='running', started_at=? where id=?", time.time() - wb.STALE - 1, rid)
    assert ask(ws)["status"] == "unclear" and len(ws.calls) == 1
    assert say("dave", rid)["status"] == "done" and len(ws.calls) == 2


def test_a_pipeline_gets_the_rows_as_text_and_counts_as_started_by_who_asked(ws):
    define(ws, "journal", "pipeline", "post_journal", approval=True)
    r = say("alice", ask(ws, name="journal")["request_id"])
    name, values, tags = ws.runs[0]
    assert r["result"]["run_id"] == "run-1" and name == "post_journal"
    assert json.loads(values["rows"]) == ROWS and set(values) == {"rows", "idempotency_key"} and tags["poldrix/app-viewer"] == "bob"


def test_a_pipelines_request_is_done_when_its_run_is(ws):
    define(ws, "journal", "pipeline", "post_journal")
    r = ask(ws, name="journal")
    db.x("update app_writeback_requests set started_at=? where id=?", time.time() - 10 * wb.STALE, r["request_id"])
    again = ask(ws, name="journal")                                          # (however long the run takes)
    assert r["status"] == again["status"] == "running" and len(ws.runs) == 1
    ends("run-1", "FAILURE", "ERP is down")
    bad = wb.get(PID, r["request_id"])
    assert bad["status"] == "failed" and "ERP is down" in bad["error"]
    assert ask(ws, name="journal")["result"]["run_id"] == "run-2"             # (a failed one can be sent again with its key)
    ends("run-1", "SUCCESS")                                                  # (the earlier run says nothing about it any more)
    assert wb.get(PID, r["request_id"])["status"] == "running"
    db.x("update runs set status='SUCCESS' where id='run-2'")                 # (Studio missed its end: whoever looks sees it)
    assert ask(ws, name="journal")["status"] == "done" and len(ws.runs) == 2
    said = [x["ok"] for x in db.q("select ok from audit where action='Wrote back from an app' and project_id=? order by id desc limit 2", PID)]
    assert said == [1, 0]


def test_a_run_that_pauses_or_is_rerun_takes_its_request_along(ws):
    define(ws, "journal", "pipeline", "post_journal")
    rid = ask(ws, name="journal")["request_id"]
    db.x("delete from approvals")
    db.x("insert into approvals (run_id, project_id, pipeline_id, status, paused, paused_run) values ('run-1',?,1,'waiting',1,'run-1')", PID)
    ends("run-1", "FAILURE", "paused")
    assert wb.get(PID, rid)["status"] == "running"
    db.x("update approvals set continued=?", a_run("run-b"))
    assert wb.get(PID, rid)["run_id"] == "run-b"
    ends("run-b", "FAILURE", "late")
    assert wb.get(PID, rid)["status"] == "failed"
    wb.goes_on(rid, a_run("run-x"))                                           # (not taken up: nothing changes)
    assert wb.get(PID, rid)["status"] == "failed"
    db.x("update runs set tags=? where id='run-b'", json.dumps({"poldrix/writeback": str(rid)}))
    assert wb.take_up("run-b") == rid                                         # (rerun from the failed step)
    assert ask(ws, name="journal")["status"] == "running" and len(ws.runs) == 1     # (not sent again meanwhile)
    wb.put_back(rid, "run-b", "no memory")
    assert wb.get(PID, rid)["status"] == "failed" and wb.take_up("run-b") == rid
    wb.goes_on(rid, a_run("run-c"))
    assert ask(ws, name="journal")["status"] == "running" and len(ws.runs) == 1
    ends("run-c", "SUCCESS")
    assert wb.get(PID, rid)["status"] == "done" and wb._answer(wb.get(PID, rid))["result"]["run_id"] == "run-c"
    db.x("update app_writeback_requests set status='running', run_id='gone' where id=?", rid)
    assert wb.get(PID, rid)["status"] == "unclear"


def test_an_old_run_isnt_rerun_once_its_rows_were_sent_again(ws):
    define(ws, "journal", "pipeline", "post_journal")
    rid = ask(ws, name="journal")["request_id"]
    ends("run-1", "FAILURE")
    ask(ws, name="journal")
    for end in (None, "SUCCESS"):
        if end:
            ends("run-2", end)
        with pytest.raises(ApiError, match="write the same rows twice"):
            wb.take_up("run-1")
    assert wb.take_up(a_run("other")) == 0
    db.x("update app_writeback_requests set run_id=null where id=?", rid)        # (asked up to 2027.01.0: nothing known about its run)
    assert wb.take_up("run-1") == 0


def test_a_rerun_that_did_nothing_leaves_the_run_before_it_to_rerun(ws):
    define(ws, "journal", "pipeline", "post_journal")
    rid = ask(ws, name="journal")["request_id"]
    ends("run-1", "FAILURE")
    assert wb.take_up("run-1") == rid
    wb.goes_on(rid, a_run("run-b", tags={"poldrix/writeback": str(rid), "poldrix/continues": "run-1"}))
    ends("run-b", "CANCELED")
    db.x("update runs set started=5 where id='run-b'")                          # (it ran a while: it may have written)
    with pytest.raises(ApiError, match="write the same rows twice"):
        wb.take_up("run-1")
    db.x("update runs set started=null where id='run-b'")
    assert wb.get(PID, rid)["status"] == "failed" and wb.take_up("run-1") == rid
    wb.goes_on(rid, a_run("run-c", tags={"poldrix/writeback": str(rid), "poldrix/continues": "run-1"}))
    pl.save_record("run-c", {"write": {"state": "failed"}})
    ends("run-c", "FAILURE")
    with pytest.raises(ApiError, match="write the same rows twice"):            # (that one did something: it's the one to rerun)
        wb.take_up("run-1")
    db.x("delete from run_records where run_id='run-c'")


def test_a_run_that_was_queued_is_never_called_failed(ws, monkeypatch):
    define(ws, "journal", "pipeline", "post_journal")
    note, said = wb._note, []

    def busy(*a):
        if not said:
            said.append(1)
            raise RuntimeError("database is locked")
        note(*a)
    monkeypatch.setattr(wb, "_note", busy)
    r = ask(ws, name="journal")
    assert r["status"] == "running" and wb.get(PID, r["request_id"])["run_id"] == "run-1" and len(ws.runs) == 1


def test_a_run_that_went_on_after_a_failed_step_is_unclear(ws):
    define(ws, "journal", "pipeline", "post_journal")
    rid = ask(ws, name="journal")["request_id"]
    pl.save_record("run-1", {"write": {"state": "failed"}, "mail": {"state": "success"}})
    ends("run-1", "SUCCESS")
    assert wb.get(PID, rid)["status"] == "unclear" and "1 of its steps failed" in wb.get(PID, rid)["error"]
    db.x("delete from run_records where run_id='run-1'")


def test_who_asked_reads_no_more_of_the_runs_error_than_on_its_page(ws):
    define(ws, "journal", "pipeline", "post_journal", who="viewer")
    rid = ask(ws, by="erin", name="journal")["request_id"]
    ends("run-1", "FAILURE", "the container stopped\nsalary of Ann: 9000")
    assert "stopped" in wb.get(PID, rid)["error"] and "9000" not in wb.get(PID, rid)["error"]


def test_who_asked_in_an_app_doesnt_approve_whoever_reran_it(ws):
    a_run("run-r", tags={"poldrix/started-by": "carol", "poldrix/app-viewer": "bob"})
    assert pl._kept_tags("run-r") == {"poldrix/app-viewer": "bob"}
    a = {"status": "waiting", "started_by": "carol", "run_id": "run-r", "approvers": json.dumps(["bob@example.com", "dave@example.com"]), "project_id": PID}
    assert "you asked for this" in run(approvals.may_answer(who("bob"), a))
    assert run(approvals.may_answer(who("dave"), a)) == ""
    a_run("run-r", tags={"poldrix/started-by": "carol", "poldrix/first-started-by": "dave"})             # (and who started the first run by hand)
    assert "goes on from" in run(approvals.may_answer(who("dave"), a)) and run(approvals.may_answer(who("bob"), a)) == ""


def test_who_sees_a_request(ws):
    define(ws, approvers=["carol@example.com"])
    ask(ws)
    seen = {n: len(wb.requests(who(n), ROLE[n], PID)) for n in ROLE}
    assert seen == {"alice": 1, "dave": 1, "bob": 1, "carol": 1, "erin": 0, "rita": 0}
    assert (wb.to_answer(who("carol"), "viewer", PID), wb.to_answer(who("bob"), "contributor", PID)) == (1, 0)
    with pytest.raises(ApiError, match="status"):
        wb.requests(who("alice"), "admin", PID, status="odd")


def test_removing_the_action_the_target_or_the_app(ws):
    define(ws, approval=True)
    define(ws, "journal", "pipeline", "post_journal", approval=True)
    a, b = ask(ws)["request_id"], ask(ws, name="journal")["request_id"]
    run(wb.remove(who("alice"), PID, ws.app, "approve"))
    wb.forget_target("pipeline", ws.pl)
    assert wb.get(PID, a)["status"] == wb.get(PID, b)["status"] == "rejected" and wb.actions(ws.app) == []
    wb.forget_app(ws.app)
    assert db.q("select count(*) n from app_writeback_requests")[0]["n"] == 0


def test_a_person_cant_flood_it(ws, monkeypatch):
    monkeypatch.setattr(wb, "PER_PERSON", (2, 600))
    define(ws)
    ask(ws, key="1"), ask(ws, key="2")
    with pytest.raises(ApiError, match="At most 2"):
        ask(ws, key="3")


def test_the_page_shows_values_as_text_and_who_may_answer(ws):
    from app.web import common as holder
    define(ws, approval=True)
    ask(ws, rows=[{"id": "<script>x</script>", "status": None, "items": 3}], note="see PO")
    env = holder.tpl.env
    t = env.from_string(env.loader.get_source(env, "writebacks.html")[0].replace('{% extends "base.html" %}', ""))
    ctx = {"ws": {"project-id": PID, "project-name": "W"}, "app": 0, "status": "", "statuses": wb.STATUSES}

    def block(n):
        return t.render({**ctx, "requests": wb.requests(who(n), ROLE[n], PID, rows=True)})
    html = block("dave")
    assert "&lt;script&gt;x" in html and "<script>x" not in html and "<th>items</th>" in html and 'value="approve"' in html
    assert 'value="approve"' not in block("bob") and "you asked for it" in block("bob")
    assert '<section class="card" id="request-' in html and "wb-over" not in html          # (what waits is never folded)
    db.x("update app_writeback_requests set status='done'")
    assert "<details class=\"card wb-over\" id=\"request-" in block("dave") and "<section" not in block("dave")
    db.x("update app_writeback_requests set status='failed'")
    assert "wb-over" not in block("dave")


def test_the_app_helper_sends_the_rows(monkeypatch):
    spec = importlib.util.spec_from_file_location("poldrix_app_wb", repo_path("images/apps/poldrix_app.py"))
    sdk = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sdk)
    sent = []
    monkeypatch.setattr(sdk, "_capability", lambda: "cap")
    monkeypatch.setattr(sdk, "_ask", lambda x: sent.append(x) or {"status": "done"})
    assert sdk.writeback("approve", ROWS, "k", "n")["status"] == "done"
    assert sent[0]["writeback"] == {"action": "approve", "rows": ROWS, "idempotency_key": "k", "note": "n"}


def test_who_asked_confirms_only_while_the_rules_and_their_role_still_allow_it(ws, monkeypatch):
    define(ws)
    first, second = (ask(ws, key=k, via="assistant")["request_id"] for k in ("a", "b"))
    monkeypatch.setitem(ROLE, "bob", "viewer")                           # (a contributor's write-back; they were one when they asked)
    with pytest.raises(ApiError, match="role no longer"):
        say("bob", first)
    monkeypatch.setitem(ROLE, "bob", "contributor")
    define(ws, approval=True)                                            # (an admin wants a second person from now on)
    with pytest.raises(ApiError, match="you asked"):
        say("bob", first)
    assert ws.calls == [] and say("dave", first)["status"] == "done"
    define(ws, approval=False)
    assert say("bob", second)["status"] == "done"


def test_a_workspace_deleted_for_good_takes_the_rows_people_sent_along(ws):
    def add(pid, app_id):
        db.x("insert into app_writebacks (app_id, project_id, name, kind, target_id, max_rows) values (?,?,?,?,?,?)", app_id, pid, "w", "function", 1, 10)
        db.x("insert into app_writeback_requests (writeback_id, app_id, project_id, action, idempotency_key, sha256, rows, row_count, status, fingerprint, asked_by, "
             "asked_sub, asked_at) values (1,?,?,'w','k','s','[{\"name\": \"A Customer\"}]',1,'done','f','ann','a',1.0)", app_id, pid)
    other = db.x("insert into apps (project_id, name, code, updated_by, updated_at) values ('elsewhere','x','x','ann',1.0)")
    add(PID, ws.app)
    add("elsewhere", other)
    add("purged earlier", 987654)
    left = lambda: [{r["project_id"] for r in db.q(f"select project_id from {t}")} for t in ("app_writebacks", "app_writeback_requests")]  # noqa: E731
    wb.init()                                          # (an upgrade: what an earlier version left behind goes)
    assert left() == [{PID, "elsewhere"}] * 2
    asyncio.run(apps.forget_workspace(PID))
    assert left() == [{"elsewhere"}] * 2
    db.x("delete from apps where id=?", other)
    wb.init()


def test_fields_that_differ_only_in_capitals_are_refused(ws):
    define(ws, "journal", "pipeline", "post_journal")
    with pytest.raises(ApiError, match="capitals"):
        ask(ws, name="journal", rows=[{"id": 7, "Amount": 10, "amount": 1000000}])


def test_an_approved_run_isnt_continued_after_what_it_does_changed(ws, monkeypatch):
    define(ws, "journal", "pipeline", "post_journal")
    rid = ask(ws, name="journal")["request_id"]
    ends("run-1", "FAILURE")
    db.x("update app_writeback_requests set decided_at=1, by='ann' where id=?", rid)
    real = wb._target
    monkeypatch.setattr(wb, "_target", lambda w: (*real(w)[:2], "other steps"))
    with pytest.raises(ApiError, match="changed after it was approved"):
        wb.take_up("run-1")
    monkeypatch.setattr(wb, "_target", real)
    assert wb.take_up("run-1") == rid


def test_only_who_can_change_a_write_backs_function_calls_it_directly(ws, monkeypatch):
    from app import nbstore
    db.x("insert into app_writebacks (app_id,project_id,name,kind,target_id,function,max_rows) values (999,?,'wbx','function',77,'post',5)", PID)
    may = [False]

    async def access(user, pid):
        return True, may[0]
    monkeypatch.setattr(nbstore, "access", access)
    item = {"id": 77, "name": "fn_erp"}
    with pytest.raises(ApiError, match="writes back for an app"):
        run(wb.not_directly(who("bob"), PID, item, "post"))
    run(wb.not_directly(who("bob"), PID, item, "other"))
    may[0] = True
    run(wb.not_directly(who("bob"), PID, item, "post"))
    db.x("delete from app_writebacks where app_id=999")


def test_rows_with_ever_other_fields_are_refused(ws):
    define(ws, "odd", "function", "erp.approve", approval=True)
    with pytest.raises(ApiError, match="different fields"):
        ask(ws, name="odd", rows=[{"id": 1, "invoice": "i", **{f"f{i}_{j}": 1 for j in range(20)}} for i in range(10)])


def test_what_waits_is_limited_and_large_rows_have_a_page_of_their_own(ws, monkeypatch):
    define(ws, "big", "function", "erp.approve", approval=True)
    monkeypatch.setattr(wb, "SHOWN_BYTES", 300)
    one, two = (ask(ws, name="big", key=k, rows=[{"id": 1, "invoice": "i", "note": k * 200}])["request_id"] for k in ("x", "y"))
    got = {r["request_id"]: r["values"] for r in wb.requests(who("alice"), "admin", PID, rows=True)}
    assert got[two] and got[one] is None                                           # (the newest first; the other on its own)
    [r] = wb.requests(who("alice"), "admin", PID, rows=True, only=one)
    assert r["values"][0]["note"] == "x" * 200
    assert "values" not in wb.requests(who("alice"), "admin", PID)[0] and wb.to_answer(who("alice"), "admin", PID) >= 2
    monkeypatch.setattr(wb, "MAX_WAITING", 2)
    with pytest.raises(ApiError, match="answered first"):
        ask(ws, name="big", key="z", rows=[{"id": 1, "invoice": "i"}])
    monkeypatch.setattr(wb, "MAX_WAITING", 200)
    monkeypatch.setattr(wb, "MAX_WAITING_BYTES", 500)
    with pytest.raises(ApiError, match="answered first"):
        ask(ws, name="big", key="z", rows=[{"id": 1, "invoice": "i" * 200}])

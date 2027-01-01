"""The admin Status page (studio/app/status.py): who may see it, and how containers are judged."""
import base64
import json
import time

import pytest

from app import status as st
from app.auth import User
from app.services import ApiError


def user(groups=()):
    claims = base64.urlsafe_b64encode(json.dumps({"groups": list(groups)}).encode()).decode().rstrip("=")
    return User(sid="s", sub="u-" + "-".join(groups), username="alice", name="Alice", token=f"h.{claims}.s")


ADMIN, CREATOR, GUEST = user(["poldrix-admins"]), user(["poldrix-creators"]), user()


def ctr(service=None, state="running", **kw):
    labels = {"com.docker.compose.project": "poldrix", "com.docker.compose.service": service} if service else {}
    return {"name": kw.pop("name", f"poldrix-{service}-1"), "labels": {**labels, **kw.pop("labels", {})},
            "state": state, "health": kw.pop("health", None), "exit_code": kw.pop("exit_code", 0),
            "restarts": kw.pop("restarts", 0), **kw}


@pytest.mark.parametrize("c, level, words", [
    (ctr("poldrix-init", "exited"), "ok", "done"),
    (ctr("lakekeeper-migrate", "exited", exit_code=1), "bad", "failed"),
    (ctr("opa-policies", "created"), "bad", "Created"),            # a deploy left it: loudly
    (ctr("superset", "created"), "bad", "Created"),
    (ctr("trino", "exited", exit_code=137), "bad", "stopped"),
    (ctr("trino", "exited", exit_code=137, oom_killed=True), "bad", "out of memory"),
    (ctr("keycloak", "restarting", restarts=5), "bad", "restarting"),
    (ctr("studio", health="unhealthy", failing_streak=3), "bad", "unhealthy"),
    (ctr("superset", health="starting"), "warn", "starting"),
    (ctr("trino", mem=2900, mem_limit=3000), "warn", "memory"),
    (ctr("oauth2-proxy", restarts=8), "info", "restarted 8"),
    (ctr("traefik", health="healthy"), "ok", "healthy"),
    (ctr(None, "exited", name="x", labels={"poldrix.role": "pipeline-run"}), "ok", "finished"),
])
def test_judge(c, level, words):
    got_level, note = st.judge(c)
    assert got_level == level and words in note


def test_groups_and_missing_services():
    rows = [ctr("trino", health="healthy"), ctr("poldrix-init", "exited"), ctr("opa-policies", "created"),
            ctr(None, name="poldrix-nb-poldrix-2ddev", labels={"poldrix.guard": "1"}, mem=10, mem_limit=100),
            ctr(None, name="run-1", labels={"poldrix.role": "pipeline-run"}),
            ctr(None, name="poldrix-test-pg", labels={"poldrix.role": "test-source"})]
    gs = {g["key"]: g for g in st.groups(rows)}
    assert gs["query"]["level"] == "ok"
    auth = gs["auth"]
    assert auth["level"] == "bad" and auth["rows"][0]["label"] == "opa-policies"      # worst first
    assert {r["label"] for r in auth["rows"] if r["note"] == "no container"} >= {"keycloak", "lakekeeper"}
    nb = [r for r in gs["notebooks"]["rows"] if r["name"].startswith("poldrix-nb-")]
    assert nb[0]["label"] == "poldrix-dev" and nb[0]["mem_pct"] == 10.0
    assert any(r["name"] == "run-1" for r in gs["pipelines"]["rows"]) and "tests" in gs


def test_host_problems():
    now = time.time()
    h = {"fs": [{"paths": ["/"], "pct": 90.0}], "mem": {"total": 100, "used": 95}, "cpu": {"n": 2},
         "load": [5.0, 1, 1], "backup": now - 4 * 3600}
    got = dict((text.split(" ")[0], level) for level, text in st.host_problems(h, now))
    assert got == {"Disk": "warn", "Memory": "warn", "Load": "warn", "Last": "bad"}
    assert st.host_problems({"fs": [{"paths": ["/"], "pct": 20}], "mem": {"total": 100, "used": 10},
                             "cpu": {"n": 2}, "load": [0.1], "backup": now - 600}, now) == []


def test_spark_and_bytes():
    assert st.spark([None, 5]) == ""
    pts = st.spark([0, 50, 100], width=100, height=40, vmax=100).split()
    assert pts[0] == "0.0,39.0" and pts[-1] == "100.0,1.0"
    assert st.fmt_bytes(None) == "—" and st.fmt_bytes(1536) == "1.5 KB" and st.fmt_bytes(2 << 30, rate=True) == "2.0 GB/s"


def test_seaweed_usage():
    status = {"Volumes": {"DataCenters": {"dc": {"rack": {"seaweed-volume:8080": [
        {"Id": 1, "Size": 100, "Collection": "lakehouse", "FileCount": 10, "DeleteCount": 2, "DeletedByteCount": 5},
        {"Id": 2, "Size": 50, "Collection": "lakehouse", "FileCount": 3},
        {"Id": 3, "Size": 7, "Collection": ""}]}}}, "Free": 5, "Max": 8}}
    u = st.seaweed_usage(status)
    assert u["collections"]["lakehouse"] == {"size": 150, "files": 11, "deleted": 5, "volumes": 2}
    assert u["collections"]["(default)"]["size"] == 7 and u["free_slots"] == 5


LIVE_HOST = {"t": 1, "hostname": "host01", "uptime": 90000, "load": [0.5, 0.4, 0.3],
             "cpu": {"pct": 12.5, "iowait": 1.0, "cores": [10.0, 15.0], "n": 2},
             "mem": {"total": 16 << 30, "available": 6 << 30, "used": 10 << 30, "cached": 0, "swap_total": 0, "swap_used": 0},
             "disks": [{"name": "sda", "read_bps": 0.0, "write_bps": 1e6, "util": 3.0}],
             "net": [{"name": "eth0", "rx_bps": 500.0, "tx_bps": 900.0}],
             "fs": [{"paths": ["/", "/var/lib/docker"], "total": 100 << 30, "used": 30 << 30, "free": 70 << 30, "pct": 30.0, "inodes_pct": 4.0}],
             "backup": time.time() - 900,
             "history": {k: [1.0, 2.0, 3.0] for k in ("t", "cpu", "iowait", "mem", "load", "read", "write", "rx", "tx")}}


@pytest.fixture
def client(monkeypatch):
    from fastapi.testclient import TestClient
    from app import main, services as svc
    from app.auth import current_user
    calls = []

    async def fake_collector(path):
        calls.append(path)
        if path == "/v1/host":
            return LIVE_HOST
        if path == "/v1/containers":
            return {"containers": [ctr("trino", health="healthy", cpu=3.2, mem=1 << 30, mem_limit=3 << 30, started_at="2026-11-23T09:00:00Z"),
                                   ctr("superset", "created")]}
        return {"t": 1, "images": {"count": 1, "size": 10, "unused": 0}, "containers": {"count": 1, "size": 1},
                "volumes": [{"name": "poldrix_poldrix-db", "size": 500, "in_use": True}], "volumes_other": 0, "build_cache": 0}

    async def nothing(*a, **k):
        return []

    async def fake_activity(u):
        return {"sessions": {"active": ["alice"], "signed_in": 3}, "hub": {"servers": ["bob"], "kernels": 2, "busy": 1},
                "trino": {"error": "down"}, "runs": {"running": 1, "queued": 0, "limits": {"runs": 4}, "failed": [
                    {"name": "nightly", "workspace": "Sales", "pid": "p", "pipeline_id": "1", "run_id": "r", "at": time.time(), "known": True}]},
                "jobs": {"running": [], "failed": 0}, "realtime": {"workspaces": 0}, "t": time.time()}

    async def fake_seaweed():
        return {"collections": {"lakehouse": {"size": 2 << 30, "files": 1234, "deleted": 0, "volumes": 3}}, "free_slots": 1, "max_slots": 8}
    monkeypatch.setattr(st, "collector", fake_collector)
    monkeypatch.setattr(st, "seaweed", fake_seaweed)
    monkeypatch.setattr(st, "activity", fake_activity)
    monkeypatch.setattr(svc, "workspaces", nothing)
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)
    st._cache.clear()
    who = {"user": ADMIN}

    async def signed_in(request):
        return who["user"]
    main.app.dependency_overrides[current_user] = lambda: who["user"]
    monkeypatch.setattr(main.auth, "current_user", signed_in)        # the error page's own lookup
    try:
        with TestClient(main.app) as c:
            yield c, who, calls
    finally:
        main.app.dependency_overrides.clear()
        st._cache.clear()


@pytest.mark.parametrize("path", ["/admin/status", "/admin/status/live", "/admin/status/activity", "/admin/status/storage"])
def test_status_is_for_platform_admins_only(client, path):
    c, who, calls = client
    for u in (CREATOR, GUEST):
        who["user"] = u
        r = c.get(path)
        assert r.status_code == 403 and "Platform admins only" in r.text and "You don't have access" in r.text and "host01" not in r.text
        r = c.get(path, headers={"HX-Request": "true"})          # the polling parts: a toast, nothing else
        assert r.status_code == 200 and "Platform admins only" in r.text and "host01" not in r.text
        assert r.headers.get("HX-Reswap") == "none"
    assert calls == []                                 # the collector isn't even asked


def test_status_page_renders_for_admins(client):
    c, who, calls = client
    who["user"] = ADMIN
    html = c.get("/admin/status").text
    assert "Platform status" in html and "host01" in html and "trino" in html
    assert "never started: left in Created" in html and 'class="spark"' in html
    assert 'href="/admin/status"' in html                       # in the admin navigation
    live = c.get("/admin/status/live").text
    assert 'id="status-live"' in live and "every 5s" in live and "<html" not in live
    act = c.get("/admin/status/activity").text
    assert "alice" in act and "unavailable: down" in act and "/w/p/pipelines/1/runs/r" in act
    store = c.get("/admin/status/storage").text
    assert "2.0 GB" in store and "poldrix-db" in store


def test_status_link_only_for_admins():
    from starlette.requests import Request
    from app.main import tpl
    req = lambda path: Request({"type": "http", "path": path, "query_string": b"", "headers": [],
                   "scheme": "https", "server": ("poldrix", 443), "method": "GET"})                                # noqa: E731
    for kind, shown in (("admin", True), ("creator", False), ("guest", False)):
        page = lambda path: tpl.get_template("error.html").render(request=req(path), user=None, nav_workspaces=[], account_kind=kind, error="x")    # noqa: B023, E731
        assert ('href="/admin/status"' in page("/catalog")) is shown and ('href="/admin/people"' in page("/catalog")) is shown
        assert ('aria-label="Status"' in page("/admin/status")) is shown and ('aria-label="Configuration"' in page("/admin/ai-apps")) is shown


def test_restarts_while_starting_up():
    import datetime as dt
    boot = 1_800_000_000.0
    at = lambda s: dt.datetime.fromtimestamp(boot + s, dt.timezone.utc).isoformat().replace("+00:00", "Z")       # noqa: E731
    row = lambda booted=boot, **k: next(r for g in st.groups([ctr("oauth2-proxy", **k)], now=boot + 9999, booted=booted) for r in g["rows"] if r["label"] == "oauth2-proxy")     # noqa: E731
    r = row(restarts=7, started_at=at(26), health="healthy")
    assert r["startup"] and r["level"] == "ok" and r["restarts"] == 7 and r["note"] == "healthy"
    for k in ({"started_at": at(121)}, {"started_at": at(4000)}, {"started_at": at(-60)}, {"started_at": at(26), "booted": None}, {"started_at": None}):
        r = row(restarts=7, **k)
        assert not r["startup"] and r["level"] == "info" and "7" in r["note"], k
    assert row(state="restarting", restarts=7, started_at=at(26))["level"] == "bad" and not row(restarts=0, started_at=at(26))["startup"]
    assert row(restarts=7, started_at=at(26), health="unhealthy")["level"] == "bad" and row(restarts=7, started_at=at(26), mem=2900, mem_limit=3000)["level"] == "warn"


def test_failed_runs_are_named_and_linked(monkeypatch):
    """A run of a pipeline (or workspace) that's gone still says which: its name from the run, never only an id. The
    counts come from Studio's run queue; a run that paused for an answer didn't fail."""
    import json
    from app import approvals, db, runs as rq
    db.init()
    rq.init()
    db.x("delete from runs")
    now = time.time()

    def add(rid, status, ended=None, **tags):
        db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, ended) values (?,?,?,?,?,?,?)", rid,
             int(tags.get("pipeline") or 0), tags.get("workspace"), status,
             json.dumps({f"poldrix/{a.replace('_', '-')}": b for a, b in tags.items()}), now - 100, ended)
    add("aaaaaaaa-1", "FAILURE", now - 30, workspace="w-live", pipeline="999999", pipeline_name="Nightly load")
    add("bbbbbbbb-2", "FAILURE", now - 20, workspace="w-gone", pipeline="999998", pipeline_name="Old test")
    add("cccccccc-3", "FAILURE", now - 10, workspace="w-live", pipeline="999997", pipeline_name="Waits")
    add("dddddddd-4", "FAILURE", now - 2 * 86400, workspace="w-live", pipeline="999999")          # (more than a day ago)
    add("eeeeeeee-5", "STARTED", workspace="w-live", pipeline="999999")
    add("ffffffff-6", "QUEUED", workspace="w-live", pipeline="999999")
    add("gggggggg-7", "QUEUED", workspace="w-live", pipeline="999999")
    monkeypatch.setattr(approvals, "paused_runs", lambda ids: {i: "WAITING" for i in ids if i.startswith("cccc")})
    a = st.runs_activity({"w-live": "Sales"})
    assert (a["running"], a["queued"]) == (1, 2)
    assert [(x["name"], x["workspace"], x["ws_known"], x["gone"]) for x in a["failed"]] == [
        ("Old test", "", False, True), ("Nightly load", "Sales", True, False)]
    db.x("delete from runs")


def test_daily_backups_are_not_stale_after_a_few_hours():
    """The host says how old its last backup may be (poldrix-backup writes stale-after; sysmon reports backup_stale)."""
    now = time.time()
    base = {"fs": [], "mem": {}, "cpu": {"n": 2}, "load": [0.1]}
    assert st.host_problems({**base, "backup": now - 10 * 3600}, now) != []                         # (hourly: 2.5 h)
    assert st.host_problems({**base, "backup": now - 10 * 3600, "backup_stale": 100800}, now) == []  # (daily: 28 h)
    assert st.host_problems({**base, "backup": now - 30 * 3600, "backup_stale": 100800}, now) != []


@pytest.mark.parametrize("path", ["/admin/runs"])
def test_the_runs_page_is_for_platform_admins_only(client, path):
    c, who, _ = client
    for u in (CREATOR, GUEST):
        who["user"] = u
        r = c.get(path)
        assert r.status_code == 403 and "Platform admins only" in r.text
        assert c.post("/admin/runs/r-1/cancel").status_code == 403


def test_the_runs_page_shows_the_queue_limits_and_schedules(client, monkeypatch):
    import json as _json
    from app import db, runs as rq
    c, who, _ = client
    who["user"] = ADMIN
    rq.init()
    db.x("delete from runs")
    pid = db.x("insert into pipelines (project_id,name,steps,schedule,created_by,created_at) values (?,?,?,?,?,?)",
               "w-runs", "Nightly Load", "[]", "0 6 * * *", "me", 1.0)
    tags = {"poldrix/workspace": "w-runs", "poldrix/pipeline": str(pid), "poldrix/trigger": "schedule", "poldrix/by": "schedule",
            "poldrix/batch": "1", "poldrix/lane-1": "w-runs"}
    for rid, status, at in (("aaaaaaaa-run", "STARTED", 10.0), ("bbbbbbbb-run", "QUEUED", 20.0)):
        db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, started) values (?,?,?,?,?,?,?)",
             rid, pid, "w-runs", status, _json.dumps(tags), time.time() - at, time.time() - at if status != "QUEUED" else None)
    from app import datagov

    async def names():
        return {"w-runs": "Logistics"}
    monkeypatch.setattr(datagov, "workspace_names", names)
    monkeypatch.setattr(rq, "PAUSED", False)
    try:
        html = c.get("/admin/runs").text
        assert 'href="/admin/runs"' in html and "Nightly Load" in html and "Logistics" in html
        assert f"/w/w-runs/pipelines/{pid}/runs/aaaaaaaa-run" in html and "its workspace runs 1 at once" in html
        assert "batch, its workspace&#39;s 1 at once" in html and "POLDRIX_BATCH_RUNS" in html
        assert "Every day at 06:00" in html or "06:00" in html                       # (the schedule, with its next run)
        assert "no run yet" in html and "by hand" not in html
        db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, started, ended) values (?,?,?,?,?,?,?,?)", "dddddddd-run", pid,
             "w-runs", "SUCCESS", _json.dumps({**tags, "poldrix/trigger": "manual", "poldrix/by": "me"}), time.time() - 90, time.time() - 90, time.time() - 60)
        assert "· by hand</span>" in c.get("/admin/runs").text
        q = st.run_queue({"w-runs": "Logistics"})
        assert [(x["name"], x["used"]) for x in q["limits"]] == [("All runs", 1), ("Batch runs", 1), ("Streaming jobs", 0)]
        assert q["lanes"] == [{"pid": "w-runs", "workspace": "Logistics", "used": 1, "limit": 1}]
        assert any(s["pipeline_id"] == pid and s["next"] for s in q["schedules"])
    finally:
        db.x("delete from runs")
        db.x("delete from pipelines where id=?", pid)


def test_admins_cancel_any_run_after_a_fresh_sign_in(client, monkeypatch):
    import json as _json
    from app import approvals, db, runs as rq
    c, who, _ = client
    rq.init()
    approvals.init()
    monkeypatch.setattr(rq, "_after_end", lambda rid: __import__("asyncio").sleep(0))
    db.x("insert or replace into runs (id, pipeline_id, workspace_id, status, tags, created) values (?,?,?,?,?,?)",
         "cccccccc-run", 1, "w-x", "QUEUED", _json.dumps({"poldrix/pipeline-name": "x"}), time.time())
    who["user"] = ADMIN                                                              # (signed in long ago)
    r = c.post("/admin/runs/cccccccc-run/cancel", follow_redirects=False)
    assert r.headers.get("location") != "/admin/runs" and rq.status("cccccccc-run") == "QUEUED"     # (step-up first)
    claims = base64.urlsafe_b64encode(json.dumps({"groups": ["poldrix-admins"], "auth_time": int(time.time())}).encode()).decode().rstrip("=")
    who["user"] = User(sid="s", sub="u-fresh", username="alice", name="Alice", token=f"h.{claims}.s")
    r = c.post("/admin/runs/cccccccc-run/cancel", follow_redirects=False)
    assert r.status_code == 303 and rq.status("cccccccc-run") == "CANCELED"
    db.x("delete from runs where id='cccccccc-run'")


def test_unused_images_are_the_platforms_own(client, monkeypatch):
    """The number of Storage: images of other programs on this server aren't called unused here."""
    from app import status as st
    c, who, _ = client
    was = st.collector

    async def host(path):
        got = await was(path)
        return {**got, "images": {"count": 9, "size": 10, "unused": 5 << 30, "unused_own": 3 << 30}} if "images" in got else got
    monkeypatch.setattr(st, "collector", host)
    st._cache.clear()
    page = c.get("/admin/status/storage").text
    assert "3.0 GB unused" in page and "5.0 GB" not in page


def test_a_pipeline_that_waits_after_an_earlier_failure(monkeypatch):
    """Failed at 8, succeeded at 9, waits for an approval since 10: nothing to report, and the page opens"""
    from app import approvals, db, needs, pipelines, runs as rq
    db.init()
    rq.init()
    pipelines.init()
    db.x("delete from runs")
    cols = {c["name"] for c in db.q("select name from pragma_table_info('pipelines')")}
    need = {"id": 4242, "name": "Nightly", "project_id": "w-a"}
    for c in db.q("select name, \"notnull\" nn, dflt_value d from pragma_table_info('pipelines')"):
        if c["nn"] and c["d"] is None and c["name"] not in need:
            need[c["name"]] = "x"
    need = {k: v for k, v in need.items() if k in cols}
    db.x("delete from pipelines where id=4242")
    db.x(f"insert into pipelines ({','.join(need)}) values ({','.join('?' * len(need))})", *need.values())
    now = time.time()
    for rid, st_, ago in (("f8", "FAILURE", 7200), ("s9", "SUCCESS", 3600), ("w10", "FAILURE", 60)):
        db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, ended) values (?,?,?,?,?,?,?)", rid, 4242, "w-a", st_, "{}", now - ago - 5, now - ago)
    monkeypatch.setattr(approvals, "paused_runs", lambda ids: {i: "WAITING" for i in ids if i == "w10"})
    try:
        assert needs.failed_runs(now, {"w-a": "A"}, {"w-a"}) == []
        db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, ended) values (?,?,?,?,?,?,?)", "f11", 4242, "w-a", "FAILURE", "{}", now - 35, now - 30)
        got = needs.failed_runs(now, {"w-a": "A"}, {"w-a"})
        assert len(got) == 1 and got[0]["n"] == 1 and got[0]["link"].endswith("/runs/f11") and abs(got[0]["since"] - (now - 30)) < 1
    finally:
        db.x("delete from runs")
        db.x("delete from pipelines where id=4242")

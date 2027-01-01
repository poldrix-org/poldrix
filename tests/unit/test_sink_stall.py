"""Eventhouse sinks: column comments aren't written into a table a sink writes (a new table schema stops the
sink), and a sink that keeps failing without committing is reported to the platform admins."""
import asyncio

from app import datagov, realtime as rt


def test_stalled_needs_failures_and_no_commits():
    now = 10_000.0
    fails = [('{"sinkFail": {"sinkName": "s_to_events_t", "error": "schema evolution not supported"}}', now - 120)]
    assert rt.stalled("s_to_events_t", fails, now - rt.STALL_AFTER - 1, now)
    assert rt.stalled("s_to_events_t", fails, None, now)
    assert not rt.stalled("s_to_events_t", fails, now - 60, now)            # failed, but commits again (credentials renewed)
    assert not rt.stalled("other_sink", fails, now - 99_999, now)          # no failures: just no new events


def fresh(monkeypatch):
    monkeypatch.setattr(rt, "FAILED", {})
    monkeypatch.setattr(rt, "UNREAD", {})


def test_a_failure_is_remembered_until_the_sink_commits(monkeypatch):
    """RisingWave tells of a commit it keeps retrying about once an hour: a round without a new failure isn't a recovery."""
    fresh(monkeypatch)
    now, commit = 100_000.0, 95_000.0
    assert rt.stalled("s", [("s failed", now)], commit, now)
    assert rt.stalled("s", [], commit, now + 1800)
    assert not rt.stalled("s", [], now + 1900, now + 3600)                  # it wrote again
    assert not rt.stalled("s", [], now + 1900, now + 9000)                  # and stays fine while no events come
    assert rt.stalled("s", [("s failed", now)], commit, now) and not rt.stalled("s", [], commit, now + rt.FAIL_KEPT + 1)


def test_a_failure_the_sink_got_over_is_no_alert(monkeypatch):
    """It failed once and committed again; the event log tells of that failure for another half hour."""
    fresh(monkeypatch)
    noon = 100_000.0
    failed, committed = [("s failed", noon)], noon + 300
    for minutes in (6, 20, 34):
        assert not rt.stalled("s", failed, committed, noon + minutes * 60)
    assert not rt.stalled("s", [], committed, noon + 40 * 60) and not rt.stalled("s", [], committed, noon + 90 * 60)


def test_the_time_of_a_failure_is_the_event_logs(monkeypatch):
    from decimal import Decimal
    async def root(db, statements, last):
        assert "extract(epoch FROM timestamp)" in statements[0]
        return "SELECT", [("s failed", Decimal("1798835177.5")), (None, Decimal("1"))]
    monkeypatch.setattr(rt, "_root", root)
    assert asyncio.run(rt.failing_sinks()) == [("s failed", 1798835177.5)]


LOST = ('TrinoExternalError(type=EXTERNAL, name=ICEBERG_MISSING_METADATA, message="Metadata not found in metadata location '
        'for table events.readings")')


def test_a_table_that_lost_a_file_is_told_at_once(monkeypatch):
    fresh(monkeypatch)
    text = rt.sink_problem("s", "lh.events.readings", "p1", [], None, LOST, 1000.0)
    assert "lh.events.readings" in text and "can't be read" in text and "p1" in text
    assert rt.sink_problem("s", "lh.events.readings", "p1", [], 990.0, "", 1100.0) is None        # repaired


def test_an_unreadable_last_commit_is_told_once_it_lasts(monkeypatch):
    fresh(monkeypatch)
    ask = lambda fails, now: rt.sink_problem("s", "lh.e.t", "p", fails, None, "connection refused", now)  # noqa: E731
    assert ask([("s failed", 990.0)], 1000.0) is None                                 # the engine may just be starting
    assert "connection refused" in ask([("s failed", 2000.0)], 1000.0 + rt.STALL_AFTER + 1)
    fresh(monkeypatch)
    assert ask([], 1000.0) is None and ask([], 1000.0 + 9 * rt.STALL_AFTER) is None               # the sink itself doesn't fail


def test_the_round_reports_a_lost_file_and_clears_it(monkeypatch):
    """The whole round: the table's last commit can't be read → STALLED; readable again → gone."""
    fresh(monkeypatch)
    monkeypatch.setattr(rt, "STALLED", {})
    d = ("CREATE SINK s WITH (connector = 'iceberg', warehouse.path = 'p/lh', database.name = 'events', table.name = 'readings', "
         + ", ".join(f"{k} = '{v}'" for k, v in rt.SINK_UPKEEP.items()) + ")")
    async def rw(*a, **k):
        return ("SELECT", [("s", d)])
    async def token(pid):
        return {"access_token": "t"}
    async def no_wait(_):
        return None
    broken = [True]
    def run_sql(tok, sql, *a):
        if broken[0]:
            raise RuntimeError(LOST)
        return [], [(rt.time.time(),)]
    monkeypatch.setattr(rt, "info", lambda pid: {"rw_user": "u", "rw_password": "x", "database": "d"})
    monkeypatch.setattr(rt, "rw", rw)
    from app import pipelines, services
    monkeypatch.setattr(pipelines, "identity_token", token)
    monkeypatch.setattr(services, "_run_sql", run_sql)
    monkeypatch.setattr(rt.asyncio, "sleep", no_wait)
    assert asyncio.run(rt.maintain_workspace("p", [])) == []
    assert list(rt.STALLED) == ["s → lh.events.readings"] and "can't be read" in rt.STALLED["s → lh.events.readings"]
    broken[0] = False
    assert asyncio.run(rt.maintain_workspace("p", [])) == ["lh.events.readings"] and rt.STALLED == {}


def test_platform_alerts_list_stalled_sinks(monkeypatch):
    from app import platformalerts as pa, status
    async def live():
        return {"errors": [], "host": {}, "groups": []}
    monkeypatch.setattr(status, "live", live)
    monkeypatch.setattr(status, "host_problems", lambda h: [])
    monkeypatch.setitem(rt.STALLED, "s → lh.events.t", "Eventhouse sink s keeps failing")
    out, whole = asyncio.run(pa.current())
    assert whole and ("sink:s → lh.events.t", "bad", "Eventhouse sink s keeps failing") in out


def test_no_column_comments_on_sink_tables(monkeypatch):
    ran = []
    async def tables(max_age=120):
        return frozenset({("lh", "events", "readings")})
    async def run_sql(user, s, catalog=None):
        ran.append(s)
    from app import services
    monkeypatch.setattr(rt, "sink_tables", tables)
    monkeypatch.setattr(services, "run_sql", run_sql)
    note = asyncio.run(datagov.write_comments(None, "p", "lh", "events", "readings", description="Live readings",
                                              columns={"temp_c": "Temperature"}, may_write_data=True))
    assert "sink" in note
    assert ran == ["COMMENT ON TABLE \"lh\".\"events\".\"readings\" IS 'Live readings'"]
    ran.clear()
    assert asyncio.run(datagov.write_comments(None, "p", "lh", "events", "other", columns={"a": "A"}, may_write_data=True)) == ""
    assert ran and ran[0].startswith("COMMENT ON COLUMN")


def test_unknown_sinks_fail_closed(monkeypatch):
    async def broken(max_age=120):
        raise RuntimeError("RisingWave away")
    ran = []
    async def run_sql(user, s, catalog=None):
        ran.append(s)
    from app import services
    monkeypatch.setattr(rt, "sink_tables", broken)
    monkeypatch.setattr(services, "run_sql", run_sql)
    note = asyncio.run(datagov.write_comments(None, "p", "lh", "s", "t", columns={"a": "A"}, may_write_data=True))
    assert "Studio only" in note and ran == []

"""Eventhouse sinks: column comments aren't written into a table a sink writes (a new table schema stops the
sink), and a sink that keeps failing without committing is reported to the platform admins."""
import asyncio

from app import datagov, realtime as rt


def test_stalled_needs_failures_and_no_commits():
    now = 10_000.0
    fails = ['{"sinkFail": {"sinkName": "s_to_events_t", "error": "schema evolution not supported"}}']
    assert rt.stalled("s_to_events_t", fails, now - rt.STALL_AFTER - 1, now)
    assert rt.stalled("s_to_events_t", fails, None, now)
    assert not rt.stalled("s_to_events_t", fails, now - 60, now)            # failed, but commits again (credentials renewed)
    assert not rt.stalled("other_sink", fails, now - 99_999, now)          # no failures: just no new events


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

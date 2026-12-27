import asyncio
import datetime as dt

import pytest

from app import db, jobs, maintenance as mt, pipelines as pl
from app.services import ApiError


@pytest.fixture
def m(monkeypatch):
    db.init(); jobs.init(); mt.init(); pl.init()
    for t in ("lake_maintenance", "table_maintenance", "lakehouses", "jobs"):
        db.x(f"delete from {t}")
    monkeypatch.setattr(pl, "identity", lambda pid: {"client_id": "x"} if pid != "noident" else None)
    monkeypatch.setattr(mt, "_lock", asyncio.Lock())
    return mt


def test_settings_default_and_limits(m):
    assert (m.settings("lh")["keep_days"], m.settings("lh")["nightly"]) == (3, True)
    db.x("insert into lake_maintenance (catalog, last_night) values ('lh', '2026-01-01')")      # only the night noted
    assert (m.settings("lh")["keep_days"], m.settings("lh")["nightly"]) == (3, True)
    m.set_settings("lh", "30", "u")
    s = m.settings("lh")
    assert (s["keep_days"], s["nightly"], s["changed_by"], s["last_night"]) == (30, True, "u", "2026-01-01")
    for bad in ("0", "31", "366", "x", "", None, "-1"):
        with pytest.raises(ApiError):
            m.set_settings("lh", bad, "u")
    db.x("update lake_maintenance set keep_days=90, nightly=0 where catalog='lh'")              # (from before: always nightly now, at most 30)
    assert (m.settings("lh")["keep_days"], m.settings("lh")["nightly"]) == (30, True)
    m.forget_lakehouse("lh")
    assert m.settings("lh")["keep_days"] == 3


def test_expiring_keeps_what_was_current_at_the_cutoff():
    snaps = [(1, 100), (2, 200), (3, 300), (4, 400), (5, 500)]
    assert mt.expirable(snaps, {5}, 350) == [1, 2]                # 3 was the table's state at 350
    assert mt.expirable(snaps, {5, 1}, 350) == [2]                # a tag's snapshot stays
    assert mt.expirable(snaps, {5}, 100) == [] and mt.expirable(snaps, {5}, 150) == []
    assert mt.expirable([(1, 100)], {1}, 999) == [] and mt.expirable([], set(), 999) == []
    assert mt.expirable(snaps, {5}, 9999) == [1, 2, 3, 4]


def test_table_steps_only_when_needed(m, monkeypatch):
    ran, st = [], {"files": 3, "bytes": 10, "small": 3, "deletes": 0, "snapshots": 2, "oldest": 1.0, "current": "s1", "rows": 7, "changed": 5.0}

    async def stats(*a):
        return dict(st)

    async def sql(tok, q, catalog, session=None):
        assert session == (mt.ONE_WRITER if "EXECUTE optimize" in q else None)
        ran.append(q.split("EXECUTE ")[-1].split("(")[0] if "EXECUTE" in q else q.split()[0])
        return []

    async def get(self):
        return "t"
    monkeypatch.setattr(mt, "stats", stats); monkeypatch.setattr(mt, "_sql", sql); monkeypatch.setattr(mt.Token, "get", get)
    monkeypatch.setattr(mt, "_expire", lambda *a: 0)
    go = lambda force=False: asyncio.run(mt.maintain(mt.Token("w"), "lh", "dbo", "t", 3, force))
    assert go() == "statistics refreshed" and ran == ["remove_orphan_files", "ANALYZE"]
    f = mt.facts(["lh", None])[("lh", "dbo", "t")]
    assert (f["rows"], f["bytes"], f["changed"]) == (7, 10, 5.0) and mt.facts([]) == {}
    ran.clear()
    assert go() == "" and ran == []                               # unchanged, cleaned this week
    st["small"], st["current"] = 9, "s2"
    assert go().startswith("compacted 3 files into 3") and ran == ["optimize", "ANALYZE"]
    ran.clear(); st["small"] = 2
    go(force=True)
    assert ran == ["optimize", "remove_orphan_files"]
    ran.clear(); st["small"] = 0
    go(force=True)
    assert ran == ["remove_orphan_files"]                         # by hand too: nothing to merge, nothing rewritten

    def boom(*a):
        raise RuntimeError("no")
    monkeypatch.setattr(mt, "_expire", boom)
    with pytest.raises(ApiError, match="expire: no"):
        go()
    assert mt.tables_for("lh")[0]["status"] == "failed"


def test_night_runs_each_lakehouse_once(m, monkeypatch):
    for c, pid in (("a", "w"), ("b", "w"), ("off", "w"), ("x", "noident")):
        db.x("insert into lakehouses values (?,?,?,?,?,?)", c, pid, c, c, "u", 0.0)
    db.x("insert into lake_maintenance (catalog, keep_days, nightly) values ('off', 3, 0)")      # (switched off before: maintained anyway)
    ran = []

    async def run(pid, catalog, **kw):
        ran.append(catalog)
        if catalog == "b":
            raise ApiError("broken")
        return {"tables": 2, "changed": ["dbo.t: compacted"], "failed": [], "left": 0}
    monkeypatch.setattr(m, "run", run)
    from zoneinfo import ZoneInfo
    from app import schedules
    tz = ZoneInfo(schedules.TZ)                                         # (the platform's zone: its nights)
    day = dt.datetime.now(tz).date() + dt.timedelta(days=1)
    at = lambda h, d=0: dt.datetime.combine(day + dt.timedelta(days=d), dt.time(h), tzinfo=tz)
    asyncio.run(m.night(at(1))); asyncio.run(m.night(at(6)))
    assert ran == []
    asyncio.run(m.night(at(2))); asyncio.run(m.night(at(3)))
    assert ran == ["a", "b", "off"]
    asyncio.run(m.night(at(2, 1)))
    assert ran == ["a", "b", "off", "a", "b", "off"]
    j = {x["title"]: x["status"] for x in jobs.recent(["w"])}
    assert j == {"Nightly maintenance (a)": "success", "Nightly maintenance (b)": "failed", "Nightly maintenance (off)": "success"}


def test_expiring_after_a_restore_follows_what_was_current():
    snaps = [(1, 100), (2, 200), (3, 300)]
    # 3 was replaced by a restore to 1 at 320; the cutoff is at 350: the table was 1 then
    assert mt.expirable(snaps, {9}, 350, [(1, 100), (2, 200), (3, 300), (1, 320)]) == [2, 3]
    # the restore (at 400) is within the retention: the way back (3, current until then) stays
    assert mt.expirable(snaps, {1}, 350, [(1, 100), (2, 200), (3, 300), (1, 400)]) == [2]
    assert mt.expirable(snaps, {3}, 350, [(1, 100), (2, 200), (3, 300)]) == [1, 2]
    assert mt.expirable(snaps, {3}, 350) == [1, 2]


def test_small_files_alone_in_their_partition_dont_count(m, monkeypatch):
    shared = [0]

    async def sql(tok, q, catalog):
        if "GROUP BY partition" in q:
            if isinstance(shared[0], Exception):
                raise shared[0]
            return [[shared[0]]]
        return [[90, 10, 90, 0, 7, 0]] if "$files" in q else [[2, 1.0, 5, 5.0]]
    monkeypatch.setattr(mt, "_sql", sql)
    st = lambda: asyncio.run(mt.stats(mt.Token("w"), "lh", "dbo", "t"))
    assert st()["small"] == 0 and not mt.needs_compacting(st())            # one file per partition: nothing to merge
    shared[0] = 9
    assert mt.needs_compacting(st())
    shared[0] = RuntimeError("Column 'partition' cannot be resolved")      # a table without partitions: all of them count
    assert st()["small"] == 90
    shared[0] = RuntimeError("no connection")
    with pytest.raises(RuntimeError):
        st()

import asyncio

import pytest

from app import db, history as hs, lakeviews
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="ann", name="", token="t")


@pytest.fixture
def h(monkeypatch):
    db.init(); hs.init(); lakeviews.init()
    db.x("delete from table_restores")
    ran = []

    async def run_sql(user, q, catalog=None, schema=None, limit=500):
        ran.append(q)
        if "$refs" in q:
            return [], [[30]]
        if "$snapshots" in q:
            return [], [[30, 300.0, "append", "5", None, "15", None, "0", "0"], [20, 200.0, "delete", None, None, "10", "3", "3", "0"],
                        [10, 100.0, "append", "10", None, "10", None, None, "2"]]
        return ["a"], [[1]]
    monkeypatch.setattr(hs.svc, "run_sql", run_sql)
    return ran


def test_listing_and_undo(h):
    out = asyncio.run(hs.listing(U, "lh", "dbo", "t"))
    assert out["current"] == "30" and [s["id"] for s in out["states"]] == ["30", "20", "10"]
    assert out["states"][0]["current"] and out["states"][0]["added"] == 5 and out["states"][1]["what"] == "Rows deleted"
    assert (out["states"][1]["deleted"], out["states"][1]["total"], out["states"][2]["total"]) == (3, 7, None)
    ins = "insert into table_restores (catalog, schema_name, table_name, from_id, to_id, who, at) values ('lh','dbo','t',?,?,'ann',1)"
    db.x(ins, "20", "30"); db.x(ins, "99", "30")
    assert [r["undo"] for r in asyncio.run(hs.listing(U, "lh", "dbo", "t"))["restores"]] == [False, True]      # 99 has expired


def test_ids_and_names_are_checked(h):
    for bad in ("", "x", "1; drop table t", "-5", str(2 ** 63), "1.5", None):
        with pytest.raises(ApiError):
            asyncio.run(hs.preview(U, "lh", "dbo", "t", bad))
    for bad in ("", "A B", "a.b.c", 'x"; drop', "1x"):
        with pytest.raises(ApiError):
            asyncio.run(hs.copy(U, "lh", "dbo", "t", "10", bad))
    assert h == []
    assert asyncio.run(hs.copy(U, "lh", "dbo", "t", "10", "Old")) == "dbo.old"
    assert h[-1] == 'CREATE TABLE "lh"."dbo"."old" AS SELECT * FROM "lh"."dbo"."t" FOR VERSION AS OF 10'


def test_restore_moves_the_current_state_only_if_unchanged(h, monkeypatch):
    class Ref:
        snapshot_id = 30

    class Meta:
        refs = {"main": Ref}

        def snapshot_by_id(self, i):
            return i in (10, 20, 30) or None

    class Table:
        metadata, set_to = Meta(), []

        def manage_snapshots(self):
            return self

        def set_current_snapshot(self, snapshot_id):
            self.set_to.append(snapshot_id)
            return self

        def commit(self):
            pass

    class Cat:
        def load_table(self, ident):
            return Table()
    import pyiceberg.catalog
    monkeypatch.setattr(pyiceberg.catalog, "load_catalog", lambda *a, **k: Cat())
    go = lambda sid, exp: asyncio.run(hs.restore(U, "lh", "dbo", "t", sid, exp))
    for sid, exp, msg in (("10", "20", "changed since"), ("77", "30", "expired"), ("30", "30", "current state")):
        with pytest.raises(ApiError, match=msg):
            go(sid, exp)
    assert Table.set_to == [] and not db.q("select 1 from table_restores")
    assert go("10", "30") == {"from": "30", "to": "10"} and Table.set_to == [10]
    r = db.q("select * from table_restores")[0]
    assert (r["from_id"], r["to_id"], r["who"]) == ("30", "10", "ann")
    hs.forget_lakehouse("lh")
    assert not db.q("select 1 from table_restores")


def test_a_rebuild_isnt_shown_as_rows_added():
    from app import history
    s = lambda added, total: {"what": history.WORDS["append"], "added": added, "total": total}                 # noqa: E731
    states = [s(10, 10), s(10, 10), s(8, 8), s(2, 9), s(7, 7)]
    history._rebuilt(states)
    assert [x["what"] for x in states] == ["Rebuilt, same number of rows", "Rebuilt, 2 more rows", "Rebuilt, 1 fewer row", history.WORDS["append"], history.WORDS["append"]]
    first = [s(7, 7)]
    history._rebuilt(first, lake_view=True)
    assert first[0]["what"] == "Rebuilt"
    empty_before = [s(7, 7), s(0, 0)]
    history._rebuilt(empty_before)
    assert empty_before[0]["what"] == history.WORDS["append"]

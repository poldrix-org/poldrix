"""Change data capture: reading Postgres' change log, and what a run does with changes."""
import importlib.util
import json
import struct

import pytest

from app import connections, db, pipelines as pl
from app.services import ApiError
from support import repo_path

spec = importlib.util.spec_from_file_location("cdc", repo_path("images/pipelines/poldrix_pipelines/cdc.py"))
cdc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cdc)

z = lambda s: s.encode() + b"\0"                                            # noqa: E731
rel = lambda oid, name, *cols: b"R" + struct.pack(">I", oid) + z("public") + z(name) + b"d" + struct.pack(">H", len(cols)) + b"".join(b"\1" + z(c) + struct.pack(">II", 23, 0) for c in cols)   # noqa: E731


def tup(*vals):
    return struct.pack(">H", len(vals)) + b"".join(v if isinstance(v, bytes) else b"t" + struct.pack(">I", len(v.encode())) + v.encode() for v in vals)


def test_reading_the_change_log():
    o = struct.pack(">I", 7)
    msgs = [b"B" + b"\0" * 20, rel(7, "t", "id", "v"), b"I" + o + b"N" + tup("1", "a"), b"U" + o + b"N" + tup("2", b"u"), b"U" + o + b"K" + tup("3", b"n") + b"N" + tup("4", "é"),
            b"D" + o + b"K" + tup("5", b"n"), b"T" + struct.pack(">IB", 1, 0) + o, b"C" + b"\0" + struct.pack(">QQQ", 1, (2 << 32) + 0xAB, 0), b"O" + b"x", b"Y" + b"x"]
    got = list(cdc.decode(msgs, {}))
    T = ("public", "t")
    assert got == [("row", T, {"id": "1", "v": "a"}), ("row", T, {"id": "2"}), ("row", T, {"id": "3"}), ("row", T, {"id": "4", "v": "é"}), ("row", T, {"id": "5"}), ("truncate", T, None), ("commit", (2 << 32) + 0xAB, None)]
    assert cdc.lsn((2 << 32) + 0xAB) == "2/AB"


class Src:
    """A source that has `tables` and gives `parts` of changes."""
    schema = "public"

    def __init__(self, fresh, parts, tables=None):
        self.fresh, self.parts, self.marks = fresh, parts, []
        self.tables = tables or {"a": {"pk": ["id"], "cols": [("id", "int4", "integer"), ("v", "text", "text")], "cdc": True}, "nokey": {"pk": [], "cols": [("v", "text", "text")], "cdc": False}}

    def prepare(self, state, forget=lambda: None):
        if self.fresh:
            forget()
        return self.fresh
    def snapshot_sql(self, t): return f"SELECT * FROM {t}"                  # noqa: E704
    def changes(self): yield from self.parts                                # noqa: E704
    def done(self, mark): self.marks.append(mark)                           # noqa: E704
    def rows(self, t, keys): return ["id", "v"], [(k[0], "x") for k in keys if k[0] != "9"], [k for k in keys if k[0] == "9"]   # noqa: E704
    def waiting(self): return None                                          # noqa: E704


def go(src, state, apply=None, fail=None):
    ev, log = [], []

    def snapshot(t, sql):
        ev.append(("copy", t))
        return 10

    def ap(t, pk, parts):
        if fail:
            raise fail
        rows, gone = sum(len(r) for _, r, _ in parts), sum(len(g) for _, _, g in parts)
        ev.append(("apply", t, rows, gone))
        return rows, gone
    out = cdc.Mirror(src, state, snapshot, ap, state.update, log.append).run()
    return out, ev, log


def test_first_everything_then_what_changed():
    state = {}
    out, ev, _ = go(Src(True, []), state)
    assert ev == [("copy", "a"), ("copy", "nokey")] and out["copied"] == 2 and json.loads(state["t:a"])["pk"] == ["id"]
    s = Src(False, [({"a": {("1",), ("9",)}}, set(), "0/1"), ({"a": {("2",)}}, set(), "0/2")])
    out, ev, _ = go(s, state)
    assert ev == [("copy", "nokey"), ("apply", "a", 1, 1), ("apply", "a", 1, 0)] and s.marks == ["0/1", "0/2"] and (out["changed"], out["deleted"]) == (2, 1)
    # emptied at the source: whole, its other changes aren't of use
    out, ev, _ = go(Src(False, [({"a": {("1",)}}, {"a"}, "0/3")]), state)
    assert ev == [("copy", "nokey"), ("copy", "a")]
    # columns changed, a new table
    s = Src(False, [])
    s.tables["a"]["cols"].append(("w", "int4", "integer"))
    s.tables["b"] = {"pk": ["id"], "cols": [("id", "int4", "integer")], "cdc": True}
    out, ev, log = go(s, state)
    assert ev == [("copy", "a"), ("copy", "b"), ("copy", "nokey")] and any("columns changed" in x for x in log)
    assert go(s, state)[1] == [("copy", "nokey")]
    # rows that don't fit any more
    out, ev, log = go(Src(False, [({"a": {("1",)}}, set(), "0/4")], s.tables), state, fail=cdc.Redo("its key changed"))
    assert ev == [("copy", "nokey"), ("copy", "a")]


def test_a_run_that_fails_doesnt_note_its_changes():
    state = {}
    go(Src(True, []), state)
    s = Src(False, [({"a": {("1",)}}, set(), "0/9")])
    with pytest.raises(RuntimeError):
        go(s, state, fail=RuntimeError("down"))
    assert s.marks == []


def test_many_changes_are_copied_whole(monkeypatch):
    monkeypatch.setattr(cdc, "MAX_KEYS", 3)
    state = {}
    go(Src(True, []), state)
    assert ("copy", "a") in go(Src(False, [({"a": {(str(i),) for i in range(4)}}, set(), "m")]), state)[1]


def test_the_binary_logs_order():
    o = cdc.MySQL._order
    assert o("binlog.000009", 500) < o("binlog.000010", 4) < o("binlog.000010", 5)


def test_slots_are_named_alike_and_dropped(monkeypatch):
    class S:
        connection, source_url, lakehouse, target = "crm", "", "lh", "mirror"
    step = {"kind": "mirror", "mode": "cdc", "connection": "crm", "lakehouse": "lh", "target": "mirror"}
    assert cdc.slot_name("p", S) == connections.slot_name("p", step) and len(cdc.slot_name("p", S)) < 63
    import asyncio
    dropped = []
    monkeypatch.setattr(connections, "get", lambda pid, n, with_secret=False: {"kind": "postgres", "host": "h", "port": 5432})
    monkeypatch.setattr(connections, "check_host", lambda h, p=0: None)
    monkeypatch.setattr(connections, "_drop_slot", lambda c, s: dropped.append(s))
    asyncio.run(connections.mirror_deleted("p", [step, {**step, "mode": "overwrite"}, {"kind": "sql"}]))
    assert dropped == [connections.slot_name("p", step)]
    monkeypatch.setattr(connections, "_drop_slot", lambda c, s: 1 / 0)
    asyncio.run(connections.mirror_deleted("p", [step]))                     # (a source that's away doesn't stop the deletion)


def test_only_for_what_can(monkeypatch):
    db.init()
    step = {"kind": "mirror", "connection": "c", "lakehouse": "lh", "target": "m", "mode": "cdc"}
    monkeypatch.setattr(connections, "get", lambda *a, **k: {"kind": "postgres"})
    pl._validate_rendered("w", [step], None)
    with pytest.raises(ApiError, match="mode is"):
        pl._validate_rendered("w", [{**step, "mode": "x"}], None)
    monkeypatch.setattr(connections, "get", lambda *a, **k: {"kind": "mssql"})
    pl._validate_rendered("w", [step], None)                    # (SQL Server: its change tables)
    monkeypatch.setattr(connections, "get", lambda *a, **k: {"kind": "rest"})
    with pytest.raises(ApiError, match="MySQL/MariaDB and SQL Server"):
        pl._validate_rendered("w", [step], None)


def test_a_lost_slot_and_a_run_that_fails_halfway():
    state = {}
    T = {t: {"pk": ["id"], "cols": [("id", "int4", "integer")], "cdc": True, "id": "1"} for t in ("a", "b")}
    go(Src(True, [], T), state)

    class Dies(Exception):
        pass

    def snapshot(t, sql):
        if t == "b":
            raise Dies
        return 1
    with pytest.raises(Dies):
        cdc.Mirror(Src(True, [], T), state, snapshot, None, state.update, lambda s: None).run()
    out, ev, _ = go(Src(False, [], T), state)                               # there's a slot now: b is still copied
    assert ev == [("copy", "b")]


def test_a_table_made_again_is_copied_again():
    state, T = {}, {"a": {"pk": ["id"], "cols": [("id", "int4", "integer")], "cdc": True, "id": "16400"}}
    go(Src(True, [], T), state)
    assert go(Src(False, [], T), state)[1] == []
    assert go(Src(False, [], {"a": {**T["a"], "id": "16999"}}), state)[1] == [("copy", "a")]


def test_a_changed_mirrors_slot_goes_unless_its_in_use(monkeypatch):
    import asyncio
    step, dropped = {"kind": "mirror", "mode": "cdc", "connection": "crm", "lakehouse": "lh", "target": "mirror"}, []
    monkeypatch.setattr(connections, "get", lambda pid, n, with_secret=False: {"kind": "postgres", "host": "h", "port": 5432})
    monkeypatch.setattr(connections, "check_host", lambda h, p=0: None)
    monkeypatch.setattr(connections, "_drop_slot", lambda c, s: dropped.append(s))
    now = [{"steps": [step]}]
    monkeypatch.setattr(pl, "list_for", lambda pid: now)

    async def change():
        connections.mirrors_changed("p", [step])
        await asyncio.gather(*connections._dropping)
    asyncio.run(change())
    assert dropped == []
    now[0] = {"steps": [{**step, "mode": "overwrite"}]}
    asyncio.run(change())
    assert dropped == [connections.slot_name("p", step)]
    now[0] = {"steps": [step]}
    asyncio.run(connections.mirror_deleted("p", [step], all_of_it=True))
    assert len(dropped) == 2


class FakeMs:
    """Just enough of a pymssql connection for cdc.SqlServer: answers by the start of the statement."""
    def __init__(self, answers):
        self.answers, self.seen = answers, []

    def autocommit(self, on):
        pass

    def close(self):
        pass

    def cursor(self):
        conn = self

        class Cur:
            description = None

            def execute(self, sql, args=None):
                conn.seen.append((sql, args))
                for start, (cols, rows) in conn.answers.items():
                    if start in sql:
                        self.description, self._rows = [(c,) for c in cols], rows(sql, args) if callable(rows) else rows
                        return
                self.description, self._rows = [("x",)], []

            def fetchall(self):
                return self._rows
        return Cur()


def test_sql_server_changes_between_lsns_and_chunked_reads():
    lsn = lambda n: n.to_bytes(10, "big")                                    # noqa: E731
    help_cols = ["source_schema", "source_table", "capture_instance", "start_lsn"]
    fake = FakeMs({
        "is_cdc_enabled": (["e"], [(True,)]), "sp_getapplock": (["r"], [(0,)]),
        "FROM sys.tables": (["n", "id"], [("Orders", 11), ("Notes", 12)]),
        "FROM sys.columns": (["t", "c"], [("Orders", "Id"), ("Orders", "Who"), ("Notes", "Body")]),
        "is_primary_key": (["t", "c"], [("Orders", "Id")]),
        "sp_cdc_help_change_data_capture": (help_cols, [("dbo", "Orders", "dbo_Orders", lsn(5))]),
        "fn_cdc_get_max_lsn": (["m"], [(lsn(40),)]), "fn_cdc_increment_lsn": (["i"], [(lsn(21),)]),
        "fn_cdc_get_min_lsn": (["m"], [(lsn(5),)]),
        "fn_cdc_get_all_changes_dbo_Orders": (["Id"], [(1,), (3,), (1,)]),
        "SELECT * FROM [dbo].[Orders] WHERE": (["Id", "Who"], lambda sql, args: [(k, "x") for k in args if k != 3]),
    })
    logs = []
    src = cdc.SqlServer({"username": "u"}, "dbo", "slot", logs.append, lambda conn: fake)
    assert src.prepare({"pos": lsn(20).hex()}) is False
    assert src.tables["Orders"]["cdc"] and not src.tables["Notes"]["cdc"] and not any("no change capture on" in l for l in logs)   # (Notes has no key: whole anyway)
    (keys, gone, mark), = list(src.changes())
    assert keys == {"Orders": {(1,), (3,)}} and gone == set() and mark == lsn(40)
    cols, rows, missing = src.rows("Orders", [(k,) for k in range(1, 2502)])
    assert len(rows) == 2500 and missing == [(3,)]
    reads = [s for s, a in fake.seen if s.startswith("SELECT * FROM [dbo].[Orders] WHERE")]
    assert len(reads) == 2 and all(s.count("%s") <= 2000 for s in reads)              # (2,100 parameters at most a statement)
    src.done(mark)
    assert src.state["pos"] == lsn(40).hex()


def test_sql_server_cleaned_up_past_us_copies_whole():
    lsn = lambda n: n.to_bytes(10, "big")                                    # noqa: E731
    fake = FakeMs({"is_cdc_enabled": (["e"], [(True,)]), "sp_getapplock": (["r"], [(0,)]),
                   "FROM sys.tables": (["n", "id"], [("Orders", 11)]), "FROM sys.columns": (["t", "c"], [("Orders", "Id")]),
                   "is_primary_key": (["t", "c"], [("Orders", "Id")]),
                   "sp_cdc_help_change_data_capture": (["source_schema", "source_table", "capture_instance", "start_lsn"], [("dbo", "Orders", "dbo_Orders", lsn(5))]),
                   "fn_cdc_get_max_lsn": (["m"], [(lsn(40),)]), "fn_cdc_increment_lsn": (["i"], [(lsn(21),)]),
                   "fn_cdc_get_min_lsn": (["m"], [(lsn(30),)])})
    src = cdc.SqlServer({"username": "u"}, "dbo", "slot", print, lambda conn: fake)
    src.prepare({"pos": lsn(20).hex()})
    (keys, gone, _), = list(src.changes())
    assert keys == {} and gone == {"Orders"}


def test_sql_server_without_cdc_says_how():
    fake = FakeMs({"is_cdc_enabled": (["e"], [(False,)])})
    with pytest.raises(cdc.Problem, match="sp_cdc_enable_db"):
        cdc.SqlServer({"username": "u"}, "dbo", "slot", print, lambda conn: fake).prepare({})

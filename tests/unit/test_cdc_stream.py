"""A database's changes as events (cdc.Stream): what's sent for upserts, deletes and truncates, and when it's noted."""
import importlib.util

import pytest

from support import repo_path

ROOT = repo_path("images/pipelines")
_spec = importlib.util.spec_from_file_location("cdc_alone", ROOT / "poldrix_pipelines" / "cdc.py")   # (on its own: no Spark or Trino client needed)
cdc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cdc)


class Source:
    schema = "public"

    def __init__(self, fresh=False):
        self.fresh, self.marks = fresh, []
        self.tables = {"orders": {"pk": ["id"], "cdc": True, "cols": []}, "logs": {"pk": [], "cdc": False, "cols": []},
                       "items": {"pk": ["id"], "cdc": True, "cols": []}}
        self.state = {"pos": "p1"}

    def prepare(self, state, forget):
        return self.fresh

    def changes(self):
        yield {"orders": {(1,), (2,), (3,)}}, {"items"}, "L1"

    def rows(self, t, keys):
        now = {1: ("a", 10), 3: ("c", 30)}
        here = [k for k in keys if k[0] in now]
        return ["id", "name", "n"], [(k[0], *now[k[0]]) for k in sorted(here)], [k for k in keys if k[0] not in now]

    def done(self, mark):
        self.marks.append(mark)

    def waiting(self):
        return 0


def test_changes_become_events():
    sent, noted, logs = [], {}, []
    src = Source()
    out = cdc.Stream(src, {}, lambda ev: sent.extend(ev), noted.update, logs.append).run()
    ops = sorted((e["op"], e["table"], str(e.get("key"))) for e in sent)
    assert ops == [("delete", "orders", "{'id': 2}"), ("truncate", "items", "None"), ("upsert", "orders", "{'id': 1}"), ("upsert", "orders", "{'id': 3}")]
    up = next(e for e in sent if e["op"] == "upsert" and e["key"] == {"id": 1})
    assert up["row"] == {"id": 1, "name": "a", "n": 10}
    assert out == {"tables": 3, "upserts": 2, "deletes": 1, "truncates": 1}
    assert src.marks == ["L1"] and noted["pos"] == "p1"                # noted after the events were taken
    assert any("left out" in m and "logs" in m for m in logs)          # (no primary key: can't be followed)


def test_a_failed_send_notes_nothing():
    src = Source()

    def broken(ev):
        raise RuntimeError("eventstream away")
    with pytest.raises(RuntimeError, match="eventstream away"):
        cdc.Stream(src, {}, broken, lambda x: None, lambda s: None).run()
    assert src.marks == []                                              # (sent again next time)


def test_truncate_still_sends_the_rows_and_big_rows_go_as_keys():
    sent = []

    class Src(Source):
        def changes(self):
            yield {"items": {(1,)}}, {"items"}, "L2"

        def rows(self, t, keys):
            return ["id", "blob"], [(1, "x" * 1_000_000)], []
    cdc.Stream(Src(), {}, lambda ev: sent.append(list(ev)), lambda x: None, lambda s: None).run()
    flat = [e for b in sent for e in b]
    assert [e["op"] for e in flat] == ["truncate", "upsert"]                   # (the row after the truncate isn't lost)
    assert flat[1]["too_big"] is True and "row" not in flat[1] and flat[1]["key"] == {"id": 1}


def test_batches_by_size_and_a_gap_after_a_lost_log():
    sent = []

    class Src(Source):
        def __init__(self):
            super().__init__(fresh=True)

        def changes(self):
            yield {"orders": {(i,) for i in range(1, 30)}}, set(), "L3"

        def rows(self, t, keys):
            return ["id", "pad"], [(k[0], "y" * 300_000) for k in keys], []
    cdc.Stream(Src(), {"synced": "1"}, lambda ev: sent.append(list(ev)), lambda x: None, lambda s: None).run()
    assert sent[0] == [{"op": "gap", "table": "", "note": sent[0][0]["note"]}]        # it ran before: a fresh start is a gap
    assert len(sent) > 2 and all(len(b) <= 14 for b in sent[1:])                      # (about 4 MB a batch)


def test_sql_server_cleaned_up_change_data_is_a_gap_not_a_truncate():
    class SqlServerLike(Source):
        REDO = "gap"                                    # (cdc.SqlServer: its change data for a table was cleaned up)
    sent, logs = [], []
    out = cdc.Stream(SqlServerLike(), {}, lambda ev: sent.extend(ev), lambda x: None, logs.append).run()
    assert [e for e in sent if e["table"] == "items"] == [{"op": "gap", "table": "items", "note": "changes were missed: the source's change data for this table was cleaned up"}]
    assert out["truncates"] == 0 and any("items" in m and "missed" in m for m in logs)
    assert cdc.SqlServer.REDO == "gap"



def test_studio_allows_sql_server_change_streams(monkeypatch):
    from app import connections, pipelines as pl, variables
    from app.services import ApiError
    pl.init(); variables.init()
    step = {"kind": "mirror", "mode": "stream", "connection": "erp", "source_url": "", "target": "erp_changes"}
    for kind in ("mssql", "postgres", "oracle"):
        monkeypatch.setattr(connections, "get", lambda pid, name, k=kind: {"kind": k, "name": name})
        try:
            pl.validate("w", [dict(step)], "* * * * *")
            refused = ""
        except ApiError as e:
            refused = str(e)
        assert ("Into an eventstream" in refused) == (kind == "oracle"), (kind, refused)

"""Only what's new, from files and URLs."""
import pytest

from app import connections, db, pipelines as pl
from app.services import ApiError


def test_what_may_be_saved(monkeypatch):
    c = lambda **k: {"kind": "copy", "lakehouse": "lh", "source_url": "Files/in/", "target": "b.t", "mode": "append", "watermark": "new", **k}
    for ok in (c(), c(mode="upsert", keys="id"), c(source_url="Files/in/a.csv", mode="overwrite"), c(source_url="https://x/a.csv", mode="overwrite"),
               c(source_url="https://x/f/", target="Files/raw", mode="overwrite")):
        pl._validate_rendered("w", [ok], None)
    for bad, msg in ((c(mode="overwrite"), "not replace"), (c(watermark="id"), "a column is for"), (c(watermark=""), "one file"), (c(source_url="Files/../x/"), "one file")):
        with pytest.raises(ApiError, match=msg):
            pl._validate_rendered("w", [bad], None)


def test_what_was_copied():
    db.init(); pl.init()
    db.x("delete from copy_seen")
    pl.note_copied(1, "c", "lh.b.t:u1", {"a.csv": "1", "b.csv": "2"})
    pl.note_copied(1, "c", "lh.b.t2:u9", {"a.csv": "x"})
    pl.note_copied(1, "c", "lh.b.t:u1", {"a.csv": "3"})
    assert pl.copied(1, "c", "lh.b.t:u1") == {"a.csv": "3", "b.csv": "2"} and pl.copied(2, "c", "lh.b.t:u1") == {}
    pl.note_copied(1, "c", "lh.b.t:u2", {"a.csv": "3"})                    # the table was made anew
    assert pl.copied(1, "c", "lh.b.t:u1") == {} and pl.copied(1, "c", "lh.b.t2:u9") == {"a.csv": "x"}

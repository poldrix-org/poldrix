"""The root backup job never follows a link people plant in their notebook homes: a link `x.db -> /any/host/file` would
copy the host file into the backup (back to them at the next restore), and a folder swapped for a link would let root
write a file of their choosing anywhere. Notebook homes are copied inside a throwaway container
(deploy/host/poldrix-backup.sh, copy_home), by a copier that keeps links as links; and the SQLite copies of the stack's
own volumes (sqlite_copies) never follow a link, in the source or through a folder of the copy."""
import os
import re
import sqlite3
import subprocess
import sys
from support import repo_path

SCRIPT = repo_path("deploy/host/poldrix-backup.sh").read_text()


def _db(path, value="x"):
    c = sqlite3.connect(path)
    c.execute("create table t (v)")
    c.execute("insert into t values (?)", (value,))
    c.commit()
    c.close()


def _copy_home(src, dst):
    code = re.search(r"COPY_HOME_PY=\$\(cat <<'PY'\n(.*?)\nPY\n\)", SCRIPT, re.S).group(1)
    code = code.replace('SRC, DST, SKIP = "/src", "/dst",', f'SRC, DST, SKIP = {str(src)!r}, {str(dst)!r},')
    subprocess.run([sys.executable, "-c", code], check=True, timeout=60)


def _sqlite_copies(src, dst):
    code = re.search(r"sqlite_copies\(\) \{.*?<<'PY'\n(.*?)\nPY\n\}", SCRIPT, re.S).group(1)
    return subprocess.run([sys.executable, "-", str(src), str(dst)], input=code, text=True, capture_output=True, check=True, timeout=60)


def test_a_notebook_home_is_copied_with_its_links_as_links(tmp_path):
    outside = tmp_path / "host"
    outside.mkdir()
    (outside / "secret.txt").write_text("host only")
    _db(outside / "other.db", "someone else's")
    home, copy = tmp_path / "home", tmp_path / "stage"
    (home / "work").mkdir(parents=True)
    copy.mkdir()
    (home / "work" / "nb.ipynb").write_text("{}")
    _db(home / "work" / "mine.db", "mine")
    os.symlink(outside / "secret.txt", home / "a.db")
    os.symlink(outside / "other.db", home / "b.sqlite")
    os.symlink(outside, home / "d")
    _copy_home(home, copy)
    assert (copy / "work" / "nb.ipynb").read_text() == "{}"
    assert sqlite3.connect(copy / "work" / "mine.db").execute("select v from t").fetchone() == ("mine",)
    for name in ("a.db", "b.sqlite", "d"):
        assert (copy / name).is_symlink()                                 # (a link, never the host file's content)
    assert os.readlink(copy / "a.db") == str(outside / "secret.txt")
    # the next round: a file gone goes, a link in the copy where the home now has a folder is replaced, not written through
    (home / "work" / "nb.ipynb").unlink()
    os.unlink(home / "d")
    (home / "d").mkdir()
    (home / "d" / "x.db").write_bytes(b"not sqlite")
    _copy_home(home, copy)
    assert not (copy / "work" / "nb.ipynb").exists() and not (copy / "d").is_symlink() and (copy / "d" / "x.db").read_bytes() == b"not sqlite"
    assert sorted(os.listdir(outside)) == ["other.db", "secret.txt"]       # (nothing written where the old link pointed)


def test_the_stacks_sqlite_copies_follow_no_link(tmp_path):
    outside, canary = tmp_path / "host", tmp_path / "canary"
    outside.mkdir()
    canary.mkdir()
    _db(outside / "studio.db", "the platform's")
    vol, stage = tmp_path / "vol", tmp_path / "stage"
    (vol / "d").mkdir(parents=True)
    stage.mkdir()
    _db(vol / "own.db", "own")
    _db(vol / "d" / "x.db", "x")
    os.symlink(outside / "studio.db", vol / "planted.db")
    os.symlink(canary, stage / "d")                                       # (the copy's folder swapped for a link)
    out = _sqlite_copies(vol, stage)
    assert sqlite3.connect(stage / "own.db").execute("select v from t").fetchone() == ("own",)
    assert not (stage / "planted.db").exists() and os.listdir(canary) == []
    assert "its copy's folder is a link" in out.stderr

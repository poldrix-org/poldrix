"""A run's requirements.txt when the package index can't be reached: the copy an earlier run kept, or an error that says so."""
import os
import sys
import types

import pytest
from support import repo_path

sys.path[:0] = [str(repo_path("images/pipelines")), str(repo_path("images/notebook"))]
os.environ.setdefault("POLDRIX_DOMAIN", "poldrix.test")

import poldrix_pipelines as cp  # noqa: E402

OFFLINE = ("WARNING: Retrying (Retry(total=4)) after connection broken by 'NewConnectionError(...)': /simple/x/\n"
           "ERROR: No matching distribution found for x>=4.5")


@pytest.fixture
def run(monkeypatch, tmp_path):
    """run(pip's error or "", kept?) -> (log lines, what was put, _WS_ENV)"""
    def go(error, kept):
        said, put, cmds = [], [], []

        class R:
            def __init__(self, code, content=b""):
                self.status_code, self.content = code, content
            def __enter__(self): return self
            def __exit__(self, *a): pass
            def iter_content(self, n): yield b"tar"
            def raise_for_status(self): assert self.status_code < 400
        copy = lambda: R(200 if kept else 404)                                                       # noqa: E731
        monkeypatch.setattr(cp, "_to_studio", lambda m, url, **k: copy() if "/environments/" in url else R(200, b"x>=4.5\n"))
        monkeypatch.setattr(cp.requests, "get", lambda url, **k: copy())
        monkeypatch.setattr(cp.requests, "put", lambda url, data, **k: put.append((url, data.read())) or R(204))
        monkeypatch.setattr(cp, "_sandbox", lambda work: os.path.join(work, "env"))
        monkeypatch.setattr(cp.os, "chown", lambda *a: None)
        monkeypatch.setattr(cp, "_WS_ENV", "")
        monkeypatch.setattr(cp.tempfile, "mkdtemp", lambda prefix: str(tmp_path))

        def process(cmd, **k):
            cmds.append(cmd)
            if "-cf" in cmd:
                open(cmd[cmd.index("-cf") + 1], "wb").write(b"packed")
            bad = error and "pip" in cmd
            return types.SimpleNamespace(returncode=1 if bad else 0, stdout="", stderr=error if bad else "")
        import subprocess
        monkeypatch.setattr(subprocess, "run", process)
        log = types.SimpleNamespace(info=said.append, warning=said.append)
        cp._environment(types.SimpleNamespace(log=log, run_id="r1"), types.SimpleNamespace(workspace_id="w"), "t")
        return said, put, cp._WS_ENV
    return go


def test_what_was_installed_is_kept_once(run):
    said, put, env = run("", kept=False)
    assert len(put) == 1 and "/runs/r1/environments/requirements-txt/" in put[0][0] and put[0][1] == b"packed"
    assert env.endswith("site") and said[-1] == "workspace environment ready"
    assert run("", kept=True)[1] == []


def test_without_the_index_the_kept_copy_is_used(run):
    said, put, env = run(OFFLINE, kept=True)
    assert env.endswith("site-kept") and put == [] and any("can't be reached: using the packages" in x for x in said)


def test_without_the_index_or_a_copy_the_error_says_so(run):
    with pytest.raises(cp.Failure, match="the package index can't be reached"):
        run(OFFLINE, kept=False)


def test_a_wrong_requirement_still_fails(run):
    with pytest.raises(cp.Failure, match="requirements.txt failed to install"):
        run("ERROR: No matching distribution found for x>=99", kept=True)


def test_a_file_is_never_written_through_a_link(tmp_path):
    mine = tmp_path / "worker.py"
    mine.write_text("mine")
    (tmp_path / "copy.tar.gz").symlink_to(mine)
    with cp._place(str(tmp_path / "copy.tar.gz")) as f:
        f.write(b"planted")
    assert mine.read_text() == "mine" and (tmp_path / "copy.tar.gz").read_bytes() == b"planted" and not (tmp_path / "copy.tar.gz").is_symlink()

"""VS Code's copies of the workspaces' notebooks (images/notebook/poldrix_sync.py): both sides kept in step, never a save
over someone else's version, a conflict kept as a local copy, viewers read-only."""
import hashlib
import importlib.util
import os

import pytest
from support import repo_path

ROOT = repo_path("images/notebook")
_spec = importlib.util.spec_from_file_location("poldrix_sync", ROOT / "poldrix_sync.py")
cs = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cs)


class Studio:
    """A workspace store as Studio keeps it: content, a time that moves on each save, If-Match on the content's hash."""
    def __init__(self):
        self.ws = {"p1": {"folder": "Sales", "writable": True, "files": {}}}
        self.clock = 0
        self.deleted = []

    def save(self, pid, name, data):
        self.clock += 1
        self.ws[pid]["files"][name] = (data, f"t{self.clock}")

    def workspaces(self):
        return [{"id": k, "folder": v["folder"]} for k, v in self.ws.items()]

    def files(self, pid):
        w = self.ws[pid]
        return w["writable"], [{"name": n, "size": len(d), "last_modified": t} for n, (d, t) in w["files"].items()]

    def read(self, pid, name):
        return self.ws[pid]["files"][name][0]

    def write(self, pid, name, data, if_match):
        if not self.ws[pid]["writable"]:
            raise PermissionError("viewer")
        have = self.ws[pid]["files"].get(name)
        if if_match and (have is None or hashlib.sha256(have[0]).hexdigest() != if_match):
            raise cs.Changed()
        self.save(pid, name, data)

    def delete(self, pid, name):
        self.deleted.append(name)
        del self.ws[pid]["files"][name]


@pytest.fixture
def env(tmp_path):
    st = Studio()
    logs = []
    s = cs.Sync(st, str(tmp_path / "ws"), log=logs.append)
    return st, s, tmp_path / "ws" / "Sales", logs


def test_studio_to_disk_and_back(env):
    st, s, d, _ = env
    st.save("p1", "a.ipynb", b"v1")
    s.run_once()
    assert (d / "a.ipynb").read_bytes() == b"v1"
    st.save("p1", "a.ipynb", b"v2")                       # changed in Studio
    s.run_once()
    assert (d / "a.ipynb").read_bytes() == b"v2"
    (d / "a.ipynb").write_bytes(b"v3")                    # changed here
    s.run_once()
    assert st.read("p1", "a.ipynb") == b"v3"
    s.run_once(); s.run_once()                            # (nothing more happens: no loop of saves)
    assert st.clock == 3 and (d / "a.ipynb").read_bytes() == b"v3"


def test_both_changed_keeps_studios_and_a_local_conflict_copy(env):
    st, s, d, logs = env
    st.save("p1", "a.ipynb", b"v1")
    s.run_once()
    (d / "a.ipynb").write_bytes(b"mine")
    st.save("p1", "a.ipynb", b"theirs")
    s.run_once()
    assert (d / "a.ipynb").read_bytes() == b"theirs" and st.read("p1", "a.ipynb") == b"theirs"
    copies = [p for p in os.listdir(d) if "(conflict " in p]
    assert len(copies) == 1 and (d / copies[0]).read_bytes() == b"mine" and copies[0].endswith(".ipynb")
    s.run_once()
    assert set(st.ws["p1"]["files"]) == {"a.ipynb"}       # (the conflict copy stays here only)
    assert any("conflict" in x for x in logs)


def test_a_save_never_goes_over_a_newer_version(env):
    st, s, d, _ = env
    st.save("p1", "a.ipynb", b"v1")
    s.run_once()
    (d / "a.ipynb").write_bytes(b"mine")
    real = st.files
    st.files = lambda pid: (st.save("p1", "a.ipynb", b"between") or real(pid)) if st.clock == 1 else real(pid)
    s.run_once()                                          # (Studio changed after the listing: If-Match refuses)
    assert st.read("p1", "a.ipynb") == b"between"
    st.files = real
    s.run_once()                                          # next round: a conflict, sorted out
    assert (d / "a.ipynb").read_bytes() == b"between" and any("(conflict " in p for p in os.listdir(d))


def test_new_and_deleted_files(env):
    st, s, d, _ = env
    st.save("p1", "a.ipynb", b"v1"); st.save("p1", "b.py", b"x")
    s.run_once()
    (d / "new.ipynb").write_bytes(b"n")                   # new here: into the workspace
    (d / "a.ipynb").unlink()                              # deleted here: Studio's recycle bin
    s.run_once()
    assert st.read("p1", "new.ipynb") == b"n" and st.deleted == ["a.ipynb"] and not (d / "a.ipynb").exists()
    st.delete("p1", "b.py")                               # deleted in Studio: here too
    s.run_once()
    assert not (d / "b.py").exists()
    (d / "sub").mkdir(); (d / "sub" / "x.ipynb").write_bytes(b"s"); (d / ".hidden").write_bytes(b"h")
    s.run_once()
    assert set(st.ws["p1"]["files"]) == {"new.ipynb"}     # (folders and hidden files: here only)


def test_deleted_in_studio_after_a_change_here_is_kept(env):
    st, s, d, _ = env
    st.save("p1", "a.ipynb", b"v1")
    s.run_once()
    (d / "a.ipynb").write_bytes(b"mine")
    st.delete("p1", "a.ipynb")
    s.run_once()
    assert not (d / "a.ipynb").exists() and any("(conflict " in p and (d / p).read_bytes() == b"mine" for p in os.listdir(d))


def test_viewers_get_read_only_copies_and_nothing_goes_back(env):
    st, s, d, logs = env
    st.ws["p1"]["writable"] = False
    st.save("p1", "a.ipynb", b"v1")
    s.run_once()
    assert (d / "a.ipynb").stat().st_mode & 0o222 == 0
    os.chmod(d / "a.ipynb", 0o644); (d / "a.ipynb").write_bytes(b"mine")
    (d / "new.ipynb").write_bytes(b"n")
    s.run_once()
    assert (d / "a.ipynb").read_bytes() == b"v1" and st.clock == 1 and "new.ipynb" not in st.ws["p1"]["files"]
    (d / "a.ipynb").chmod(0o644); (d / "a.ipynb").unlink()
    s.run_once()
    assert (d / "a.ipynb").read_bytes() == b"v1" and st.deleted == []


def test_a_workspace_no_longer_seen_goes(env):
    st, s, d, logs = env
    st.save("p1", "a.ipynb", b"v1")
    s.run_once()
    del st.ws["p1"]
    s.run_once()
    assert not d.exists() and s.state == {}


def test_state_survives_a_restart(env, tmp_path):
    st, s, d, _ = env
    st.save("p1", "a.ipynb", b"v1")
    s.run_once()
    (d / "a.ipynb").write_bytes(b"mine")
    s2 = cs.Sync(st, str(tmp_path / "ws"), log=lambda m: None)
    s2.run_once()                                         # (a new process knows the copy came from v1: a save, no conflict)
    assert st.read("p1", "a.ipynb") == b"mine" and not any("(conflict " in p for p in os.listdir(d))


def test_deleted_right_after_it_was_added_goes(env):
    # a new file goes up (its time in Studio not yet seen back), then is deleted here before the next round: deleted in
    # Studio too, not brought back
    st, s, d, _ = env
    s.run_once()
    (d / "new.py").write_bytes(b"print(1)")
    s.run_once()
    assert st.read("p1", "new.py") == b"print(1)"
    (d / "new.py").unlink()
    s.run_once()
    assert "new.py" not in st.ws["p1"]["files"] and st.deleted == ["new.py"] and not (d / "new.py").exists()

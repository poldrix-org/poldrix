"""Git sync with an external repository (a bare one on disk stands in for the server)."""
import asyncio
import os
import subprocess

import pytest

from app import config, crypto, db, definitions as df, gitcmd as gc, gitsync as g, localgit
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="sub-1", username="ann@example.com", name="Ann", token="")
run = asyncio.run
TOKEN = "glpat-" + "a" * 30


class Hub:
    """A repository on a server."""
    def __init__(self, root, name="ws", empty=False):
        self.dir = str(root / f"{name}.git")
        self.url = f"file://{self.dir}"
        subprocess.run(["git", "init", "-q", "--bare", "--initial-branch=main", self.dir], check=True, timeout=60)
        if not empty:
            self.put("start.txt", b"start\n")

    def git(self, *a, data=None):
        return subprocess.run(["git", "--git-dir", self.dir, *a], input=data, capture_output=True, check=True, timeout=60).stdout

    def files(self, branch="main"):
        names = self.git("ls-tree", "-r", "-z", "--name-only", branch).decode().split("\0")
        return {n: self.git("cat-file", "blob", f"{branch}:{n}") for n in names if n}

    def put(self, path, data, branch="main"):
        old = subprocess.run(["git", "--git-dir", self.dir, "rev-parse", "-q", "--verify", branch], capture_output=True, text=True, timeout=60).stdout.strip()
        run(gc.commit(self.dir, f"refs/heads/{branch}", old or None, "by hand", ("Hub", "h@x"), {path: data} if data is not None else {}, [path] if data is None else []))

    def author(self):
        return self.git("log", "-1", "--format=%an <%ae> %cn", "main").decode()


@pytest.fixture
def w(monkeypatch, tmp_path):
    db.init(); g.init(); localgit.init()
    db.x("delete from git_links")
    db.x("delete from git_held")
    db.x("delete from git_allowed")
    monkeypatch.setattr(gc, "ROOT", str(tmp_path / "studio"))
    monkeypatch.setattr(gc, "PROTOCOLS", {"https", "file"})
    hub, local = Hub(tmp_path), {"queries/q.sql": b"-- runs on: lakehouse:lh\nSELECT 1\n", "workspace.json": b"{}\n"}

    async def export(user, pid, items_only=False):
        return dict(local), []

    async def apply(user, pid, name, files, remove=(), schedules=True):
        log = []
        for p, d in files.items():
            if b"BAD" in d:
                log.append({"path": p, "ok": False, "message": "no"})
                continue
            local[p] = d.strip() + b"\n"                     # (stored in its own way)
            log.append({"path": p, "ok": True, "message": "replaced"})
        for p in remove:
            local.pop(p)
            log.append({"path": p, "ok": True, "message": "deleted"})
        return log
    monkeypatch.setattr(df, "export", export)
    monkeypatch.setattr(df, "apply", apply)
    yield hub, local
    db.x("delete from git_links")


def states(pid="w"):
    return {r["path"]: (r["state"], r["here"], r["there"]) for r in run(g.status(U, pid))["rows"]}


def test_there_and_back(w):
    hub, local = w
    run(g.set_link(U, "w", hub.url, "", "", TOKEN))
    assert db.q("select token from git_links")[0]["token"] != TOKEN and crypto.unseal(db.q("select token from git_links")[0]["token"]) == TOKEN
    assert "token" not in g.link("w")
    assert states() == {"queries/q.sql": ("commit", "added", "")}
    r = run(g.commit(U, "w", ["queries/q.sql"], "first"))
    assert r["items"] == 1 and hub.files()["queries/q.sql"] == local["queries/q.sql"] and "workspace.json" in hub.files() and states() == {}
    assert hub.author().startswith("Ann <") and "example.com" not in hub.author() and f"users.noreply.{config.DOMAIN}" in hub.author() and "start.txt" in hub.files()
    assert run(g.history("w"))[0]["message"] == "first" and r["url"] == ""
    hub.put("queries/q.sql", b"-- runs on: lakehouse:lh\nSELECT 2")               # edited in GitHub (no newline at the end)
    hub.put("files/new.py", b"print(1)\n")
    hub.put("docs/readme.md", b"not an item")
    assert states() == {"queries/q.sql": ("update", "", "changed"), "files/new.py": ("update", "", "added")}
    assert ("-", "SELECT 2") in run(g.diff(U, "w", "queries/q.sql"))
    assert all(x["ok"] for x in run(g.update(U, "w", "W", ["queries/q.sql", "files/new.py"])))
    assert local["files/new.py"] == b"print(1)\n" and states() == {}             # (stored with a newline: still agreed)
    local["queries/q.sql"] = b"-- runs on: lakehouse:lh\nSELECT 3\n"
    assert states() == {"queries/q.sql": ("commit", "changed", "")}
    hub.put("queries/q.sql", b"-- runs on: lakehouse:lh\nSELECT 4\n")
    assert states() == {"queries/q.sql": ("conflict", "changed", "changed")}
    run(g.commit(U, "w", ["queries/q.sql"], "mine"))
    assert b"SELECT 3" in hub.files()["queries/q.sql"] and states() == {}


def test_removing_on_either_side(w):
    hub, local = w
    local["files/a.py"] = b"a\n"
    run(g.set_link(U, "w", hub.url, "main", "sales", TOKEN))
    run(g.commit(U, "w", list(local), "x"))
    assert set(hub.files()) == {"start.txt", "sales/queries/q.sql", "sales/files/a.py", "sales/workspace.json"}
    del local["files/a.py"]
    assert states() == {"files/a.py": ("commit", "removed", "")}
    run(g.commit(U, "w", ["files/a.py"], "gone"))
    assert "sales/files/a.py" not in hub.files() and states() == {}
    hub.put("sales/queries/q.sql", None)
    assert states() == {"queries/q.sql": ("update", "", "removed")}
    run(g.update(U, "w", "W", ["queries/q.sql"]))
    assert "queries/q.sql" not in local and states() == {}


def test_what_fails_stays_to_do(w, monkeypatch):
    hub, local = w
    run(g.set_link(U, "w", hub.url, "main", "", TOKEN))
    run(g.commit(U, "w", ["queries/q.sql"], "x"))
    hub.put("queries/q.sql", b"BAD")
    assert not run(g.update(U, "w", "W", ["queries/q.sql"]))[0]["ok"] and states()["queries/q.sql"][0] == "update"
    local["files/b.py"] = b"b\n"
    real = gc.commit

    async def meanwhile(repo, *a, **k):
        out = await real(repo, *a, **k)
        await asyncio.to_thread(hub.put, "other.txt", b"x")                  # somebody pushes just then
        return out
    monkeypatch.setattr(gc, "commit", meanwhile)
    real_put = hub.put
    hub.put = lambda p, d: (monkeypatch.setattr(gc, "commit", real), real_put(p, d))
    with pytest.raises(ApiError, match="meanwhile"):
        run(g.commit(U, "w", ["files/b.py"], "x"))
    assert states()["files/b.py"][0] == "commit" and "files/b.py" not in hub.files() and "other.txt" in hub.files()
    run(g.commit(U, "w", ["files/b.py"], "again"))
    assert {"files/b.py", "other.txt"} <= set(hub.files())
    for bad in ([], ["nope"]):
        with pytest.raises(ApiError, match="Pick"):
            run(g.commit(U, "w", bad, "x"))
    with pytest.raises(ApiError, match="Say what"):
        run(g.commit(U, "w", ["files/b.py"], " "))


def test_secrets_arent_pushed(w):
    hub, local = w
    run(g.set_link(U, "w", hub.url, "main", "", TOKEN))
    local["files/b.py"] = b'password = "hunter2hunter2"\n'
    with pytest.raises(ApiError, match="a password .line 1"):
        run(g.commit(U, "w", ["files/b.py"], "x"))
    assert "files/b.py" not in hub.files()
    db.x("insert into git_allowed values ('w', 'files/b.py', 'another text', 'ann')")
    with pytest.raises(ApiError, match="a password"):
        run(g.commit(U, "w", ["files/b.py"], "x"))
    db.x("insert into git_allowed values ('w', 'files/b.py', ?, 'ann')", localgit.blob_sha(local["files/b.py"]))
    run(g.commit(U, "w", ["files/b.py"], "x"))
    assert "files/b.py" in hub.files()


def test_an_empty_repository_and_lakehouse_names(w, tmp_path):
    hub, local = w
    e = Hub(tmp_path, "empty", empty=True)
    run(g.set_link(U, "w", e.url, "main", "", TOKEN, {"lh": "sales"}))
    run(g.commit(U, "w", ["queries/q.sql"], "first"))
    assert e.files()["queries/q.sql"] == b"-- runs on: lakehouse:sales\nSELECT 1\n" and "README.md" in e.files() and states() == {}
    e.put("queries/q.sql", b"-- runs on: lakehouse:sales\nSELECT * FROM sales.a.b\n")
    run(g.update(U, "w", "W", ["queries/q.sql"]))
    assert local["queries/q.sql"] == b"-- runs on: lakehouse:lh\nSELECT * FROM lh.a.b\n" and states() == {}


def test_linking(w, monkeypatch, tmp_path):
    hub, local = w
    for repo, branch, folder, token, msg in ((hub.url, "a..b", "", TOKEN, "branch"), (hub.url, "", "../x", TOKEN, "folder"), (hub.url, "", ".git", TOKEN, "folder"), (hub.url, "", "", "x y", "token"),
                                             (hub.url, "", "", "", "Give a token"), (hub.url, "nope", "", TOKEN, "no branch nope"), (hub.url + "x", "", "", TOKEN, "doesn't show")):
        with pytest.raises(ApiError, match=msg):
            run(g.set_link(U, "w", repo, branch, folder, token))
    assert g.link("w") is None
    run(g.set_link(U, "w", hub.url, "", "", TOKEN))
    with pytest.raises(ApiError, match="Another workspace"):
        run(g.set_link(U, "w2", hub.url, "main", "", TOKEN))
    run(g.commit(U, "w", ["queries/q.sql"], "x"))
    run(g.set_link(U, "w", hub.url, "main", "", ""))                            # saved again without a token: nothing is forgotten
    assert states() == {}
    with pytest.raises(ApiError, match="Give a token"):                         # the stored token never goes to another server
        run(g.set_link(U, "w", Hub(tmp_path, "evil").url, "main", "", ""))
    hub.git("branch", "dev", "main")
    run(g.set_link(U, "w", hub.url, "dev", "", ""))                             # another branch starts over
    assert run(g.agree_where_same(U, "w")) == 1 and states() == {}
    assert os.path.isdir(gc.path("ext/w"))
    g.unlink("w")
    assert not os.path.isdir(gc.path("ext/w"))
    with pytest.raises(ApiError, match="isn't linked"):
        run(g.status(U, "w"))
    monkeypatch.setattr(gc, "PROTOCOLS", {"https"})
    for bad in ("acme", "http://example.com/a.git", "https://u:p@example.com/a.git", "file:///etc", "ext::sh"):
        with pytest.raises(ApiError):
            run(g.set_link(U, "w", bad, "", "", TOKEN))
    assert g.address("acme/ws") == "https://github.com/acme/ws.git" and g.shown("acme/ws", "main", "x")["web"] == "https://github.com/acme/ws/tree/main/x" and g.shown("https://git.example.com/a/b.git", "main", "") == {"name": "git.example.com/a/b", "web": "", "web_commit": ""}


def test_a_hostile_repository(w, tmp_path):
    """Links, odd names and large files in the repository do nothing."""
    hub, local = w
    blob = hub.git("hash-object", "-w", "--stdin", data=b"/etc/passwd").decode().strip()
    tree = hub.git("mktree", data=f"120000 blob {blob}\tq.sql\n100644 blob {blob}\t-x.sql\n".encode()).decode().strip()
    top = hub.git("mktree", data=f"040000 tree {tree}\tqueries\n100644 blob {blob}\tREADME\n".encode()).decode().strip()
    c = hub.git("-c", "user.name=x", "-c", "user.email=x@x", "commit-tree", top, "-m", "x").decode().strip()
    hub.git("update-ref", "refs/heads/main", c)
    run(g.set_link(U, "w", hub.url, "main", "", TOKEN))
    assert states() == {"queries/q.sql": ("commit", "added", ""), "queries/-x.sql": ("update", "", "added")}      # (the link isn't a file of ours)


def test_what_cannot_be_told_as_text_is_not_deleted():
    from app import definitions as df
    n = df.left("reports", "Sales", "custom SQL")
    assert str(n) == "Report Sales: custom SQL" and df.left_out([n, "other"]) == {"reports/Sales.json"}
    base = {"reports/Sales.json": {"l": "a", "r": "a"}}
    assert [r["here"] for r in g.changes(base, {}, {"reports/Sales.json": "a"})] == ["removed"]
    assert g.changes(base, {}, {"reports/Sales.json": "a"}, df.left_out([n])) == []

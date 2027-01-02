"""A workspace's own history: automatic commits, versions, restoring, secrets, taking things out for good (real git)."""
import asyncio
import os
import subprocess

import pytest

from app import db, definitions as df, gitcmd as gc, localgit as lg, nbstore, recycle, services as svc
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="sub-1", username="ann@example.com", name="Ann", token="")
B = User(sid="", sub="sub-2", username="bob@example.com", name="Bob", token="")
run = asyncio.run
Q = "queries/q.sql"


@pytest.fixture
def w(monkeypatch, tmp_path):
    db.init()
    lg.init()
    recycle.init()
    for t in ("git_held", "git_purge", "git_allowed", "git_dirty", "recycle"):
        db.x(f"delete from {t}")
    monkeypatch.setattr(gc, "ROOT", str(tmp_path))
    for d in (lg._dirty, lg._done_at, lg._locks):
        d.clear()
    st = {"files": {Q: b"SELECT 1\n", "workspace.json": b"{}\n"}, "left": set(), "write": True}

    async def export(user, pid, items_only=False):
        return dict(st["files"]), [df.left(*p) for p in st["left"]]

    async def apply(user, pid, name, files, remove=(), schedules=True):
        st["files"].update(files)
        for p in remove:
            st["files"].pop(p)
        return [{"path": p, "ok": True, "message": "replaced"} for p in [*files, *remove]]

    async def ops():
        return U

    async def access(user, pid):
        return True, st["write"]

    async def workspaces(user):
        return [{"project-id": p} for p in st.get("there", ["w"])]
    monkeypatch.setattr(svc, "workspaces", workspaces)

    async def no_files(pid):
        return []
    monkeypatch.setattr(nbstore, "list_files", no_files)
    monkeypatch.setattr(df, "export", export)
    monkeypatch.setattr(df, "apply", apply)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(nbstore, "access", access)
    yield st
    for t in ("git_held", "git_purge"):
        db.x(f"delete from {t}")


def raw(*a):
    return subprocess.run(["git", "--git-dir", gc.path("w"), *a], capture_output=True, text=True, errors="replace", check=True,
                          timeout=60).stdout


def go(*people):
    """Somebody changed something, and the time came."""
    for u in people or (U,):
        lg.touched("w", u.username, u.sub)
    return run(lg.settle("w"))


def test_every_change_is_kept_by_itself(w):
    assert run(lg.commits("w")) == []
    lg.touched("w", "ann@example.com", "sub-1")
    d = lg._dirty["w"]
    assert not lg.ready(d, d["last"] + 30, 0) and lg.ready(d, d["last"] + 61, 0) and not lg.ready(d, d["last"] + 61, d["last"]) and lg.ready({"first": 0, "last": 299}, 301, 0)
    run(lg.tick(d["last"] + 10))
    assert run(lg.commits("w")) == [] and "w" in lg._dirty
    run(lg.tick(d["last"] + 100))
    c = run(lg.commits("w"))
    assert len(c) == 1 and c[0]["who"] == "ann" and c[0]["subject"] == "Start of this workspace's history" and not lg._dirty
    assert go() is None                                                     # nothing changed, nothing kept
    w["files"][Q] = b"SELECT 2\n"
    w["files"]["notebooks/A b.ipynb"] = b"{}\n"
    go(U, B)
    c = run(lg.commits("w"))
    assert c[0]["subject"] == "Add notebook A b and 1 more" and c[0]["who"] == "bob" and c[0]["people"] == ["ann"]
    log = raw("log", "--all", "--format=%an %ae %cn %ce %B")
    assert "example.com" not in log and "users.noreply" in log
    assert [x["sha"] for x in run(lg.commits("w", Q))] == [c[0]["sha"], c[1]["sha"]] and len(run(lg.commits("w", "notebooks/A b.ipynb"))) == 1
    assert [(x["name"], x["how"]) for x in run(lg.changed("w", c[0]["sha"]))] == [("A b", "added"), ("q", "changed")]
    assert ("-", "SELECT 1") in run(lg.diff("w", c[0]["sha"], Q)) and ("+", "SELECT 2") in run(lg.diff("w", c[0]["sha"], Q))
    assert ("+", "{}") in run(lg.diff("w", c[1]["sha"], "workspace.json"))


def test_what_couldnt_be_told_isnt_deleted(w):
    w["files"]["reports/Sales.json"] = b"{}\n"
    go()
    del w["files"]["reports/Sales.json"]
    w["left"] = {("reports", "Sales", "custom SQL")}
    assert go() is None and "reports/Sales.json" in raw("ls-tree", "-r", "--name-only", "main")
    w["left"] = set()
    go()
    assert "reports/Sales.json" not in raw("ls-tree", "-r", "--name-only", "main")


def test_versions_and_restoring(w):
    go()
    v = run(lg.save_version(U, "w", "  Before  the move "))
    assert v["tag"] == "v1" and v["name"] == "Before the move" and run(lg.versions("w"))[0]["who"] == "Ann" and run(lg.commits("w"))[0]["version"] == "Before the move"
    w["files"][Q] = b"SELECT 2\n"
    w["files"]["files/x.py"] = b"x\n"
    assert run(lg.save_version(B, "w", "After"))["tag"] == "v2"                  # (what changed is in it)
    assert [(r["path"], r["how"]) for r in run(lg.since("w", v["sha"]))] == [("files/x.py", "delete"), (Q, "change back")]
    run(lg.restore(U, "w", "W", v["sha"][:10], [Q, "nope"]))
    assert w["files"][Q] == b"SELECT 1\n" and "files/x.py" in w["files"]
    c = run(lg.commits("w"))
    assert c[0]["subject"].startswith("Restore q as of") and c[0]["who"] == "ann"
    run(lg.restore(U, "w", "W", v["sha"]))
    assert "files/x.py" not in w["files"]
    run(lg.restore(U, "w", "W", run(lg.versions("w"))[0]["sha"], ["files/x.py"]))
    assert w["files"]["files/x.py"] == b"x\n"
    w["files"][Q] = b"not kept yet\n"                                        # what's there is kept before it's replaced
    run(lg.restore(U, "w", "W", v["sha"], [Q]))
    assert "not kept yet" in raw("log", "-p", "--all")
    with pytest.raises(ApiError, match="Nothing to restore"):
        run(lg.restore(U, "w", "W", v["sha"], [Q]))
    w["write"] = False
    for f in (lambda: lg.restore(U, "w", "W", v["sha"]), lambda: lg.save_version(U, "w", "x")):
        with pytest.raises(ApiError, match="viewer"):
            run(f())


def test_only_this_workspaces_commits(w):
    go()
    for bad in ("", "main", "--all", "HEAD", "v1", "0" * 40, "../x", "abc"):
        with pytest.raises(ApiError):
            run(lg.resolve("w", bad))
    sha = run(lg.commits("w"))[0]["sha"]
    with pytest.raises(ApiError):
        run(lg.resolve("other", sha))
    for p in ("../x", "/etc/passwd", "queries/nope.sql", "--help"):
        assert run(lg.read("w", sha, p)) is None
    assert run(lg.commits("w", "--all")) == []
    with pytest.raises(ApiError):
        run(gc.commit(gc.path("w"), lg.MAIN, sha, "m", ("a", "b"), {"../../x": b"1"}))


def test_secrets_arent_kept_until_somebody_says_so(w):
    go()
    key = "AKIA" + "ABCDEFGHIJKLMNOP"
    w["files"][Q] = f"SELECT 2 -- {key}\n".encode()
    w["files"]["files/ok.py"] = b"print(1)\n"
    go()
    h = lg.held("w")
    assert [(x["path"], x["what"], x["line"]) for x in h] == [(Q, "an access key (AWS)", 1)] and key not in raw("log", "-p", "--all") and "files/ok.py" in raw("ls-tree", "-r", "--name-only", "main")
    assert "SELECT 1" in raw("show", f"main:{Q}")
    lg.allow("w", Q, U)
    run(lg.settle("w"))
    assert key in raw("show", f"main:{Q}") and lg.held("w") == []
    w["files"][Q] = f"SELECT 3 -- {key}\n".encode()                           # another text is looked at again
    go()
    assert len(lg.held("w")) == 1 and "SELECT 3" not in raw("show", f"main:{Q}")
    w["files"][Q] = b"SELECT 4\n"
    go()
    assert lg.held("w") == [] and "SELECT 4" in raw("show", f"main:{Q}")
    yes = ['password = "hunter2hunter2"', '"client_secret": "abcdefgh12345"', "postgres://u:" + "s3cret99@db/x", "github_pat_" + "a" * 40, "-----BEGIN RSA " + "PRIVATE KEY-----", "poldrix_pat_" + "a" * 24]
    no = ["password = os.environ['PW']", "password = \"{{ secret('x') }}\"", 'password="changeme123"', "SELECT password FROM users", "https://example.com/a:b", "api_key = secret", "token: str = ''"]
    assert all(lg.secret_in(x.encode()) for x in yes), [x for x in yes if not lg.secret_in(x.encode())]
    assert not any(lg.secret_in(x.encode()) for x in no), [x for x in no if lg.secret_in(x.encode())]


def test_deleted_for_good_is_out_of_the_history(w):
    w["files"]["notebooks/Old name.ipynb"] = b"PRIVATE THING\n"
    w["files"]["files/same.py"] = b"PRIVATE THING\n"
    go()
    v = run(lg.save_version(U, "w", "Start"))
    w["files"]["notebooks/New name.ipynb"] = w["files"].pop("notebooks/Old name.ipynb")      # renamed
    w["files"][Q] = b"SELECT 2\nM 100644 x notebooks/New name.ipynb\n"
    go()
    w["files"]["notebooks/New name.ipynb"] = b"MORE PRIVATE\n"
    go()
    del w["files"]["notebooks/New name.ipynb"]
    go()
    before = [(c["subject"], c["who"], c["at"]) for c in run(lg.commits("w"))]
    lg.purged("w", "notebook", "New name.ipynb")
    lg.purged("w", "eventstream", "x")                                       # (not kept in it)
    run(lg.tick())
    assert not db.q("select * from git_purge")
    everything = raw("log", "-p", "--all") + raw("cat-file", "--batch-all-objects", "--batch")
    assert "MORE PRIVATE" not in everything and "Old name.ipynb" not in raw("log", "--all", "--name-only", "--format=") and "PRIVATE THING" in raw("show", "main:files/same.py")
    assert [(c["subject"], c["who"], c["at"]) for c in run(lg.commits("w"))] == before and run(lg.versions("w"))[0]["name"] == "Start" and run(lg.versions("w"))[0]["sha"] != v["sha"]
    assert "M 100644 x" in raw("show", f"main:{Q}")
    # one that's there again under its name stays
    w["files"]["notebooks/New name.ipynb"] = b"again\n"
    go()
    lg.purged("w", "notebook", "New name.ipynb")
    run(lg.tick())
    assert "again" in raw("show", "main:notebooks/New name.ipynb")
    lg.forget_workspace("w")
    assert not os.path.exists(gc.path("w"))


def test_a_commit_message_isnt_touched_by_the_rewriting():
    s = b"commit refs/heads/main\nmark :1\ndata 25\nM 100644 abc files/x.py\n\nM 100644 abc files/x.py\nM 100644 abc \"files/a\\\"b\"\nD files/x.py\nM 100644 abc files/y.py\n\n"
    assert lg.without(s, {"files/x.py"}) == b"commit refs/heads/main\nmark :1\ndata 25\nM 100644 abc files/x.py\n\nM 100644 abc \"files/a\\\"b\"\nM 100644 abc files/y.py\n\n"


def test_what_fails_is_tried_again(w, monkeypatch):
    async def bad(user, pid):
        raise ApiError("away")
    good = df.export
    monkeypatch.setattr(df, "export", bad)
    lg.touched("w", "ann", "sub-1")
    t = lg._dirty["w"]["last"]
    run(lg.tick(t + 100))
    assert "w" in lg._dirty
    monkeypatch.setattr(df, "export", good)
    run(lg.tick(t + 1000))
    assert len(run(lg.commits("w"))) == 1
    lg.touched("w", "ann", "sub-1")
    w["there"] = []                                                         # deleted for good just then
    run(lg.tick(t + 5000))
    assert not os.path.exists(gc.path("w")) and not lg._dirty


def test_git_is_shut_off(w, tmp_path, monkeypatch):
    repo = run(gc.make("w"))
    marker = tmp_path / "pwned"
    for url in (f"ext::sh -c touch% {marker}", "file:///etc", "ssh://x/y", "git://x/y", "http://x/y"):
        with pytest.raises(gc.GitError):
            run(gc.git(repo, "ls-remote", url))
    assert not marker.exists() and not os.path.exists(os.path.join(repo, "hooks"))
    for bad in ("https://u:p@github.com/a/b", "http://github.com/a/b", "ftp://x/y", "https://github.com", "https://x/../y", "https://x/a b", "https://x/a?b=c", "file:///x"):
        with pytest.raises(ApiError):
            gc.check_url(bad)
    for local in ("https://127.0.0.1/a/b", "https://localhost/a/b", "https://169.254.169.254/a", "https://10.0.0.5/a/b"):
        with pytest.raises(ApiError, match="platform.s own|Gateway"):
            run(gc.reach(local, "u", "t"))
    monkeypatch.setenv("POLDRIX_GIT_ALLOW_HOSTS", "127.0.0.1")
    s = dict(run(gc.reach("http://127.0.0.1:99/a/b", "u", "t")))
    assert s["http.curloptResolve"] == "127.0.0.1:99:127.0.0.1" and s["protocol.http.allow"] == "always" and "http.http://127.0.0.1:99/.extraHeader" in s
    assert "secret" not in gc.scrub("fatal: https://user:secret@x/y failed")


def objects():
    return raw("cat-file", "--batch-all-objects", "--batch") + raw("log", "-p", "--all")


SECRET = 'hunter2 "quoted"\nline'


def test_search(w):
    import json
    w["files"]["notebooks/A.ipynb"] = json.dumps({"s": SECRET}).encode()
    go()
    w["files"]["notebooks/B.ipynb"] = w["files"].pop("notebooks/A.ipynb")
    go()
    w["files"]["notebooks/B.ipynb"] = b"{}"
    w["files"]["files/now.py"] = SECRET.encode()
    r = run(lg.search("w", SECRET))
    by = {x["path"]: x for x in r["items"]}
    assert set(by) == {"notebooks/A.ipynb", "notebooks/B.ipynb", "files/now.py"} and r["messages"] == 0
    assert by["notebooks/A.ipynb"]["commits"] == 2 and not by["notebooks/A.ipynb"]["now"] and not by["notebooks/A.ipynb"]["there"]
    assert by["files/now.py"]["now"] and by["files/now.py"]["commits"] == 0
    assert run(lg.search("w", "nowhere at all")) == {"items": [], "messages": 0}
    run(lg.save_version(U, "w", "has zebra99 in it"))
    assert run(lg.search("w", "zebra99"))["messages"] == 1
    for bad in ("", "abc", "x" * 10_001):
        with pytest.raises(ApiError):
            run(lg.search("w", bad))


def test_removing_one_items_past(w):
    w["files"]["files/old.py"] = b"zebra99\n"
    go()
    run(lg.save_version(U, "w", "Keep"))
    w["files"]["files/x.py"] = w["files"].pop("files/old.py")
    go(B)
    w["files"]["files/x.py"] = b"clean\n"
    w["files"][Q] = b"SELECT 9\n"
    go()
    before = [(c["subject"], c["who"], c["at"]) for c in run(lg.commits("w"))]
    with pytest.raises(ApiError, match="Say why"):
        run(lg.remove_item(U, "w", "files/x.py", " "))
    for bad in ("it was zebra99", "password = 'hunter2hunter2'"):
        with pytest.raises(ApiError, match="stays visible"):
            run(lg.remove_item(U, "w", "files/x.py", bad, "zebra99"))
    for bad in ("files/nope.py", "../x", "", "workspace.json", "--all"):
        with pytest.raises(ApiError):
            run(lg.remove_item(U, "w", bad, "because"))
    r = run(lg.remove_item(U, "w", "files/x.py", "customer data"))
    assert r["names"] == 2 and "zebra99" not in objects() and "old.py" not in raw("log", "--all", "--name-only", "--format=")
    assert raw("show", "main:files/x.py") == "clean\n" and raw("show", "main:" + Q) == "SELECT 9\n"
    after = [(c["subject"], c["who"], c["at"]) for c in run(lg.commits("w"))]
    assert after[1:] == before and after[0][0] == "Past of x.py removed by Ann: customer data"
    assert [v["name"] for v in run(lg.versions("w"))] == ["Keep"]
    raw("fsck", "--full")                                                   # (the repository is still whole: fsck fails otherwise)
    # a flagged one isn't put back; one that's deleted can go too
    key = "AKIA" + "ABCDEFGHIJKLMNOP"
    w["files"]["files/k.py"] = key.encode()
    go()
    lg.allow("w", "files/k.py", U)
    run(lg.settle("w"))
    assert key in objects()
    run(lg.remove_item(U, "w", "files/k.py", "a key"))
    assert key not in objects() and len(lg.held("w")) == 1
    del w["files"]["files/x.py"]
    go()
    run(lg.remove_item(U, "w", "files/x.py", "gone"))
    assert "clean" not in objects()


def test_wiping(w, monkeypatch):
    from app import gitsync
    gitsync.init()
    key = "AKIA" + "ABCDEFGHIJKLMNOP"
    w["files"]["files/z.py"] = b"zebra99\n"
    go()
    run(lg.save_version(U, "w", "Keep"))
    w["files"]["files/z.py"] = f"k = '{key}'\n".encode()
    go()
    assert len(lg.held("w")) == 1
    db.x("insert into git_links (project_id, repo, branch, folder) values ('w', 'https://x/y', 'main', '')")
    run(gc.make("ext/w"))
    real = gc.commit

    async def bad(*a, **k):
        raise gc.GitError("disk full")
    monkeypatch.setattr(gc, "commit", bad)
    lg.touched("w", "ann", "sub-1")
    with pytest.raises(ApiError, match="Nothing was wiped: disk full"):
        run(lg.wipe(U, "w", "customer data"))
    assert "zebra99" in objects() and "w" in lg._dirty and not os.path.exists(gc.path("w.new")) and db.q("select 1 from git_links where project_id='w'")
    monkeypatch.setattr(gc, "commit", real)
    with pytest.raises(ApiError, match="Say why"):
        run(lg.wipe(U, "w", ""))
    r = run(lg.wipe(U, "w", "customer data"))
    assert r["versions"] == 1 and r["unlinked"] is True
    o = objects()
    assert "zebra99" not in o and key in o and run(lg.versions("w")) == [] and [c["subject"] for c in run(lg.commits("w"))] == ["History wiped by Ann: customer data"]
    assert [h["kept"] for h in lg.held("w")] == [1] and not db.q("select 1 from git_links where project_id='w'") and not os.path.exists(gc.path("ext/w"))
    assert not [f for f in os.listdir(gc.ROOT) if "new" in f or "old" in f]
    w["files"][Q] = b"SELECT 5\n"
    go()
    assert [h["kept"] for h in lg.held("w")] == [1] and key in raw("show", "main:files/z.py")       # unchanged: it stays
    w["files"]["files/z.py"] = f"k2 = '{key}'\n".encode()
    go()
    assert [h["kept"] for h in lg.held("w")] == [0] and "k2" not in objects()   # changed: looked at again
    w["files"]["files/z.py"] = f"k = '{key}'\n".encode()                       # and back: in the history already
    go()
    assert lg.held("w") == []


def test_a_damaged_history_can_be_wiped(w):
    go()
    for d, _, fs in os.walk(os.path.join(gc.path("w"), "objects")):
        for f in fs:
            p = os.path.join(d, f)
            os.chmod(p, 0o600)
            open(p, "wb").write(b"broken")
    run(lg.wipe(U, "w", "it broke"))
    assert raw("show", "main:" + Q) == "SELECT 1\n"


def test_a_stop_in_the_middle_of_the_swap(w):
    go()
    old = gc.path("w") + ".old"
    run(gc.make("w.new"))
    os.rename(gc.path("w"), old)
    gc.recover()
    assert os.path.isdir(gc.path("w")) and not os.path.exists(old) and not os.path.exists(gc.path("w.new"))
    os.makedirs(old)
    run(gc.make("w.new"))
    gc.recover()
    assert sorted(f for f in os.listdir(gc.ROOT) if f.startswith("w")) == ["w.git"]


def test_a_failure_isnt_an_empty_history(w, monkeypatch):
    go()
    real = gc.git

    async def slow(repo, *a, **k):
        if a[0] == "rev-parse":
            raise gc.GitError("timed out")
        return await real(repo, *a, **k)
    w["files"][Q] = b"SELECT 2\n"
    monkeypatch.setattr(gc, "git", slow)
    with pytest.raises(ApiError):
        go()
    monkeypatch.setattr(gc, "git", real)
    go()
    assert len(run(lg.commits("w"))) == 2
    open(os.path.join(gc.path("w"), lg.MAIN), "w").close()                   # an empty ref file (a full disk)
    w["files"][Q] = b"SELECT 3\n"
    with pytest.raises(ApiError):
        go()


def test_notebooks_that_started_alike(w):
    for n in "AB":
        w["files"][f"notebooks/{n}.ipynb"] = b"template\n"
    go()
    for n in "AB":
        w["files"][f"notebooks/{n}.ipynb"] = f"mine {n}\n".encode()
    go()
    for n in "AB":
        del w["files"][f"notebooks/{n}.ipynb"]
        go()
    lg.purged("w", "notebook", "A.ipynb")
    run(lg.tick())
    assert "mine A" not in objects() and "mine B" in objects()


def test_restoring_never_loses_a_held_text(w):
    go()
    v = run(lg.commits("w"))[0]["sha"]
    w["files"][Q] = b"password = 'abcdefgh1'\n"
    go()
    for p in (None, [Q]):
        with pytest.raises(ApiError, match="would lose it"):
            run(lg.restore(U, "w", "W", v, p))
    lg.allow("w", Q, U)
    run(lg.restore(U, "w", "W", v, [Q]))
    assert w["files"][Q] == b"SELECT 1\n" and "abcdefgh1" in objects()


def test_whats_fine_stays_fine(w):
    import itertools
    go()
    a, b = b"password = 'abcdefgh1'\n", b"password = 'abcdefgh2'\n"
    for x, y in itertools.pairwise((a, b, a, b)):
        for t in (x, y):
            w["files"][Q] = t
            go()
            if lg.held("w"):
                lg.allow("w", Q, U)
                go()
            assert lg.held("w") == [] and lg.allowed("w", Q, lg.blob_sha(t))
    assert not lg.allowed("w", Q, lg.blob_sha(b"password = 'abcdefgh3'\n"))


def test_searching_more_lines(w):
    import json
    text = 'line "one" aaa\nline two é\nthree'
    w["files"]["files/k.py"] = text.encode()
    w["files"]["files/crlf.py"] = text.replace("\n", "\r\n").encode()
    w["files"]["notebooks/N.ipynb"] = json.dumps({"source": text.splitlines(True)}, indent=1).encode()
    w["files"]["notebooks/O.ipynb"] = json.dumps({"source": text}).encode()
    go()
    for q in (text, "  " + text.replace("\n", "\r\n") + "\r\n"):
        assert len(run(lg.search("w", q))["items"]) == 4, q
    with pytest.raises(ApiError):
        run(lg.search("w", "  a \r\n "))


def test_one_workspace_doesnt_hold_up_the_others(w, monkeypatch):
    real = lg._purge

    async def purge(pid, path):
        if pid == "big":
            raise ApiError("too large")
        return await real(pid, path)
    monkeypatch.setattr(lg, "_purge", purge)
    w["files"]["files/x.py"] = b"zebra99\n"
    go()
    del w["files"]["files/x.py"]
    go()
    lg.purged("big", "file", "y")
    lg.purged("w", "file", "x.py")
    run(lg.tick())
    assert "zebra99" not in objects() and [r["project_id"] for r in db.q("select * from git_purge")] == ["big"]


def test_names_git_refuses(w):
    async def tries(n):
        repo = await gc.make("names")
        try:
            await gc.commit(repo, "refs/heads/x", None, "m", ("a", "b"), {f"files/{df.safe(n)}": b"1"})
            return True
        except gc.GitError:
            return False
    for n in (".git", ".GIT", "git~1", "GIT~1", "git~2", ".git ", ".git.", ".git . ", ".gitignore", ".gitmodules", "git", "x.git", ".git:x", ".git\\x", "git~x", ".g\u200cit", "CON", "a\"b", "-x", " x"):
        refused = not run(tries(n))
        assert not refused or df.RESERVED.match(df.safe(n)), n


def test_a_versions_name_is_kept_as_it_is(w):
    go()
    for n in ("#1 release", "# x", "a # b"):
        run(lg.save_version(U, "w", n))
        assert run(lg.versions("w"))[0]["name"] == n


def test_a_restart_forgets_no_change(w):
    go()
    w["files"][Q] = b"SELECT 2\n"
    lg.touched("w", "bob@example.com", "sub-2")
    lg._dirty.clear()                                                       # Studio stops
    lg.init()
    run(lg.tick(lg._dirty["w"]["last"] + 1000))
    assert run(lg.commits("w"))[0]["who"] == "bob" and not db.q("select * from git_dirty")


def test_cloning(w, monkeypatch, tmp_path):
    import base64
    import gzip
    import threading
    import uvicorn
    from fastapi import FastAPI
    from app import gitserve as gs, tokens, audit
    pid = "00000000-0000-7000-8000-00000000000c"
    audit.init()
    db.x("delete from audit where project_id=?", pid)
    w["files"]["files/secret.py"] = b"zebra99\n"
    lg.touched(pid, "ann", "sub-1")
    run(lg.settle(pid))
    reads = {"ok": True, "write": True}

    async def user_for(t):
        if t != "poldrix_pat_good":
            raise tokens.Invalid("unknown or revoked token")
        return U

    async def access(user, p):
        return reads["ok"] and p == pid, reads["write"]
    monkeypatch.setattr(tokens, "user_for", user_for)
    monkeypatch.setattr(nbstore, "access", access)
    app = FastAPI()
    app.include_router(gs.router)
    monkeypatch.setattr(gs, "_gate", asyncio.Semaphore(4))
    lg._locks.clear()
    import socket
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))                                             # (a free port of the system's choosing)
    port = sock.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, log_level="error"))
    th = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    th.start()
    import time
    t0 = time.time()
    while not server.started and time.time() - t0 < 15:
        time.sleep(0.1)
    assert server.started, "the test git server didn't start"

    def git(*a, pw="poldrix_pat_good", p=pid):
        return subprocess.run(["git", "-c", "credential.helper=", *[x.replace("URL", f"http://x:{pw}@127.0.0.1:{port}/git/{p}.git") for x in a]], capture_output=True, text=True, timeout=60, env={**os.environ, "GIT_TERMINAL_PROMPT": "0", "HOME": str(tmp_path)})
    try:
        for proto in ("0", "1", "2"):
            r = git("-c", f"protocol.version={proto}", "clone", "-q", "URL", str(tmp_path / f"c{proto}"))
            assert r.returncode == 0, r.stderr
            assert (tmp_path / f"c{proto}" / "files" / "secret.py").read_text() == "zebra99\n"
        reads["write"] = False                                               # (it holds webhooks and reports as they are)
        r = git("ls-remote", "URL")
        assert r.returncode != 0 and "403" in r.stderr
        reads["write"] = True
        for bad in ({"pw": "poldrix_pat_bad"}, {"pw": ""}, {"p": "00000000-0000-7000-8000-00000000000d"}, {"p": "ext%2Fx"}, {"p": "..%2F..%2Fetc"}):
            assert git("ls-remote", "URL", **bad).returncode != 0, bad
        c = str(tmp_path / "c0")
        subprocess.run(["git", "-C", c, "-c", "user.name=x", "-c", "user.email=x@x", "commit", "-q", "--allow-empty", "-m", "x"], check=True, timeout=60)
        r = git("-C", c, "push", "-q", "URL", "HEAD:main")
        assert r.returncode != 0 and "403" in r.stderr
        # what was taken out can't be asked for
        blob = subprocess.run(["git", "-C", c, "rev-parse", "HEAD:files/secret.py"], capture_output=True, text=True, timeout=60).stdout.strip()
        del w["files"]["files/secret.py"]
        lg.purged(pid, "file", "secret.py")
        asyncio.run(_purge_now(pid))
        d = str(tmp_path / "d")
        assert git("clone", "-q", "URL", d).returncode == 0 and "zebra99" not in subprocess.run(["git", "-C", d, "log", "-p", "--all"], capture_output=True, text=True, timeout=60).stdout
        assert git("-C", d, "fetch", "-q", "URL", blob).returncode != 0
        assert db.q("select * from audit where action='Cloned the history'") and pid not in lg._dirty
        # what can't be told now doesn't keep what's there from being cloned
        async def bad(user, p):
            raise RuntimeError("broker is away")
        good = df.export
        monkeypatch.setattr(df, "export", bad)
        assert git("ls-remote", "URL").returncode == 0
        monkeypatch.setattr(df, "export", good)
        # one who doesn't read gives the place back all the same
        monkeypatch.setattr(gs, "SECONDS", 0.3)

        async def slow():
            monkeypatch.setattr(gs, "_gate", asyncio.Semaphore(1))
            gs._mine.clear()
            run_ = gs._run("s", gc.path(pid), "--advertise-refs")
            await anext(run_)
            with pytest.raises(gs.Busy):                                    # (the only place is taken, and it waits for one)
                monkeypatch.setattr(gs, "WAIT", 0.05)
                await anext(gs._run("t", gc.path(pid), "--advertise-refs"))
            for _ in range(200):                                            # (the refused one lets go of its place)
                if not gs._mine:
                    break
                await asyncio.sleep(0.05)
            assert not gs._mine
            monkeypatch.setattr(gs, "WAIT", 1)
            got = [x async for x in gs._run("t", gc.path(pid), "--advertise-refs")]
            assert got and not gs._mine
            await run_.aclose()
            assert gs._gate._value == 1
            gs._mine["s"] = gs.PER_PERSON
            with pytest.raises(gs.Busy):
                await anext(gs._run("s", gc.path(pid), "--advertise-refs"))
            gs._mine.clear()
        asyncio.run(slow())
        reads["ok"] = False
        assert git("ls-remote", "URL").returncode != 0
        assert gs.asked(gzip.compress(b"x" * (gs.MAX_ASK + 9)), "gzip") is None and gs.asked(b"\x1f\x8bnope", "gzip") is None and gs.asked(b"x", "br") is None and gs.asked(gzip.compress(b"hi"), "gzip") == b"hi"
        h = lambda s: "Basic " + base64.b64encode(s.encode()).decode()      # noqa: E731
        assert gs.token_of(h("me:tok")) == "tok" and gs.token_of(h("tok:")) == "tok" and gs.token_of("Bearer t") == "t" and gs.token_of("Basic !!") == "" and gs.token_of("") == ""
    finally:
        server.should_exit = True
        th.join(10)


async def _purge_now(pid):
    lg._locks.clear()
    await lg.snapshot(pid)
    await lg._purge(pid, "files/secret.py")
    lg._locks.clear()


def test_looking_doesnt_make_an_author(w):
    from app import audit
    audit.init()
    for a in ("Downloaded a file", "Cloned the history", "Exported the workspace", "Ran a pipeline"):
        audit.record("eve", "sub-9", "studio", a, "w")
    assert "w" not in lg._dirty
    audit.record("ann", "sub-1", "studio", "Saved a pipeline", "w")
    assert list(lg._dirty["w"]["people"]) == ["sub-1"]


def test_a_change_says_what_changed_and_where():
    import json
    from app import localgit
    j = lambda **k: json.dumps(k).encode()                                                                    # noqa: E731
    said = lambda path, a, b: localgit.what_changed(path, a, b)                                               # noqa: E731
    lh = "lakehouses/sales.json"
    assert said(lh, j(security=["gold.old"], quality={"gold.t": [1]}), j(security=["gold.a", "gold.b"], quality={"gold.t": [2]})) == \
        "Row and column rules added to a, b; removed from old; quality checks changed for t"
    assert said(lh, j(schemas=["dbo"]), j(schemas=["dbo", "a", "b", "c", "d"])) == "Schemas a, b, c and 1 more added"
    assert said("pipelines/load.json", j(steps=[{"name": "a", "sql": "1"}], schedules=[]), j(steps=[{"name": "a", "sql": "2"}, {"name": "b"}], schedules=["x"])) == \
        "Step b added; step a changed; schedule changed"
    assert said("queries/q.sql", b"a", b"b") == "" == said(lh, b"not json", b"{}")
    msg = localgit.message_of({lh: b""}, [], {lh: ("x", 1)}, {lh: "Schema a added"})
    assert msg == "Schema a added (lakehouse sales)"
    row = localgit._ABOUT.match(msg)
    assert (row[1], row[2]) == ("Schema a added", "lakehouse sales")
    assert localgit.message_of({lh: b""}, [], {lh: ("x", 1)}) == "Change lakehouse sales"


def test_a_signed_token_after_a_hyphen_is_found():
    from app.localgit import secret_in
    t = "eyJ" + "hbGciOiJIUzI1NiJ9" + ".eyJ" + "zdWIiOiIxMjM0NTY3ODkwIn0" + "." + "c2lnbmF0dXJlc2lnbmF0dXJl"
    for before in ("", " ", "x-", "a-b_c-", "-", "=", "'", "/"):
        assert secret_in(f"{before}{t}".encode()), before

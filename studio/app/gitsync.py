"""An external repository (Fabric: Git integration): a workspace's items as text (definitions.py) in a folder of a branch on any
git server over HTTPS. Both ways, by hand: the page shows what changed here and there since they last agreed; people
pick what to commit and what to update. Nothing happens by itself. (The workspace's own history is localgit.py.)

* A workspace admin links a repository with a token (read and write), kept encrypted and never shown. Commits carry the
  Studio person's name.
* For every item, what the workspace's and the repository's copies were when they last agreed is
  remembered; what differs from that on one side is a change, on both sides a conflict, where the
  person says which one counts.
* A workspace that shares a repository with another has its own lakehouses: their names are mapped.
* A push over something that came into the branch meanwhile is refused by the server (never forced).
* The branch is fetched into a bare repository of Studio's own (gitcmd.py); nothing in it is ever run or checked out."""
import asyncio
import hashlib
import json
import re
import time

from . import crypto, db, definitions as df, gitcmd as gc, localgit
from .gitcmd import GitError
from .services import ApiError

REPO, BRANCH = re.compile(r"^[A-Za-z0-9][A-Za-z0-9-]{0,38}/[A-Za-z0-9._-]{1,100}$"), re.compile(r"^(?!.*(\.\.|//|@\{|\\))[A-Za-z0-9][A-Za-z0-9._/-]{0,120}(?<![./])$")
FOLDER = re.compile(r"^[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*$")
MAX_FILES, MAX_DOWNLOAD = 3000, 300
SCHEMA = """
create table if not exists git_links (project_id text primary key, repo text, branch text, folder text, token text, lakehouses text, head text,
  base text, by text, at real, synced real, username text default '');
"""
_locks: dict[str, asyncio.Lock] = {}


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        if "username" not in {r[1] for r in c.execute("pragma table_info(git_links)")}:
            c.execute("alter table git_links add column username text default ''")


def link(pid: str) -> dict | None:
    r = db.q("select project_id, repo, branch, folder, lakehouses, head, base, by, at, synced, username from git_links where project_id=?", pid)
    return {**r[0], "lakehouses": json.loads(r[0]["lakehouses"] or "{}"), "base": json.loads(r[0]["base"] or "{}"), **shown(r[0]["repo"], r[0]["branch"], r[0]["folder"])} if r else None


def _need(pid: str) -> dict:
    x = link(pid)
    if x is None:
        raise ApiError("This workspace isn't linked to a repository.")
    return x


def forget_workspace(pid: str):
    db.x("delete from git_links where project_id=?", pid)


# ── the repository ────────────────────────────────────────────────────────
def address(repo: str) -> str:
    """A repository's address: owner/name is GitHub's."""
    repo = (repo or "").strip()
    return f"https://github.com/{repo.removesuffix('.git')}.git" if REPO.match(repo) else repo


def shown(repo: str, branch: str, folder: str) -> dict:
    """How the page names it, and where it can be looked at (known servers)."""
    import urllib.parse
    u = urllib.parse.urlsplit(address(repo))
    web = address(repo).removesuffix(".git")
    f = f"/{folder}" if folder else ""
    tree = {"github.com": f"{web}/tree/{branch}{f}", "gitlab.com": f"{web}/-/tree/{branch}{f}", "codeberg.org": f"{web}/src/branch/{branch}{f}"}.get(u.hostname or "", "")
    commit = {"github.com": f"{web}/commit/", "gitlab.com": f"{web}/-/commit/", "codeberg.org": f"{web}/commit/"}.get(u.hostname or "", "")
    return {"name": f"{u.hostname or ''}{u.path}".removesuffix(".git"), "web": tree, "web_commit": commit}


class _Hub:
    """The branch as it's on the server, fetched into Studio's own bare repository of it."""
    def __init__(self, pid: str, url: str, branch: str, username: str, token: str):
        self.pid, self.url, self.branch, self.username, self.token = pid, url, branch, username, token
        self.ref, self.sizes, self.settings = f"refs/remotes/x/{branch}", {}, []

    async def __aenter__(self):
        self.repo = await gc.make(f"ext/{self.pid}")
        self.settings = await gc.reach(self.url, self.username, self.token)
        return self

    async def __aexit__(self, *_):
        pass

    async def call(self, *args, timeout: float = 120, **kw) -> bytes:
        try:
            return await gc.git(self.repo, *args, settings=self.settings, timeout=timeout, **kw)
        except GitError as e:
            raise gc.explain(e) from None

    async def head(self, branch: str | None = None) -> str | None:
        """The branch's commit, fetched (None: the repository is empty)."""
        async with localgit.lock(f"ext {self.pid}"):
            return await self._head()

    async def _head(self) -> str | None:
        refs = (await self.call("ls-remote", "--heads", self.url)).decode(errors="replace").split("\n")
        heads = {r.split("\t", 1)[1]: r.split("\t", 1)[0] for r in refs if "\t" in r}
        if f"refs/heads/{self.branch}" not in heads:
            if heads:
                raise ApiError(f"The repository has no branch {self.branch} (it has {', '.join(sorted(h[11:] for h in heads))[:200]}).")
            return None
        if gc.size(self.repo) > gc.MAX_REPO:
            gc.remove(f"ext/{self.pid}")
            self.repo = await gc.make(f"ext/{self.pid}")
        await self.call("fetch", "--quiet", "--no-tags", "--no-recurse-submodules", "--depth=30", "--no-write-fetch-head", self.url, f"+refs/heads/{self.branch}:{self.ref}", timeout=300)
        if gc.size(self.repo) > gc.MAX_REPO:
            gc.remove(f"ext/{self.pid}")
            raise ApiError("The repository is too large (400 MB): keep the workspace in one of its own.")
        return (await self.call("rev-parse", "--verify", self.ref)).decode().strip()

    async def tree(self, commit: str, folder: str) -> tuple[str, dict[str, str]]:
        """(the commit, {path in the folder: blob sha})."""
        t = await gc.tree(self.repo, commit, folder)
        if len(t) > MAX_FILES:
            raise ApiError(f"There are more than {MAX_FILES} files in the folder.")
        self.sizes = {sha: n for sha, n in t.values()}
        return commit, {p: sha for p, (sha, _) in t.items()}

    async def blob(self, sha: str) -> bytes:
        if self.sizes.get(sha, 0) > df.MAX_FILE * 4:
            raise ApiError("A file in the repository is too large (over 8 MB).")
        return await self.call("cat-file", "blob", sha)

    async def push(self, head: str | None, message: str, author: tuple[str, str], put: dict[str, bytes], gone) -> str:
        """A commit on the branch, pushed; its id."""
        out = "refs/heads/out"
        try:
            await gc.git(self.repo, "update-ref", "-d", out)
            c = await gc.commit(self.repo, out, head, message, author, put, gone)
        except GitError as e:
            raise gc.explain(e) from None
        await self.call("push", "--quiet", "--porcelain", self.url, f"{out}:refs/heads/{self.branch}", timeout=300)
        return c


def _hub(pid: str) -> _Hub:
    r = db.q("select * from git_links where project_id=?", pid)[0]
    return _Hub(pid, address(r["repo"]), r["branch"], r["username"] or "x-access-token", crypto.unseal(r["token"]))


def blob_sha(data: bytes) -> str:
    """What Git calls this content."""
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()          # noqa: S324 — Git's own name for it


# ── linking ───────────────────────────────────────────────────────────────
async def set_link(user, pid: str, repo: str, branch: str, folder: str, token: str, lakehouses: dict[str, str] | None = None, username: str = ""):
    """The caller checked the person is a workspace admin. Without a token the stored one stays."""
    from . import tenant
    tenant.require("git")
    repo = address(re.sub(r"^https?://github\.com/([^/]+/[^/]+?)(\.git)?/?$", r"\1", (repo or "").strip()))
    branch, folder, token, old = (branch or "").strip() or "main", (folder or "").strip().strip("/"), (token or "").strip(), link(pid)
    username = (username or "").strip() or ("x-access-token" if "://github.com/" in repo else "oauth2" if "gitlab" in repo else "git")
    if "file" not in gc.PROTOCOLS:
        gc.check_url(repo)
    if not BRANCH.match(branch):
        raise ApiError("That isn't a branch name.")
    if folder and (not FOLDER.match(folder) or any(x in (".", "..", ".git", ".github") for x in folder.split("/"))):
        raise ApiError("A folder such as workspaces/sales, or empty for the whole repository.")
    if token and not re.fullmatch(r"[\x21-\x7e]{8,500}", token):
        raise ApiError("That doesn't look like a token.")
    if not re.fullmatch(r"[^\s:\x00-\x1f]{1,100}", username):
        raise ApiError("That isn't a user name.")
    was = address(db.q("select repo from git_links where project_id=?", pid)[0]["repo"]) if old else ""
    if not token and was != repo:
        raise ApiError("Give a token for this repository.")          # (the stored one is never sent to another)
    others = [r for r in db.q("select project_id, repo from git_links where branch=? and folder=? and project_id != ?", branch, folder, pid) if address(r["repo"]) == repo]
    if others:
        raise ApiError("Another workspace is linked to this folder of this branch: use another branch or folder.")
    for a, b in (lakehouses or {}).items():
        if not re.fullmatch(r"[a-z][a-z0-9_]{1,62}", a) or not re.fullmatch(r"[a-z][a-z0-9_]{1,62}", b):
            raise ApiError("Lakehouse names: lowercase letters, digits and _.")
    if len(set((lakehouses or {}).values())) != len(lakehouses or {}):
        raise ApiError("Two lakehouses can't have the same name in the repository.")
    sealed = crypto.seal(token) if token else db.q("select token from git_links where project_id=?", pid)[0]["token"]
    if was != repo:
        gc.remove(f"ext/{pid}")
    async with _Hub(pid, repo, branch, username, token or crypto.unseal(sealed)) as hub:
        at = await hub.head()
        if at:                                                 # may it write? (nothing is sent)
            await hub.call("push", "--quiet", "--dry-run", repo, f"{at}:refs/heads/{branch}")
    same = old and (was, old["branch"], old["folder"], old["lakehouses"]) == (repo, branch, folder, lakehouses or {})
    db.x("insert or replace into git_links (project_id, repo, branch, folder, token, lakehouses, head, base, by, at, synced, username) values (?,?,?,?,?,?,?,?,?,?,?,?)", pid, repo, branch, folder, sealed,
         json.dumps(lakehouses or {}), old["head"] if same else "", json.dumps(old["base"]) if same else "{}", user.username, time.time(), old["synced"] if same else None, username)


def unlink(pid: str):
    _need(pid)
    db.x("delete from git_links where project_id=?", pid)
    gc.remove(f"ext/{pid}")


# ── what changed ──────────────────────────────────────────────────────────
def _out(x: dict, files: dict[str, bytes]) -> dict[str, bytes]:
    return df.renamed(files, x["lakehouses"])


def _in(x: dict, files: dict[str, bytes]) -> dict[str, bytes]:
    return df.renamed(files, {b: a for a, b in x["lakehouses"].items()})


def changes(base: dict, here: dict[str, str], there: dict[str, str], skip=()) -> list[dict]:
    """[{path, state, here, there}] of the items that don't agree: state commit (changed here), update
    (changed there) or conflict; here / there: added, changed, removed or ""."""
    def how(now, was):
        return "" if now == was else "added" if was is None else "removed" if now is None else "changed"
    out = []
    for path in sorted(set(here) | set(there) | set(base)):
        top, name = df.split(path)
        if not top or path in skip:                   # (skip: here, but not as text)
            continue
        b, l, r = base.get(path) or {}, here.get(path), there.get(path)
        if l == r:
            continue
        dl, dr = how(l, b.get("l")), how(r, b.get("r"))
        if not dl and not dr:
            continue
        out.append({"path": path, "kind": df.KINDS[top][0], "label": df.KINDS[top][1], "name": name, "here": dl, "there": dr,
                    "state": "conflict" if dl and dr else "commit" if dl else "update"})
    return out


def _skip(x, notes) -> set[str]:
    return set(_out(x, {p: b"" for p in df.left_out(notes)}))


async def _state(user, pid: str, hub: _Hub, x: dict):
    local, notes = await df.export(user, pid)
    local = _out(x, local)
    head = await hub.head()
    root, remote = await hub.tree(head, x["folder"]) if head else ("", {})
    return local, notes, head, root, remote


async def status(user, pid: str) -> dict:
    x = _need(pid)
    async with _hub(pid) as hub:
        local, notes, head, _, remote = await _state(user, pid, hub, x)
    rows = changes(x["base"], {p: blob_sha(d) for p, d in local.items()}, remote, _skip(x, notes))
    return {"link": x, "rows": rows, "notes": notes, "head": head, "items": sum(bool(df.split(p)[0]) for p in local)}


async def diff(user, pid: str, path: str) -> dict:
    """The item here and in the repository: lines from there to here."""
    x = _need(pid)
    if not df.split(path)[0]:
        raise ApiError("Not an item.")
    async with _hub(pid) as hub:
        local, _, _, _, remote = await _state(user, pid, hub, x)
        there = await hub.blob(remote[path]) if path in remote else None
    return df.diff(local.get(path), there)


# ── both ways ─────────────────────────────────────────────────────────────
def _lock(pid: str) -> asyncio.Lock:
    return _locks.setdefault(pid, asyncio.Lock())


def _agree(pid: str, base: dict, paths, here: dict[str, str], there: dict[str, str], head: str | None):
    for p in paths:
        if p in here and p in there:
            base[p] = {"l": here[p], "r": there[p]}
        else:
            base.pop(p, None)
    db.x("update git_links set base=?, head=?, synced=? where project_id=?", json.dumps(base), head or "", time.time(), pid)


async def commit(user, pid: str, paths: list[str], message: str) -> dict:
    """Commit the picked items as they are here (a conflict: this one counts)."""
    from . import tenant
    tenant.require("git")
    message = (message or "").strip()[:1000]
    if not message:
        raise ApiError("Say what this commit is.")
    async with _lock(pid):
        x = _need(pid)
        async with _hub(pid) as hub:
            local, notes, head, root, remote = await _state(user, pid, hub, x)
            shas = {p: blob_sha(d) for p, d in local.items()}
            rows = {r["path"]: r for r in changes(x["base"], shas, remote, _skip(x, notes))}
            take = [p for p in dict.fromkeys(paths) if p in rows and rows[p]["state"] in ("commit", "conflict")]
            if not take:
                raise ApiError("Pick at least one item that changed here.")
            full = lambda p: f"{x['folder']}/{p}" if x["folder"] else p      # noqa: E731
            for p in take:
                if p in local and (hit := await asyncio.to_thread(localgit.secret_in, local[p])) and not localgit.allowed(pid, p, shas[p]):
                    raise ApiError(f"{df.split(p)[1]} looks like it holds {hit[0]} (line {hit[1]}): what's pushed can't be taken back. Take it out (a connection or a secret variable keeps it), or leave the item out of the commit. If it isn't one, say so on the History page.")
            put = {full(p): local[p] for p in take if p in local}
            if shas["workspace.json"] != remote.get("workspace.json"):
                put[full("workspace.json")] = local["workspace.json"]
            if head is None and not x["folder"]:
                put["README.md"] = b"# Items of a Poldrix workspace\n"
            c = await hub.push(head, message, localgit.person(user), put, [full(p) for p in take if p not in local and p in remote])
            for p in take:                                       # (a file's blob is its content's: what the commit holds)
                remote.pop(p, None)
                if p in local:
                    remote[p] = shas[p]
        _agree(pid, x["base"], take, shas, remote, c)
        return {"commit": c, "items": len(take), "url": x["web_commit"] + c if x["web_commit"] else ""}


async def update(user, pid: str, ws_name: str, paths: list[str]) -> list[dict]:
    """Bring the picked items in from the branch (a conflict: the repository's counts)."""
    from . import tenant
    tenant.require("git")
    async with _lock(pid):
        x = _need(pid)
        async with _hub(pid) as hub:
            local, notes, head, _, remote = await _state(user, pid, hub, x)
            rows = {r["path"]: r for r in changes(x["base"], {p: blob_sha(d) for p, d in local.items()}, remote, _skip(x, notes))}
            take = [p for p in dict.fromkeys(paths) if p in rows and rows[p]["state"] in ("update", "conflict")]
            if not take:
                raise ApiError("Pick at least one item that changed in the repository.")
            if len(take) > MAX_DOWNLOAD:
                raise ApiError(f"At most {MAX_DOWNLOAD} items at once.")
            got = {}
            if sum(hub.sizes.get(remote[p], 0) for p in take if p in remote) > df.MAX_TOTAL:
                raise ApiError("These items are too large together (40 MB): update fewer at once.")
            for p in take:
                if p in remote:
                    got[p] = await hub.blob(remote[p])
                    try:
                        got[p].decode("utf-8")
                    except UnicodeDecodeError:
                        raise ApiError(f"{p} isn't text.") from None
        log = await df.apply(user, pid, ws_name, _in(x, got), [p for p in take if p not in remote])
        good = {r["path"] for r in log if r["ok"]}
        now = {p: blob_sha(d) for p, d in _out(x, (await df.export(user, pid))[0]).items()}
        _agree(pid, x["base"], [p for p in take if p in good], now, remote, head)
        return log


async def agree_where_same(user, pid: str) -> int:
    """After linking to what already holds these items: note the ones that are the same on both sides."""
    async with _lock(pid):
        x = _need(pid)
        async with _hub(pid) as hub:
            local, _, head, _, remote = await _state(user, pid, hub, x)
        shas = {p: blob_sha(d) for p, d in local.items()}
        same = [p for p in shas if remote.get(p) == shas[p] and df.split(p)[0] and x["base"].get(p) != {"l": shas[p], "r": shas[p]}]
        if same:
            _agree(pid, x["base"], same, shas, remote, head)
        return len(same)


async def history(pid: str, n: int = 15) -> list[dict]:
    x = _need(pid)
    async with _hub(pid) as hub:
        if await hub.head() is None:
            return []
        out = (await hub.call("log", "-z", "--format=%H%x1f%an%x1f%at%x1f%s", f"-n{int(n)}", hub.ref, *(["--", x["folder"]] if x["folder"] else []))).decode(errors="replace")
    return [{"sha": f[0], "who": f[1], "at": float(f[2]), "message": f[3][:200], "url": x["web_commit"] + f[0] if x["web_commit"] else ""} for c in out.split("\0") if len(f := c.split("\x1f")) == 4]

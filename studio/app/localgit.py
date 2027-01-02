"""The history of a workspace's items: a git repository per workspace in Studio's own storage, with nothing to set up.

Every change somebody makes is committed by itself, shortly after it (what comes close together becomes one commit, with the
people's names). A version is such a commit with a name somebody gave it. Items are text as in definitions.py, so data,
connections' secrets and notebook outputs aren't in it. Restoring makes the items what they were and is a new commit itself.

A text that looks like it holds a password, key or token isn't kept until somebody says it's fine: history can't be unsaid.
What's deleted for good (recycle bin) is taken out of the history as well; a workspace's history goes with it."""
import asyncio
import collections
import json
import logging
import re
import time

from . import config, db, definitions as df, gitcmd as gc, nbstore, services as svc
from .gitcmd import GitError
from .services import ApiError, Forbidden

log = logging.getLogger("studio.localgit")
QUIET, WAIT, GAP = 60, 300, 120                     # seconds after the last change, after the first, between commits
MAIN = "refs/heads/main"
SCHEMA = """
create table if not exists git_held (project_id text, path text, blob text, what text, line integer, at real, allowed_by text default '', primary key (project_id, path));
create table if not exists git_allowed (project_id text, path text, blob text, by text, primary key (project_id, path, blob));
create table if not exists git_dirty (project_id text, sub text, who text, at real, primary key (project_id, sub));
create table if not exists git_words (project_id text, sha text, words text, primary key (project_id, sha));
create table if not exists git_purge (project_id text, path text, at real, primary key (project_id, path));
"""
_dirty: dict[str, dict] = {}
_done_at: dict[str, float] = {}
_locks: dict[str, asyncio.Lock] = {}


def init():
    gc.recover()
    with db.conn() as c:
        c.executescript(SCHEMA)
    _column()
    db.x("insert or ignore into git_allowed select project_id, path, blob, allowed_by from git_held where allowed_by<>''")
    db.x("delete from git_held where allowed_by<>''")
    for r in db.q("select * from git_dirty order by at"):    # (changed just before Studio stopped)
        _mark(r["project_id"], r["who"], r["sub"], r["at"])


def _column():
    if "kept" not in {r["name"] for r in db.q("pragma table_info(git_held)")}:
        db.x("alter table git_held add column kept integer default 0")


def lock(pid: str) -> asyncio.Lock:
    return _locks.setdefault(pid, asyncio.Lock())


def forget_workspace(pid: str):
    gc.remove(pid)
    gc.remove(f"ext/{pid}")
    for t in ("git_held", "git_purge", "git_allowed", "git_dirty", "git_words"):
        db.x(f"delete from {t} where project_id=?", pid)
    _dirty.pop(pid, None)


def email(sub: str) -> str:
    """(not the person's own: that stays private)"""
    return f"{re.sub(r'[^A-Za-z0-9-]', '', sub or '')[:60] or 'studio'}@users.noreply.{config.DOMAIN}"


def person(user) -> tuple[str, str]:
    return ((getattr(user, "name", "") or user.username or "").split("@")[0].strip()[:80] or "Studio", email(user.sub))


# ── what must not be kept ─────────────────────────────────────────────────
SECRETS = [("a private key", re.compile(r"-----BEGIN (?:[A-Z]+ )*PRIVATE KEY-----")), ("an access key (AWS)", re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
           ("a GitHub token", re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{30,})")), ("a GitLab token", re.compile(r"\bglpat-[A-Za-z0-9_-]{20,}")),
           ("a Slack token", re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{10,}")), ("a Poldrix token", re.compile(r"\bpoldrix_(?:pat|evt)_[A-Za-z0-9_-]{16,}")),
           ("an API key", re.compile(r"\b(?:sk-ant-|sk-proj-|sk_live_|rk_live_)[A-Za-z0-9_-]{16,}|\bAIza[0-9A-Za-z_-]{35}\b")), ("a signed token", re.compile(r"(?<![A-Za-z0-9_-])(?:[A-Za-z0-9_]*-){0,8}?eyJ[A-Za-z0-9_-]{15,}\.eyJ[A-Za-z0-9_-]{15,}\.[A-Za-z0-9_-]{20,}")),
           ("a storage account key", re.compile(r"AccountKey=[A-Za-z0-9+/=]{40,}")), ("a password in an address", re.compile(r"[a-z][a-z0-9+.-]{2,20}://[^\s:/@\"'{}$<]+:[^\s@/\"'{}$<*]{4,}@[\w.-]+")),
           ("a password", re.compile(r"(?i)\b(?:password|passwd|pwd|secret|api_?key|access_?token|client_?secret)\b[\"']?\s*[:=]\s*\\?[\"'](?![\"'{$<*.\\]|.{0,40}(?:\{\{|secret\(|example|changeme|your[_ -]))([^\s\"'\\]{8,})\\?[\"']"))]


def secret_in(data: bytes) -> tuple[str, int] | None:
    """(what it looks like, the line) of a secret in a text."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return None
    for i, line in enumerate(text.splitlines(), 1):
        for what, p in SECRETS:
            if p.search(line[:20_000]):
                return what, i
    return None


def held(pid: str) -> list[dict]:
    out = []
    for r in db.q("select * from git_held where project_id=? order by path", pid):
        top, name = df.split(r["path"])
        out.append({**r, "name": name or r["path"], "label": df.KINDS[top][1] if top else ""})
    return out


def allow(pid: str, path: str, user):
    """It's fine to keep this text (as it is now; another one is looked at again)."""
    db.x("insert or ignore into git_allowed select project_id, path, blob, ? from git_held where project_id=? and path=?", user.username, pid, path)
    db.x("delete from git_held where project_id=? and path=? and kept=1", pid, path)
    touched(pid, user.username, user.sub, now=0)


def allowed(pid: str, path: str, sha: str) -> bool:
    """Did somebody say this very text is fine?"""
    return bool(db.q("select 1 from git_allowed where project_id=? and path=? and blob=?", pid, path, sha))


def blob_sha(data: bytes) -> str:
    import hashlib
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()          # noqa: S324 — git's own name for it


# ── committing ────────────────────────────────────────────────────────────
def touched(pid: str, who: str, sub: str, now: float | None = None):
    """Somebody changed something in a workspace (audit.py)."""
    if not pid:
        return
    t = time.time() if now is None else now
    db.x("insert or replace into git_dirty values (?,?,?,?)", pid, sub or "", who or "", time.time())
    _mark(pid, who, sub, t, now is not None)


def _mark(pid: str, who: str, sub: str, t: float, early: bool = False):
    d = _dirty.setdefault(pid, {"first": t, "last": t, "people": collections.OrderedDict()})
    d["last"] = t
    if early:
        d["first"] = min(d["first"], t)
    from . import observatory
    try:
        name = observatory.full_name(sub)                    # (as people know them; else their sign-in name)
    except Exception:                                        # noqa: BLE001
        name = ""
    d["people"][sub] = ((name or who or "").split("@")[0].strip()[:80] or "Studio", email(sub))


def ready(d: dict, now: float, done_at: float) -> bool:
    return now - done_at >= GAP and (now - d["last"] >= QUIET or now - d["first"] >= WAIT)


async def head(repo: str) -> str | None:
    """The last commit; None only when there is none yet (a failure isn't that: a new history would take its place)."""
    import os
    sha = (await gc.git(repo, "rev-parse", "--verify", "-q", MAIN, ok=(0, 1))).decode().strip()
    if not sha and os.path.exists(os.path.join(repo, MAIN)):
        raise GitError("the history is damaged")
    return sha or None


async def _items(pid: str) -> tuple[dict[str, bytes], set[str]]:
    """(the workspace's items as text, the paths that couldn't be told)."""
    files, notes = await df.export(await svc._ops(), pid)
    return files, df.left_out(notes)


def _named(names, most: int = 3) -> str:
    names = sorted(names)
    return ", ".join(names[:most]) + (f" and {len(names) - most} more" if len(names) > most else "")


def _by_table(what: str, old, new) -> str:
    """How a section kept by table differs: "Quality checks added to a, b; removed from c"."""
    a, b = (x if isinstance(x, dict) else dict.fromkeys(x or [], True) for x in (old, new))
    parts = [f"{word} {_named(k.partition('.')[2] or k for k in ks)}" for word, ks in
             (("added to", [k for k in b if k not in a]), ("removed from", [k for k in a if k not in b]), ("changed for", [k for k in b if k in a and a[k] != b[k]])) if ks]
    return f"{what} {'; '.join(parts)}" if parts else ""


def _come_and_gone(what: str, old, new, changed=()) -> list[str]:
    """What came and went by name: ["column a added", "columns b, c removed"]."""
    a, b = list(old or []), list(new or [])
    return [f"{what}{'s' if len(ks) > 1 else ''} {_named(ks)} {word}" for word, ks in
            (("added", [k for k in b if k not in a]), ("removed", [k for k in a if k not in b]), ("changed", list(changed))) if ks]


def what_changed(path: str, old: bytes, new: bytes) -> str:
    """What a change to an item's text comes down to, in words, from its two texts ("" when that isn't told: its kind, or
    a text that doesn't read). Names only, never a value: this goes into the history's messages."""
    top, _ = df.split(path)
    try:
        if top == "tables":
            a, b = (df.ddl_columns(x.decode()) for x in (old, new))
            rows = _come_and_gone("column", a, b, [c for c in b if c in a and a[c] != b[c]])
        elif top == "lakehouses":
            a, b = json.loads(old), json.loads(new)
            rows = [_by_table(what, a.get(k), b.get(k)) for what, k in
                    (("row and column rules", "security"), ("quality checks", "quality"), ("descriptions", "descriptions"))]
            for what, k in (("schema", "schemas"), ("table shortcut", "table_shortcuts"), ("files shortcut", "files_shortcuts")):
                rows += _come_and_gone(what, a.get(k), b.get(k))
        elif top == "pipelines":
            a, b = json.loads(old), json.loads(new)
            x, y = ({str(st.get("name") or f"{st.get('kind')} {i}"): st for i, st in enumerate(d.get("steps") or [], 1)} for d in (a, b))
            rows = _come_and_gone("step", x, y, [k for k in y if k in x and x[k] != y[k]])
            rows += [f"{word} changed" for k, word in (("schedules", "schedule"), ("parameters", "parameters"), ("parallel", "steps at once")) if a.get(k) != b.get(k)]
        else:
            return ""
        return _cap("; ".join(r for r in rows if r))
    except (ValueError, AttributeError, TypeError, KeyError, IndexError):            # (not as Studio writes it)
        return ""


def _cap(text: str) -> str:
    return text[:1].upper() + text[1:]


def message_of(put, gone, before, said: dict[str, str] | None = None) -> str:
    """A commit's message. said: what changed in words, by path (what_changed): "<what> (lakehouse sales)"."""
    names = []
    for word, paths in (("Add", [p for p in put if p not in before]), ("Change", [p for p in put if p in before]), ("Delete", list(gone))):
        for p in sorted(paths):
            top, name = df.split(p)
            if word == "Change" and top and (said or {}).get(p):
                names.append(f"{said[p]} ({df.KINDS[top][1].lower()} {name})")
            else:
                names.append(f"{word} {df.KINDS[top][1].lower()} {name}" if top else f"{word} {p}")
    names = [n for n in names if not n.endswith(" workspace.json")] or ["Change the workspace's lakehouses or eventstreams"]
    return (names[0] if len(names) == 1 else f"{names[0]} and {len(names) - 1} more") + ("\n\n" + "\n".join(f"- {n}" for n in names[:200]) if len(names) > 1 else "")


async def _said(repo: str, put: dict, before: dict) -> dict[str, str]:
    out = {}
    for p in [p for p in sorted(put) if p in before and df.split(p)[0] in ("lakehouses", "pipelines", "tables")][:50]:
        try:
            if text := what_changed(p, await gc.git(repo, "cat-file", "blob", before[p][0]), put[p]):
                out[p] = " ".join(text.split())[:200]
        except GitError:                                     # (the message says less, the commit is made)
            continue
    return out


async def snapshot(pid: str, people: list[tuple[str, str]] = (), message: str = "", always: bool = False) -> str | None:
    """Commit what the workspace's items are now; the commit, or None when nothing changed (always: one without changes then).
    (The caller holds the lock.)"""
    files, unknown = await _items(pid)                       # (first: a workspace that's gone gets no repository)
    repo = await gc.make(pid)
    was = await head(repo)
    before = await gc.tree(repo, was) if was else {}
    put, gone = {}, []
    for p, d in files.items():
        sha = blob_sha(d)
        if p in before and before[p][0] == sha:
            db.x("delete from git_held where project_id=? and path=? and not (kept=1 and blob=?)", pid, p, sha)
            continue
        hit = await asyncio.to_thread(secret_in, d)
        if hit:
            if not allowed(pid, p, sha):
                db.x("insert or replace into git_held (project_id, path, blob, what, line, at) values (?,?,?,?,?,?)", pid, p, sha, hit[0], hit[1], time.time())
                continue
        db.x("delete from git_held where project_id=? and path=?", pid, p)
        put[p] = d
    for p in before:
        if p not in files and p not in unknown:
            gone.append(p)
    for r in db.q("select path from git_held where project_id=?", pid):
        if r["path"] not in files:
            db.x("delete from git_held where project_id=? and path=?", pid, r["path"])
    if not put and not gone and not always:
        return None
    people = list(people) or [gc.ROBOT]
    text = message or (message_of(put, gone, before, await _said(repo, put, before)) if was else "Start of this workspace's history")
    if len(people) > 1:
        text += "\n" + "".join(f"\nCo-authored-by: {gc.ident(*p)}" for p in people[:-1])
    made = await gc.commit(repo, MAIN, was, text, people[-1], put, gone)
    if int(await gc.git(repo, "rev-list", "--count", MAIN)) % 100 == 0:      # (tidied now and then: it isn't done by itself)
        await gc.git(repo, "gc", "-q", timeout=300)
    return made


async def settle(pid: str, user=None, message: str = "") -> str | None:
    """Commit now what changed (a page asks, or a version is saved); who changed it is who did since the last commit."""
    async with lock(pid):
        d, t = _dirty.pop(pid, None), time.time()
        try:
            made = await snapshot(pid, list(d["people"].values()) if d else ([person(user)] if user and message else []), message)
            db.x("delete from git_dirty where project_id=? and at<=?", pid, t)
            return made
        except GitError as e:
            if d:
                _dirty.setdefault(pid, d)
            raise ApiError(f"The history isn't available: {str(e)[:200]}") from None
        except BaseException:
            if d:
                _dirty.setdefault(pid, d)
            raise
        finally:
            _done_at[pid] = time.time()


async def tick(now: float | None = None):
    from . import recycle
    now, gone = now or time.time(), recycle.workspaces()
    due = {p for p, d in _dirty.items() if ready(d, now, _done_at.get(p, 0))}
    there = {w["project-id"] for w in await svc.workspaces(await svc._ops())} if due else set()
    for pid, d in list(_dirty.items()):
        if pid in gone:
            _dirty.pop(pid, None)
            db.x("delete from git_dirty where project_id=?", pid)
        elif pid in due and pid not in there:
            forget_workspace(pid)                            # (deleted for good a moment ago: that was the change)
        elif ready(d, now, _done_at.get(pid, 0)):
            try:
                await asyncio.wait_for(settle(pid), 600)
            except Exception as e:                           # noqa: BLE001 — tried again at the next change, or later
                log.warning("history of %s: %s", pid, e)
                d["tries"] = d.get("tries", 0) + 1
                if d["tries"] > 5:
                    _dirty.pop(pid, None)
                else:
                    d["last"] = d["first"] = now
    for r in db.q("select * from git_purge where at<=? order by at limit 5", time.time()):
        try:
            async with lock(r["project_id"]):
                await _purge(r["project_id"], r["path"])
            db.x("delete from git_purge where project_id=? and path=?", r["project_id"], r["path"])
        except Exception as e:                               # noqa: BLE001
            log.warning("taking %s out of the history of %s: %s", r["path"], r["project_id"], e)
            db.x("update git_purge set at=? where project_id=? and path=?", time.time() + 300, r["project_id"], r["path"])


async def loop():
    while True:
        await asyncio.sleep(10)
        try:
            await tick()
        except Exception as e:                               # noqa: BLE001
            log.warning("history: %s", e)


# ── looking back ──────────────────────────────────────────────────────────
FORMAT = "--format=%H%x1f%an%x1f%at%x1f%s%x1f%(trailers:key=Co-authored-by,valueonly,separator=%x2C)%x1f%ae"
SHA = re.compile(r"^[0-9a-f]{7,40}$")


async def _repo(pid: str) -> str:
    repo = await gc.make(pid)
    if await head(repo) is None:
        raise ApiError("Nothing has been kept yet.")
    return repo


async def resolve(pid: str, sha: str) -> tuple[str, str]:
    """(the repository, the full id) of a commit of this workspace's history."""
    if not SHA.match(sha or ""):
        raise ApiError("Not a commit.")
    repo = await _repo(pid)
    try:
        full = (await gc.git(repo, "rev-parse", "--verify", "-q", sha + "^{commit}")).decode().strip()
        await gc.git(repo, "merge-base", "--is-ancestor", full, MAIN)
    except GitError:
        raise ApiError("That commit isn't in this workspace's history.") from None
    return repo, full


async def versions(pid: str) -> list[dict]:
    repo = await gc.make(pid)
    out = (await gc.git(repo, "for-each-ref", "--sort=-version:refname", "--format=%(refname:short)%1F%(*objectname)%1F%(taggername)%1F%(taggerdate:unix)%1F%(contents:subject)%1E", "refs/tags")).decode(errors="replace")
    rows = [x.strip("\n").split("\x1f") for x in out.split("\x1e") if x.strip("\n")]
    return [{"tag": r[0], "sha": r[1], "who": r[2], "at": float(r[3] or 0), "name": r[4]} for r in rows if len(r) == 5 and r[1]]


async def commits(pid: str, path: str = "", n: int = 50, skip: int = 0, ids: bool = False) -> list[dict]:
    """The newest commits (of one item: that changed it): {sha, who, at, subject, people, version}; ids: with "subs", who and
    people as their ids."""
    repo = await gc.make(pid)
    if await head(repo) is None:
        return []
    named = {v["sha"]: v["name"] for v in await versions(pid)}
    out = (await gc.git(repo, "log", "-z", FORMAT, f"-n{int(n)}", f"--skip={int(skip)}", MAIN, *(["--", path] if path else []))).decode(errors="replace")
    return _rows(out, named, ids)


async def every(pid: str) -> list[dict]:
    """Every commit as commits(…, ids=True) has it, with "files": the paths it touched (to search them)."""
    repo = await gc.make(pid)
    if await head(repo) is None:
        return []
    named = {v["sha"]: v["name"] for v in await versions(pid)}
    out = (await gc.git(repo, "log", "-z", "--name-only", FORMAT.replace("=", "=%x1e", 1), MAIN)).decode(errors="replace")
    rows = []
    for x in out.split("\x1e")[1:]:
        said, *files = x.split("\0")
        rows += [{**r, "files": [f for f in (f.strip("\n") for f in files) if f]} for r in _rows(said, named, True)]
    return rows


async def one(pid: str, sha: str, ids: bool = False) -> dict:
    repo, full = await resolve(pid, sha)
    named = {v["sha"]: v["name"] for v in await versions(pid)}
    return _rows((await gc.git(repo, "log", "-z", FORMAT, "-n1", full)).decode(errors="replace"), named, ids)[0]


_ABOUT = re.compile(r"^(.+) \(((?:lakehouse|pipeline|table) [^()]+)\)$")


def _rows(out: str, named: dict, ids: bool = False) -> list[dict]:
    rows = []
    for x in out.split("\0"):
        f = x.split("\x1f")
        if len(f) == 6:
            rows.append({"sha": f[0], "who": f[1], "at": float(f[2]), "subject": f[3], "people": [p.split("<")[0].strip() for p in f[4].split(",") if p.strip()], "version": named.get(f[0], "")})
            if ids:                                          # (who, as email() wrote them down: their sign-in's id)
                rows[-1]["subs"] = ["" if m == gc.ROBOT[1] else m.partition("@")[0] for m in [f[5], *(p.partition("<")[2].strip(" >") for p in f[4].split(",") if p.strip())]]
            m = _ABOUT.match(f[3])                           # (message_of: what changed, and in what)
            rows[-1]["title"], rows[-1]["about"] = (m[1], _cap(m[2])) if m else (f[3], "")
    return rows


async def changed(pid: str, sha: str) -> list[dict]:
    """What a commit changed: [{path, name, label, how}]."""
    repo, full = await resolve(pid, sha)
    out = (await gc.git(repo, "diff-tree", "-r", "-z", "--root", "--no-commit-id", "--name-status", "--no-renames", full)).decode(errors="replace").split("\0")
    rows = []
    for how, p in zip(out[::2], out[1::2]):
        top, name = df.split(p)
        rows.append({"path": p, "name": name or p, "label": df.KINDS[top][1] if top else "", "how": {"A": "added", "D": "deleted"}.get(how, "changed")})
    return rows


async def read(pid: str, sha: str, path: str, hide: bool = False) -> bytes | None:
    """An item as it was in a commit (None: it wasn't there). hide: as a viewer or reader reads it (definitions.for_viewer)."""
    repo, full = await resolve(pid, sha)
    t = await gc.tree(repo, full)
    if path not in t:
        return None
    if t[path][1] > df.MAX_FILE * 4:
        raise ApiError("It's too large to show.")
    data = await gc.git(repo, "cat-file", "blob", t[path][0])
    return df.for_viewer(path, data) if hide else data


async def diff(pid: str, sha: str, path: str, to: str = "before", hide: bool = False) -> list[tuple[str, str]]:
    """Lines: what a commit did to an item, or (to="now") what it would take to make it so again. hide: as read()."""
    repo, full = await resolve(pid, sha)
    if to == "now":
        files, _ = await _items(pid)
        now = files.get(path)
        return df.diff(await read(pid, full, path, hide), df.for_viewer(path, now) if hide else now)
    try:
        parent = (await gc.git(repo, "rev-parse", "--verify", "-q", full + "^")).decode().strip()
    except GitError:
        parent = ""
    return df.diff(await read(pid, full, path, hide), await read(pid, parent, path, hide) if parent else None)


async def since(pid: str, sha: str) -> list[dict]:
    """How the workspace's items differ from what they were: [{path, name, label, how}], how: what restoring does."""
    repo, full = await resolve(pid, sha)
    then = await gc.tree(repo, full)
    files, unknown = await _items(pid)
    rows = []
    for p in sorted(set(then) | set(files)):
        top, name = df.split(p)
        if not top or p in unknown:
            continue
        now = blob_sha(files[p]) if p in files else None
        was = then[p][0] if p in then else None
        if now != was:
            rows.append({"path": p, "name": name, "label": df.KINDS[top][1], "how": "add" if now is None else "delete" if was is None else "change back"})
    return rows


async def save_version(user, pid: str, name: str) -> dict:
    """Give what the workspace is now a name."""
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("You're a viewer in this workspace; ask an admin or contributor.")
    name = " ".join((name or "").split())[:200]
    if not name:
        raise ApiError("Give the version a name.")
    await settle(pid, user)
    async with lock(pid):
        repo = await _repo(pid)
        full = await head(repo)
        n = max([int(m[1]) for v in await versions(pid) if (m := re.fullmatch(r"v(\d+)", v["tag"]))] or [0]) + 1
        who = person(user)
        await gc.git(repo, "tag", "-a", "--cleanup=verbatim", "-F", "-", f"v{n}", full, data=name.encode(), env={"GIT_COMMITTER_NAME": who[0], "GIT_COMMITTER_EMAIL": who[1]})
    return {"tag": f"v{n}", "sha": full, "name": name}


async def restore(user, pid: str, ws_name: str, sha: str, paths: list[str] | None = None) -> list[dict]:
    """Make the items (all that differ, or the ones given) what they were in a commit; what came of each."""
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("You're a viewer in this workspace; ask an admin or contributor.")
    await settle(pid, user)                                  # (what's there now is kept first)
    rows = {r["path"]: r for r in await since(pid, sha)}
    take = [p for p in dict.fromkeys(paths) if p in rows] if paths is not None else list(rows)
    if not take:
        raise ApiError("Nothing to restore: it's as it was.")
    unkept = {h["path"]: h for h in held(pid) if not h["kept"]}
    if lost := [p for p in take if p in unkept]:
        h = unkept[lost[0]]
        raise ApiError(f"{h['name']} as it is now isn't in the history (it looks like it holds {h['what']}), so restoring would lose it. Say it's fine on the History page, or change it, first.")
    put = {p: d for p in take if rows[p]["how"] != "delete" and (d := await read(pid, sha, p)) is not None}
    out = await df.apply(user, pid, ws_name, put, [p for p in take if rows[p]["how"] == "delete"])
    then = await one(pid, sha)
    what = df.split(take[0])[1] if len(take) == 1 else f"{len(take)} items"
    touched(pid, user.username, user.sub)
    await settle(pid, user, f"Restore {what} as of {sha[:8]}" + (f" ({then['version']})" if then["version"] else ""))
    return out


# ── for good ──────────────────────────────────────────────────────────────
TOP = {"notebook": "notebooks", "file": "files", "pipeline": "pipelines", "alert": "pipelines", "mirror": "pipelines", "query": "queries", "library": "libraries", "semantic": "semantic_models", "agent": "agents",
       "report": "reports", "function": "functions", "scorecard": "scorecards"}


def path_of(kind: str, name: str) -> str:
    """An item's path in the history ("": it isn't kept)."""
    top = TOP.get(kind)
    if not top or not name:
        return ""
    name = name.removesuffix(".ipynb") if top == "notebooks" else name
    return f"{top}/{df.safe(name)}{df.EXT.get(top, '')}"


def purged(pid: str, kind: str, name: str):
    """An item was deleted for good: it's taken out of the history (soon)."""
    p = path_of(kind, name)
    for x in [p] + ([f"models/{df.safe(name)}.json"] if p and kind == "semantic" else []):          # (and as it was kept before Ossie)
        db.x("insert or replace into git_purge values (?,?,?)", pid, x, time.time())


async def _purge(pid: str, path: str) -> int:
    """Rewrite the history without an item (and without the names it had before: the same text elsewhere). One that's there
    again under this name keeps its history. (The caller holds the lock.)"""
    import os
    repo = gc.path(pid)
    if not os.path.isdir(os.path.join(repo, "objects")) or await head(repo) is None:
        return 0
    live = set((await _items(pid))[0])
    if path in live:
        return 0
    n = await _rewrite(repo, path, live)
    db.x("delete from git_words where project_id=?", pid)    # (what historywords.py kept of it goes as well)
    return n


async def _texts(repo: str) -> dict[str, set[str]]:
    """{path: the blobs it ever had}, over all commits."""
    raw = (await gc.git(repo, "log", "--all", "--format=", "--raw", "-z", "--no-abbrev", "--no-renames", "--root")).decode(errors="replace").split("\0")
    blobs: dict[str, set[str]] = {}
    for meta, p in zip(raw[::2], raw[1::2]):
        f = meta.strip().split(" ")
        if len(f) == 5:
            blobs.setdefault(p, set()).update(x for x in f[2:4] if set(x) != {"0"})
    return blobs


async def _rewrite(repo: str, path: str, live: set[str]) -> int:
    """Take an item (and the names it had before that aren't there now) out of every commit; the number of names."""
    blobs = await _texts(repo)
    if path not in blobs:
        return 0
    was, out, todo = await _renames(repo), {path}, [path]
    while todo:
        for p in was.get(todo.pop(), ()):
            if p not in out and p not in live:
                out.add(p)
                todo.append(p)
    stream = await gc.git(repo, "fast-export", "--all", "--no-data", "--show-original-ids", "--signed-tags=strip", timeout=300)
    await gc.git(repo, "fast-import", "--quiet", "--force", "--date-format=raw", data=without(stream, out), timeout=300)
    await gc.git(repo, "gc", "--prune=now", "-q", timeout=300)
    return len(out)


async def _renames(repo: str) -> dict[str, set[str]]:
    """{path: the names it had just before}: gone in a commit that added the same text under another name. (The same text
    alone isn't enough: new notebooks are all alike.)"""
    raw = (await gc.git(repo, "log", "--all", "--raw", "--no-renames", "--no-abbrev", "-z", "--format=%x01", timeout=120)).decode(errors="surrogateescape")
    was = collections.defaultdict(set)
    for part in raw.split("\x01"):
        f, added, gone = part.strip("\0\n").split("\0"), collections.defaultdict(list), collections.defaultdict(list)
        for meta, p in zip(f[::2], f[1::2]):
            m = meta.strip().split(" ")
            if len(m) == 5 and m[4] in "AD":
                (added[m[3]] if m[4] == "A" else gone[m[2]]).append(p)
        for blob, ps in added.items():
            for top in {p.split("/")[0] for p in ps}:
                a, g = [p for p in ps if p.startswith(top + "/")], [p for p in gone.get(blob, ()) if p.startswith(top + "/")]
                if len(a) == 1 and len(g) == 1:
                    was[a[0]].add(g[0])
    return was


def without(stream: bytes, paths: set[str]) -> bytes:
    """A fast-export stream without these files."""
    out, i, drop = [], 0, {p.encode() for p in paths}

    def name(b: bytes) -> bytes:
        return re.sub(rb"\\(.)", rb"\1", b[1:-1]) if b.startswith(b'"') else b
    while i < len(stream):
        j = stream.find(b"\n", i)
        j = len(stream) if j < 0 else j + 1
        line = stream[i:j]
        if line.startswith(b"data "):                       # (a message: never looked into)
            n = int(line[5:])
            out.append(stream[i:j + n])
            i = j + n
            continue
        i = j
        if line.startswith(b"original-oid "):
            continue
        if line.startswith(b"M "):
            if name(line.rstrip(b"\n").split(b" ", 3)[3]) in drop:
                continue
        elif line.startswith(b"D ") and name(line.rstrip(b"\n")[2:]) in drop:
            continue
        out.append(line)
    return b"".join(out)


# ── taking things out, by a workspace admin ───────────────────────────────
MIN_SEARCH, CHUNK = 4, 16 * 1024 * 1024


def clean(text: str) -> str:
    """(a page sends its line ends as CR LF)"""
    return (text or "").replace("\r\n", "\n").replace("\r", "\n").strip()


def _needles(text: str) -> list[re.Pattern]:
    """A text as it may be written in an item: in JSON quotes and line ends are written otherwise, in a notebook every line is
    a text of its own."""
    import json
    forms = [str, lambda s: json.dumps(s, ensure_ascii=False)[1:-1], lambda s: json.dumps(s)[1:-1]]
    end = rb'(?:\r?\n|(?:\\r)?\\n(?:",\s*")?)'
    return [re.compile(p) for p in {end.join(re.escape(f(x).encode()) for x in text.split("\n")) for f in forms}]


def check_reason(reason: str, text: str = "") -> str:
    """Why it's done: it stays visible, so it can't hold what is removed."""
    r, text = " ".join((reason or "").split()), " ".join((text or "").split())
    if not 3 <= len(r) <= 300:
        raise ApiError("Say why (3 to 300 characters): it's kept in the audit log.")
    if secret_in(r.encode()) or (len(text) >= MIN_SEARCH and text.lower() in r.lower()):
        raise ApiError("The reason stays visible: leave the secret itself out of it.")
    return r


async def search(pid: str, text: str) -> dict:
    """Where a text ever was in the history, and is now: {"items": [{path, name, label, commits, last, now}], "messages": n}.
    (Nothing of it is kept.)"""
    from . import nbstore as nb
    text = clean(text)
    if len(text) < MIN_SEARCH or len(text) > 10_000:
        raise ApiError(f"Search for at least {MIN_SEARCH} characters.")
    find = _needles(text)
    has = lambda d: any(n.search(d) for n in find)                                # noqa: E731
    repo, found, messages = gc.path(pid), {}, 0
    async with lock(pid):
        if await gc.exists(pid) and await head(repo):
            blobs = await _texts(repo)
            of = collections.defaultdict(set)
            for p, bs in blobs.items():
                for b in bs:
                    of[b].add(p)
            sizes = dict(x.split() for x in (await gc.git(repo, "cat-file", "--batch-check=%(objectname) %(objectsize)", data="\n".join(of).encode() + b"\n")).decode().splitlines() if " missing" not in x)
            todo, hits = list(of), []
            while todo:
                part, n = [], 0
                while todo and (not part or n + int(sizes.get(todo[-1], 0)) < CHUNK):
                    n += int(sizes.get(todo[-1], 0))
                    part.append(todo.pop())
                out, i = await gc.git(repo, "cat-file", "--batch", data="\n".join(part).encode() + b"\n", timeout=120), 0
                while i < len(out):
                    j = out.index(b"\n", i)
                    h = out[i:j].split()
                    if len(h) != 3:
                        i = j + 1
                        continue
                    size = int(h[2])
                    if has(out[j + 1:j + 1 + size]):
                        hits.append(h[0].decode())
                    i = j + 2 + size
            for b in hits:
                for p in of[b]:
                    cs = (await gc.git(repo, "log", "--all", "--format=%H", f"--find-object={b}", "--", p)).decode().split()
                    found.setdefault(p, []).extend(c for c in cs if c not in found.get(p, []))
            messages = sum(has(m) for m in (await gc.git(repo, "log", "--all", "-z", "--format=%B")).split(b"\0")) + sum(has(v["name"].encode()) for v in await versions(pid))
    files, _ = await _items(pid)
    now = {p for p, d in files.items() if has(d)}
    for f in await nb.list_files(pid):                       # (notebooks with their outputs)
        if f["name"].endswith(".ipynb"):
            p = path_of("notebook", f["name"])
            if p not in now:
                try:
                    if has((await nb.read(pid, f["name"]))[0]):
                        now.add(p)
                except FileNotFoundError:
                    pass
    rows = []
    for p in sorted(set(found) | now):
        top, name = df.split(p)
        rows.append({"path": p, "name": name or p, "label": df.KINDS[top][1] if top else "", "commits": len(found.get(p, [])), "shas": found.get(p, [])[:20], "now": p in now, "there": p in files})
    return {"items": rows, "messages": messages}


async def ever(pid: str) -> list[dict]:
    """Every item that's in the history: [{path, name, label, there}]."""
    repo = gc.path(pid)
    if not await gc.exists(pid) or await head(repo) is None:
        return []
    files, _ = await _items(pid)
    rows = [{"path": p, "name": df.split(p)[1], "label": df.KINDS[df.split(p)[0]][1], "there": p in files} for p in await _texts(repo) if df.split(p)[0]]
    return sorted(rows, key=lambda r: (not r["there"], r["label"], r["name"].lower()))


async def count(pid: str, path: str = "") -> int:
    """How many commits (that changed an item)."""
    try:
        return int(await gc.git(gc.path(pid), "rev-list", "--count", "--all", *(["--", path] if path else [])))
    except GitError:
        return 0


async def flagged(pid: str) -> list[dict]:
    """Items that look like they hold a secret now."""
    out = []
    for p, d in (await _items(pid))[0].items():
        if hit := secret_in(d):
            top, name = df.split(p)
            out.append({"path": p, "name": name or p, "label": df.KINDS[top][1] if top else "", "what": hit[0], "line": hit[1]})
    return out


async def remove_item(user, pid: str, path: str, reason: str, text: str = "") -> dict:
    """Take an item's past out of the history; what it is now is its new start. The caller checked the person is an admin."""
    reason = check_reason(reason, text)
    if not df.split(path)[0]:
        raise ApiError("Pick an item.")
    await settle(pid, user)
    async with lock(pid):
        repo = await _repo(pid)
        if path not in await _texts(repo):
            raise ApiError("That item isn't in the history.")
        n = await count(pid, path)
        try:
            names = await _rewrite(repo, path, set((await _items(pid))[0]))
            db.x("delete from git_words where project_id=?", pid)
            for t in ("git_held", "git_allowed"):
                db.x(f"delete from {t} where project_id=? and path=?", pid, path)      # (looked at anew)
            await snapshot(pid, [person(user)], f"Past of {df.split(path)[1]} removed by {person(user)[0]}: {reason}", always=True)
        except GitError as e:
            raise ApiError(f"It couldn't be finished, do it again: {str(e)[:200]}") from None
    return {"commits": n, "names": names}


async def wipe(user, pid: str, reason: str, text: str = "") -> dict:
    """Delete the history and start it again with everything as it is now. The caller checked the person is an admin. The new
    one is made beside the old one, which goes only when it's complete."""
    from . import gitsync
    reason = check_reason(reason, text)
    async with gitsync._lock(pid), lock(pid):
        was = {"commits": await count(pid), "versions": 0}
        try:
            was["versions"] = len(await versions(pid)) if await gc.exists(pid) else 0
        except GitError:                                     # (a broken one is wiped as well)
            pass
        d, t0 = _dirty.pop(pid, None), time.time()
        fresh = f"{pid}.new"
        try:
            files, _ = await _items(pid)
            gc.remove(fresh)
            repo = await gc.make(fresh)
            c = await gc.commit(repo, MAIN, None, f"History wiped by {person(user)[0]}: {reason}", person(user), files)
            t = await gc.tree(repo, c)
            if {p: b for p, (b, _) in t.items()} != {p: blob_sha(x) for p, x in files.items()}:
                raise GitError("the new repository isn't complete")
            gc.replace(pid, fresh)
        except BaseException as e:
            gc.remove(fresh)
            if d:
                _dirty.setdefault(pid, d)
            if isinstance(e, GitError):
                raise ApiError(f"Nothing was wiped: {str(e)[:200]}") from None
            raise
        for x in ("git_held", "git_purge", "git_allowed", "git_words"):
            db.x(f"delete from {x} where project_id=?", pid)
        db.x("delete from git_dirty where project_id=? and at<=?", pid, t0)
        for p, x in files.items():                           # (kept this once; pushing one still needs somebody's word)
            if hit := secret_in(x):
                db.x("insert into git_held (project_id, path, blob, what, line, at, kept) values (?,?,?,?,?,?,1)", pid, p, blob_sha(x), hit[0], hit[1], time.time())
        was["unlinked"] = bool(db.q("select 1 from git_links where project_id=?", pid))
        db.x("delete from git_links where project_id=?", pid)
        gc.remove(f"ext/{pid}")
        _done_at[pid] = time.time()
    return was

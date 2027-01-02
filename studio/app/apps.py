"""Workspace apps (Fabric: Apps / Rayfin): a Streamlit app on the workspace's data, for its people.

An app is an item of one file, app.py, that contributors write here. Anyone with a role in the workspace (viewers and up, not
readers) opens it; it shows data as that person: read-only SQL through `poldrix_app.sql(...)`.

How it's kept apart:
- Each app runs in the `apps` service (images/apps/runner.py): no network, a process and a user of its own per app AND
  person viewing it (so what an app keeps in memory is one person's data only), its own copy of its file, on a Unix socket
  only the runner reaches; started on the first visit, stopped after 15 minutes unused.
- Each app has an address of its own, app-<id>-<workspace>.<host>, so what an app's page runs can reach neither Studio's
  pages nor another app's; its pages may only fetch from that address (Content-Security-Policy, and no reporting headers
  from the app). A page can still navigate away with what it shows: the browser side can't be sealed completely.
  Studio's sign-in never goes there: "Open" gives a one-time ticket (a minute) that the app's address exchanges for a
  session of its own, for that app only, tied to the person's Studio session.
- The app's code never sees a sign-in. Studio hands each WebSocket connection a capability of its own (in its headers),
  which ends with the connection; the app's queries carry it to Studio's apps socket, and Studio runs them as that person
  after Trino's plan says they write nothing and read this workspace's lakehouses only, while the person's Studio session
  and role last.
"""
import asyncio
import hashlib
import json
import os
import re
import secrets
import time
import urllib.parse

from . import config, db
from .services import ApiError

DIR = "/run/poldrix-apps"
RUNNER, STUDIO_SOCK = f"{DIR}/runner.sock", f"{DIR}/studio.sock"
NAME = re.compile(r"^[A-Za-z][A-Za-z0-9 _-]{0,59}$")
WRITERS, VIEWERS = ("admin", "member", "contributor"), ("admin", "member", "contributor", "viewer")
MAX_CODE, MAX_ROWS, TICKET_SECONDS, SESSION_SECONDS = 200_000, 50_000, 60, 8 * 3600
COOKIE = "__Host-poldrix_app"
HOST = re.compile(r"^app-(\d+)-([0-9a-f]{8})(-d)?\.(.+)$")        # (-d: the draft's address, builders only)
CSP = ("default-src 'self'; script-src 'self' 'unsafe-inline' 'unsafe-eval'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; "
       "font-src 'self' data:; connect-src 'self'; media-src 'self' data: blob:; frame-src 'self' blob: data:; worker-src 'self' blob:; "
       "frame-ancestors {studio}; base-uri 'none'; form-action 'self'; object-src 'none'")        # (Studio's app page embeds it)

SCHEMA = """
create table if not exists apps (id integer primary key autoincrement, project_id text, name text, code text,
  updated_by text, updated_at real, draft text, draft_by text, draft_at real, published_by text, published_at real,
  description text, unique (project_id, name));       -- (draft: what builders work on; code: what's published)
create table if not exists app_sessions (id text primary key, cap text unique, sid text, project_id text, app_id integer, expires real,
  draft integer default 0);
create table if not exists app_caps (cap text primary key, sid text, project_id text, app_id integer, expires real);
create table if not exists app_opens (app_id integer, project_id text, sub text, day text, n integer, last real,
  primary key (app_id, sub, day));
create table if not exists app_versions (id integer primary key autoincrement, app_id integer, project_id text, code text, by text, at real);
create table if not exists app_chat (id integer primary key autoincrement, app_id integer, project_id text, role text, content text,
  by text, at real);
"""

EXAMPLE = '''import streamlit as st
import poldrix_app                       # the workspace's data, as the person viewing the app

st.title("Sales")
st.caption(f"Hello {poldrix_app.viewer()['name']}")
df = poldrix_app.sql("SELECT 1 AS n UNION ALL SELECT 2")    # read-only SQL: lakehouse.schema.table
st.dataframe(df)
st.bar_chart(df, y="n")
'''


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        c.execute("delete from app_caps")                  # (a capability lives as long as its connection: none outlive a restart)


def list_for(pid: str) -> list[dict]:
    return db.q("select id, project_id, name, description, updated_by, updated_at from apps where project_id=? order by name collate nocase", pid)


def get(pid: str, aid: int) -> dict:
    r = db.q("select * from apps where project_id=? and id=?", pid, aid)
    if not r:
        raise ApiError("No such app.")
    return r[0]


async def _role(user, pid: str) -> str:
    from . import dataroles
    return await dataroles.role_of(user, pid)


def check_code(code: str) -> str:
    code = (code or "").replace("\r\n", "\n")
    if not code.strip():
        raise ApiError("The app's code is empty.")
    if len(code) > MAX_CODE:
        raise ApiError("An app is up to 200,000 characters.")
    try:
        compile(code, "app.py", "exec")
    except SyntaxError as e:
        raise ApiError(f"app.py, line {e.lineno}: {e.msg}.") from None
    except (RecursionError, MemoryError, ValueError):
        raise ApiError("app.py can't be read: an expression in it is too long or nested too deep.") from None
    return code


def check_safe(code: str) -> str:
    """What's published follows the company's app safety rules, as far as a program can tell (appguides.problems)."""
    from . import appguides
    bad = appguides.problems(code)
    if bad:
        raise ApiError("This app breaks the company's app safety rules (Configuration > AI & Runtime > Apps & packages): " + "; ".join(bad[:5]) + ".")
    return code


async def save(user, pid: str, aid: int | None, name: str, code: str) -> int:
    from . import tenant
    tenant.require("apps")
    if await _role(user, pid) not in WRITERS:
        raise ApiError("Contributors and up make and change apps.")
    name = " ".join((name or "").split())
    if not NAME.match(name):
        raise ApiError("An app's name: letters, digits, spaces, _ and -, starting with a letter.")
    code = check_safe(check_code(code))
    clash = db.q("select id from apps where project_id=? and lower(name)=lower(?)", pid, name)
    if clash and clash[0]["id"] != aid:
        raise ApiError(f"There's an app called {name} already.")
    now = time.time()
    if aid:
        old = get(pid, aid)
        if (old["draft"] or "") not in ("", old["code"] or "", EXAMPLE):        # (a builder's unpublished draft: kept)
            db.x("update apps set name=?, code=?, updated_by=?, updated_at=?, published_by=?, published_at=? where id=?",
                 name, code, user.username, now, user.username, now, aid)
        else:
            db.x("update apps set name=?, code=?, draft=?, updated_by=?, updated_at=?, draft_by=?, draft_at=?, published_by=?, published_at=? where id=?",
                 name, code, code, user.username, now, user.username, now, user.username, now, aid)
    else:
        aid = db.x("insert into apps (project_id, name, code, draft, updated_by, updated_at, draft_by, draft_at, published_by, published_at) "
                   "values (?,?,?,?,?,?,?,?,?,?)", pid, name, code, code, user.username, now, user.username, now, user.username, now)
    db.x("insert into app_versions (app_id, project_id, code, by, at) values (?,?,?,?,?)", aid, pid, code, user.username, now)
    _edge()
    return aid


# ── building: a draft only builders see, published when they say so ────────────────────────────────────────────────────
async def create(user, pid: str, name: str) -> int:
    """A new app: a starting draft, nothing published yet."""
    from . import tenant
    tenant.require("apps")
    if await _role(user, pid) not in WRITERS:
        raise ApiError("Contributors and up make and change apps.")
    name = " ".join((name or "").split())
    if not NAME.match(name):
        raise ApiError("An app's name: letters, digits, spaces, _ and -, starting with a letter.")
    if db.q("select 1 from apps where project_id=? and lower(name)=lower(?)", pid, name):
        raise ApiError(f"There's an app called {name} already.")
    now = time.time()
    aid = db.x("insert into apps (project_id, name, code, draft, updated_by, updated_at, draft_by, draft_at) values (?,?,?,?,?,?,?,?)",
               pid, name, "", EXAMPLE, user.username, now, user.username, now)
    _edge()
    return aid


def _edge():
    """A new app's addresses get their routes (and so certificates) at once where that's per address (edge.py)."""
    from . import edge
    try:
        edge.sync()
    except Exception as e:                                    # noqa: BLE001 — edge.loop tries again within a minute
        print(f"studio: edge routes: {e!r}", flush=True)


async def save_draft(user, pid: str, aid: int, code: str):
    if await _role(user, pid) not in WRITERS:
        raise ApiError("Contributors and up change apps.")
    get(pid, aid)
    code = (code or "").replace("\r\n", "\n")
    if len(code) > MAX_CODE:
        raise ApiError("An app is up to 200,000 characters.")
    db.x("update apps set draft=?, draft_by=?, draft_at=? where id=?", code, user.username, time.time(), aid)


async def publish(user, pid: str, aid: int) -> dict:
    """The draft becomes what everyone who opens the app gets (the one before stays in its versions)."""
    from . import tenant
    tenant.require("apps")
    if await _role(user, pid) not in WRITERS:
        raise ApiError("Contributors and up publish apps.")
    x = get(pid, aid)
    code = check_safe(check_code(x["draft"] or ""))
    now = time.time()
    db.x("update apps set code=?, updated_by=?, updated_at=?, published_by=?, published_at=? where id=?", code, user.username, now, user.username, now, aid)
    db.x("insert into app_versions (app_id, project_id, code, by, at) values (?,?,?,?,?)", aid, pid, code, user.username, now)
    db.x("delete from app_versions where app_id=? and id not in (select id from app_versions where app_id=? order by id desc limit 50)", aid, aid)
    return get(pid, aid)


def versions(pid: str, aid: int) -> list[dict]:
    return db.q("select id, by, at, length(code) as size from app_versions where project_id=? and app_id=? order by id desc limit 50", pid, aid)


async def restore(user, pid: str, aid: int, vid: int) -> str:
    """A published version back into the draft (publish it to make it live again)."""
    if await _role(user, pid) not in WRITERS:
        raise ApiError("Contributors and up change apps.")
    r = db.q("select code from app_versions where project_id=? and app_id=? and id=?", pid, aid, vid)
    if not r:
        raise ApiError("No such version.")
    await save_draft(user, pid, aid, r[0]["code"])
    return r[0]["code"]


def chat_of(pid: str, aid: int) -> list[dict]:
    return db.q("select role, content, by, at from app_chat where project_id=? and app_id=? order by id desc limit 40", pid, aid)[::-1]


def chat_add(pid: str, aid: int, role: str, content: str, by: str):
    db.x("insert into app_chat (app_id, project_id, role, content, by, at) values (?,?,?,?,?,?)", aid, pid, role, content[:4000 if role == "user" else 8000], by, time.time())
    db.x("delete from app_chat where app_id=? and id not in (select id from app_chat where app_id=? order by id desc limit 200)", aid, aid)


def host_of(pid: str, aid: int, draft: bool = False) -> str:
    """An app's address; its draft has one of its own (its own cookie, its own process: never mixed with what's published)."""
    return f"app-{aid}-{pid.replace('-', '')[-8:]}{'-d' if draft else ''}.{config.DOMAIN}"


def app_of_host(host: str) -> dict | None:
    m = HOST.match((host or "").split(":")[0].lower())
    if not m or m[4] != config.DOMAIN.lower():
        return None
    from . import recycle
    r = db.q("select * from apps where id=?", int(m[1]))
    if not r or r[0]["project_id"].replace("-", "")[-8:] != m[2] or r[0]["project_id"] in recycle.workspaces():
        return None
    return {**r[0], "_draft": bool(m[3])}


# ── opening: a ticket on Studio's address, a session on the app's ──────────────────────────────────────────────────────
_tickets: dict[str, tuple] = {}


async def ticket(user, pid: str, aid: int, draft: bool = False) -> str:
    """A one-time ticket (a minute) to open the app as this person: the URL to send them to. A draft ticket opens the draft
    (the preview), for builders only."""
    from . import tenant
    tenant.require("apps")
    if await _role(user, pid) not in (WRITERS if draft else VIEWERS):
        raise ApiError("Contributors and up preview drafts." if draft else "Readers don't open apps; viewers and up do.")
    get(pid, aid)
    now = time.time()
    for k in [k for k, v in _tickets.items() if v[3] < now]:
        _tickets.pop(k, None)
    t = secrets.token_urlsafe(24)
    _tickets[t] = (user.sid, pid, aid, now + TICKET_SECONDS, draft)
    if not draft:                                          # (usage: who opened it, per day; previews of drafts don't count)
        db.x("insert into app_opens (app_id, project_id, sub, day, n, last) values (?,?,?,?,1,?) on conflict (app_id, sub, day) "
             "do update set n = n + 1, last = excluded.last", aid, pid, user.sub, time.strftime("%Y-%m-%d"), now)
    return f"https://{host_of(pid, aid, draft)}/_poldrix/enter?t={urllib.parse.quote(t)}"


SUBSCRIBER = "subscriber:"                                  # (a "session id" Studio never gives a browser: a subscription's run)


async def subscriber_ticket(sub: str, pid: str, aid: int) -> str:
    """A one-time ticket that opens the published app as a subscriber, for their subscription's run (subs.py): its
    queries run as them through their offline permission, while they may still view the workspace's apps."""
    from . import subs
    if not subs.granted(sub):
        raise ApiError("the subscriber withdrew their permission to open apps while they're away")
    get(pid, aid)
    now = time.time()
    t = secrets.token_urlsafe(24)
    _tickets[t] = (SUBSCRIBER + sub, pid, aid, now + TICKET_SECONDS * 3, False)
    return f"https://{host_of(pid, aid)}/_poldrix/enter?t={urllib.parse.quote(t)}"


def usage(pid: str, aid: int | None = None, days: int = 30) -> dict:
    """{app id: {"people", "opens", "last", "daily": [[day, opens]]}} over the last days (one app, or all of a workspace)."""
    since = time.strftime("%Y-%m-%d", time.localtime(time.time() - days * 86400))
    rows = db.q("select app_id, sub, day, n, last from app_opens where project_id=? and day >= ?" + (" and app_id=?" if aid else ""),
                pid, since, *([aid] if aid else []))
    out: dict[int, dict] = {}
    for r in rows:
        u = out.setdefault(r["app_id"], {"people": set(), "opens": 0, "last": 0, "daily": {}})
        u["people"].add(r["sub"])
        u["opens"] += r["n"]
        u["last"] = max(u["last"], r["last"] or 0)
        u["daily"][r["day"]] = u["daily"].get(r["day"], 0) + r["n"]
    return {k: {"people": len(v["people"]), "opens": v["opens"], "last": v["last"], "daily": sorted(v["daily"].items())} for k, v in out.items()}


def describe(pid: str, aid: int, text: str, who: str):
    get(pid, aid)
    db.x("update apps set description=? where project_id=? and id=?", " ".join(str(text or "").split())[:500], pid, aid)


async def gallery(user) -> list[dict]:
    """Every published app this person may open, across their workspaces, with what it's for and how much it's used."""
    from . import overview
    out = []
    for w in await overview.mine(user):
        rows = db.q("select id, name, description, published_by, published_at from apps where project_id=? and coalesce(code, '') != ''", w["pid"])
        if not rows or await _role(user, w["pid"]) not in VIEWERS:
            continue
        use = usage(w["pid"])
        for r in rows:
            u = use.get(r["id"]) or {"people": 0, "opens": 0, "last": 0}
            out.append({**r, "pid": w["pid"], "workspace": w["name"], "people": u["people"], "opens": u["opens"], "last": u["last"]})
    return sorted(out, key=lambda a: (-a["people"], -a["opens"], a["name"].lower()))


def forget_usage(pid: str, aid: int | None = None):
    db.x("delete from app_opens where project_id=?" + (" and app_id=?" if aid else ""), pid, *([aid] if aid else []))


def _session_of(cookie: str, x: dict) -> dict | None:
    r = db.q("select * from app_sessions where id=? and app_id=? and project_id=? and expires>?", cookie or "", x["id"], x["project_id"], time.time())
    return r[0] if r else None


_seen: dict[tuple, tuple] = {}
_subscriber_lock = asyncio.Lock()


async def _viewer(sid: str, pid: str):
    """The person behind a Studio session, if they still may view the workspace's apps (else None). Kept 30 seconds: a
    page of an app loads many files at once. A subscription's run (SUBSCRIBER): the subscriber, through their offline
    permission, one refresh of it at a time."""
    hit = _seen.get((sid, pid))
    if hit and hit[1] > time.time():
        return hit[0]
    if not sid.startswith(SUBSCRIBER):
        return await _look_up(sid, pid)
    async with _subscriber_lock:
        hit = _seen.get((sid, pid))
        if hit and hit[1] > time.time():
            return hit[0]
        return await _look_up(sid, pid)


async def _look_up(sid: str, pid: str):
    from . import auth
    try:
        if sid.startswith(SUBSCRIBER):
            from . import subs
            tok = await subs.token_of(sid[len(SUBSCRIBER):])
            c = auth.User(sid="", sub="", username="", name="", token=tok).claims
            user = auth.User(sid="", sub=c["sub"], username=c.get("preferred_username", c["sub"]), name=c.get("name", ""), token=tok)
            if user.sub != sid[len(SUBSCRIBER):]:
                raise ApiError("not the subscriber")
        else:
            user = await auth.user_from_sid(sid)
        ok = user if await _role(user, pid) in VIEWERS else None
    except Exception:                                      # noqa: BLE001 — signed out, refresh failed
        ok = None
    if len(_seen) > 5000:
        _seen.clear()
    _seen[(sid, pid)] = (ok, time.time() + 30)
    return ok


# ── the runner ─────────────────────────────────────────────────────────────────────────────────────────────────────────
async def _ask(req: dict, timeout: float = 60) -> dict:
    try:
        r, w = await asyncio.wait_for(asyncio.open_unix_connection(RUNNER), 5)
    except (OSError, asyncio.TimeoutError):
        raise ApiError("The apps service isn't running (apps).") from None
    try:
        w.write(json.dumps(req).encode() + b"\n")
        await w.drain()
        line = await asyncio.wait_for(r.readline(), timeout)
    finally:
        w.close()
    return json.loads(line or b"{}")


_starting: dict[str, asyncio.Lock] = {}


_socks: dict[str, str] = {}


async def running(x: dict, sub: str, fresh: bool = False) -> str:
    """The app's socket for one person, started (again) if needed. A process per person: what an app keeps (its memory, its
    caches) is only ever one person's data. A new version of its code is a new process."""
    kind = "d" if x.get("_draft") else "p"
    from . import appguides, brands
    toml = appguides.config_toml(x["project_id"])         # (the brand or company theme: a new theme is a new process too,
    extra = brands.app_files(brands.of_workspace(x["project_id"]))     # and so is a changed brand: its logo, palette, rules)
    look = toml + (json.dumps(extra, sort_keys=True) if extra else "")
    key = f"{x['project_id']}:{x['id']}:{kind}{hashlib.sha256((x['code'] + look).encode()).hexdigest()[:12]}:{hashlib.sha256(sub.encode()).hexdigest()[:16]}"
    if not fresh and (sock := _socks.get(key)) and os.path.exists(sock):
        return sock
    async with _starting.setdefault(key, asyncio.Lock()):
        src = f"{DIR}/src/{hashlib.sha256(key.encode()).hexdigest()[:24]}"
        os.makedirs(src, exist_ok=True)
        with open(f"{src}/app.py", "w") as f:
            f.write(x["code"])
        os.makedirs(f"{src}/.streamlit", exist_ok=True)
        with open(f"{src}/.streamlit/config.toml", "w") as f:
            f.write(toml)
        _write_files(src, extra)
        out = await _ask({"start": key, "dir": src, "base": "/"}, 60)
    if out.get("error") or not out.get("sock"):
        raise ApiError(out.get("error") or "The app didn't start.")
    if len(_socks) > 1000:
        _socks.clear()
    _socks[key] = out["sock"]
    p, a, _, who = key.split(":")                         # (this person's earlier versions of the same kind: a new Run replaces them)
    for old in [k for k in _socks if k != key and k.startswith(f"{p}:{a}:{kind}") and k.endswith(f":{who}")]:
        _socks.pop(old, None)
        try:
            await _ask({"stop": old}, 30)
        except Exception:                                  # noqa: BLE001
            pass
    return out["sock"]


def _write_files(src: str, files: dict[str, str]):
    """Files next to app.py (the brand's: brands.app_files), by paths Studio chose."""
    for rel, text in files.items():
        os.makedirs(os.path.dirname(f"{src}/{rel}"), exist_ok=True)
        with open(f"{src}/{rel}", "w") as f:
            f.write(text)


async def test(user, pid: str, code: str, seconds: float = 60, detail: bool = False) -> dict:
    """The app run once, headless, in the apps service, as this person (their data, read-only): what it showed, what failed.
    {"ok", "exceptions": [{"message", "trace"}], "shown": {kind: n}, "errors_shown": [...], "titles": [...]}"""
    import shutil
    if await _role(user, pid) not in WRITERS:
        raise ApiError("Contributors and up try out apps.")
    code = check_code(code)
    from . import appguides
    bad = appguides.problems(code)
    if bad:                                                # (not run: what breaks the safety rules is the first thing to fix)
        return {"ok": False, "exceptions": [{"message": "App safety: " + p, "trace": ""} for p in bad], "shown": {}, "errors_shown": [],
                "titles": [], "safety": bad}
    src = f"{DIR}/src/test-{secrets.token_hex(12)}"
    cap = secrets.token_urlsafe(32)
    _test_caps[cap] = (user, pid, time.time() + seconds + 60)
    try:
        os.makedirs(src)
        with open(f"{src}/app.py", "w") as f:
            f.write(code)
        os.makedirs(f"{src}/.streamlit", exist_ok=True)
        with open(f"{src}/.streamlit/config.toml", "w") as f:
            f.write(appguides.config_toml(pid))
        from . import brands
        _write_files(src, brands.app_files(brands.of_workspace(pid)))
        out = await _ask({"test": src, "cap": cap, "seconds": seconds, **({"detail": True} if detail else {})}, seconds + 120)
    except (asyncio.TimeoutError, OSError):
        raise ApiError("The apps service didn't answer in time: try again in a minute.") from None
    finally:
        _test_caps.pop(cap, None)
        for k in [k for k, v in _test_caps.items() if v[2] < time.time()]:
            _test_caps.pop(k, None)
        shutil.rmtree(src, ignore_errors=True)
    if not isinstance(out, dict):
        raise ApiError("The try-out gave no answer.")
    if out.get("error"):
        raise ApiError(str(out["error"])[:500])
    # what the run printed is the app's to choose (it could forge it): kept to the expected shape, and advisory
    ex = [{"message": str(e.get("message", ""))[:2000], "trace": str(e.get("trace", ""))[:3000]} for e in (out.get("exceptions") or []) if isinstance(e, dict)][:5]
    shown = {str(k)[:40]: int(v) for k, v in (out.get("shown") or {}).items() if isinstance(v, int) and not isinstance(v, bool)} if isinstance(out.get("shown"), dict) else {}
    errs = [str(e)[:500] for e in (out.get("errors_shown") or [])][:5] if isinstance(out.get("errors_shown"), list) else []
    titles = [str(t)[:120] for t in (out.get("titles") or [])][:3] if isinstance(out.get("titles"), list) else []
    res = {"ok": not ex and not errs, "exceptions": ex, "shown": shown, "errors_shown": errs, "titles": titles}
    if detail:                                             # (also the app's own output: only dicts, at most 60 KB of it)
        items = [x for x in (out.get("detail") or []) if isinstance(x, dict)] if isinstance(out.get("detail"), list) else []
        kept, size = [], 0
        for x in items:
            size += len(json.dumps(x, default=str))
            if size > 60_000:
                break
            kept.append(x)
        res["detail"] = kept
    return res


async def trial(code: str, seconds: float = 45) -> dict:
    """Code run once in the apps sandbox with no one's data (no capability: poldrix_app.sql fails): does it run at all?
    For trying an approved package (apppackages.py). {"exceptions": [{"message", "trace"}]}."""
    import shutil
    src = f"{DIR}/src/trial-{secrets.token_hex(12)}"
    try:
        os.makedirs(src)
        with open(f"{src}/app.py", "w") as f:
            f.write(code)
        out = await _ask({"test": src, "cap": "", "seconds": seconds}, seconds + 120)
    except (asyncio.TimeoutError, OSError):
        return {"exceptions": [{"message": "The apps service didn't answer in time.", "trace": ""}]}
    finally:
        shutil.rmtree(src, ignore_errors=True)
    if not isinstance(out, dict) or out.get("error"):
        return {"exceptions": [{"message": str((out or {}).get("error") or "no answer")[:500], "trace": ""}]}
    return {"exceptions": [{"message": str(e.get("message", ""))[:1000], "trace": ""} for e in (out.get("exceptions") or []) if isinstance(e, dict)][:3]}


def summary(t: dict) -> str:
    """What a test run showed, in words: "2 charts, 3 numbers, a filter and a table"."""
    shown = t.get("shown") or {}
    names = {"chart": ("chart", "charts"), "metric": ("number", "numbers"), "dataframe": ("table", "tables"), "table": ("table", "tables"),
             "tabs": ("set of tabs", "sets of tabs")}
    parts = [f"{n} {names[k][n != 1]}" for k, n in shown.items() if k in names and k != "table"]
    if shown.get("table"):
        parts.append(f"{shown['table']} {names['table'][shown['table'] != 1]}")
    inputs = sum(shown.get(k, 0) for k in ("selectbox", "multiselect", "slider", "select_slider", "text_input", "number_input", "date_input", "radio",
                                              "checkbox", "toggle"))
    if inputs:
        parts.append(f"{inputs} filter{'s' if inputs != 1 else ''}")
    return ", ".join(parts) or "nothing visible"


async def stop_all(pid: str, aid: int | None = None):
    try:
        for key in (await _ask({"ping": True}, 10)).get("running", []):
            p, a = key.split(":")[:2]
            if p == pid and (aid is None or int(a) == aid):
                await _ask({"stop": key}, 30)
    except Exception:                                      # noqa: BLE001 — not running: nothing to stop
        pass


# ── the app's address (an ASGI app of its own: Studio's routes aren't there) ───────────────────────────────────────────
def _headers(extra: list | None = None) -> list:
    return [(b"content-security-policy", CSP.format(studio=f"https://{config.DOMAIN}").encode()), (b"x-content-type-options", b"nosniff"), (b"referrer-policy", b"no-referrer"),
            (b"cache-control", b"no-store"), *(extra or [])]


async def _plain(send, status: int, text: str, extra: list | None = None):
    body = text.encode()
    await send({"type": "http.response.start", "status": status, "headers": _headers([(b"content-type", b"text/plain; charset=utf-8"),
                                                                                        (b"content-length", str(len(body)).encode()), *(extra or [])])})
    await send({"type": "http.response.body", "body": body})


def _cookie(scope) -> str:
    for k, v in scope.get("headers") or []:
        if k == b"cookie":
            for part in v.decode("latin-1").split(";"):
                n, _, val = part.strip().partition("=")
                if n == COOKIE:
                    return val
    return ""


async def serve(scope, receive, send, x: dict):
    """Everything on an app's address: entering with a ticket, then the app itself (HTTP and its WebSocket)."""
    path = scope.get("path") or "/"
    if scope["type"] == "http" and path == "/_poldrix/enter":
        t = urllib.parse.parse_qs(scope.get("query_string", b"").decode()).get("t", [""])[0]
        v = _tickets.pop(t, None)
        if not v or v[3] < time.time() or (v[1], v[2]) != (x["project_id"], x["id"]) or v[4] != x["_draft"]:
            return await _plain(send, 403, "This link has expired: open the app again from its page in Studio.")
        sid, pid, aid, _, draft = v
        if not await _viewer(sid, pid):
            return await _plain(send, 403, "You can't open this app (any more).")
        sess = secrets.token_urlsafe(32)
        life = 900 if sid.startswith(SUBSCRIBER) else SESSION_SECONDS            # (a subscription's run: a quarter of an hour)
        db.x("insert into app_sessions (id, sid, project_id, app_id, expires, draft) values (?,?,?,?,?,?)", sess, sid, pid, aid, time.time() + life, int(draft))
        db.x("delete from app_sessions where expires<?", time.time())
        return await _plain(send, 303, "", [(b"location", b"/"), (b"set-cookie", f"{COOKIE}={sess}; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age={life}".encode())])
    from . import tenant
    if not tenant.on("apps"):                              # (switched off: open sessions end too)
        return await _plain(send, 403, "Apps are turned off on this platform.")
    s = _session_of(_cookie(scope), x)
    if s and bool(s["draft"]) != x["_draft"]:
        s = None                                           # (a session is for the draft's address or the app's, never both)
    user = await _viewer(s["sid"], x["project_id"]) if s else None
    if user and s["draft"] and await _role(user, x["project_id"]) not in WRITERS:
        user = None                                        # (a draft: builders only)
    if user:
        x = {**x, "code": (x["draft"] or "") if s["draft"] else x["code"]}
        if not x["code"].strip():
            return await _plain(send, 404, "This app has no code yet." if s["draft"] else "This app isn't published yet.")
    if not user:
        if scope["type"] == "websocket":
            await receive()
            return await send({"type": "websocket.close", "code": 4401})
        return await _plain(send, 401, "Open this app from its page in Studio (or open it again: your session here has ended).")
    try:
        sock = await running(x, user.sub)
    except ApiError as e:
        if scope["type"] == "websocket":
            await receive()
            return await send({"type": "websocket.close", "code": 1011})
        return await _plain(send, 503, str(e))
    if scope["type"] == "websocket":
        return await _ws(scope, receive, send, x, user.sub, s)
    return await _http(scope, receive, send, x, user.sub, sock)


HOP = {b"connection", b"keep-alive", b"transfer-encoding", b"upgrade", b"proxy-authorization", b"te", b"trailer", b"cookie", b"host",
       b"content-length", b"x-poldrix-app-cap", b"authorization"}


DROP_OUT = {b"content-security-policy", b"content-security-policy-report-only", b"report-to", b"reporting-endpoints", b"nel", b"link",
            b"service-worker-allowed", b"transfer-encoding", b"connection", b"content-length", b"set-cookie", b"content-encoding",
            b"access-control-allow-origin", b"access-control-allow-credentials"}   # (nothing that reports elsewhere, or opens the address up)


async def _http(scope, receive, send, x: dict, sub: str, sock: str):
    import httpx
    body = b""
    while True:
        m = await receive()
        body += m.get("body", b"")
        if len(body) > 12 * 2**20:
            return await _plain(send, 413, "Too much at once.")
        if not m.get("more_body"):
            break
    headers = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in scope.get("headers") or [] if k not in HOP]
    url = "http://app" + scope.get("path", "/") + (("?" + scope["query_string"].decode("latin-1")) if scope.get("query_string") else "")
    for attempt in (0, 1):
        try:
            async with httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(uds=sock), timeout=60) as c:
                async with c.stream(scope["method"], url, headers=headers, content=body) as r:
                    out = [(k, v) for k, v in r.headers.raw if k.lower() not in DROP_OUT]           # (raw: bytes already)
                    await send({"type": "http.response.start", "status": r.status_code, "headers": _headers(out)})
                    async for chunk in r.aiter_bytes():
                        await send({"type": "http.response.body", "body": chunk, "more_body": True})
                    await send({"type": "http.response.body", "body": b""})
                    return
        except httpx.ConnectError:
            if attempt:
                break
            try:                                           # (stopped since, unused: start it again)
                sock = await running(x, sub, fresh=True)
            except ApiError as e:
                return await _plain(send, 503, str(e))
        except httpx.HTTPError:
            break
    await _plain(send, 502, "The app didn't answer.")


async def _ws(scope, receive, send, x: dict, sub: str, s: dict):
    """The app's WebSocket: the person's browser on one side, their app process on the other. The app gets a capability for
    this connection only (its headers): it works while the connection is open (and the person's Studio session and role last)."""
    from websockets.asyncio.client import unix_connect
    hdr = dict(scope.get("headers") or [])
    origin, host = hdr.get(b"origin", b"").decode(), hdr.get(b"host", b"").decode()
    await receive()                                        # (websocket.connect)
    if origin != f"https://{host}":                        # (another page's script: refused)
        return await send({"type": "websocket.close", "code": 4403})
    path = scope.get("path", "/") + (("?" + scope["query_string"].decode()) if scope.get("query_string") else "")
    protos = [p.strip() for p in hdr.get(b"sec-websocket-protocol", b"").decode().split(",") if p.strip()] or None
    cap = secrets.token_urlsafe(32)
    db.x("insert into app_caps (cap, sid, project_id, app_id, expires) values (?,?,?,?,?)", cap, s["sid"], x["project_id"], x["id"], s["expires"])
    up = None
    try:
        for attempt in (0, 1):
            try:
                sock = await running(x, sub, fresh=bool(attempt))
                up = await unix_connect(sock, "ws://app" + path, additional_headers=[("X-Poldrix-App-Cap", cap)], max_size=64 * 2**20, subprotocols=protos)
                break
            except ApiError:
                break
            except Exception:                              # noqa: BLE001 — stopped since, unused: start it again
                continue
        if up is None:
            return await send({"type": "websocket.close", "code": 1011})
        await send({"type": "websocket.accept", **({"subprotocol": up.subprotocol} if up.subprotocol else {})})

        async def down():
            try:
                async for msg in up:
                    await send({"type": "websocket.send", **({"bytes": msg} if isinstance(msg, bytes) else {"text": msg})})
            except Exception:                              # noqa: BLE001
                pass
            try:
                await send({"type": "websocket.close", "code": 1000})
            except Exception:                              # noqa: BLE001
                pass

        task = asyncio.create_task(down())
        try:
            while True:
                m = await receive()
                if m["type"] == "websocket.disconnect":
                    break
                await up.send(m["bytes"] if m.get("bytes") is not None else m.get("text", ""))
        except Exception:                                  # noqa: BLE001
            pass
        finally:
            task.cancel()
    finally:
        db.x("delete from app_caps where cap=?", cap)      # (the connection's gone: so is what it let the app do)
        if up is not None:
            await up.close()


# ── the apps' socket: their data, as the viewer ────────────────────────────────────────────────────────────────────────
def read_only(sql: str) -> str:
    """One SELECT, WITH or VALUES (comments aside: the words are judged without them)."""
    from .services import split_sql
    from .udf import _QUOTED
    parts = split_sql(sql or "")
    if len(parts) != 1:
        raise ApiError("One statement at a time.")
    q = parts[0]
    plain = _QUOTED.sub(lambda m: " " if m[0][0] in "-/" else "''" if m[0][0] == "'" else '"x"', q)
    first = re.match(r"[\s(]*([a-zA-Z]+)", plain)
    if not first or first[1].lower() not in ("select", "with", "values"):
        raise ApiError("Apps read: one SELECT, WITH or VALUES.")
    if re.search(r"\btable\s*\(", plain, re.I):
        raise ApiError("Table functions can't be used in an app's query.")
    return q


async def checked(user, pid: str, sql: str) -> str:
    """What Trino would do with it, before it's run: it writes nothing, and reads this workspace's lakehouses only, or
    tables another workspace shared with this one, through a shortcut in one of them (as SQL, agents and models may)."""
    from . import services as svc, sharing, udf
    q = read_only(sql)
    mine = udf.lakehouses(pid)
    if not mine:
        raise ApiError("This workspace has no lakehouse.")
    _, rows = await svc.run_sql(user, "EXPLAIN (TYPE IO, FORMAT JSON) " + q, catalog=mine[0])
    plan = json.loads(rows[0][0])
    if plan.get("outputTable"):
        raise ApiError("Apps read; they don't write.")
    shared = {(r["catalog"], r["schema_name"], r["table_name"]) for r in sharing.shared_with(pid)} | udf.definer_tables(pid)
    behind = {t[0] for t in udf.touched_tables(rows[0][0]) if t[0] not in mine and t not in shared}
    other = sorted((behind | udf.named(q, mine)) - set(mine))
    if other:
        raise ApiError(f"An app reads its own workspace's lakehouses only, not {', '.join(other)[:200]}.")
    return q


_test_caps: dict[str, tuple] = {}         # cap -> (user, pid, until): a test run's, in memory only, for its author


async def answer(req: dict) -> dict:
    cap = str(req.get("cap") or "")
    t = _test_caps.get(cap) if cap else None
    if t and t[2] > time.time():
        s, user = {"project_id": t[1], "app_id": 0}, t[0]
        if await _role(user, t[1]) not in VIEWERS:
            user = None
    else:
        r = db.q("select * from app_caps where cap=? and expires>?", cap, time.time()) if cap else []
        if not r:
            return {"error": "This viewing session has ended: open the app again."}
        s = r[0]
        user = await _viewer(s["sid"], s["project_id"])
    from . import recycle
    if s["project_id"] in recycle.workspaces():
        return {"error": "This app's workspace was deleted."}
    if user is None:
        return {"error": "The person viewing the app may not see its data (any more)."}
    if req.get("who"):
        return {"username": user.username, "name": user.name or user.username}
    if isinstance(req.get("start"), dict):                 # a button that starts a pipeline (appactions.py)
        from . import appactions
        st = req["start"]
        try:
            return await appactions.start(user, await _role(user, s["project_id"]), s["project_id"], int(s["app_id"] or 0),
                                          st.get("pipeline"), st.get("values"), test=bool(t and t[2] > time.time()))
        except ApiError as e:
            return {"error": str(e)}
    if isinstance(req.get("call"), dict):                  # a button that calls a user data function (appactions.py)
        from . import appactions
        c = req["call"]
        try:
            return await appactions.call(user, await _role(user, s["project_id"]), s["project_id"], int(s["app_id"] or 0),
                                         c.get("functions"), str(c.get("function") or ""), c.get("args"), test=bool(t and t[2] > time.time()))
        except ApiError as e:
            return {"error": str(e)}
    if isinstance(req.get("writeback"), dict):             # a button that writes rows back to a source system (writeback.py)
        from . import writeback
        b = req["writeback"]
        try:
            return await writeback.submit(user, await _role(user, s["project_id"]), s["project_id"], int(s["app_id"] or 0), str(b.get("action") or ""),
                                          b.get("rows"), str(b.get("idempotency_key") or ""), str(b.get("note") or ""), test=bool(t and t[2] > time.time()))
        except ApiError as e:
            return {"error": str(e)}
    from . import audit, services as svc, udf
    try:
        q = await asyncio.wait_for(checked(user, s["project_id"], str(req.get("sql") or "")), 60)
        mine = udf.lakehouses(s["project_id"])
        lh = str(req.get("lakehouse") or "")
        cols, rows = await asyncio.wait_for(svc.run_sql(user, q, catalog=lh if lh in mine else mine[0], limit=MAX_ROWS), 120)
    except ApiError as e:
        return {"error": str(e)}
    except asyncio.TimeoutError:
        return {"error": "The query took over two minutes."}
    audit.record(user.username, user.sub, "app", "Read data in an app", s["project_id"], str(s["app_id"]), detail={"sql": q[:300], "rows": len(rows)})
    kinds, out = typed(rows, len(cols))
    return {"columns": list(cols), "kinds": kinds, "rows": out}


def typed(rows, n: int) -> tuple[list[str], list[list]]:
    """Rows as JSON can carry them, and what each column is, so the app gets numbers as numbers and dates as dates
    (DECIMAL is Trino's type for 1.5, round(x, 2) and sums of them: as text, an app can't add or format them)."""
    import datetime as dt
    import decimal
    kinds = [""] * n
    for i in range(n):
        v = next((r[i] for r in rows if r[i] is not None), None)
        kinds[i] = ("number" if isinstance(v, decimal.Decimal) else "timestamp" if isinstance(v, dt.datetime) else
                    "date" if isinstance(v, dt.date) else "time" if isinstance(v, dt.time) else "")

    def cell(v):
        if isinstance(v, decimal.Decimal):
            return float(v)
        if isinstance(v, (dt.date, dt.time)):
            return v.isoformat()
        if isinstance(v, bytes):
            return v.hex()
        return v
    return kinds, [[cell(v) for v in r] for r in rows]


async def _socket_client(reader, writer):
    try:
        line = await asyncio.wait_for(reader.readline(), 30)
        out = await answer(json.loads(line[:400_000] or b"{}")) if line else {"error": "nothing asked"}
    except Exception as e:                                 # noqa: BLE001
        out = {"error": f"{type(e).__name__}"}
    try:
        writer.write(json.dumps(out, default=str).encode() + b"\n")
        await writer.drain()
    finally:
        writer.close()


async def socket_loop():
    """Studio's apps socket in the shared volume: the apps' users may connect (0666); a request means nothing without a
    live session's capability."""
    while not os.path.isdir(DIR):
        await asyncio.sleep(30)
    try:
        os.unlink(STUDIO_SOCK)
    except OSError:
        pass
    server = await asyncio.start_unix_server(_socket_client, STUDIO_SOCK, limit=512_000)
    os.chmod(STUDIO_SOCK, 0o666)
    async with server:
        await server.serve_forever()


async def forget_workspace(pid: str):
    await stop_all(pid)
    db.x("delete from app_sessions where project_id=?", pid)
    db.x("delete from app_caps where project_id=?", pid)
    db.x("delete from app_versions where project_id=?", pid)
    db.x("delete from app_chat where project_id=?", pid)
    db.x("delete from apps where project_id=?", pid)
    db.x("delete from app_actions where project_id=?", pid)
    from . import writeback
    writeback.forget_workspace(pid)
    forget_usage(pid)

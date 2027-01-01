"""Finding things: one search over everything somebody has access to, what they starred and what they opened last.

Stars and opened pages are the person's own (nobody else sees them) and are only shown while the thing is there and the person
still has access: they're looked up in the person's index, never shown from the table."""
import asyncio
import re
import time
import urllib.parse

from . import background, db, items, overview

SCHEMA = """
create table if not exists item_stars (sub text, url text, at real, primary key (sub, url));
create table if not exists item_opens (sub text, url text, at real, primary key (sub, url));
create table if not exists workspace_pins (sub text, project_id text, at real, primary key (sub, project_id));
"""
KEEP, MAX_STARS, FRESH = 30, 200, 60
ITEM = re.compile(r"^/w/[0-9a-f-]{36}/(?:(?:nb|lh|pipelines|queries|agents|models|rules|scorecards|functions|libraries|report|eventstreams|ml/experiments|ml/models|apps|sqldb)/[^/]+|eventhouse|environment|shortcuts)$")
PAGES = [("Home", "/"), ("Workspaces", "/workspaces"), ("Catalog", "/catalog"), ("Apps", "/apps"), ("Monitor", "/monitor"), ("Alerts", "/alerts"), ("Real-time hub", "/hub"), ("Tours", "/tours"), ("Best practices", "/best-practices"), ("Tools", "/tools"), ("API and command line", "/api"), ("Deployment pipelines", "/deployments"), ("Your account", "/account")]
ADMIN = [("People", "/admin/people"), ("All workspaces", "/admin/workspaces"), ("Audit log", "/admin/audit"), ("Query insights", "/admin/queries"), ("Capacity", "/admin/capacity"), ("AI settings", "/admin/ai"), ("Status", "/admin/status")]
IN_WORKSPACE = [("Settings", "/settings"), ("History", "/history"), ("Recycle bin", "/recycle")]
_last = 0.0                                          # when somebody last changed something
_index: dict[str, tuple[float, list[dict]]] = {}
_building: dict[str, asyncio.Task] = {}


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def changed():
    """Somebody changed something: what's kept is looked up again."""
    global _last
    _last = time.time()


def key(url: str) -> str:
    """An item's address as it's compared (written out, without its query)."""
    return urllib.parse.unquote(url or "")


# ── what there is ─────────────────────────────────────────────────────────
async def _build(user) -> list[dict]:
    async def of(w):
        try:
            its = await asyncio.wait_for(items.workspace_items(user, w["pid"], w["name"]), 12)
        except Exception:                                    # noqa: BLE001 — one workspace doesn't hide the others
            its = []
        # (with what lists show as one: each shortcut is found by its table's or folder's name, and opens in its lakehouse)
        return [{"type": i["type"], "name": i["name"], "url": i["url"], "where": w["name"], "pid": w["pid"]} for i in its if i.get("url")]

    async def tables():
        try:
            ts = await asyncio.wait_for(items.catalog(user), 12)
        except Exception:                                    # noqa: BLE001
            ts = []
        q = urllib.parse.quote
        return [{"type": t["kind"], "name": t["name"], "where": f"{t['workspace']} · {t['lakehouse']}.{t['schema']}", "pid": t["pid"],
                 "url": f"/w/{t['pid']}/lh/{t['endpoint']}?schema={q(t['schema'], safe='')}&table={q(t['name'], safe='')}"} for t in ts if t["endpoint"]]
    ws = await overview.mine(user)
    parts = await asyncio.gather(tables(), *(of(w) for w in ws))
    return [{"type": "workspace", "name": w["name"], "url": f"/w/{w['pid']}", "where": "Workspace", "pid": w["pid"]} for w in ws] + [x for p in parts[1:] for x in p] + parts[0]


async def index(user, fresh: bool = False) -> list[dict]:
    """Everything somebody has access to; at most a minute old, and never of a workspace they've left since."""
    at, rows = _index.get(user.sub, (0, []))
    if fresh or time.time() - at > FRESH or at <= _last:
        t = _building.get(user.sub)
        if t is None:
            t = _building[user.sub] = asyncio.create_task(_build(user))
            t.add_done_callback(lambda _: _building.pop(user.sub, None))
        began = time.time()
        rows = await asyncio.shield(t)
        _index[user.sub] = (began, rows)
        for k in [k for k, (a, _) in _index.items() if time.time() - a > 900]:
            _index.pop(k, None)
    mine = {w["pid"] for w in await overview.mine(user)}
    return [r for r in rows if r["pid"] in mine]


# ── searching ─────────────────────────────────────────────────────────────
def score(words: list[str], name: str, where: str, label: str) -> int:
    """How well something fits (0: not at all): every word has to be somewhere, best at the start of its name."""
    name, rest, n = name.lower(), f"{where} {label}".lower(), 0
    for w in words:
        if name == w:
            n += 100
        elif name.startswith(w):
            n += 60
        elif re.search(r"(?:^|[\W_])" + re.escape(w), name):
            n += 40
        elif w in name:
            n += 25
        elif w in rest:
            n += 5
        else:
            return 0
    return n


def label(t: str) -> str:
    return items.TYPES[t][0] if t in items.TYPES else items.LIST_TYPES[t][0] if t in items.LIST_TYPES else {"table": "Table", "view": "View", "workspace": "Workspace", "page": "Page"}.get(t, t)


async def search(user, q: str, n: int = 30, again: bool = False) -> list[dict]:
    words = (q or "").lower().split()[:8]
    rows = [{"type": "page", "name": a, "url": u, "where": ""} for a, u in PAGES + (ADMIN if user.kind == "admin" else [])]
    all_ = await index(user, fresh=again)
    rows += [{"type": "page", "name": a, "url": f"/w/{w['pid']}{u}", "where": w["name"]} for w in all_ if w["type"] == "workspace" for a, u in IN_WORKSPACE]
    rows += all_
    stars, opens = starred_urls(user.sub), opened_urls(user.sub)
    out = []
    for r in rows:
        k = key(r["url"])
        if words:
            s = score(words, r["name"], r["where"], label(r["type"]))
            if not s:
                continue
        elif r["type"] == "page" or (k not in stars and k not in opens):     # nothing typed: what's the person's
            continue
        else:
            s = 1
        s += (20 if k in stars else 0) + (10 + 5 * (opens[k] / time.time()) if k in opens else 0) - (3 if r["type"] == "page" else 0)
        out.append((s, opens.get(k, 0), r))
    if words and not again and not any(r["type"] != "page" for _, _, r in out) and time.time() - _index[user.sub][0] > 5:
        return await search(user, q, n, again=True)          # (made a moment ago?)
    out.sort(key=lambda x: (-x[0], -x[1], x[2]["name"].lower()))
    res = [{**{k: r[k] for k in ("type", "name", "url", "where")}, "label": label(r["type"]), "star": key(r["url"]) in stars} for _, _, r in out[:n]]
    from . import aiconfig
    if words and (len(words) >= 2 or sum(r["type"] != "page" for r in res) < 3) and aiconfig.allowed(user):   # (AI on for them)
        from . import meaning
        _warm(user)
        got = {key(r["url"]) for r in res}
        for r in (await meaning.safely(by_meaning(q, all_), 2.5))[:8]:
            if key(r["url"]) not in got:
                res.append({**{k: r[k] for k in ("type", "name", "url", "where")}, "label": label(r["type"]) + " · by meaning", "meaning": True,
                            "star": key(r["url"]) in stars})
    return res


async def by_meaning(q: str, rows: list[dict]) -> list[dict]:
    """The person's own index rows, nearest in meaning to q (meaning.py): tables with what's known about them."""
    import urllib.parse as up
    from . import meaning
    items_, tables = [], []
    for r in rows:
        if r["type"] in ("table", "view"):
            u = up.urlsplit(r["url"])
            qs = up.parse_qs(u.query)
            ws, _, place = r["where"].partition(" · ")
            lh = place.rsplit(".", 1)[0]
            tables.append((r, {"pid": r["pid"], "endpoint": u.path.rsplit("/", 1)[-1], "schema": (qs.get("schema") or [""])[0], "name": r["name"],
                               "lakehouse": lh, "workspace": ws, "kind": r["type"]}))
        elif r["type"] != "page":
            items_.append(r)
    texts = [meaning.item_text(r) for r in items_] + await meaning.described([t for _, t in tables], 1.0)
    every = items_ + [r for r, _ in tables]
    return [every[i] for i, _ in await meaning.rank(q, texts)]


_warmed: dict[str, float] = {}


def _warm(user):
    """Their tables and items embedded ahead (at most hourly): the next search by meaning is quick."""
    from . import meaning
    if time.time() - _warmed.get(user.sub, 0) < 3600:
        return
    _warmed[user.sub] = time.time()
    background.start(meaning.warm(user))


# ── the person's own ──────────────────────────────────────────────────────
def starred_urls(sub: str) -> dict[str, float]:
    return {r["url"]: r["at"] for r in db.q("select url, at from item_stars where sub=?", sub)}


def opened_urls(sub: str) -> dict[str, float]:
    return {r["url"]: r["at"] for r in db.q("select url, at from item_opens where sub=?", sub)}


def opened(sub: str, path: str):
    """Somebody opened a page (an item's counts)."""
    k = key(path)
    if not ITEM.match(k) or k.rsplit("/", 1)[-1] == "new":
        return
    db.x("insert or replace into item_opens values (?,?,?)", sub, k, time.time())
    db.x("delete from item_opens where sub=? and url not in (select url from item_opens where sub=? order by at desc limit ?)", sub, sub, KEEP)


def is_item(path: str) -> bool:
    return bool(ITEM.match(key(path))) and not path.endswith("/new")


async def star(user, url: str, on: bool) -> bool:
    """(only something the person has access to)"""
    k = key(url)
    if not on:
        db.x("delete from item_stars where sub=? and url=?", user.sub, k)
        return False
    find = lambda rows: any(key(r["url"]) == k for r in rows)                # noqa: E731
    if not find(await index(user)) and not find(await index(user, fresh=True)):
        return False
    if len(starred_urls(user.sub)) >= MAX_STARS:
        return False
    db.x("insert or replace into item_stars values (?,?,?)", user.sub, k, time.time())
    return True


async def home(user) -> dict:
    by = {key(r["url"]): r for r in await index(user)}
    pick = lambda d, n: [{**by[u], "label": label(by[u]["type"]), "at": at} for u, at in sorted(d.items(), key=lambda x: -x[1]) if u in by][:n]   # noqa: E731
    return {"stars": sorted(pick(starred_urls(user.sub), MAX_STARS), key=lambda r: r["name"].lower())}      # (what was opened last: Recent tabs, in the menu)


# ── renamed, gone ─────────────────────────────────────────────────────────
def renamed(pid: str, old_ref: str, new_ref: str):
    kind, _, old = old_ref.partition(":")
    top = {"notebook": "nb", "model": "ml/models"}.get(kind)
    if top:
        for t in ("item_stars", "item_opens"):
            db.x(f"update or replace {t} set url=? where url=?", f"/w/{pid}/{top}/{new_ref.partition(':')[2]}", f"/w/{pid}/{top}/{old}")
    changed()


def pinned(sub: str) -> set[str]:
    """The workspaces this person starred (shown under Workspaces in the left nav, while they're a member)."""
    return {r["project_id"] for r in db.q("select project_id from workspace_pins where sub=?", sub)}


def pin(sub: str, pid: str, on: bool):
    if on:
        db.x("insert or replace into workspace_pins values (?,?,?)", sub, pid, time.time())
    else:
        db.x("delete from workspace_pins where sub=? and project_id=?", sub, pid)


def forget_workspace(pid: str):
    db.x("delete from workspace_pins where project_id=?", pid)
    for t in ("item_stars", "item_opens"):
        db.x(f"delete from {t} where url=? or substr(url, 1, ?)=?", f"/w/{pid}", len(f"/w/{pid}/"), f"/w/{pid}/")

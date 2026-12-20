"""Branching out: a new workspace from what another one was at some moment of its history, to try something apart from it.

It gets every item as text (definitions.py) with lakehouses of its own: empty, or with read-only shortcuts to the first one's tables
as they are now. Schedules stay off, and connections, secrets, members and data aren't taken along. Pipelines run as the new
workspace's identity, which can't reach the first one; code that still names one of its lakehouses is listed."""
import dataclasses
import json
import re
import time

from . import bundle, config, db, definitions as df, gitcmd as gc, items, localgit, nbstore, pipelines as pl, realtime as rt, recycle, services as svc, shortcuts
from .services import ApiError, Forbidden

MAX_TABLES = 200
SUFFIX = re.compile(r"^[a-z0-9][a-z0-9_]{0,19}$")


def renames(lakehouses: list[str], suffix: str) -> dict[str, str]:
    """The new workspace's lakehouse for each of the first one's; refused before anything is made."""
    s = (suffix or "").strip().lower()
    if not SUFFIX.match(s):
        raise ApiError("The lakehouses' ending: lowercase letters, digits and _ (20 at most).")
    out = {a: f"{a}_{s}" for a in lakehouses}
    for new in out.values():
        if not svc.NAME_RE.match(new):
            raise ApiError(f"{new} is too long for a lakehouse's name: use a shorter ending.")
        if db.q("select 1 from lakehouses where catalog=?", new) or new in config.STATIC_CATALOGS or recycle.lakehouse_taken(new):
            raise ApiError(f"There's a lakehouse {new} already: use another ending.")
    return out


def still_named(files: dict[str, bytes], old: list[str]) -> list[str]:
    """Items that name a lakehouse of the first workspace still (where it couldn't be told from an ordinary word)."""
    out = []
    for p, d in sorted(files.items()):
        top, name = df.split(p)
        text = re.sub(r"\\[ntr]", " ", d.decode("utf-8", "replace"))         # (line ends inside JSON texts)
        hit = [x for x in old if re.search(rf"(?<![\w.]){re.escape(x)}(?!\w)", text, re.I)]
        if top and hit:
            out.append(f"{df.KINDS[top][1]} {name} ({', '.join(hit)})")
    return out


async def then(pid: str, sha: str) -> dict[str, bytes]:
    """Every item as it was in a commit."""
    repo, full = await localgit.resolve(pid, sha)
    t = await gc.tree(repo, full)
    if sum(size for _, size in t.values()) > df.MAX_TOTAL:
        raise ApiError("It's too large to make a workspace of.")
    return {p: await gc.git(repo, "cat-file", "blob", blob) for p, (blob, _) in t.items()}


async def check(user, pid: str, sha: str, name: str, suffix: str) -> tuple[dict[str, bytes], dict[str, str], list[str]]:
    """(the items, the lakehouses' new names, the eventstreams) of a branch that can be made."""
    if not (await nbstore.access(user, pid))[0]:
        raise Forbidden("Workspace not found, or you don't have access to it.")
    if not 1 <= len((name or "").strip()) <= 100:
        raise ApiError("Give the new workspace a name.")
    if any(w["project-name"].lower() == name.strip().lower() for w in await svc.workspaces(user)):
        raise ApiError("You have a workspace of that name already.")
    files = await then(pid, sha)
    try:
        spec = json.loads(files.get("workspace.json") or b"{}")
    except ValueError:
        spec = {}
    lakehouses = [x for x in spec.get("lakehouses") or [] if isinstance(x, str) and svc.NAME_RE.match(x)]
    quota = svc.workspace_quota(user)
    if quota is not None and svc.workspaces_created(user) >= quota:
        raise ApiError("You can't create more workspaces: ask a platform admin.")
    return files, renames(lakehouses, suffix), [x for x in spec.get("eventstreams") or [] if isinstance(x, str)]


async def make(user, pid: str, source_name: str, sha: str, name: str, suffix: str, data: str = "shortcuts") -> dict:
    """{pid, log: [{what, ok, message}], warnings}."""
    files, m, streams = await check(user, pid, sha, name, suffix)
    name, log = name.strip(), []
    note = lambda what, message, ok=True: log.append({"what": what, "ok": ok, "message": message})      # noqa: E731
    new = await svc.create_workspace(user, name)
    try:
        return await _fill(user, pid, new, source_name, sha, name, m, streams, files, data, log)
    except Exception as e:                                   # noqa: BLE001 — it's there: whoever asked is told where
        note("The rest", str(e)[:300] or type(e).__name__, False)
        return {"pid": new, "log": log, "warnings": []}


async def _fresh(user):
    """(a token lasts five minutes, this may take longer)"""
    if not getattr(user, "sid", ""):
        return user
    from . import auth
    left = float(user.claims.get("exp") or 0) - time.time()
    tok = await auth.renewed(user) if left < 120 else None
    return dataclasses.replace(user, token=tok) if tok else user


async def _fill(user, pid, new, source_name, sha, name, m, streams, files, data, log) -> dict:
    note = lambda what, message, ok=True: log.append({"what": what, "ok": ok, "message": message})      # noqa: E731
    made = {}
    for old, lh in m.items():
        try:
            await svc.create_lakehouse(user, new, lh)
            made[old] = lh
        except Exception as e:                               # noqa: BLE001 — one doesn't stop the others
            note(f"Lakehouse {lh}", str(e)[:200], False)
    if data == "shortcuts":
        there = [t for t in await items.catalog(user) if t["pid"] == pid and t["endpoint"] in made]
        n = 0
        for t in there[:MAX_TABLES]:
            user = await _fresh(user)
            src = f"{t['endpoint']}.{t['schema']}.{t['name']}"
            try:
                await shortcuts.create_table(user, made[t["endpoint"]], t["schema"], t["name"], src)
                n += 1
            except Exception as e:                           # noqa: BLE001 — one table doesn't stop the others
                note(f"Shortcut to {src}", str(e)[:200], False)
        note("Tables", f"{n} read-only shortcut{'s' if n != 1 else ''} to the tables as they are now")
        if len(there) > MAX_TABLES:
            note("Tables", f"{len(there) - MAX_TABLES} more tables got none", False)
    user = await _fresh(user)
    if streams:
        try:
            if pl.identity(new) is None:
                await pl.enable(user, new, name)
            await rt.enable(new, pl.identity(new))
            for s in streams:
                await rt.create_topic(new, s)
            note("Eventstreams", f"{', '.join(streams)}: made, empty")
        except Exception as e:                               # noqa: BLE001
            note("Eventstreams", str(e)[:200], False)
    user = await _fresh(user)
    mine = df.renamed({p: d for p, d in files.items() if p != "workspace.json"}, m)
    for x in await df.apply(user, new, name, mine, schedules=False):
        top, n = df.split(x["path"])
        if not x["ok"]:
            note(f"{df.KINDS[top][1]} {n}" if top else x["path"], x["message"], False)
        else:
            note(f"{df.KINDS[top][1]} {n}" if top else x["path"], x["message"])
    warnings = still_named(mine, list(m))
    localgit.touched(new, user.username, user.sub)
    try:
        await localgit.settle(new, user, f"Branched out from {source_name} as of {sha[:8]}")
    except ApiError as e:
        note("History", str(e)[:200], False)
    return {"pid": new, "log": log, "warnings": warnings}


def summary(r: dict) -> str:
    bad = [x for x in r["log"] if not x["ok"]]
    out = f"Made. {sum(x['ok'] for x in r['log'])} things taken along"
    if bad:
        out += f"; {len(bad)} not: " + "; ".join(f"{x['what']}: {x['message']}" for x in bad[:12])
    if r["warnings"]:
        out += ". Check these, they still name the first workspace's lakehouses: " + "; ".join(r["warnings"][:12])
    return out[:1900]

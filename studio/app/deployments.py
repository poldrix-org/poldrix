"""Deployment pipelines (Fabric): 2 to 5 workspaces as stages (dev, test, prod). Between a stage and the
next, items are compared as text (definitions.py) and the chosen ones are copied over, as the person.

Every stage has its own lakehouses: a mapping per step says which lakehouse of the next stage stands
for which; names in pipelines, notebooks, queries and agents are rewritten (before comparing, too).
Schedules, triggers, a library's active value set and data stay each stage's own.

Anyone with a role in a stage's workspace sees the deployment pipeline (not someone who only reaches it through a
table shared with them or a shortcut's source: Lakekeeper lists those workspaces too); comparing needs a role in both
workspaces, deploying needs to write in the next one, changing it needs to write in all of them."""
import json
import re
import time

from . import db, definitions as df, nbstore, services as svc
from .services import ApiError, Forbidden

SCHEMA = """
create table if not exists deployments (id integer primary key autoincrement, name text, stages text, maps text, created_by text, at real);
create table if not exists deployment_runs (id integer primary key autoincrement, deployment_id integer, at real, by text, source text, target text, log text,
  source_pid text, target_pid text);
"""
KEEP_RUNS = 50


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        have = {r[1] for r in c.execute("pragma table_info(deployment_runs)")}
        for col in ("source_pid", "target_pid"):
            if col not in have:
                c.execute(f"alter table deployment_runs add column {col} text")


def _row(r: dict) -> dict:
    return {**r, "stages": json.loads(r["stages"]), "maps": json.loads(r["maps"] or "{}")}


def before_production() -> set[str]:
    """The workspaces that are a dev or test stage: in a deployment pipeline, and never the last stage of one."""
    early, last = set(), set()
    for r in db.q("select stages from deployments"):
        pids = [s.get("pid") for s in json.loads(r["stages"] or "[]")]
        early |= set(pids[:-1])
        last |= set(pids[-1:])
    return {p for p in early - last if p}


async def list_for(user) -> list[dict]:
    mine = {w["project-id"]: w["project-name"] for w in await svc.my_workspaces(user)}    # (a role there: not a share's reach)
    out = []
    for r in db.q("select * from deployments order by name"):
        d = _row(r)
        if any(s["pid"] in mine for s in d["stages"]):
            out.append({**d, "stages": [{**s, "name": mine[s["pid"]]} if s["pid"] in mine else {"pid": "", "label": s["label"], "name": None} for s in d["stages"]],
                        "maps": {k: v for k, v in d["maps"].items() if all(p in mine for p in k.split(">"))}})       # (nothing of what they can't see)
    return out


def _raw(did: int) -> dict:
    return _row(db.q("select * from deployments where id=?", did)[0])


async def get(user, did: int) -> dict:
    d = next((d for d in await list_for(user) if d["id"] == did), None)
    if d is None:
        raise ApiError("Deployment pipeline not found.")
    return d


async def _may_write(user, pid: str) -> bool:
    return (await nbstore.access(user, pid))[1]


async def save(user, did: int | None, name: str, stages: list[dict]) -> int:
    name = " ".join((name or "").split())
    if not 1 <= len(name) <= 100:
        raise ApiError("Give it a name (100 characters at most).")
    st = [{"pid": str(s.get("pid") or ""), "label": " ".join(str(s.get("label") or "").split())[:30]} for s in stages if s.get("pid")]
    if not 2 <= len(st) <= 5 or len({s["pid"] for s in st}) != len(st):
        raise ApiError("2 to 5 different workspaces.")
    for i, s in enumerate(st):
        s["label"] = s["label"] or ("Development", "Test", "Production", "Stage 4", "Stage 5")[i if len(st) > 2 or i == 0 else 2]
    old = _raw(did)["stages"] if did and await get(user, did) else []
    for pid in {s["pid"] for s in (*st, *old)}:
        if not await _may_write(user, pid):
            raise Forbidden("You need contributor access in every stage's workspace.")
    if did:
        from . import audit
        audit.renamed(_raw(did)["name"], name)
        db.x("update deployments set name=?, stages=? where id=?", name, json.dumps(st), did)
        return did
    return db.x("insert into deployments (name, stages, maps, created_by, at) values (?,?,?,?,?)", name, json.dumps(st), "{}", user.username, time.time())


async def delete(user, did: int) -> str:
    d = await get(user, did)
    there = {p["project-id"] for p in (await svc.lk(await svc._ops(), "GET", "/project-list"))["projects"]}
    for s in _raw(did)["stages"]:
        if s["pid"] in there and not await _may_write(user, s["pid"]):       # (a workspace that's gone has nobody to ask)
            raise Forbidden("You need contributor access in every stage's workspace.")
    db.x("delete from deployments where id=?", did)
    db.x("delete from deployment_runs where deployment_id=?", did)
    return d["name"]


def step(d: dict, i: int) -> tuple[dict, dict]:
    if not 0 <= i < len(d["stages"]) - 1:
        raise ApiError("No such step.")
    a, b = d["stages"][i], d["stages"][i + 1]
    for s in (a, b):
        if not s["name"]:
            raise ApiError(f"You can't see the workspace of {s['label']}.")
    return a, b


def mapping(d: dict, i: int) -> dict[str, str]:
    return dict((d["maps"].get(f"{d['stages'][i]['pid']}>{d['stages'][i + 1]['pid']}")) or {})


async def _lakehouses(user, pid) -> list[str]:
    return sorted(lh["sql_endpoint"] for lh in await svc.lakehouses(user, pid) if lh.get("sql_endpoint"))


async def set_mapping(user, did: int, i: int, pairs: dict[str, str], create: bool = False) -> list[str]:
    """Which lakehouse of the next stage stands for which; `create`: make the ones that aren't there (empty)."""
    d = await get(user, did)
    a, b = step(d, i)
    if not await _may_write(user, b["pid"]):
        raise Forbidden(f"You need contributor access in {b['name']}.")
    if not await svc.in_workspace(user, a["pid"]):
        raise Forbidden(f"You need a role in {a['name']} ({a['label']}).")
    have, mine, made = set(await _lakehouses(user, b["pid"])), set(await _lakehouses(user, a["pid"])), []
    clean = {}
    for k, v in pairs.items():
        v = (v or "").strip().lower()
        if k not in mine or not v:
            continue
        if v not in have:
            if not create:
                raise ApiError(f"{b['name']} has no lakehouse {v}.")
            await svc.create_lakehouse(user, b["pid"], v)
            have.add(v)
            made.append(v)
        clean[k] = v
    maps = {**_raw(did)["maps"], f"{a['pid']}>{b['pid']}": clean}
    db.x("update deployments set maps=? where id=?", json.dumps(maps), did)
    return made


async def compare(user, did: int, i: int) -> dict:
    d = await get(user, did)
    a, b = step(d, i)
    for s in (a, b):                                      # (both stages' items are read: a role in each)
        if not await svc.in_workspace(user, s["pid"]):
            raise Forbidden(f"You need a role in {s['name']} ({s['label']}).")
    m = mapping(d, i)
    src, notes = await df.export(user, a["pid"])
    dst, theirs = await df.export(user, b["pid"])
    new = df.renamed(src, m)
    skip = df.left_out(notes, theirs)                     # (there, but not as text)
    rows = [r for r in df.compare(new, dst, schedules=False) if r["path"] not in skip]
    lh_a, lh_b = await _lakehouses(user, a["pid"]), await _lakehouses(user, b["pid"])
    for r in rows:
        if r["path"] in src:
            r["unmapped"] = _unmapped(src[r["path"]], lh_a, lh_b, m)
    return {"rows": rows, "notes": notes, "lakehouses": lh_a, "target_lakehouses": lh_b, "mapping": m, "new": new, "old": dst, "source": a, "target": b}


def _unmapped(data: bytes, lh_a, lh_b, m) -> list[str]:
    """The source's lakehouses an item names that have no counterpart yet."""
    text = data.decode("utf-8", "replace")
    return [x for x in lh_a if x not in m and x not in lh_b and re.search(rf"(?<!\w){re.escape(x)}(?!\w)", text)]


async def _may_take(user, source: dict, files: dict[str, bytes]):
    """Deploying copies an item to where the person reads all of it: refused for what the source doesn't show them."""
    if (await nbstore.access(user, source["pid"]))[1]:
        return
    from . import dataroles
    reader = await dataroles.role_of(user, source["pid"]) == "reader"
    for p, data in files.items():
        if (reader and p.startswith("reports/")) or df.for_viewer(p, data) != df.for_viewer(p, data, hide=False):
            raise Forbidden(f"{p} holds more than you may read in {source['name']}: somebody with contributor access there deploys it.")


async def diff(user, did: int, i: int, path: str) -> list:
    c = await compare(user, did, i)
    hide = False
    if path.startswith("reports/"):
        from . import dataroles
        for s in (c["source"], c["target"]):
            if await dataroles.role_of(user, s["pid"]) == "reader":
                raise Forbidden("Readers don't open a workspace's reports: ask an admin for the viewer role.")
    for s in (c["source"], c["target"]):                  # (a viewer or reader of either: no step headers or webhooks)
        hide = hide or not (await nbstore.access(user, s["pid"]))[1]

    def norm(files):
        if path not in files:
            return None
        data = df.without_schedules(path, files[path])
        return df.for_viewer(path, data) if hide else data
    return df.diff(norm(c["new"]), norm(c["old"]))


async def deploy(user, did: int, i: int, paths: list[str], remove: list[str] = ()) -> list[dict]:
    c = await compare(user, did, i)
    b = c["target"]
    if not await _may_write(user, b["pid"]):
        raise Forbidden(f"You need contributor access in {b['name']}.")
    rows = {r["path"]: r for r in c["rows"]}
    take = [p for p in paths if p in rows and rows[p]["change"] in ("added", "changed")]
    drop = [p for p in remove if p in rows and rows[p]["change"] == "removed"]
    if not take and not drop:
        raise ApiError("Pick at least one item that differs.")
    await _may_take(user, c["source"], {p: c["new"][p] for p in take})
    lost = sorted({x for p in take for x in rows[p].get("unmapped") or []})
    if lost:
        raise ApiError(f"Say first which lakehouse of {b['name']} stands for {', '.join(lost)}.")
    rules = {dst: (c["source"]["pid"], src) for src, dst in c["mapping"].items()}      # (row and column security: admins of both copy it)
    log = await df.apply(user, b["pid"], b["name"], {p: c["new"][p] for p in take}, drop, schedules=False, rules_from=rules)
    db.x("insert into deployment_runs (deployment_id, at, by, source, target, log, source_pid, target_pid) values (?,?,?,?,?,?,?,?)", did, time.time(), user.username,
         c["source"]["name"], b["name"], json.dumps(log), c["source"]["pid"], b["pid"])
    db.x("delete from deployment_runs where deployment_id=? and id not in (select id from deployment_runs where deployment_id=? order by id desc limit ?)", did, did, KEEP_RUNS)
    return log


def runs(d: dict) -> list[dict]:
    """What was deployed between stages the person can see (`d` as get() gives it)."""
    mine = {s["pid"] for s in d["stages"] if s["name"]}
    return [{**r, "log": json.loads(r["log"])} for r in db.q("select * from deployment_runs where deployment_id=? order by id desc limit 50", d["id"])
            if r["source_pid"] in mine and r["target_pid"] in mine][:20]

"""Workspace export / import (Fabric: Git integration and deployment pipelines, git-friendly).

A bundle is a zip with
  manifest.json   lakehouses, pipelines (steps, schedule), saved queries, eventstreams
  files/<name>    every workspace file (notebooks, scripts, ...), as stored

Import goes into an existing workspace. Lakehouse names are global (they're SQL endpoints), so
an import can rename them (`sales -> sales_test`, or a suffix for all); references in notebooks,
scripts, pipelines and queries are rewritten to match, which is what a dev -> test -> prod
promotion needs. Data is not part of a bundle; tables come from running the pipelines.
"""
import asyncio
import io
import json
import re
import time
import zipfile

from . import connections as cn, db, folders, limits, nbstore, pipelines as pl, realtime as rt, services as svc
from .auth import User
from .services import ApiError

FORMAT = "poldrix-workspace/1"
MAX_BUNDLE = 100 * 1024 * 1024
MAX_FILES = 500 * 1024 * 1024         # of one unpacked
TEXT_EXT = (".ipynb", ".py", ".sql", ".txt", ".md", ".json", ".yaml", ".yml")


def _called(steps: list[dict]) -> list[str]:
    return [s["target"][5:] for s in pl.all_steps(steps) if s.get("kind") == "pipeline" and str(s.get("target", "")).startswith("name:")]


def _callees_first(pipelines: list[dict]) -> list[dict]:
    """Pipelines that others run come before those."""
    from collections import Counter, defaultdict
    there = Counter(p["name"] for p in pipelines)
    wait, users = [], defaultdict(list)                    # (per pipeline: how many of those it runs aren't out yet)
    for i, p in enumerate(pipelines):
        needs = {n for n in _called(p["steps"]) if n in there and n != p["name"]}
        wait.append(len(needs))
        for n in needs:
            users[n].append(i)
    out, done, ready = [], set(), [i for i, n in enumerate(wait) if not n]
    while ready:
        out += ready
        done.update(ready)
        then = []
        for i in ready:
            there[pipelines[i]["name"]] -= 1
            if not there[pipelines[i]["name"]]:
                for u in users[pipelines[i]["name"]]:
                    wait[u] -= 1
                    if not wait[u]:
                        then.append(u)
        ready = sorted(then)
    return [pipelines[i] for i in out + [i for i in range(len(pipelines)) if i not in done]]      # (those that run each other: as they came)


def _named_actions(pid: str, steps: list[dict]) -> list[dict]:
    """Alerts' "run a pipeline" actions with the pipeline's name (its id means nothing elsewhere)."""
    from . import alerts
    names = {p["id"]: p["name"] for p in pl.list_for(pid)}

    def named(s):
        acts = alerts.actions_of(s)
        if s.get("kind") == "pipeline" and str(s.get("target", "")).isdigit():
            s["target"] = "name:" + names.get(int(s["target"]), "")
        if s.get("kind") == "alert" and acts:
            s["actions"] = json.dumps([{**a, "name": names.get(a["pipeline"], "")} if a.get("kind") == "pipeline" and not a.get("workspace") else a for a in acts])
        return s
    return pl.map_steps(steps, named)


async def export(user: User, pid: str, ws_name: str) -> bytes:
    lakehouses = [lh["sql_endpoint"] for lh in await svc.lakehouses(user, pid) if lh.get("sql_endpoint")]
    manifest = {
        "format": FORMAT, "workspace": ws_name, "exported_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "lakehouses": sorted(lakehouses),
        "pipelines": [{"name": p["name"], "schedule": p["schedule"], "steps": _named_actions(pid, p["steps"]),
                       "settings": {"parameters": p["settings"]["parameters"], "parallel": p["settings"]["parallel"],       # (not the webhook: it may hold a token;
                                    "schedules": p["settings"]["schedules"]}}        # nor triggers: they name this workspace's items)
                      for p in pl.list_for(pid) if not any(s["kind"] == "report" for s in p["steps"])],    # (subscriptions are personal)
        "queries": [{"name": q["name"], "target": q["target"], "sql": q["sql"],
                     **({"mode": "visual", "spec": json.loads(q["spec"])} if q.get("mode") == "visual" and q.get("spec") else {})}
                    for q in db.q("select * from queries where project_id=? order by name", pid)],
        "eventstreams": [],
        "files": [],
        # definitions only: passwords never leave the workspace
        "connections": [{k: c[k] for k in ("name", "kind", "host", "port", "database", "username")}
                        for c in cn.list_for(pid)],
    }
    if rt.info(pid):
        manifest["eventstreams"] = sorted(t["short"] for t in await rt.topics(pid))
    manifest["folders"] = await _folders_out(user, pid, ws_name)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        files = await nbstore.list_files(pid)
        if sum(f["size"] for f in files) > MAX_FILES:
            raise ApiError(f"The workspace's notebooks and files are over {MAX_FILES // 2**20} MB: too much for a bundle. Keep data in a lakehouse's Files.")
        for f in files:
            data, _ = await nbstore.read(pid, f["name"])
            await asyncio.to_thread(z.writestr, f"files/{f['name']}", data)
            manifest["files"].append(f["name"])
        z.writestr("manifest.json", json.dumps(manifest, indent=2))
    return buf.getvalue()


def parse_renames(suffix: str, pairs: str, names: list[str]) -> dict[str, str]:
    out = {n: n + suffix for n in names} if suffix else {}
    for part in re.split(r"[,\n]", pairs or ""):
        if "=" in part:
            a, b = (x.strip() for x in part.split("=", 1))
            if a and b:
                out[a] = b
    for new in out.values():
        if not svc.NAME_RE.match(new):
            raise ApiError(f"invalid lakehouse name {new!r}")
    return {a: b for a, b in out.items() if a != b}


MAX_RENAMED, MOST_NAMED = 64_000_000, 600_000             # characters of a text with names in it; names in it


def rewrite(text: str, renames: dict[str, str], code: bool = False) -> str:
    """Lakehouse names replaced where they are one: before a schema and table in SQL (lh.schema.table; SCHEMA lh.schema), as a
    JSON "lakehouse", in "runs on: lakehouse:lh". In code (notebooks, scripts) also lh.table, poldrix.lakehouse("lh"),
    "lh/Files/…", and the whole of a quoted text, for names that can't be an ordinary word (both have
    a _ or a digit). In one pass: a new name is never replaced again."""
    if not renames:
        return text
    n = "(" + "|".join(re.escape(a) for a in sorted(renames, key=len, reverse=True)) + ")"
    word = r"[A-Za-z0-9_$]+"
    part = rf'(?:{word}|\\?"{word}\\?")'
    start = r'(?:(?<![\w.\"$])|(?<=(?<!\\)\\[ntr]))'               # (also after a line end inside a JSON text)
    here = [rf"{start}{n}(?=\.{part}\.{part})", rf'(?<![\w.])(?:(?<=")){n}(?=\\?"\.{part}\.{part})', rf'(?<="lakehouse": "){n}(?=")', rf"(?<=lakehouse:){n}(?![\w])",
            rf'(?<=")(?<!\\"){n}(?=\.{word}\.{word}")']                # (a JSON text that is a table: an agent's, a model's, a chart's)
    # (what comes before the name here is looked at up to 200 characters back)
    after = [(r'(?i:\b(?:schemas?|use)\s+(?:if\s+(?:not\s+)?exists\s+)?)(?:\\?")?\Z', rf'{n}(?=(?:\\?")?\.{part})'),
             (r'(?i:\b(?:schemas|tables)\s+(?:from|in)\s+)(?:\\?")?\Z', rf'{n}(?=(?:\\?")?(?:\.{part}|\s|;|$|\\?"))')]
    if code:
        here += [rf"(?<![\w.$]){n}(?=\.{word})", rf"(?<=lakehouse\([\"']){n}(?=[\"'])", rf'(?<=lakehouse\(\\"){n}(?=\\")', rf"(?<![\w.]){n}(?=/(?:Files|Tables)\b)",
                 rf'(?<="default_lakehouse_name": "){n}(?=")', rf'(?<="name": "){n}(?=")']
        odd = [a for a, b in renames.items() if all(re.search(r"[_0-9]", x) for x in (a, b))]
        if odd:
            o = "(" + "|".join(re.escape(a) for a in sorted(odd, key=len, reverse=True)) + ")"
            here += [rf"(?<=['\"]){o}(?=['\"])", rf'(?<=\\"){o}(?=\\")', rf"(?<=\\'){o}(?=\\')"]

    at = []
    for a in renames:
        k = text.find(a)
        while k >= 0:
            at.append(k)
            if len(at) > MOST_NAMED:
                raise ApiError(f"A text names these lakehouses over {MOST_NAMED:,} times: they can't be renamed in it.")
            k = text.find(a, k + 1)
    if not at:
        return text
    if len(text) > MAX_RENAMED:
        raise ApiError(f"A file of over {MAX_RENAMED // 1_000_000} million characters names these lakehouses: they can't be renamed in it.")
    plain = re.compile("|".join(f"(?:{h})" for h in here))
    after = [(re.compile(a), re.compile(b)) for a, b in after]
    out, done = [], 0
    for k in sorted(set(at)):
        if k < done:
            continue
        m = plain.match(text, k)
        if not m:
            before = text[max(0, k - 200):k]
            m = next((m for a, b in after if (m := b.match(text, k)) and a.search(before)), None)
        if m:
            out += [text[done:k], renames[m[0]]]
            done = m.end()
    return "".join([*out, text[done:]])


def _rewrite_step(step: dict, renames: dict[str, str]) -> dict:
    s = dict(step)
    if s.get("lakehouse") in renames:
        s["lakehouse"] = renames[s["lakehouse"]]
    if s.get("sql"):
        s["sql"] = rewrite(s["sql"], renames)
    return s


async def _folders_out(user, pid, ws_name) -> dict:
    """{"paths": [...every folder...], "items": {"<type>:<name>": "A / B"}}: by name, since ids
    differ between workspaces (Studio-only folders, see folders.py)."""
    from . import items
    placed, paths = folders.placement(pid), dict(folders.tree(pid))
    out = {}
    for it in await items.workspace_items(user, pid, ws_name):
        f = placed.get(it.get("ref"))
        if f in paths:
            out[f"{it['type']}:{it['name']}"] = paths[f]
    return {"paths": sorted(paths.values(), key=str.lower), "items": out}


MAX_FOLDERS = 1000                 # folder paths in a bundle (each creation scans the workspace's folders)


async def _folders_in(user, pid, ws_name, spec: dict, renames: dict, log: list):
    from . import items
    ids = {p.lower(): fid for fid, p in folders.tree(pid)}
    paths = spec.get("paths") or []
    if not isinstance(paths, list) or len(paths) > MAX_FOLDERS:
        log.append(f"folders: skipped (more than {MAX_FOLDERS})")
        return
    for path in paths:
        parent, sofar = None, []
        for part in [x.strip() for x in str(path).split(" / ") if x.strip()]:
            sofar.append(part)
            key = " / ".join(sofar).lower()
            if key not in ids:
                try:
                    ids[key] = folders.create(pid, parent, part)
                    log.append(f"folder {' / '.join(sofar)}: created")
                except ApiError as e:
                    log.append(f"folder {' / '.join(sofar)}: skipped ({e})")
                    break
            parent = ids[key]
    want = spec.get("items") or {}
    for it in await items.workspace_items(user, pid, ws_name):
        name = it["name"]
        old = next((o for o, n in renames.items() if n == name), name) if it["type"] == "lakehouse" else name
        path = want.get(f"{it['type']}:{old}")
        if path and it.get("ref") and path.lower() in ids:
            folders.place(pid, it["ref"], ids[path.lower()])


async def import_(user: User, pid: str, ws_name: str, data: bytes, renames_suffix: str = "",
                  renames_pairs: str = "", overwrite: bool = False) -> list[str]:
    if len(data) > MAX_BUNDLE:
        raise ApiError("Bundle too large (max 100 MB).")
    try:
        z = zipfile.ZipFile(io.BytesIO(data))
        infos = z.infolist()
        # no zip bombs: bounded entry count and unpacked sizes, checked before anything is read
        if len(infos) > 2000 or sum(i.file_size for i in infos) > MAX_FILES \
                or any(i.file_size > 200 * 1024 * 1024 for i in infos):
            raise ApiError("Bundle too large once unpacked (max 2000 files, 500 MB).")
        if z.getinfo("manifest.json").file_size > 50 * 1024 * 1024:
            raise ApiError("Its manifest.json is too large (max 50 MB).")
        m = json.loads(limits.light(z.read("manifest.json"), 1_000_000))
    except (zipfile.BadZipFile, KeyError, ValueError):
        raise ApiError("Not a workspace bundle (zip with manifest.json).")
    if m.get("format") != FORMAT:
        raise ApiError(f"Unsupported bundle format {m.get('format')!r}.")
    renames = parse_renames(renames_suffix.strip(), renames_pairs, m.get("lakehouses", []))
    log = []

    # lakehouses
    mine = {lh["sql_endpoint"] for lh in await svc.lakehouses(user, pid) if lh.get("sql_endpoint")}
    for old in m.get("lakehouses", []):
        new = renames.get(old, old)
        if new in mine:
            log.append(f"lakehouse {new}: exists")
            continue
        await svc.create_lakehouse(user, pid, new)        # fails clearly if the name is taken elsewhere
        log.append(f"lakehouse {new}: created" + (f" (was {old})" if new != old else ""))

    # files (notebooks, scripts, ...)
    existing = {f["name"] for f in await nbstore.list_files(pid)}
    for name in m.get("files", []) if renames else ():     # (before the first is written)
        if name.lower().endswith(TEXT_EXT):
            body = await asyncio.to_thread(z.read, f"files/{name}")
            if (times := sum(body.count(a.encode()) for a in renames)) > MOST_NAMED or times and len(body) > MAX_RENAMED:
                raise ApiError(f"{name} is too large, or names the lakehouses too often, to rename them in it: nothing was imported. Keep data in a "
                               "lakehouse's Files, or import without renaming.")
    for name in m.get("files", []):
        if name in existing and not overwrite:
            log.append(f"file {name}: kept existing")
            continue
        body = z.read(f"files/{name}")
        if name.lower().endswith(TEXT_EXT) and any(a.encode() in body for a in renames):
            body = (await asyncio.to_thread(rewrite, body.decode("utf-8"), renames, True)).encode("utf-8")
        await nbstore.write(pid, name, body, by=user.username)
        log.append(f"file {name}: {'replaced' if name in existing else 'added'}")

    # saved queries
    have_q = {q["name"]: q["id"] for q in db.q("select id, name from queries where project_id=?", pid)}
    from . import items
    for q in m.get("queries", []):
        if q["name"] in have_q and not overwrite:
            log.append(f"query {q['name']}: kept existing")
            continue
        target = q["target"]
        if target.startswith("lakehouse:") and target[10:] in renames:
            target = "lakehouse:" + renames[target[10:]]
        spec = q.get("spec") if q.get("mode") == "visual" and isinstance(q.get("spec"), dict) else None
        sql = rewrite(q["sql"], renames)
        if spec:                                             # (a visual query: its steps on the lakehouses here, compiled again)
            from . import visualquery as vq
            spec = vq.clean(json.loads(rewrite(json.dumps(spec, ensure_ascii=False), renames)))     # (lakehouse names, in SQL too)
            try:
                sql = (await vq.compiled(user, pid, spec))[0]
            except ApiError:                                 # (its tables aren't here yet: the SQL it came with)
                pass
            target = f"lakehouse:{spec['source']['lakehouse']}"
        items.save_query(pid, have_q.get(q["name"]), q["name"], target, sql, user, mode="visual" if spec else "sql", spec=spec)
        log.append(f"query {q['name']}: {'replaced' if q['name'] in have_q else 'added'}")

    # pipelines (run as the workspace identity: create it if needed)
    if m.get("pipelines") and pl.identity(pid) is None:
        await pl.enable(user, pid, ws_name)
        log.append("workspace identity: created")
    have_p = {p["name"]: p["id"] for p in pl.list_for(pid)}
    have_c = {c["name"] for c in cn.list_for(pid)}
    for c in m.get("connections", []):
        if c["name"] not in have_c:
            log.append(f"connection {c['name']} ({c['kind']} {c['host']}/{c['database']}, user {c['username']}): "
                       "not imported (no password in bundles); add it under Connections")
    changed = False
    for p in _callees_first(m.get("pipelines", [])):
        if any(s.get("kind") == "report" for s in p["steps"]):
            continue
        used = {c["name"] for c in m.get("connections", []) if cn.steps_use(p["steps"], c["name"])}
        missing = sorted((used | {s["connection"] for s in pl.all_steps(p["steps"]) if s.get("connection")}) - have_c)
        if missing:
            log.append(f"pipeline {p['name']}: skipped, needs connection {', '.join(missing)} (import again after adding it)")
            continue
        if p["name"] in have_p:
            if not overwrite:
                log.append(f"pipeline {p['name']}: kept existing")
                continue
            pl.delete(pid, have_p[p["name"]])
        here = {x["name"]: x["id"] for x in pl.list_for(pid)}
        gone = [n for n in _called(p["steps"]) if n not in here]
        if gone:
            log.append(f"pipeline {p['name']}: skipped, runs the pipeline {', '.join(gone)}, which isn't here")
            continue
        p = {**p, "steps": pl.map_steps(p["steps"], lambda s: {**s, "target": str(here[s["target"][5:]])}
                                        if s.get("kind") == "pipeline" and str(s.get("target", "")).startswith("name:") else s)}
        pl.create(pid, p["name"], pl.map_steps(p["steps"], lambda s: _rewrite_step(s, renames)),
                  p.get("schedule") or "", user, p.get("settings"))
        changed = True
        log.append(f"pipeline {p['name']}: {'replaced' if p['name'] in have_p else 'added'}")
    if changed:                                   # alerts that run a pipeline: the one of that name here
        from . import alerts
        ids = {x["name"]: x["id"] for x in pl.list_for(pid)}
        added = {p["name"] for p in m.get("pipelines", [])}
        for x in pl.list_for(pid):
            def local(s):
                acts = alerts.actions_of(s)
                if s.get("kind") == "alert" and acts:
                    s["actions"] = json.dumps([{**a, "pipeline": ids.get(a["name"], 0)} if a.get("kind") == "pipeline" and a.get("name") else a for a in acts])
                return s
            if x["name"] in added:
                steps = pl.map_steps(x["steps"], local)
                if steps != x["steps"]:
                    db.x("update pipelines set steps=? where id=?", json.dumps(steps), x["id"])

    # eventstreams
    if m.get("eventstreams"):
        if rt.info(pid) is None:
            log.append("eventstreams skipped: enable real-time in this workspace first, then import again")
        else:
            have_t = {t["short"] for t in await rt.topics(pid)}
            for short in m["eventstreams"]:
                if short not in have_t:
                    await rt.create_topic(pid, short)
                    log.append(f"eventstream {short}: created")
    if m.get("folders"):
        await _folders_in(user, pid, ws_name, m["folders"], renames, log)
    return log

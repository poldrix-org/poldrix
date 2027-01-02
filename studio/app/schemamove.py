"""Moving tables to another schema of the same lakehouse (docs/best-practices.md: layers are schemas, bronze_<source>,
silver_<area>, gold_<subject>), with nobody who reads them noticing: the layout of a lakehouse made before the practice
can be put right.

The plan (read-only, shown first) lists each table with its new schema and what it is (a table, a lake view, a view, a
table shortcut), what blocks the move (a name taken in the new schema, a product's own schema, a schema that isn't
there), the data products holding moved tables, and the lake views reading them.

Applying it (an admin of the workspace):
1. a table is renamed in the catalog (its history, snapshots and grants stay: it's the same table); a lake view is made
   again at its new place and the old one dropped; a view is made again (reading moved tables where they are) and the old
   one dropped; a table shortcut is made at its new place (the old one stays: it forwards already);
2. Studio's records follow (descriptions, owners, rules, quality, contracts, certification, lineage, shares, data access
   roles), and the shares and rules are written again for the new names;
3. data products holding moved tables: their definitions and versions name the new place, and their views (the
   product's own and every subscriber's) are made again over it;
4. a forwarding name (a table shortcut) takes each old name, so every query, item and report keeps working; lake views
   anywhere that read a moved table are made again to read it where it is, and the workspaces' items that name a moved
   table in full are rewritten (handover.rewrite_elsewhere);
5. it's recorded as a hand-over within the lakehouse (handovers.moved_as), so forwarding names are retired as any other
   (plan_retire_forwarding: once nothing has used them for 30 days).
"""
import json
import re
import time

from . import db, lakefiles, services as svc
from .services import ApiError, _q

PART = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


async def _objects(ops, lh: str, schema: str) -> dict[str, str]:
    """{name: "table" | "view"} of a schema (Trino's information schema)."""
    _, rows = await svc.run_sql(ops, f"SELECT table_name, table_type FROM {_q(lh)}.information_schema.tables WHERE table_schema = '{schema}'")
    return {r[0]: ("view" if str(r[1]).upper() == "VIEW" else "table") for r in rows}


async def _resolve(ops, lh: str, moves: list[dict]) -> tuple[list[tuple[str, str, str]], list[str]]:
    """[(schema, table, new schema)] from moves [{"from": "schema" | "schema.table", "to": "new_schema"}], and problems."""
    out, problems = [], []
    for m in moves:
        src, to = str(m.get("from") or "").strip().lower(), str(m.get("to") or "").strip().lower()
        if not PART.match(to):
            problems.append(f"{to!r} isn't a schema name (lowercase letters, digits, _)")
            continue
        s, _, t = src.partition(".")
        if not PART.match(s) or (t and not PART.match(t)):
            problems.append(f"{src!r}: give a schema or schema.table")
            continue
        if s.startswith("product_") or to.startswith("product_"):
            problems.append(f"{src}: product_ schemas are the data products' (made by subscribing)")
            continue
        objs = await _objects(ops, lh, s)
        if not objs:
            problems.append(f"no schema {s} with tables in {lh}")
            continue
        if t and t not in objs:
            problems.append(f"no table {s}.{t} in {lh}")
            continue
        from . import shortcuts                                       # (a whole schema: its tables and views; table shortcuts
        def stays(x, s=s, to=to):                                    # name another team's data, they stay unless named;
            cut = shortcuts.get(lh, "table", f"{s}.{x}")             # a forwarding name to the new place: a move half-done)
            return bool(cut) and (cut.get("source") or {}).get("table") != f"{lh}.{to}.{x}"
        out += [(s, x, to) for x in sorted(objs) if s != to and (x == t if t else not stays(x))]
    seen = {}
    for s, t, to in out:
        if (to, t) in seen and seen[(to, t)] != s:
            problems.append(f"{seen[(to, t)]}.{t} and {s}.{t} would both be {to}.{t}")
        seen[(to, t)] = s
    return out, problems


async def plan(user, lakehouse: str, moves: list[dict]) -> dict:
    import hashlib
    from . import handover, lakeviews, products as pr, shortcuts
    lh = lakehouse.strip().lower()
    pid = lakefiles.project_of(lh)
    if not pid:
        raise ApiError(f"No lakehouse {lakehouse!r}.")
    await handover._admin(user, pid, "move tables to another schema")
    from . import productviews
    await productviews.try_refresh(pid, force=True)                  # (views made in SQL: Studio knows them all)
    ops = await svc._ops()
    tables, problems = await _resolve(ops, lh, moves)
    kinds, taken = {}, []
    cache: dict[str, dict] = {}
    for s, t, to in tables:
        if to not in cache:
            cache[to] = await _objects(ops, lh, to)
        objs = cache.setdefault(s, await _objects(ops, lh, s))
        cut = shortcuts.get(lh, "table", f"{s}.{t}")
        kinds[(s, t)] = ("shortcut" if cut else "lake view" if lakeviews.get(lh, s, t) else "view" if objs.get(t) == "view" else "table")
        if t in cache[to]:                                           # (a move that stopped half-way: it carries on)
            if cut and (cut.get("source") or {}).get("table") == f"{lh}.{to}.{t}":
                kinds[(s, t)] = "moved"                              # (renamed already, the old name forwards: records follow)
            elif kinds[(s, t)] == "lake view" and lakeviews.get(lh, to, t):
                kinds[(s, t)] = "lake view, made there"
            else:
                taken.append(f"{to}.{t}")
    problems += [f"{x} exists already" for x in taken]
    keys = {(lh, s, t) for s, t, _ in tables}
    try:                                                             # (an eventhouse sink writes it: the sink names the table)
        from . import realtime
        sunk = await realtime.sink_tables()
    except Exception:                                                # noqa: BLE001
        sunk = frozenset()
    problems += [f"{s}.{t}: an eventhouse sink writes it (make the sink again at the new place first, then move it)"
                 for s, t, _ in tables if (lh, s, t) in sunk]
    for s, t, _ in tables:                                           # (what a lake view reads must be there to make it again)
        if kinds[(s, t)] == "lake view":
            for d in lakeviews.get(lh, s, t)["deps"]:
                d = tuple(x.lower() for x in d)
                if d in keys:
                    continue
                try:
                    await svc.run_sql(user, f"SELECT * FROM {_q(*d)} LIMIT 0")
                except ApiError as e:
                    problems.append(f"lake view {s}.{t} reads {'.'.join(d)}, which it can't now ({str(e)[:160]}): put that right first")
    whole = await _whole(ops, lh, tables, cache)
    mirrors = []
    for pipe, st in _mirrors(pid, lh):
        if st.get("target") in whole:
            mirrors.append(f"{pipe['name']}: its mirror lands in {whole[st['target']]} (a fresh copy: its replication starts again)")
        elif any(s == st.get("target") for s, _, _ in tables):
            problems.append(f"pipeline {pipe['name']} mirrors into {st['target']}, of which only some tables move: "
                            f"move the whole schema, or the mirror's tables, together")
    views = [f"{s}.{t}" for s, t in _views_reading(lh, keys)]
    prods = sorted({p["name"] for p in pr.all_products() if p["catalog"] == lh
                    and any((lh, x["schema"], x["table"]) in keys for v in [p] + pr.versions(p["id"]) for x in v["tables"])})
    readers = [".".join((v["catalog"], v["schema"], v["name"])) for v in handover._readers_of_moved(keys)
               if (v["catalog"], v["schema"], v["name"]) not in keys]
    out = {"lakehouse": lh, "moves": [{"table": f"{s}.{t}", "to": f"{to}.{t}", "is": kinds[(s, t)]} for s, t, to in tables],
           "data_products": prods, "lake_views_repointed": sorted(readers), "views_repointed": views,
           "schemas_moved_whole": whole, "mirrors_retargeted": mirrors, "problems": problems,
           "notes": ["Each old name keeps working as a forwarding name (a table shortcut) until it's retired "
                     "(plan_retire_forwarding, once nothing has used it for 30 days)."]}
    out["plan_id"] = hashlib.sha256(json.dumps({"lakehouse": lakehouse, **{k: out[k] for k in ("moves", "data_products", "lake_views_repointed", "views_repointed",
                                                                    "mirrors_retargeted")}}, sort_keys=True).encode()).hexdigest()[:16]
    return out


async def _whole(ops, lh: str, tables: list[tuple[str, str, str]], cache: dict[str, dict]) -> dict[str, str]:
    """{schema: new schema} for the schemas all of whose own objects move, to one schema (other teams' table shortcuts in it
    stay where they are)."""
    from . import shortcuts
    to: dict[str, set] = {}
    for s, _, t2 in tables:
        to.setdefault(s, set()).add(t2)
    out = {}
    for s, tos in to.items():
        if len(tos) != 1:
            continue
        objs = cache.get(s)
        if objs is None:
            objs = cache[s] = await _objects(ops, lh, s)
        rest = set(objs) - {t for s_, t, _ in tables if s_ == s}
        if all(shortcuts.get(lh, "table", f"{s}.{x}") for x in rest):
            out[s] = next(iter(tos))
    return out


def _mirrors(pid: str, lh: str) -> list[tuple[dict, dict]]:
    """[(pipeline, mirror step)] of the workspace's mirrors landing in the lakehouse."""
    from . import forwarding, pipelines as pl
    return [(p, st) for p in pl.list_for(pid) for st in forwarding._steps(p["steps"]) if st.get("kind") == "mirror" and st.get("lakehouse") == lh]


def _views_reading(lh: str, keys) -> list[tuple[str, str]]:
    """The lakehouse's own views (not moving, not a product's) that name a moving table: made again over its new place."""
    from . import handover, shortcuts
    moving = {(s, t) for _, s, t in keys}
    out = []
    for r in db.q("select schema_name, view_name, sql from view_defs where catalog=?", lh):
        s, t = r["schema_name"], r["view_name"]
        if (s, t) in moving or s.lower().startswith("product_") or shortcuts.get(lh, "table", f"{s}.{t}"):
            continue
        sql = r["sql"] or ""
        if any(handover.references(sql, *k) or re.search(rf"(?<![\w.`\"]){re.escape(k[1])}\s*\.\s*{re.escape(k[2])}(?![\w`\"])", sql, re.I)
               for k in keys):
            out.append((s, t))
    return sorted(out)


async def _remake_view(user, lh: str, s: str, t: str, keys: dict[tuple, tuple], ops):
    """A view of the lakehouse made again where it is, naming moved tables at their new place (in full, and as
    schema.table where its default lakehouse is this one); its column comments as they were."""
    from . import handover, productviews
    await productviews.load(lh, s, t, ops)
    d = productviews.get(lh, s, t) or {}
    ddl = await productviews.create_statement(lh, s, t, ops, docs_apart=True)
    docs = await productviews.column_docs(lh, s, t, ops)
    body = re.sub(r"^\s*CREATE (OR REPLACE )?VIEW", "CREATE OR REPLACE VIEW", ddl, count=1, flags=re.I)
    dcat = d.get("default_catalog") or lh
    for old, new in keys.items():
        body = handover.rewrite_reference(body, old, new)
        if dcat == lh:
            body = re.sub(rf"(?<![\w.`\"]){re.escape(old[1])}\s*\.\s*{re.escape(old[2])}(?![\w`\"])", f"{new[1]}.{new[2]}", body, flags=re.I)
    await svc.run_sql(user, body, catalog=dcat, schema=d.get("default_schema") or s, limit=1)
    for col, doc in docs.items():
        await svc.run_sql(user, f"COMMENT ON COLUMN {_q(lh, s, t, col)} IS '{doc.replace(chr(39), chr(39) * 2)}'")
    await productviews.load(lh, s, t, ops)


def handover_rows(old: tuple) -> bool:
    """Whether Studio still keeps records under a table's old name (a move that stopped before they followed)."""
    from . import handover
    for t in handover.KEYED + handover.KEYED_PID + handover.KEYED_RENAMED:
        try:
            if db.q(f"select 1 from {t} where catalog=? and schema_name=? and table_name=? limit 1", *old):
                return True
        except Exception:                                            # noqa: BLE001
            pass
    for t in handover.REFS:
        try:
            if db.q(f"select 1 from {t} where ref=? limit 1", "table:" + ".".join(old)):
                return True
        except Exception:                                            # noqa: BLE001
            pass
    return False


def _rekey_shares(old: tuple, new: tuple):
    for t in ("table_shares", "table_shares_ended", "table_grants", "product_shares"):
        try:
            db.x(f"update or ignore {t} set schema_name=? where catalog=? and schema_name=? and table_name=?", new[1], *old)
        except Exception as e:                                       # noqa: BLE001
            if "no such table" not in str(e):
                raise


def _rekey_products(lh: str, moved: dict[tuple, str]) -> list[dict]:
    """Products' definitions and versions name the moved tables' new schema; the products changed."""
    from . import products as pr
    changed = []
    for p in pr.all_products():
        if p["catalog"] != lh:
            continue
        hit = False
        tabs = p["tables"]
        for x in tabs:
            if (x["schema"], x["table"]) in moved:
                x["schema"], hit = moved[(x["schema"], x["table"])], True
        if hit:
            db.x("update products set tables=? where id=?", json.dumps(tabs), p["id"])
        for r in db.q("select rowid, tables from product_versions where product_id=?", p["id"]):
            vt = json.loads(r["tables"] or "[]")
            if any((x["schema"], x["table"]) in moved for x in vt):
                for x in vt:
                    if (x["schema"], x["table"]) in moved:
                        x["schema"] = moved[(x["schema"], x["table"])]
                db.x("update product_versions set tables=? where rowid=?", json.dumps(vt), r["rowid"])
                hit = True
        if hit:
            changed.append(pr.get(p["id"]))
    return changed


async def _remake_product_views(p: dict, user, log: list[str]):
    """The product's own views of every live version, and each active subscriber's, over the tables where they are now."""
    from . import productlife, products as pr, productsubs as ps
    from . import productdefiner
    for x in productlife.live(p["id"]):
        v = ps.version_of(p, x["major"], x["minor"])
        try:
            if pr.cant_subscribe(p, v["tables"]):                     # (nobody else reads it: its views run as their reader)
                await pr._run(p, user, [pr.view_sql(p, t, t["columns"], x["major"], x["minor"]) for t in v["tables"]])
            elif not await productdefiner.ensure(p, v):              # (made again as the workspace, their rules restated)
                why = "; ".join(y["problem"] for y in productdefiner.problems(p) if y["version"] == x["mm"])
                raise ApiError(why or "they can't run as the workspace")
            log.append(f"{p['name']} {x['mm']}: its views read the new place")
        except ApiError as e:
            log.append(f"{p['name']} {x['mm']}: its views couldn't be made again ({str(e)[:200]}); they read the forwarding names")
    from . import services as svc
    ops = await svc._ops()
    for s in ps.of_product(p["id"], ("active",)):
        try:
            v = ps.version_of(p, s["major"], s["minor"])
            await ps.grant(p, s, v, ops)                             # (a view moved is a new view: its readers granted it first)
            await ps._fresh_grants(lambda s=s, v=v: ps._run_in(s["to_pid"], s["lakehouse"], [q for _, q in ps.consumer_views(p, s, v)], user))
            await ps.remember_views(p, s, [n for n, _ in ps.consumer_views(p, s, v)], ops)
            log.append(f"{p['name']}: {s['lakehouse']}'s views read the new place")
        except Exception as e:                                       # noqa: BLE001 — (listed: they read the forwarding names)
            log.append(f"{p['name']}: {s['lakehouse']}'s views couldn't be made again ({str(e)[:200]}); they read the forwarding names")


def _rekey_roles(lh: str, moved: dict[tuple, str]) -> bool:
    """Data access roles naming a moved table, or a schema all of whose tables moved to one other schema."""
    by_schema: dict[str, set] = {}
    for (s, _), to in moved.items():
        by_schema.setdefault(s, set()).add(to)
    hit = False
    for r in db.q("select id, tables from data_roles where catalog=?", lh):
        tabs = json.loads(r["tables"] or "[]")
        new = []
        for x in tabs:
            s, _, t = str(x).partition(".")
            if t and (s, t) in moved:
                new.append(f"{moved[(s, t)]}.{t}")
            elif not t and len(by_schema.get(s, ())) == 1:
                new.append(next(iter(by_schema[s])))
            else:
                new.append(x)
        if new != tabs:
            db.x("update data_roles set tables=? where id=?", json.dumps(list(dict.fromkeys(new))), r["id"])
            hit = True
    return hit


TARGET = re.compile(r'("(?:target|table|destination)"\s*:\s*")([a-z_][a-z0-9_]*)\.([a-z_][a-z0-9_]*)(")', re.I)


def retarget(text: str, moved: dict[tuple, str], lh: str = "", whole: dict[str, str] | None = None) -> str:
    """A pipeline's copy steps name where they land as "target": "schema.table" (in the lakehouse the step writes to); its
    mirrors into `lh` name a schema ("target": "schema"), which follows when the whole schema moved (whole)."""
    def sub(m):
        to = moved.get((m.group(2).lower(), m.group(3).lower()))
        return f"{m.group(1)}{to}.{m.group(3)}{m.group(4)}" if to else m.group(0)
    text = TARGET.sub(sub, text)
    if not whole:
        return text
    try:
        doc = json.loads(text)
    except ValueError:
        return text
    hit = []

    def walk(x):
        if isinstance(x, dict):
            if x.get("kind") == "mirror" and x.get("lakehouse") == lh and x.get("target") in whole:
                x["target"] = whole[x["target"]]
                hit.append(1)
            for k, v in x.items():
                if k == "inner" and isinstance(v, str):
                    try:
                        inner = json.loads(v)
                    except ValueError:
                        continue
                    n = len(hit)
                    walk(inner)
                    if len(hit) > n:
                        x[k] = json.dumps(inner)
                else:
                    walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)
    walk(doc)
    if not hit:
        return text
    from . import definitions
    return definitions.dump(doc).decode()


async def _retarget_steps(user, pid: str, lh: str, moved: dict[tuple, str], whole: dict[str, str] | None = None) -> list[str]:
    """The workspace's pipelines whose steps land in a moved table land at its new place (writing to a forwarding name
    would fail: it's a view). Only pipelines whose steps write to this lakehouse: the workspace's only one, or named. A
    mirror into a schema that moved whole lands in the new one (its replication starts again there: a fresh copy).
    Dataflows' own pipelines are made from the dataflow (forwarding.repoint changed it)."""
    from . import definitions as df, forwarding
    jobs = copy_jobs_in(pid, lh)
    files, _ = await df.export(user, pid, items_only=True)
    mine = set(forwarding._catalogs(pid))
    made = forwarding._dataflow_pipelines(pid)
    changed = {}
    for path, data in files.items():
        if not path.startswith("pipelines/") or path in made:
            continue
        text = data.decode("utf-8", "replace")
        if not forwarding._defaults_to(text, lh, mine):
            continue
        new = retarget(text, moved, lh, whole)
        if new != text:
            changed[path] = new.encode()
    out = []
    if changed:
        names = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
        for r in await df.apply(user, pid, names.get(pid, pid), changed, schedules=True):
            out.append(f"{r['path']}: " + ("its steps land at the new place" if r["ok"] else f"NOT changed ({r['message']})"))
        out += keep_copy_jobs(pid, jobs, moved)
    return out


def copy_jobs_in(pid: str, lh: str) -> dict[int, dict]:
    """{pipeline id: its copy job} of the workspace's copy jobs into `lh`, before a move rewrites their steps."""
    from . import pipelines as pl
    return {p["id"]: p["settings"]["copy_job"] for p in pl.list_for(pid)
            if isinstance(p["settings"].get("copy_job"), dict) and p["settings"]["copy_job"].get("lakehouse") == lh}


def keep_copy_jobs(pid: str, jobs: dict[int, dict], moved: dict[tuple, str]) -> list[str]:
    """A copy job names one schema for all its tables, and its steps land there; a move rewrites the steps' targets
    only, and steps that no longer match their job make the pipeline a plain one (pipelines._keep_job). So a job whose
    tables all moved to one schema names that schema, if its steps are then exactly the job's again. A job whose tables
    went to different schemas can't say so: it stays a plain pipeline, and the log says why."""
    from . import copyjobs, pipelines as pl
    out = []
    for pipeline_id, job in jobs.items():
        try:
            p = pl.get(pid, pipeline_id)
        except ApiError:
            continue
        if copyjobs.is_copy_job(p):                   # (its steps weren't changed)
            continue
        to = {moved.get((str(job.get("schema") or "").lower(), str(t.get("target") or "").lower())) for t in job.get("tables") or []}
        if None in to or len(to) != 1:
            if to - {None}:
                out.append(f"{p['name']}: a plain pipeline now (its copy job's tables went to different schemas)")
            continue
        new = {**job, "schema": to.pop()}
        if not copyjobs.matches(pid, new, p["steps"]):
            out.append(f"{p['name']}: a plain pipeline now (its steps aren't its copy job's any more)")
            continue
        db.x("update pipelines set settings=? where project_id=? and id=?",
             json.dumps({**p["settings"], "copy_job": new}), pid, pipeline_id)
        out.append(f"{p['name']}: its copy job lands in {new['schema']}")
    return out


async def apply(user, lakehouse: str, moves: list[dict], plan_id: str = "") -> dict:
    from . import audit, dataroles, handover, lakeviews, sharing, shortcuts, tablesecurity
    p = await plan(user, lakehouse, moves)
    if p["problems"]:
        raise ApiError("It can't be moved yet: " + "; ".join(p["problems"]))
    if not plan_id:
        raise ApiError("Look at the plan first (plan_schema_move), then pass its plan_id.")
    if plan_id != p["plan_id"]:
        raise ApiError("Things changed since that plan: look at it again (plan_schema_move).")
    if not p["moves"]:
        raise ApiError("Nothing to move.")
    lh = p["lakehouse"]
    pid = lakefiles.project_of(lh)
    ops = await svc._ops()
    log: list[str] = []
    tables = [(m["table"].split(".")[0], m["table"].split(".")[1], m["to"].split(".")[0], m["is"]) for m in p["moves"]]
    moved = {(s, t): to for s, t, to, _ in tables}
    keys = {(lh, s, t): (lh, to, t) for s, t, to, _ in tables}
    for to in sorted({to for *_, to, _ in tables}):
        await svc.run_sql(user, f"CREATE SCHEMA IF NOT EXISTS {_q(lh, to)}")
    views = {(s, t): lakeviews.get(lh, s, t) for s, t, _, k in tables if k == "lake view"}
    tables = [(s, t, to, "lake view" if k == "lake view, made there" else k) for s, t, to, k in tables]   # (made: only the rest)
    plain = {}
    for s, t, _, k in tables:
        if k == "view":
            from . import productviews                               # (the engine shows no one a view's CREATE: the catalog's)
            await productviews.load(lh, s, t, ops)
            d = productviews.get(lh, s, t) or {}
            plain[(s, t)] = (await productviews.create_statement(lh, s, t, ops, docs_apart=True), d.get("default_catalog") or lh,
                             d.get("default_schema") or s, await productviews.column_docs(lh, s, t, ops))
    # 1. the objects at their new place (tables renamed, views made), in an order that keeps what they read there
    for s, t, to, k in tables:
        if k == "table":
            await svc.run_sql(user, f"ALTER TABLE {_q(lh, s, t)} RENAME TO {_q(lh, to, t)}")
            await shortcuts.create_table(user, lh, s, t, f"{lh}.{to}.{t}")      # (the old name forwards at once)
            log.append(f"{s}.{t} → {to}.{t} (renamed: its history stays; the old name forwards)")
        elif k == "shortcut":
            src = (shortcuts.get(lh, "table", f"{s}.{t}") or {}).get("source", {}).get("table")
            await shortcuts.create_table(user, lh, to, t, src)
            log.append(f"{s}.{t} → {to}.{t} (a shortcut to {src}; the old one stays and forwards)")
    for v in lakeviews.order([x for x in views.values() if x]):
        at = (lh, moved[(v["schema"], v["name"])], v["name"])
        await handover._remake_as_owner(lh, handover.lake_view_statement(v, at, keys), user)
        log.append(f"{v['schema']}.{v['name']} → {at[1]}.{at[2]} (lake view, made again there)")
    for (s, t), (ddl, dcat, dsch, docs) in plain.items():
        body = re.sub(r"^\s*CREATE (OR REPLACE )?VIEW\s+\S+", f"CREATE OR REPLACE VIEW {_q(lh, moved[(s, t)], t)}", ddl, count=1, flags=re.I)
        for old, new in keys.items():
            body = handover.rewrite_reference(body, old, new)
        await svc.run_sql(user, body, catalog=dcat, schema=dsch, limit=1)
        for col, doc in docs.items():                                # (its column comments, as they were)
            await svc.run_sql(user, f"COMMENT ON COLUMN {_q(lh, moved[(s, t)], t, col)} IS '{doc.replace(chr(39), chr(39) * 2)}'")
        await productviews.load(lh, moved[(s, t)], t, ops)
        log.append(f"{s}.{t} → {moved[(s, t)]}.{t} (view, made again there)")
    # 2. Studio's records, shares, rules, roles
    for s, t, to, k in tables:
        old, new = (lh, s, t), (lh, to, t)
        if k == "shortcut":
            continue                                                 # (its records stay with the old name, which stays)
        if k == "moved" and not handover_rows(old):
            continue                                                 # (its records followed already)
        handover._rekey(old, new, pid, renamed=k in ("table", "moved"))
        _rekey_shares(old, new)
        for r in db.q("select catalog, path, source from shortcuts where kind='table'"):          # (shortcuts elsewhere that read it)
            src_ = json.loads(r["source"] or "{}")
            if src_.get("table") == ".".join(old):
                db.x("update shortcuts set source=? where catalog=? and kind='table' and path=?", json.dumps({**src_, "table": ".".join(new)}),
                     r["catalog"], r["path"])
                cs, _, cn = r["path"].partition(".")
                try:
                    await handover._remake(r["catalog"], cs, cn, user)
                    log.append(f"shortcut {r['catalog']}.{r['path']} reads {'.'.join(new)}")
                except Exception as e:                               # noqa: BLE001
                    log.append(f"shortcut {r['catalog']}.{r['path']}: couldn't be made again ({str(e)[:160]})")
        if db.q("select 1 from table_shares where catalog=? and schema_name=? and table_name=? limit 1", lh, to, t):
            tid = await sharing._table_id(ops, lh, to, t)            # (a lake view or view made again is a new table: its id)
            if tid:
                db.x("update table_shares set table_id=? where catalog=? and schema_name=? and table_name=?", tid, lh, to, t)
        await sharing.sync_table(lh, to, t, ops)
    if _rekey_roles(lh, moved):
        await dataroles.sync(lh, ops)
        log.append("data access roles name the new schemas")
    await tablesecurity.refresh([pid])
    # 3. data products over the moved tables
    if plain:                                                        # (views in products: their readers granted the new ones)
        from . import productsubs as ps
        await ps.regrant(lh, ops)
    for prod in _rekey_products(lh, moved):
        await _remake_product_views(prod, user, log)
    # 4. the old names forward; what reads them elsewhere is repointed
    for s, t, to, k in tables:
        if k == "lake view":
            from . import openlineage
            await lakeviews.execute(user, f"DROP MATERIALIZED LAKE VIEW {lh}.{s}.{t}", lh)
            openlineage.forget_table(lh, s, t)
        elif k == "view":
            await svc.run_sql(user, f"DROP VIEW {_q(lh, s, t)}")
        if k in ("lake view", "view"):
            await shortcuts.create_table(user, lh, s, t, f"{lh}.{to}.{t}")
    svc.write_opa_data()
    remade = 0
    for s, t in _views_reading(lh, keys):
        try:
            await _remake_view(user, lh, s, t, keys, ops)
            remade += 1
            log.append(f"view {s}.{t} reads the new place")
        except Exception as e:                                       # noqa: BLE001 — (it reads the forwarding names)
            log.append(f"view {s}.{t} still reads the old names (forwarded): {str(e)[:160]}")
    if remade:
        from . import productsubs as ps
        await ps.regrant(lh, ops)                                    # (a view in a product: its readers granted it again)
    for v in handover._readers_of_moved(set(keys) | set(keys.values())):
        k_ = (v["catalog"], v["schema"], v["name"])
        if k_ in keys.values() or not any(tuple(d) in keys for d in v["deps"]):
            continue
        try:
            await handover._remake_as_owner(v["catalog"], handover.lake_view_statement(v, k_, keys), user)
            log.append(f"lake view {'.'.join(k_)} reads the new place")
        except ApiError as e:
            log.append(f"lake view {'.'.join(k_)} still reads the old names (forwarded): {str(e)[:160]}")
    names = [f"{s}.{t}" for s, t, _, k in tables if k != "shortcut"]
    hid = db.x("insert into handovers (at, by, source_pid, target_pid, source_lh, target_lh, tables, items, log, moved_as) values (?,?,?,?,?,?,?,?,?,?)",
               time.time(), user.username, pid, pid, lh, lh, json.dumps(names), "[]", json.dumps(log),
               json.dumps({f"{s}.{t}": f"{to}.{t}" for s, t, to, k in tables if k != "shortcut"}))
    # items anywhere naming a moved table (in full; and as schema.table in this workspace) name its new place
    from . import forwarding
    r = await forwarding.repoint(user, lh, names, apply=True)
    log += r.get("log", [])
    log += [f"{x['workspace']}: {x['item']} kept the old name ({x['why']})" for x in r.get("kept", [])]
    log += await _retarget_steps(user, pid, lh, moved, p["schemas_moved_whole"])
    audit.record(user.username, user.sub, "studio", "Moved tables to another schema", pid=pid, target=lh,
                 detail={"moves": [f"{s}.{t} → {to}.{t}" for s, t, to, _ in tables]})
    return {"moved": [f"{s}.{t} → {to}.{t}" for s, t, to, _ in tables], "record": hid, "log": log}

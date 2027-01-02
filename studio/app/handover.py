"""Hand-overs (docs/sharing.md, "A hand-over that breaks nothing"): chosen tables of one lakehouse, with the items that
build them, move to another workspace's lakehouse, and nobody who reads them notices.

The plan (read-only, shown first) says what moves and what it touches:
- the tables, and the items that write them (lineage, plus any named): pipelines and notebooks;
- tables those items read that stay behind: from the source lakehouse they get table shortcuts in the target (the items'
  lakehouse names are rewritten to the target's, so `core.dim_date` must still resolve there); from elsewhere, a share with
  the target workspace when it can't read them yet;
- what blocks it: an item that also writes a table outside the move, a shortcut named as a table, a table in a data product,
  a name taken in the target;
- the consumers: workspaces it's shared with, table shortcuts that read it, other workspaces' items that name it in full;
- what's carried: row and column rules, quality checks, descriptions, owners, glossary terms, certification, contracts,
  private-data findings; rules that name people who aren't in the target workspace (they'd stop matching: use groups).

Applying it (someone who administers both workspaces):
1. the tables are made in the target (same columns and partitioning) and their rows copied;
2. Studio's records of each table move to its new name (and workspace);
3. the new table is shared with every workspace the old one was (by "hand-over": no reason asked, it keeps existing reach),
   and with the source workspace (its own items keep reading through the forwarding shortcut); table shortcuts that read the
   old table are re-pointed to the new one (their names stay: consumers notice nothing);
4. the old table is dropped (restorable from the dropped tables) and a forwarding shortcut takes its name;
5. the items move (deployment's text definitions, lakehouse names rewritten, with their schedules); the source's go to the
   recycle bin;
6. other workspaces' items that name an old table in full are rewritten to the new name (a shortcut can't forward across
   workspaces: another workspace can't open a view in the source's catalog).

A moved table starts a new history: its old snapshots stay with the dropped table. Every hand-over is recorded."""
import asyncio
import hashlib
import json
import re
import time

from . import db, lakefiles, services as svc
from .services import ApiError, _q

SCHEMA = """
create table if not exists handovers (id integer primary key autoincrement, at real, by text, source_pid text, target_pid text,
  source_lh text, target_lh text, tables text, items text, log text);
"""
BY = "hand-over"
# Studio's records keyed by a table's (catalog, schema_name, table_name); those with a project_id move workspace too
KEYED = ("table_contracts", "table_columns", "private_scans", "private_columns", "table_maintenance", "storage_tables", "schema_changes",
         "table_restores", "private_json_paths", "private_schema_seen")
# … and those of its snapshots (month locks are tags, branches are branches of the Iceberg table): only a renamed table keeps them
KEYED_RENAMED = ("period_locks", "iceberg_branches")
KEYED_PID = ("table_security", "quality_tables")
# … and by ref 'table:<catalog>.<schema>.<table>' with a project_id
REFS = ("asset_info", "column_info", "cert_requests", "item_marks", "doc_drafts")


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        if "moved_as" not in {r[1] for r in c.execute("pragma table_info(handovers)")}:
            c.execute("alter table handovers add column moved_as text")     # (schemamove.py: {"schema.table": "new_schema.table"})


def _fq(lh: str, s: str, t: str) -> str:
    return f"{lh}.{s}.{t}"


def _split(name: str) -> tuple[str, str]:
    parts = name.strip().lower().split(".")
    if len(parts) != 2 or not all(re.fullmatch(r"[a-z_][a-z0-9_]*", p) for p in parts):
        raise ApiError(f"Tables as schema.table: {name!r}.")
    return parts[0], parts[1]


def references(text: str, lh: str, schema: str, table: str) -> bool:
    return bool(_ref_re(lh, schema, table).search(text))


def _ref_re(lh: str, schema: str, table: str) -> re.Pattern:
    """A table named in full: lh.schema.table, quoted ("lh"."schema"."table", `lh`.`schema`.`table`, JSON-escaped quotes too)."""
    parts = [re.escape(x) for x in (lh, schema, table)]
    plain = r"(?<![\w$.])" + r"\.".join(parts) + r"(?![\w$])"
    q = r'(?:\\?")'
    quoted = r"\.".join(f"{q}{p}{q}" for p in parts)
    back = r"\.".join(f"`{p}`" for p in parts)
    return re.compile(f"(?i:{plain})|{quoted}|{back}")


def rewrite_reference(text: str, old: tuple[str, str, str], new: tuple[str, str, str]) -> str:
    """A text with every full-name reference to `old` pointing at `new`, in the quoting it had."""
    def put(m):
        s = m[0]
        if s.startswith("`"):
            return ".".join(f"`{x}`" for x in new)
        if '"' in s:
            q = '\\"' if s.startswith('\\"') else '"'
            return ".".join(f"{q}{x}{q}" for x in new)
        return ".".join(new)
    return _ref_re(*old).sub(put, text)


async def _admin(user, pid: str, what: str):
    await svc.require(user, pid, "read_grants", what)


async def _is_table(ops, lh: str, s: str, t: str) -> bool:
    from . import sharing
    return bool(await sharing._table_id(ops, lh, s, t))


def _builders(lh: str, tables: list[tuple[str, str]], src_pid: str) -> tuple[list[dict], list[str]]:
    """The pipelines and notebooks of the source workspace that wrote these tables (lineage); notes for writers elsewhere."""
    from . import openlineage, pipelines as pl
    found, notes = {}, []
    for s, t in tables:
        for w in openlineage.into(lh, s, t):
            if w["via_kind"] == "pipeline":
                pid_ = w["via"].split(":", 1)[0]
                p = pl.get(src_pid, int(pid_)) if pid_.isdigit() else None
                if p:
                    found[f"pipeline:{p['id']}"] = {"kind": "pipeline", "id": p["id"], "name": p["name"]}
                else:
                    notes.append(f"{s}.{t} was written by pipeline {w['via']}, which isn't in this workspace (left as it is)")
                nb = w["via"].split(":", 1)[1] if ":" in w["via"] else ""
                if nb:
                    found.setdefault(f"notebook:{nb.rsplit('/', 1)[-1]}", {"kind": "notebook", "name": nb.rsplit("/", 1)[-1].removesuffix(".ipynb")})
            elif w["via_kind"] == "notebook":
                name = w["via"].rsplit("/", 1)[-1].removesuffix(".ipynb")
                found[f"notebook:{name}"] = {"kind": "notebook", "name": name}
    return list(found.values()), notes


def _item_writes(item: dict) -> set[str]:
    """Tables an item wrote (lineage), as catalog.schema.table."""
    via = str(item["id"]) if item["kind"] == "pipeline" else None
    rows = db.q("select out_catalog, out_schema, out_table, via_kind, via from lineage_writes")
    out = set()
    for r in rows:
        if item["kind"] == "pipeline" and r["via_kind"] == "pipeline" and r["via"].split(":", 1)[0] == via:
            out.add(_fq(r["out_catalog"], r["out_schema"], r["out_table"]))
        if item["kind"] == "notebook" and r["via_kind"] in ("notebook", "pipeline") and r["via"].rsplit("/", 1)[-1].removesuffix(".ipynb") == item["name"] \
                and (r["via_kind"] == "notebook" or ":" in r["via"]):
            out.add(_fq(r["out_catalog"], r["out_schema"], r["out_table"]))
    return out


def _file_of(item: dict) -> str:
    from . import definitions as df
    return f"pipelines/{df.safe(item['name'])}.json" if item["kind"] == "pipeline" else f"notebooks/{df.safe(item['name'])}.ipynb"


def _named(items: list[str], src_pid: str) -> list[dict]:
    """Items named by the person: "pipeline:<name or id>" or "notebook:<name>"."""
    from . import pipelines as pl
    out = []
    for x in items or []:
        kind, _, name = str(x).partition(":")
        if kind == "pipeline":
            p = next((p for p in pl.list_for(src_pid) if p["name"] == name or str(p["id"]) == name), None)
            if not p:
                raise ApiError(f"No pipeline {name!r} in the source workspace.")
            out.append({"kind": "pipeline", "id": p["id"], "name": p["name"]})
        elif kind == "notebook" and name:
            out.append({"kind": "notebook", "name": name.removesuffix(".ipynb")})
        else:
            raise ApiError(f"Items as pipeline:<name> or notebook:<name>: {x!r}.")
    return out


def quality_steps_emptied(src: str, src_pid: str, moved: list[tuple], builders: list[dict]) -> list[dict]:
    """Quality checks steps of the source workspace's pipelines that would have nothing left to check: a table's checks go
    with it, so a step naming a moved table, or checking a lakehouse whose checked tables all move, checks nothing after."""
    from . import pipelines as pl, quality
    checked = {(t["schema_name"], t["table_name"]) for t in quality.list_for(src_pid, src)}
    left = checked - set(moved)
    going = {b["id"] for b in builders if b.get("kind") == "pipeline" and b.get("id")}
    out = []
    for p in db.q("select id, name, steps from pipelines where project_id=?", src_pid):
        if p["id"] in going:
            continue
        for st in pl.all_steps(json.loads(p["steps"] or "[]")):
            if st.get("kind") != "quality" or str(st.get("lakehouse") or "").lower() != src:
                continue
            target = str(st.get("target") or "").lower()
            if target:
                if tuple(target.split(".")[-2:]) not in moved:
                    continue
                what = f"checks {target}, which moves with its checks"
            elif checked and not left:
                what = f"checks every table of {src} that has checks, and they all move"
            else:
                continue
            then = "it will warn that there's nothing to check" if st.get("mode") == "warn" else "it will fail: nothing to check"
            out.append({"pipeline": p["name"], "step": st.get("name") or "quality", "lakehouse": src, "target": target,
                        "note": f"Pipeline {p['name']}'s quality step {st.get('name') or ''} {what}: {then} (remove the step, or check "
                                "the tables in the target workspace's pipeline)"})
    return out


def _product_reads(p: dict) -> set[tuple[str, str]]:
    """Every (schema, table) of its lakehouse a product holds or reads: its draft's and each live version's tables, and what
    their views read (productviews.reach): a subscription shares those."""
    from . import productlife, productviews
    sets = [p.get("tables") or []] + [x.get("tables") or [] for x in productlife.live(p["id"])]
    out = set()
    for tabs in sets:
        tabs = [x for x in tabs if isinstance(x, dict) and x.get("schema") and x.get("table")]
        out |= {(str(x["schema"]).lower(), str(x["table"]).lower()) for x in tabs}
        r = productviews.reach(p, tabs)
        out |= {(str(s).lower(), str(t).lower()) for k in ("tables", "views") for s, t in r[k]}
    return out


async def plan(user, source_lakehouse: str, tables: list[str], target_lakehouse: str, items: list[str] | None = None) -> dict:
    """What a hand-over would do (nothing changes). `problems` non-empty: it can't be applied as it is."""
    from . import definitions as df, products, sharing, shortcuts, tablesecurity
    src, dst = source_lakehouse.strip().lower(), target_lakehouse.strip().lower()
    src_pid, dst_pid = lakefiles.project_of(src), lakefiles.project_of(dst)
    if not src_pid or not dst_pid:
        raise ApiError("No such lakehouse.")
    if src == dst:
        raise ApiError("Pick another lakehouse to hand over to.")
    await _admin(user, src_pid, "hand over tables")
    await _admin(user, dst_pid, "take over tables")
    names = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    moved = list(dict.fromkeys(_split(t) for t in tables))
    if not moved:
        raise ApiError("Name at least one table.")
    ops = await svc._ops()
    problems, notes, replaced = [], [], []
    for s, t in moved:
        if shortcuts.get(src, "table", f"{s}.{t}"):
            problems.append(f"{s}.{t} is a shortcut: hand over its source instead")
        elif not await _is_table(ops, src, s, t):
            problems.append(f"There's no table {s}.{t} in {src}")
        cut = shortcuts.get(dst, "table", f"{s}.{t}")
        if cut and (cut["source"] or {}).get("table") == _fq(src, s, t):
            replaced.append(f"{s}.{t}")                               # (the target read it through a shortcut: the table takes its place)
        elif cut or await _is_table(ops, dst, s, t):
            problems.append(f"{dst} has {s}.{t} already")
    for p in products.all_products():
        if p.get("catalog") == src:
            inside = _product_reads(p)
            for s, t in moved:
                if (s, t) in inside:
                    problems.append(f"{s}.{t} is in the data product {p['name']}: hand it over before it's a product, or move the product first")
    for s, t in moved:
        # (a subscription's share of it, whatever the product's definition says now: the hand-over would make it a
        #  permanent share the subscription's end no longer takes back)
        if db.q("select 1 from product_shares where catalog=? and schema_name=? and table_name=? limit 1", src, s, t):
            problems.append(f"{s}.{t} is shared through a data product's subscriptions: it can't be handed over while they last")
    builders, more = _builders(src, moved, src_pid)
    notes += more
    known = {(b["kind"], b["name"]) for b in builders}
    builders += [b for b in _named(items or [], src_pid) if (b["kind"], b["name"]) not in known]
    moving = {_fq(src, s, t) for s, t in moved}
    for b in builders:
        extra = sorted(_item_writes(b) - moving)
        if extra:
            problems.append(f"{b['kind'].capitalize()} {b['name']} also writes {', '.join(extra)}: hand those over too, or split it first")
    # what the items read that stays behind
    files, _ = await df.export(user, src_pid, items_only=True)
    stays_here, elsewhere = set(), set()
    for b in builders:
        text = files.get(_file_of(b))
        if text is None:
            problems.append(f"{b['kind'].capitalize()} {b['name']} isn't in the source workspace's items")
            continue
        for m in re.finditer(r"(?<![\w$.])([a-z_][a-z0-9_]*)\.([a-z_][a-z0-9_]*)\.([a-z_][a-z0-9_$]*)(?![\w$])", text.decode("utf-8", "replace"), re.I):
            lh, s, t = (x.lower() for x in m.groups())
            if lakefiles.project_of(lh) is None:
                continue
            if lh == src and (s, t) not in moved:
                stays_here.add((s, t))
            elif lh not in (src, dst):
                elsewhere.add(_fq(lh, s, t))
        for r in db.q("select src from lineage_writes where src_kind='table' and ((via_kind='pipeline' and via like ?) or (via_kind='notebook' and via like ?))",
                      f"{b.get('id', '-')}%", f"%{b['name']}%"):
            lh, _, rest = r["src"].partition(".")
            s, _, t = rest.partition(".")
            if lh == src and (s, t) not in moved:
                stays_here.add((s, t))
            elif lh not in (src, dst) and t:
                elsewhere.add(r["src"])
    from . import lakeviews
    views = {}
    for s_, t_ in moved:
        v = lakeviews.get(src, s_, t_)
        if v:
            views[f"{s_}.{t_}"] = v
            for d in v["deps"]:
                d = tuple(d)
                if d[0] == src and (d[1], d[2]) not in moved:
                    elsewhere.add(_fq(*d))                          # (read in full from the target: a share)
                elif d[0] not in (src, dst):
                    elsewhere.add(_fq(*d))
    readers = [f"{v['catalog']}.{v['schema']}.{v['name']}" for v in _readers_of_moved({(src, s_, t_) for s_, t_ in moved})]
    need_shares = []
    for x in sorted(elsewhere):
        lh, s, t = x.split(".")
        owner = lakefiles.project_of(lh)
        if owner and owner != dst_pid and not any(r["to_pid"] == dst_pid for r in sharing.of_table(lh, s, t)):
            if owner != src_pid and "read_grants" not in await svc.allowed(user, owner):
                # (a hand-over keeps reach the moved items had; it never shares a third team's table on its own: that
                #  team's admins decide, with the share policy)
                problems.append(f"The moved items read {x}, which only its own workspace's admins can share: ask them to "
                                f"share it with the target workspace first (share_table), then plan again")
                continue
            need_shares.append(x)
    # consumers
    consumers = []
    for s, t in moved:
        shared_to = [r["to_pid"] for r in sharing.of_table(src, s, t) if r["table_id"]]
        cuts = [{"lakehouse": r["catalog"], "name": r["path"]} for r in db.q("select catalog, path, source from shortcuts where kind='table'")
                if json.loads(r["source"] or "{}").get("table") == _fq(src, s, t)]
        consumers.append({"table": f"{s}.{t}", "shared_with": [names.get(p, p) for p in shared_to], "shortcuts": cuts})
    # rules naming people who aren't in the target
    dst_roles = await svc.roles(ops, dst_pid)
    for s, t in moved:
        r = db.q("select definition from table_security where catalog=? and schema_name=? and table_name=?", src, s, t)
        if r:
            d = json.loads(r[0]["definition"])
            ppl = {p for x in d.get("rows", []) for p in x.get("people", []) if p != "*" and not str(p).startswith(tablesecurity.GROUP)}
            ppl |= {p for x in d.get("columns", []) for p in x.get("except", []) if not str(p).startswith(tablesecurity.GROUP)}
            gone = sorted(p for p in ppl if p not in dst_roles)
            if gone:
                notes.append(f"{s}.{t}'s row and column rules name {len(gone)} people who aren't in {names.get(dst_pid, dst)}: "
                             "they'd stop matching (add them there, or name a group)")
    emptied = quality_steps_emptied(src, src_pid, moved, builders)
    notes += [e["note"] for e in emptied]
    out = {"source": {"workspace": names.get(src_pid, src_pid), "lakehouse": src}, "target": {"workspace": names.get(dst_pid, dst_pid), "lakehouse": dst},
           "tables": [f"{s}.{t}" for s, t in moved], "items": [{"kind": b["kind"], "name": b["name"]} for b in builders],
           "shortcuts_in_target": sorted(f"{s}.{t}" for s, t in stays_here), "shares_for_target": need_shares, "consumers": consumers,
           "lake_views": sorted(views), "lake_views_repointed": readers, "replaces_shortcuts": replaced,
           "quality_steps_emptied": [{k: v for k, v in e.items() if k != "note"} for e in emptied], "problems": problems, "notes": notes}
    out["plan_id"] = hashlib.sha256(json.dumps({k: out[k] for k in ("source", "target", "tables", "items", "shortcuts_in_target", "shares_for_target", "consumers",
                                                                     "lake_views", "lake_views_repointed", "replaces_shortcuts")},
                                               sort_keys=True).encode()).hexdigest()[:16]
    out["_ids"] = {"source_pid": src_pid, "target_pid": dst_pid, "builders": builders}
    return out


def requalified(v: dict, moves: dict[tuple, tuple]) -> str:
    """A lake view's SELECT (Trino) with every table named in full, moved ones at their new place."""
    import sqlglot
    from sqlglot import exp
    from . import lakeviews
    tree = sqlglot.parse_one(v.get("select_sql") or v.get("select"), read="trino")
    ctes = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    for t in tree.find_all(exp.Table):
        if not t.name or (not t.db and t.name.lower() in ctes):
            continue
        ref = ".".join(p for p in (t.catalog, t.db, t.name) if p)
        dep = lakeviews.resolve(ref if t.db else f"dbo.{t.name}", v["catalog"])
        dep = moves.get(tuple(x.lower() for x in dep), dep)
        t.set("catalog", exp.to_identifier(dep[0]))
        t.set("db", exp.to_identifier(dep[1]))
        if dep[2].lower() != t.name.lower():                    # (moved under another name: a product's view, productswitch.py)
            if not t.alias:
                t.set("alias", exp.TableAlias(this=exp.to_identifier(t.name)))    # (columns qualified by the old name still resolve)
            t.set("this", exp.to_identifier(dep[2]))
    return tree.sql(dialect="trino")


def lake_view_statement(v: dict, at: tuple[str, str, str], moves: dict[tuple, tuple]) -> str:
    """CREATE OR REPLACE MATERIALIZED LAKE VIEW at `at`, as `v` is (constraints, comment), reading moved tables where they are now."""
    cons = ", ".join(f"CONSTRAINT {c['name']} CHECK ({c.get('trino') or c['check']}) ON MISMATCH {c.get('action', 'fail').upper()}"
                     for c in v.get("constraints") or [])
    comment = (v.get("comment") or "").replace("'", "''")
    return (f"CREATE OR REPLACE MATERIALIZED LAKE VIEW {'.'.join(at)}" + (f" ({cons})" if cons else "")
            + (f" COMMENT '{comment}'" if comment else "") + f" AS {requalified(v, moves)}")


def _readers_of_moved(moved_keys: set[tuple]) -> list[dict]:
    """Lake views anywhere that read a moved table (they're made again to read it where it is)."""
    from . import lakeviews
    out = []
    for r in db.q("select catalog from lake_views group by catalog"):
        for v in lakeviews.list_for(r["catalog"]):
            if (v["catalog"], v["schema"], v["name"]) not in moved_keys and any(tuple(d) in moved_keys for d in v["deps"]):
                out.append(v)
    return out


def shown(p: dict) -> dict:
    return {k: v for k, v in p.items() if not k.startswith("_")}


def _rekey(old: tuple[str, str, str], new: tuple[str, str, str], dst_pid: str, renamed: bool = False):
    """Studio's records of a table, to its new name (and workspace). renamed: it's the same Iceberg table, not a copy."""
    for t in KEYED + KEYED_PID + (KEYED_RENAMED if renamed else ()):
        try:
            if db.q(f"select 1 from {t} where catalog=? and schema_name=? and table_name=? limit 1", *old):
                db.x(f"delete from {t} where catalog=? and schema_name=? and table_name=?", *new)   # (made with the new table: the moved record wins)
            db.x(f"update or ignore {t} set catalog=?, schema_name=?, table_name=?{', project_id=?' if t in KEYED_PID else ''} "
                 "where catalog=? and schema_name=? and table_name=?", *new, *([dst_pid] if t in KEYED_PID else []), *old)
        except Exception as e:                                       # noqa: BLE001 — (a module that isn't there: nothing to move)
            if "no such table" not in str(e):
                raise
    o, n = "table:" + _fq(*old), "table:" + _fq(*new)
    for t in REFS:
        try:
            if db.q(f"select 1 from {t} where ref=? limit 1", o):
                db.x(f"delete from {t} where ref=?", n)
            db.x(f"update or ignore {t} set ref=?, project_id=? where ref=?", n, dst_pid, o)
        except Exception as e:                                       # noqa: BLE001
            if "no such table" not in str(e):
                raise
    db.x("update lineage_writes set out_catalog=?, out_schema=?, out_table=? where out_catalog=? and out_schema=? and out_table=?", *new, *old)
    db.x("update lineage_writes set src=? where src_kind='table' and src=?", _fq(*new), _fq(*old))


async def _remake_as_owner(catalog: str, statement: str, user, tries: int = 3):
    """A lake view made as its workspace's identity; refused access is tried again a few seconds later (shares made just
    before reach the permission service within seconds)."""
    from . import lakeviews
    who = await lakeviews.as_owner(catalog, user)
    for attempt in range(tries):
        try:
            return await lakeviews.execute(who, statement, catalog, dialect="trino")
        except ApiError as e:
            if "Access Denied" not in str(e) or attempt == tries - 1:
                raise
            await asyncio.sleep(3)


async def _share(src_pid: str, catalog: str, s: str, t: str, to_pid: str, who: str, ops, keep: dict | None = None):
    """A share the hand-over makes (outside the share policy: it keeps reach that existed)."""
    from . import sharing
    if any(r["to_pid"] == to_pid for r in sharing.of_table(catalog, s, t)):
        return
    tid = await sharing._table_id(ops, catalog, s, t)
    owner = lakefiles.project_of(catalog)
    db.x("insert or ignore into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, warehouse_id, table_id, policy) values (?,?,?,?,?,?,?,?,?,?)",
         owner, catalog, s, t, to_pid, f"{BY} ({who})", time.time(), sharing._warehouse(catalog), tid, "exempt")
    if keep and keep.get("policy") not in (None, "exempt"):          # (a share that moves keeps its terms: reason, end date)
        db.x("update table_shares set by=?, policy=?, reason=?, until=? where catalog=? and schema_name=? and table_name=? and to_pid=?",
             keep.get("by"), keep.get("policy"), keep.get("reason"), keep.get("until"), catalog, s, t, to_pid)
    await sharing.sync_table(catalog, s, t, ops)


async def _undo_made(user, ops, src: str, dst: str, dst_pid: str, done: dict) -> list[str]:
    """Step 1 of a hand-over failed (a pipeline still appends to a table, a lake view can't be made): the target's copies
    and lake views go (out of its dropped tables too, as their rows were the source's, rules and all), their rules and the
    shares made for it are taken back, and shortcuts the tables were to replace are made again. What couldn't be undone."""
    from . import dropped, lakeviews, sharing, shortcuts, tablesecurity
    left: list[str] = []
    gone: set[tuple[str, str]] = set()
    for s, t in done["views"][::-1]:
        try:
            if lakeviews.get(dst, s, t):
                await lakeviews.execute(user, f"DROP MATERIALIZED LAKE VIEW {dst}.{s}.{t}", dst)
                gone.add((s, t))
        except Exception as e:                                       # noqa: BLE001 — (said, not hidden)
            left.append(f"lake view {s}.{t} ({str(e)[:120]})")
    for s, t in done["tables"]:
        try:
            await svc.drop_table(user, dst, s, t)
            gone.add((s, t))
        except Exception as e:                                       # noqa: BLE001
            if "not exist" not in str(e).lower() and "not found" not in str(e).lower():
                left.append(f"table {s}.{t} ({str(e)[:120]})")
    if gone:
        try:
            ids = {x["id"] for x in await dropped.list_for(ops, dst_pid, dst, strict=True) if (x["schema"], x["name"]) in gone
                   and x["at"] >= done["since"] - 60}
            if ids:
                await dropped.purge_many(ops, dst_pid, dst, ids)
        except Exception as e:                                       # noqa: BLE001
            left.append(f"the copies in its dropped tables ({str(e)[:120]})")
    for name in done["held"]:
        tablesecurity.let_go(name)
    for lh, s, t in done["shares"]:
        db.x("delete from table_shares where catalog=? and schema_name=? and table_name=? and to_pid=? and by like ?", lh, s, t, dst_pid, f"{BY} (%")
        try:
            await sharing.sync_table(lh, s, t, ops)
        except Exception as e:                                       # noqa: BLE001
            left.append(f"the share of {lh}.{s}.{t} ({str(e)[:120]})")
    for s, t in done["replaced"]:
        try:
            await shortcuts.create_table(user, dst, s, t, _fq(src, s, t))
        except Exception as e:                                       # noqa: BLE001
            left.append(f"shortcut {s}.{t} to {_fq(src, s, t)} (make it again: {str(e)[:120]})")
    if done["held"] or done["shares"]:
        svc.write_opa_data()
    return left


async def apply(user, source_lakehouse: str, tables: list[str], target_lakehouse: str, items: list[str] | None = None,
                plan_id: str = "", rewrite_consumers: bool = True) -> dict:
    """Do the hand-over that plan() shows (plan_id: the one the person saw; it's refused if things changed since)."""
    from . import audit, definitions as df, pipelines as pl, sharing, shortcuts
    p = await plan(user, source_lakehouse, tables, target_lakehouse, items)
    if p["problems"]:
        raise ApiError("It can't be handed over yet: " + "; ".join(p["problems"]))
    if not plan_id:
        raise ApiError("Look at the plan first (plan_handover), then pass its plan_id.")
    if plan_id != p["plan_id"]:
        raise ApiError("Things changed since that plan: look at it again (plan_handover).")
    src, dst = p["source"]["lakehouse"], p["target"]["lakehouse"]
    src_pid, dst_pid, builders = p["_ids"]["source_pid"], p["_ids"]["target_pid"], p["_ids"]["builders"]
    names = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    moved = [tuple(x.split(".")) for x in p["tables"]]
    log: list[str] = []
    ops = await svc._ops()
    from . import lakeviews
    views = {k: lakeviews.get(src, *k.split(".")) for k in p["lake_views"]}
    moves = {(src, s, t): (dst, s, t) for s, t in moved}
    if (builders or views) and pl.identity(dst_pid) is None:
        await pl.enable(user, dst_pid, names.get(dst_pid, dst))      # (the moved items and refreshes run as it)
    done = {"shares": [], "replaced": [], "held": [], "tables": [], "views": [], "since": time.time()}   # (step 1's: undone if it fails)
    files, plain = {}, [(s, t) for s, t in moved if f"{s}.{t}" not in views]
    try:
        for x in p["shares_for_target"]:                              # (what the moved items and views read, first)
            lh, s, t = x.split(".")
            if not any(r["to_pid"] == dst_pid for r in sharing.of_table(lh, s, t)):
                done["shares"].append((lh, s, t))
            await _share(lakefiles.project_of(lh), lh, s, t, dst_pid, user.username, ops)
            log.append(f"{x} shared with {names.get(dst_pid, dst)} (the moved items read it)")
        # 1. the tables, made and filled; lake views made from their definitions
        files, _ = await df.export(user, src_pid)
        ddl = {f"tables/{dst}.{s}.{t}.sql": files[f"tables/{src}.{s}.{t}.sql"] for s, t in plain if f"tables/{src}.{s}.{t}.sql" in files}
        ddl = {k: bundle_rewrite(v, src, dst) for k, v in ddl.items()}
        for s in sorted({s for s, _ in moved}):
            await svc.run_sql(user, f"CREATE SCHEMA IF NOT EXISTS {_q(dst, s)}")
        for x in p["replaces_shortcuts"]:
            s, t = x.split(".")
            await svc.drop_table(user, dst, s, t, view=True)
            done["replaced"].append((s, t))
            log.append(f"{dst}.{x}: its shortcut makes way for the table")
        from . import tablesecurity               # (the target's tables have their rules before a row is copied into them)
        for s, t in plain:
            if not db.q("select 1 from table_security where catalog=? and schema_name=? and table_name=?", dst, s, t):
                done["held"].append((dst, s, t))
            await tablesecurity.hold_for((src, s, t), (dst, s, t))
        done["tables"] += [(s, t) for s, t in plain if f"tables/{dst}.{s}.{t}.sql" in ddl]     # (made by apply, even half)
        for r in await df.apply(user, dst_pid, names.get(dst_pid, dst), ddl, schedules=False):
            if not r["ok"]:
                raise ApiError(f"Making {r['path']} in {dst}: {r['message']}")
        for s, t in plain:
            if f"tables/{dst}.{s}.{t}.sql" not in ddl:
                await svc.run_sql(user, f"CREATE TABLE {_q(dst, s, t)} AS SELECT * FROM {_q(src, s, t)} WITH NO DATA")
                done["tables"].append((s, t))
            await svc.run_sql(user, f"INSERT INTO {_q(dst, s, t)} SELECT * FROM {_q(src, s, t)}")
        if views:
            svc.write_opa_data()           # (shares made for the target just now, before its identity makes the lake views on them)
        for v in lakeviews.order(list(views.values())):
            done["views"].append((v["schema"], v["name"]))
            await _remake_as_owner(dst, lake_view_statement(v, (dst, v["schema"], v["name"]), moves), user)
            if not lakeviews.get(dst, v["schema"], v["name"]):
                raise ApiError(f"The lake view {v['schema']}.{v['name']} couldn't be made in {dst}: see its lake views' runs")
        for s, t in moved:
            _, a = await svc.run_sql(user, f"SELECT count(*) FROM {_q(src, s, t)}")
            _, b = await svc.run_sql(user, f"SELECT count(*) FROM {_q(dst, s, t)}")
            if a[0][0] != b[0][0]:
                raise ApiError(f"{s}.{t}: {b[0][0]} rows in {dst}, {a[0][0]} in {src} (something still writes it: stop it first)")
            log.append(f"{s}.{t}: {a[0][0]} rows in {dst}" + (" (lake view, refreshed there)" if f"{s}.{t}" in views else " (copied)"))
    except Exception as e:
        left = await _undo_made(user, ops, src, dst, dst_pid, done)
        msg = f"{e}. Nothing was handed over: the old tables are untouched"
        msg += (", and what was made in the target is gone" if not left else
                f"; what couldn't be taken back in {dst}: {'; '.join(left)}")
        raise ApiError(msg) from None
    if views and lakeviews.watching(src).get("on_change") and not lakeviews.watching(dst).get("on_change"):
        lakeviews.set_on_change(dst, True, user.username)
        log.append(f"{dst}'s lake views refresh when what they read changes, as {src}'s did")
    # 2. Studio's records; 3. shares and shortcuts
    for s, t in moved:
        old, new = (src, s, t), (dst, s, t)
        _rekey(old, new, dst_pid)
        reach = {r["to_pid"]: r for r in sharing.of_table(src, s, t)}
        for to in dict.fromkeys(list(reach) + [src_pid]):
            if to != dst_pid:
                await _share(dst_pid, dst, s, t, to, user.username, ops, keep=reach.get(to))
        for r in db.q("select catalog, path, source from shortcuts where kind='table'"):
            src_ = json.loads(r["source"] or "{}")
            if src_.get("table") == _fq(*old):
                db.x("update shortcuts set source=? where catalog=? and kind='table' and path=?", json.dumps({**src_, "table": _fq(*new)}), r["catalog"], r["path"])
                cs, _, cn = r["path"].partition(".")
                try:
                    await _remake(r["catalog"], cs, cn, user)
                    log.append(f"shortcut {r['catalog']}.{r['path']} now reads {_fq(*new)}")
                except Exception as e:                                  # noqa: BLE001 — (listed: someone there makes it again)
                    log.append(f"shortcut {r['catalog']}.{r['path']}: couldn't be made again ({str(e)[:200]}); its record reads {_fq(*new)}")
        for r in sharing.of_table(src, s, t):
            db.x("delete from table_shares where id=?", r["id"])
        await sharing.sync_table(src, s, t, ops)
    # 4. the old tables go; forwarding shortcuts take their names
    for s, t in moved:
        if f"{s}.{t}" in views:
            from . import datagov, openlineage
            await lakeviews.execute(user, f"DROP MATERIALIZED LAKE VIEW {src}.{s}.{t}", src)
            openlineage.forget_table(src, s, t)
            datagov.dropped(src, s, t)
        else:
            await svc.drop_table(user, src, s, t)
        await shortcuts.create_table(user, src, s, t, _fq(dst, s, t))
        log.append(f"{src}.{s}.{t} now forwards to {dst}.{s}.{t} (the old table is in the dropped tables)")
    svc.write_opa_data()               # (the new shares, before other workspaces' identities re-make their lake views on them)
    for v in _readers_of_moved(set(moves.values()) | set(moves)):    # lake views reading a moved one: at its new place
        k = (v["catalog"], v["schema"], v["name"])
        if k in moves.values() or not any(tuple(d) in moves for d in v["deps"]):
            continue
        try:
            await _remake_as_owner(v["catalog"], lake_view_statement(v, k, moves), user)
            log.append(f"lake view {'.'.join(k)} reads the new tables")
        except ApiError as e:
            log.append(f"lake view {'.'.join(k)} still reads the old names (forwarded): {str(e)[:200]}")
    # 5. the items
    if builders:
        for s, t in [tuple(x.split(".")) for x in p["shortcuts_in_target"]]:
            if not shortcuts.get(dst, "table", f"{s}.{t}"):
                await _share(src_pid, src, s, t, dst_pid, user.username, ops)
                await shortcuts.create_table(user, dst, s, t, _fq(src, s, t))
                log.append(f"shortcut {dst}.{s}.{t} → {src}.{s}.{t} (read by the moved items)")
        moving = {_file_of(b): files[_file_of(b)] for b in builders if _file_of(b) in files}
        for r in await df.apply(user, dst_pid, names.get(dst_pid, dst), df.renamed(moving, {src: dst}), schedules=True):
            log.append(f"{r['path']}: {r['message']}" if r["ok"] else f"{r['path']}: NOT moved ({r['message']})")
            if r["ok"]:
                top, name = df.split(r["path"])
                try:
                    log.append(f"{r['path']} in {names.get(src_pid, src)}: " + await df._remove(user, src_pid, top, name))
                except ApiError as e:
                    log.append(f"{r['path']} in {names.get(src_pid, src)}: left ({e})")
    # 6. other workspaces' items that name the old tables in full
    rewritten = []
    if rewrite_consumers:
        rewritten = await rewrite_elsewhere(user, [((src, s, t), (dst, s, t)) for s, t in moved], skip={src_pid, dst_pid})
        log += [f"{x['workspace']}: {x['path']} names the new table" for x in rewritten]
    hid = db.x("insert into handovers (at, by, source_pid, target_pid, source_lh, target_lh, tables, items, log) values (?,?,?,?,?,?,?,?,?)",
               time.time(), user.username, src_pid, dst_pid, src, dst, json.dumps(p["tables"]), json.dumps(p["items"]), json.dumps(log))
    audit.record(user.username, user.sub, "studio", "Handed over tables", pid=src_pid, target=f"{src} → {dst}",
                 detail={"tables": p["tables"], "items": [i["name"] for i in p["items"]], "to": names.get(dst_pid, dst)})
    return {"handover": hid, "tables": p["tables"], "to": f"{names.get(dst_pid, dst)} · {dst}", "log": log}


async def _remake(catalog: str, schema: str, name: str, user, tries: int = 8):
    """A shortcut made again; a grant just made takes a few seconds to reach the query engine ("Access Denied"): wait for it."""
    import asyncio
    from . import shortcuts
    for i in range(tries):
        try:
            return await shortcuts.remake(catalog, schema, name, user)
        except Exception as e:                                       # noqa: BLE001
            if "Access Denied" not in str(e) or i == tries - 1:
                raise
            await asyncio.sleep(5)


def bundle_rewrite(data: bytes, src: str, dst: str) -> bytes:
    from . import bundle
    return bundle.rewrite(data.decode("utf-8"), {src: dst}).encode()


async def rewrite_elsewhere(user, moves: list[tuple[tuple, tuple]], skip: set[str] = frozenset()) -> list[dict]:
    """Items of the workspaces the person can write in that name a moved table in full: rewritten to its new name."""
    from . import definitions as df, nbstore
    out = []
    for w in await svc.workspaces(user):
        pid = w["project-id"]
        if pid in skip or not (await nbstore.access(user, pid))[1]:
            continue
        try:
            files, _ = await df.export(user, pid, items_only=True)
        except ApiError:
            continue
        changed = {}
        for path, data in files.items():
            if path.startswith(("tables/", "lakehouses/")) or path == "workspace.json":
                continue
            text = data.decode("utf-8", "replace")
            new = text
            for old, to in moves:
                new = rewrite_reference(new, old, to)
            if new != text:
                changed[path] = new.encode()
        if changed:
            for r in await df.apply(user, pid, w["project-name"], changed, schedules=True):
                out.append({"workspace": w["project-name"], "path": r["path"], "ok": r["ok"], "message": r["message"]})
    return out


def history(pid: str) -> list[dict]:
    rows = db.q("select * from handovers where source_pid=? or target_pid=? order by at desc", pid, pid)
    return [{**r, "tables": json.loads(r["tables"]), "items": json.loads(r["items"]), "log": json.loads(r["log"])} for r in rows]

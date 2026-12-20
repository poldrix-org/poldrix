"""Retiring forwarding names (docs/sharing.md). A hand-over leaves each moved table's old name in the source lakehouse as
a forwarding shortcut, and shares the moved table back with the source workspace so that name still reads. Once nothing
uses an old name, it can go, and the share back with it, unless the source workspace reads the moved table itself.

plan(): every forwarding name of a lakehouse (from the hand-overs' records), with what still uses it:
- the query history since the hand-over (at most `days` back): who ran queries naming it (people; pipelines, notebooks and
  lake views as the workspace's identity);
- lineage: items that wrote from it;
- lake views reading it (anywhere), table shortcuts reading it, views naming it;
- items of the workspaces you can read (their definitions) naming it in full, or as schema.table in its own lakehouse's
  workspace (a notebook's default lakehouse);
- data products holding it.
A name in use stays: its readers are listed, to repoint first (the moved table's name, or the product's view that the
forwarding name reads now). The share back stays when the source workspace reads the moved table by its new name.

retire(): the names nothing uses, as planned (plan_id): the forwarding shortcut goes and, where nothing else needs it, the
share back. Recorded, so put_back() makes them again (the shortcut reading what it read; the share as it was)."""
import hashlib
import json
import re
import sqlite3
import time

from . import db, lakefiles, services as svc
from .services import ApiError

SCHEMA = """
create table if not exists forwarding_retired (id integer primary key autoincrement, at real, by text, handover_id integer,
  catalog text, schema_name text, table_name text, source text, share text, put_back_at real, put_back_by text);
"""
DAYS = 30
UNREAD = "\0unread"                                       # (in _files: workspaces whose items couldn't be read)


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def names(catalog: str, switched: bool = True) -> list[dict]:
    """The forwarding names of a lakehouse still there: {old, moved_to, reads (its shortcut's source now), handover, at}.
    switched: also the table shortcuts switched to the workspace's own subscription (plan_switch_to_product: an old name
    that reads a data product's view in a lakehouse of the same workspace; "switched": True, no hand-over). A hand-over's
    name switched like that since moves to the view (what the workspace may read now), not the moved table."""
    from . import shortcuts
    out, seen = [], set()
    pid = lakefiles.project_of(catalog)
    own = set(_catalogs(pid)) if pid else {catalog}

    def view_of_own(src: str) -> bool:
        x = src.split(".")
        return len(x) == 3 and x[1].startswith("product_") and x[0] in own
    for h in db.q("select * from handovers where source_lh=? order by at desc", catalog):
        moved_as = json.loads(h.get("moved_as") or "{}")    # (a move to another schema: schemamove.py)
        for st in json.loads(h["tables"] or "[]"):
            s, t = st.lower().split(".", 1)
            cut = shortcuts.get(catalog, "table", f"{s}.{t}")
            if not cut or (s, t) in seen:
                continue
            seen.add((s, t))
            reads = ((cut.get("source") or {}).get("table") or "").lower()
            out.append({"old": f"{catalog}.{s}.{t}", "schema": s, "table": t,
                        "moved_to": reads if view_of_own(reads) else f"{h['target_lh']}.{moved_as.get(f'{s}.{t}', f'{s}.{t}')}",
                        "reads": reads, "handover": h["id"], "at": h["at"],
                        "source_pid": h["source_pid"], "target_pid": h["target_pid"], "target_lh": h["target_lh"]})
    if switched and pid:
        for r in db.q("select path, source, created_at from shortcuts where kind='table' and catalog=? order by path", catalog):
            s, _, t = r["path"].lower().partition(".")
            src = (json.loads(r["source"] or "{}").get("table") or "").lower()
            if (s, t) in seen or s.startswith("product_") or not view_of_own(src):
                continue
            seen.add((s, t))
            out.append({"old": f"{catalog}.{s}.{t}", "schema": s, "table": t, "moved_to": src, "reads": src, "handover": None,
                        "at": r["created_at"] or 0, "source_pid": pid, "target_pid": pid, "target_lh": src.split(".")[0], "switched": True})
    return out


def _who(sub: str, ids: dict[str, str], ws: dict[str, str]) -> str:
    if sub in ids:
        return f"{ws.get(ids[sub], ids[sub])}'s identity (its pipelines, notebooks, lake views)"
    r = db.q("select username, name from sessions where sub=? and username <> '' order by created_at desc limit 1", sub)
    return (r[0]["name"] or r[0]["username"]) if r else sub


def _queries(name: str, since: float, pid: str | None = None) -> list[dict]:
    """The query history's queries naming `name` (catalog.schema.table) in their SQL since then: in full, or as schema.table
    run in that lakehouse. (Its tables are what the engine read: through a view or shortcut, the table underneath, never the
    name the query used.) Statements making or dropping the name itself aren't reads. pid: only queries touching that
    workspace."""
    from . import handover
    cat, s, t = name.split(".")
    try:
        rows = db.q("select sub, at, catalog, type, sql, projects from trino_queries where at >= ? and lower(sql) like ?"
                    + (" and projects like ?" if pid else ""), since, f"%{t}%", *([f"%,{pid},%"] if pid else []))
    except sqlite3.OperationalError as e:                 # (no history kept here; anything else isn't "unused")
        if "no such table" not in str(e):
            raise
        return []
    own = re.compile(rf"""(?is)^\s*(create(\s+or\s+replace)?|drop|alter)\s+(materialized\s+)?(view|table)\s+(if\s+(not\s+)?exists\s+)?"""
                     rf"""["`]?{re.escape(cat)}["`]?\s*\.\s*["`]?{re.escape(s)}["`]?\s*\.\s*["`]?{re.escape(t)}["`]?(?![\w])""")
    out = []
    for r in rows:
        sql = r["sql"] or ""
        if own.match(sql) or not (handover.references(sql, cat, s, t) or ((r["catalog"] or "").lower() == cat and _named(s, t).search(sql))):
            continue
        out.append(r)
    return out


def _history(name: str, since: float, ids: dict[str, str], ws: dict[str, str]) -> list[dict]:
    """Queries naming `name` since then: per person (or identity), how many, the last."""
    by: dict[str, dict] = {}
    for r in _queries(name, since):
        x = by.setdefault(r["sub"], {"queries": 0, "last": 0})
        x["queries"] += 1
        x["last"] = max(x["last"], r["at"])
    return [{"who": _who(sub, ids, ws), **x} for sub, x in sorted(by.items(), key=lambda kv: -kv[1]["last"])]


def _short(schema: str, table: str) -> re.Pattern:
    return re.compile(rf"(?<![\w.`\"]){re.escape(schema)}\s*\.\s*{re.escape(table)}(?![\w`])(?!\\?\"\s*\.)", re.I)


def _after_code(schema: str, table: str) -> re.Pattern:
    """schema.table after a lakehouse name built in code: f"{LH}.executive.kpi_daily" (an app's, a notebook's)."""
    return re.compile(rf"(?<=\}}\.){re.escape(schema)}\s*\.\s*{re.escape(table)}(?![\w`])(?!\\?\"\s*\.)", re.I)


def _sub_short(text: str, catalog: str, schema: str, table: str, moved: tuple) -> str:
    """The item's names without a lakehouse (it means `catalog`: _defaults_to) naming where the table moved: schema.table
    in full; after a lakehouse built in code, the new schema.table when it stayed in that lakehouse (the code's own
    lakehouse name is kept)."""
    text = _short(schema, table).sub(".".join(moved), text)
    return _after_code(schema, table).sub(".".join(moved[1:]), text) if moved[0] == catalog else text


def _named(schema: str, table: str) -> re.Pattern:
    """How the lakehouse's own queries and items may name it: schema.table, and for the default schema (dbo) the table alone
    (a query's default schema; spark.table("t"); Tables/t, Tables/dbo/t). Finding uses only: wider is safer here."""
    t, o, c = re.escape(table), re.escape(schema), r"\s*\.\s*"
    near = rf"(?<![\w.`\"]){o}{c}{t}(?![\w`])(?!\\?\"\s*\.)|(?<=\}}\.){o}{c}{t}(?![\w`])(?!\\?\"\s*\.)"      # (also after a lakehouse built in code: {LH}.s.t)
    if schema != "dbo":
        return re.compile(near, re.I)
    return re.compile(rf"{near}|(?<![\w.])[`\"']?{t}[`\"']?(?![\w.])|Tables/(dbo/)?{t}(?![\w])", re.I)


def _lake_views(catalog: str, schema: str, table: str) -> list[str]:
    out = []
    for r in db.q("select catalog, schema_name, name, deps from lake_views"):
        for d in json.loads(r["deps"] or "[]"):
            d = [x.lower() for x in d]
            if d == [catalog, schema, table] or (len(d) == 2 and r["catalog"] == catalog and d == [schema, table]):
                out.append(f"{r['catalog']}.{r['schema_name']}.{r['name']}")
                break
    return out


def _uses(name: str, n: dict, since: float, files: dict[str, dict[str, str]], ids, ws) -> list[str]:
    """What uses this table name (catalog.schema.table): readable reasons, none when nothing does."""
    from . import handover, products as pr
    cat, s, t = name.split(".")
    out = []
    for h in _history(name, since, ids, ws):
        out.append(f"queried by {h['who']}: {h['queries']} since the hand-over, last {time.strftime('%Y-%m-%d %H:%M', time.localtime(h['last']))}")
    for r in db.q("select distinct out_catalog, out_schema, out_table, via_kind, via from lineage_writes where src_kind='table' and lower(src)=? "
                  "and last_seen >= ?", name, since):
        out.append(f"{r['via_kind']} {r['via']} writes {r['out_catalog']}.{r['out_schema']}.{r['out_table']} from it")
    out += [f"lake view {v} reads it" for v in _lake_views(cat, s, t)]
    for r in db.q("select catalog, path, source from shortcuts where kind='table'"):
        if (json.loads(r["source"] or "{}").get("table") or "").lower() == name:
            out.append(f"table shortcut {r['catalog']}.{r['path']} reads it")
    for r in db.q("select catalog, schema_name, view_name, sql from view_defs"):
        if handover.references(r["sql"] or "", cat, s, t) or (r["catalog"] == cat and _named(s, t).search(r["sql"] or "")):
            out.append(f"view {r['catalog']}.{r['schema_name']}.{r['view_name']} names it")
    for p in pr.all_products():
        if p.get("catalog") == cat:
            v = pr.latest(p["id"])
            if any((x["schema"].lower(), x["table"].lower()) == (s, t) for x in (v or {}).get("tables") or []):
                out.append(f"data product {p['name']} holds it")
    own = lakefiles.project_of(cat)
    for pid, fs in files.items():
        if pid == UNREAD:
            continue
        for path, text in fs.items():
            if handover.references(text, cat, s, t) or (pid == own and _named(s, t).search(text)):
                out.append(f"{ws.get(pid, pid)}: {path} names it")
    out += [f"{ws.get(pid, pid)}'s items couldn't be read ({why}): nothing is retired unchecked" for pid, why in files.get(UNREAD, {}).items()]
    return out


async def items_naming(user, catalog: str, schema: str, table: str) -> list[str]:
    """What names catalog.schema.table now (the items the person can read, lake views, views): readable reasons. For
    removing a shortcut, which would break them: they name it in full, or as schema.table (also after a lakehouse built in
    code) in the lakehouse's own workspace."""
    from . import handover
    files = await _files(user)
    ws = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    own = lakefiles.project_of(catalog)
    out = [f"lake view {v} reads it" for v in _lake_views(catalog, schema, table)]
    for r in db.q("select catalog, schema_name, view_name, sql from view_defs"):
        if handover.references(r["sql"] or "", catalog, schema, table) or (r["catalog"] == catalog and _named(schema, table).search(r["sql"] or "")):
            out.append(f"view {r['catalog']}.{r['schema_name']}.{r['view_name']} names it")
    for pid, fs in files.items():
        if pid == UNREAD:
            out += [f"{ws.get(p, p)}'s items couldn't be read ({why})" for p, why in fs.items()]
            continue
        for path, text in fs.items():
            if handover.references(text, catalog, schema, table) or (pid == own and _named(schema, table).search(text)):
                out.append(f"{ws.get(pid, pid)}: {path} names it")
    return out


async def _files(user) -> dict[str, dict[str, str]]:
    """Every workspace's item definitions the person can read: {pid: {path: text}} (not tables or lakehouses: those list names).
    A dataflow is dataflows/<name>: the tables it names in full, one a line, and its SQL (_dataflow_text)."""
    from . import definitions as df
    out = {}
    for w in await svc.workspaces(user):
        try:
            files, _ = await df.export(user, w["project-id"], items_only=True)
        except ApiError as e:
            out.setdefault(UNREAD, {})[w["project-id"]] = str(e)[:120]
            continue
        made = _dataflow_pipelines(w["project-id"])
        out[w["project-id"]] = {p: d.decode("utf-8", "replace") for p, d in files.items()
                                if not p.startswith(("tables/", "lakehouses/")) and p != "workspace.json" and p not in made}
        out[w["project-id"]].update({k: v["code"] + "\n" + v["draft"] for k, v in _apps(w["project-id"]).items()})
        out[w["project-id"]].update({f"dataflows/{d['name']}": _dataflow_text(d["spec"]) for d in _dataflows(w["project-id"])})
    return out


def _dataflows(pid: str) -> list[dict]:
    from . import dataflows
    try:
        return dataflows.list_for(pid)
    except sqlite3.OperationalError:                      # (no dataflows kept here)
        return []


def _dataflow_pipelines(pid: str) -> set[str]:
    """The export paths of the pipelines dataflows are run by (made from the dataflow: it's the dataflow that's changed)."""
    from . import definitions as df, pipelines as pl
    ids = {d["pipeline_id"] for d in _dataflows(pid) if d.get("pipeline_id")}
    return {f"pipelines/{df.safe(p['name'])}.json" for p in pl.list_for(pid) if p["id"] in ids} if ids else set()


def _dataflow_tables(spec: dict) -> list[tuple[str, dict, str]]:
    """[(where, the part of the spec, "lakehouse.schema.table")] for the lakehouse tables a dataflow names: its source, the
    tables it joins or appends, its destination."""
    out = []
    src = spec.get("source") or {}
    if src.get("kind") == "table":
        out.append(("source", src, f"{src.get('lakehouse')}.{src.get('table')}".lower()))
    for st in spec.get("steps") or []:
        if st.get("op") in ("join", "append") and st.get("table") and not st.get("path") and not st.get("connection"):
            out.append(("step", st, f"{st.get('lakehouse')}.{st.get('table')}".lower()))
    dst = spec.get("destination") or {}
    if dst.get("table"):
        out.append(("destination", dst, f"{dst.get('lakehouse')}.{dst.get('table')}".lower()))
    return out


def _dataflow_text(spec: dict) -> str:
    src = spec.get("source") or {}
    return "\n".join([n for _, _, n in _dataflow_tables(spec)] + ([src.get("sql") or ""] if src.get("kind") == "sql" else []))


def _apps(pid: str) -> dict[str, dict]:
    """The workspace's apps (not in its item definitions): {"apps/<name>": {id, name, code, draft}}."""
    from . import apps
    return {f"apps/{a['name']}": {"id": a["id"], "name": a["name"], "code": a.get("code") or "", "draft": a.get("draft") or ""}
            for a in (apps.get(pid, x["id"]) for x in apps.list_for(pid))}


def _since(n: dict, days: int, since: float | None) -> float:
    return max(n["at"], time.time() - days * 86400, since or 0)


def _product_view(name: str) -> str | None:
    """The data product a name reads, when it's a product's view (schema product_<slug>)."""
    parts = (name or "").lower().split(".")
    if len(parts) == 3 and parts[1].startswith("product_"):
        from . import products as pr
        p = next((x for x in pr.all_products() if pr.view_schema(x) == parts[1]), None)
        return p["name"] if p else parts[1].removeprefix("product_")
    return None


async def plan(user, catalog: str, days: int = DAYS, since: float | None = None) -> dict:
    """What retiring the lakehouse's forwarding names would do; changes nothing. since: only uses after then count (e.g.
    after repointing them)."""
    from . import handover, sharing
    pid = lakefiles.project_of(catalog)
    if not pid:
        raise ApiError(f"There's no lakehouse {catalog}.")
    await handover._admin(user, pid, "retire its forwarding names")
    days = max(1, min(int(days or DAYS), 90))                 # (the query history keeps 90 days)
    ws = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    ids = {r["sa_user_id"]: r["project_id"] for r in db.q("select sa_user_id, project_id from identities")}
    files = await _files(user)
    await _views_fresh()
    out = []
    for n in names(catalog):
        t0 = _since(n, days, since)
        used = _uses(n["old"], n, t0, files, ids, ws)
        share = next((x for x in sharing.of_table(*n["moved_to"].split("."))
                      if x["to_pid"] == n["source_pid"] and str(x.get("by") or "").startswith(handover.BY)), None)
        keep_share = _source_reads(n, t0, files.get(n["source_pid"], {}), ws) if share else []
        product = _product_view(n["reads"])
        out.append({"name": n["old"], "reads": n["reads"], "moved_to": n["moved_to"], "used_by": used,
                    "share_back": (None if not share else {"id": share["id"], "kept": keep_share} if keep_share else {"id": share["id"]}),
                    "retire": not used, **({"product": product} if product and not share else {})})
    res = {"lakehouse": catalog, "days": days, **({"since": since} if since else {}), "names": out,
           "to_retire": [x["name"] for x in out if x["retire"]], "in_use": [x["name"] for x in out if not x["retire"] and "product" not in x],
           "product_reads": [x["name"] for x in out if not x["retire"] and "product" in x]}
    if res["product_reads"]:
        res["product_reads_note"] = ("These names read a data product's view through the workspace's subscription, with no share behind them: "
                                     "they work as the subscription's shortcuts (moved with it to a new version), so what uses them can stay.")
    res["plan_id"] = hashlib.sha256(json.dumps(out, sort_keys=True, default=str).encode()).hexdigest()[:16]
    return res


async def _views_fresh():
    """Studio's notes of every lakehouse's views (view_defs) as the catalog has them: a view made in SQL, never opened in
    Studio, names tables too (at most a minute old)."""
    from . import productviews
    for pid in sorted({r["project_id"] for r in db.q("select distinct project_id from lakehouses") if r["project_id"]}):
        await productviews.try_refresh(pid)


async def _objects(catalog: str, schema: str, user=None) -> set[str] | None:
    """The tables and views of a schema (None: couldn't be read)."""
    from .services import _q
    try:
        _, rows = await svc.run_sql(user or await svc._ops(), f"SELECT table_name FROM {_q(catalog)}.information_schema.tables "
                                                              f"WHERE table_schema = '{schema}'")
    except Exception:                                     # noqa: BLE001
        return None
    return {r[0] for r in rows}


async def emptied(catalog: str, ns: list[dict]) -> dict[str, str]:
    """{old schema: new schema} for the lakehouse's schemas whose every table and view is a forwarding name to one other
    schema of the same lakehouse: the whole schema moved (schemamove.py), so what names the schema itself (a mirror's
    target, CREATE SCHEMA, names built in code as lakehouse.schema.{...}) can follow it."""
    to: dict[str, set] = {}
    for n in ns:
        lh, s2, _ = n["moved_to"].split(".")
        to.setdefault(n["schema"], set()).add(s2 if lh == catalog and not s2.startswith("product_") and s2 != n["schema"] else None)
    out = {}
    for s, tos in to.items():
        if len(tos) != 1 or None in tos:
            continue
        objs = await _objects(catalog, s)
        if objs and objs <= {n["table"] for n in ns if n["schema"] == s}:
            out[s] = next(iter(tos))
    return out


def _schema_res(catalog: str, old: str, short_ok: bool, any_name: bool = False) -> tuple[re.Pattern, re.Pattern, re.Pattern | None]:
    """(CREATE SCHEMA [IF NOT EXISTS] <catalog>.<old>, <catalog>.<old>.{...} in an f-string, {...}.<old>.{...}).
    any_name: also <catalog>.<old>.<any name> and {...}.<old>.<any name>, quoted too ("t$snapshots"): the whole schema moved."""
    c, o = re.escape(catalog), re.escape(old)
    nxt = r'(?=[{\w"`\\])' if any_name else r"(?=\{)"
    create = re.compile(rf"""(?i)(\bCREATE\s+SCHEMA\s+(?:IF\s+NOT\s+EXISTS\s+)?)((?:\\?[`"]?{c}\\?[`"]?\s*\.\s*){'?' if short_ok else ''})"""
                        rf"""(\\?[`"]?){o}\3(?![\w])""")
    built = re.compile(rf"(?<![\w.]){c}\.{o}\.{nxt}")
    return create, built, (re.compile(rf"(?<=\}})\.{o}\.{nxt}") if short_ok else None)


def rewrite_schema(text: str, catalog: str, old: str, new: str, short_ok: bool) -> str:
    """A whole schema moved (emptied()): an item's CREATE SCHEMA of it and the table names it builds in code from it name
    the new schema. short_ok: the item's names without a lakehouse mean this one's (_defaults_to)."""
    create, built, short = _schema_res(catalog, old, short_ok, any_name=True)
    text = create.sub(lambda m: f"{m.group(1)}{m.group(2)}{m.group(3)}{new}{m.group(3)}", text)
    text = built.sub(f"{catalog}.{new}.", text)
    return short.sub(f".{new}.", text) if short else text


def builds_names(text: str, catalog: str, schema: str, short_ok: bool) -> bool:
    """Whether an item builds table names of the schema in code (lakehouse.schema.{name}): what it builds can't be read."""
    _, built, short = _schema_res(catalog, schema, short_ok)
    return bool(built.search(text) or (short and short.search(text)))


def _spark_reads(path: str, data: str, name: str) -> bool:
    """A notebook reading the name with Spark (Spark can't read a data product's view)."""
    from . import productswitch
    return path.startswith("notebooks/") and bool(productswitch.spark_readers({path: data.encode()}, [name]))


def repoint_dataflow(spec: dict, catalog: str, want: list[dict], whole: dict[str, str], mine: set[str], own: bool) -> tuple[dict, list[str]]:
    """(the dataflow's spec naming where the forwarding names moved, what it keeps and why). Its source and the tables it joins
    or appends read the moved tables (or the product's view); its destination, in its own workspace, is written where the
    table is now, and a destination in a schema that moved whole lands in the new schema."""
    from . import handover
    spec, kept = json.loads(json.dumps(spec)), []
    by = {n["old"]: n for n in want}
    for where, part, name in _dataflow_tables(spec):
        n = by.get(name)
        lh, _, st = name.partition(".")
        if not n:
            sch, _, t = st.partition(".")
            if where == "destination" and lh == catalog and sch in whole:
                part["table"] = f"{whole[sch]}.{t}"
            continue
        m = n["moved_to"].split(".")
        if where == "destination" and (m[0] not in mine or m[1].startswith("product_")):
            kept.append(f"writes {name}: a dataflow writes its own workspace's tables; give it a destination there")
            continue
        part["lakehouse"], part["table"] = m[0], f"{m[1]}.{m[2]}"
    src = spec.get("source") or {}
    if src.get("kind") == "sql":
        sql = src.get("sql") or ""
        for n in want:
            moved = tuple(n["moved_to"].split("."))
            sql = handover.rewrite_reference(sql, (catalog, n["schema"], n["table"]), moved)
            if own and src.get("lakehouse") == catalog:
                sql = _sub_short(sql, catalog, n["schema"], n["table"], moved)
        src["sql"] = sql
    return spec, kept


def _catalogs(pid: str) -> list[str]:
    return [r["catalog"] for r in db.q("select catalog from lakehouses where project_id=?", pid)]


def _source_reads(n: dict, since: float, files: dict[str, str], ws: dict[str, str]) -> list[str]:
    """How the source workspace reads the moved table by its new name (then the share back stays): queries run there, its
    lake views, views and table shortcuts (not the forwarding one), its items naming it, what it writes from it."""
    from . import handover
    cat, s, t = n["moved_to"].split(".")
    mine, here = set(_catalogs(n["source_pid"])), ws.get(n["source_pid"], n["source_pid"])
    out = []
    others = {r["sa_user_id"] for r in db.q("select sa_user_id, project_id from identities") if r["project_id"] != n["source_pid"]}
    q = len([r for r in _queries(n["moved_to"], since, n["source_pid"]) if r["sub"] not in others])   # (another workspace's
    #    identity refreshing its own lake views touches the source's lakehouse through product views: not the source reading it)
    if q:
        out.append(f"queried {q} times in {here} since the hand-over")
    out += [f"lake view {v} reads it" for v in _lake_views(cat, s, t) if v.split(".")[0] in mine]
    for r in db.q("select catalog, path, source from shortcuts where kind='table'"):
        if r["catalog"] in mine and (json.loads(r["source"] or "{}").get("table") or "").lower() == n["moved_to"] and f"{r['catalog']}.{r['path']}" != n["old"]:
            out.append(f"table shortcut {r['catalog']}.{r['path']} reads it")
    for r in db.q("select catalog, schema_name, view_name, sql from view_defs"):
        if r["catalog"] in mine and handover.references(r["sql"] or "", cat, s, t):
            out.append(f"view {r['catalog']}.{r['schema_name']}.{r['view_name']} names it")
    for r in db.q("select distinct out_catalog, out_schema, out_table, via from lineage_writes where src_kind='table' and lower(src)=? and last_seen >= ?",
                  n["moved_to"], since):
        if r["out_catalog"] in mine:
            out.append(f"{r['via']} writes {r['out_catalog']}.{r['out_schema']}.{r['out_table']} from it")
    out += [f"{here}: {p} names it" for p, text in files.items() if handover.references(text, cat, s, t)]
    return out


async def retire(user, catalog: str, plan_id: str, only: list[str] | None = None, days: int = DAYS, since: float | None = None) -> dict:
    """Retire the names the plan found unused (only: some of them); refused when anything changed since the plan."""
    from . import audit, handover, items as itm, sharing
    p = await plan(user, catalog, days, since)
    if plan_id != p["plan_id"]:
        raise ApiError("Things changed since that plan: look at it again.")
    want = {x.lower() for x in only} if only else None
    by_name = {n["old"]: n for n in names(catalog)}
    todo = [x for x in p["names"] if x["retire"] and (want is None or x["name"] in want)]
    t0 = time.time()
    for tp in {by_name[x["name"]]["target_pid"] for x in todo if x["share_back"] and "kept" not in x["share_back"]}:
        await svc.require(user, tp, "read_grants", "stop sharing tables")     # (all checked before anything changes)
    log, done = [], []
    try:
        for x in todo:
            n = by_name[x["name"]]
            sh = x["share_back"] if x["share_back"] and "kept" not in x["share_back"] else None
            row = (db.q("select * from table_shares where id=?", sh["id"]) or [None])[0] if sh else None
            rid = db.x("insert into forwarding_retired (at, by, handover_id, catalog, schema_name, table_name, source, share) values (?,?,?,?,?,?,?,?)",
                       time.time(), user.username, n["handover"], catalog, n["schema"], n["table"], n["reads"], json.dumps(dict(row)) if row else None)
            try:
                await itm.delete(user, n["source_pid"], f"shortcut:{catalog}:table:{n['schema']}.{n['table']}")
            except Exception:
                db.x("delete from forwarding_retired where id=?", rid)          # (nothing changed for this name)
                raise
            done.append(x["name"])                                            # (from here on, put_back restores it)
            if row:
                db.x("delete from table_shares where id=?", row["id"])
                await sharing.sync_table(row["catalog"], row["schema_name"], row["table_name"])
            log.append(f"{x['name']} retired" + (f"; {n['moved_to']} no longer shared back with {catalog}'s workspace" if row else "")
                       + (f"; the share back stays ({x['share_back']['kept'][0]})" if x["share_back"] and "kept" in x["share_back"] else ""))
    finally:
        if done:
            audit.record(user.username, user.sub, "studio", "Retired forwarding names", pid=lakefiles.project_of(catalog), target=catalog,
                         detail={"names": done})
    await _purge_retired(user, catalog, done, t0)
    await _drop_empty(user, catalog, {by_name[x]["schema"] for x in done}, log)
    return {"lakehouse": catalog, "retired": done, "log": log, "in_use": p["in_use"]}


async def _purge_retired(user, catalog: str, done: list[str], since: float):
    """A retired name was a view holding no data (put_back makes it again from Studio's record): it doesn't wait in the
    lakehouse's recycle bin, where it would only keep its schema from going."""
    from . import dropped
    pid = lakefiles.project_of(catalog)
    want = {tuple(x.split(".", 1)[1].split(".")) for x in done}
    try:
        ops = await svc._ops()                            # (the platform's own step: the admin retiring them is allowed)
        ids = {t["id"] for t in await dropped.list_for(ops, pid, catalog, strict=True)
               if t["kind"] == "view" and (t["schema"], t["name"]) in want and t["at"] >= since - 5}
        left = await dropped.purge_many(ops, pid, catalog, ids) if ids else set()
        if left:
            print(f"studio: {len(left)} retired forwarding names of {catalog} still in the recycle bin", flush=True)
    except Exception as e:                                # noqa: BLE001 — (they expire by themselves)
        print(f"studio: retired forwarding names of {catalog} left in the recycle bin: {str(e)[:200]}", flush=True)


async def purge_dropped_views(catalog: str, schema: str) -> int:
    """The views waiting in a lakehouse's recycle bin in one schema, deleted for good: they hold no data, and while
    they wait the schema can't be dropped. For a schema whose last live object just went (dropped tables stay)."""
    from . import dropped
    pid = lakefiles.project_of(catalog)
    try:
        ops = await svc._ops()                            # (the platform's own step)
        ids = {t["id"] for t in await dropped.list_for(ops, pid, catalog, strict=True) if t["kind"] == "view" and t["schema"] == schema}
        left = await dropped.purge_many(ops, pid, catalog, ids) if ids else set()
        return len(ids) - len(left)
    except Exception as e:                                # noqa: BLE001 — (they expire by themselves; the schema stays meanwhile)
        print(f"studio: dropped views in {catalog}.{schema} left in the recycle bin: {str(e)[:200]}", flush=True)
        return 0


async def _drop_empty(user, catalog: str, schemas: set[str], log: list[str]):
    """The old schemas left with nothing in them go (put_back makes one again), not the default one (dbo), nor one a
    pipeline's mirror lands in."""
    from . import pipelines as pl
    from .services import _q
    pid = lakefiles.project_of(catalog)
    landing = {st.get("target") for p in (pl.list_for(pid) if pid else []) for st in _steps(p["steps"])
               if st.get("kind") == "mirror" and st.get("lakehouse") == catalog}
    for s in sorted(schemas - {"dbo"} - landing):
        if await _objects(catalog, s, user) != set():
            continue
        try:
            await svc.run_sql(user, f"DROP SCHEMA {_q(catalog, s)}")
            log.append(f"{catalog}.{s} was empty: dropped")
        except Exception as e:                            # noqa: BLE001 — (it's empty; nothing is lost leaving it)
            log.append(f"{catalog}.{s} is empty, but couldn't be dropped ({str(e)[:160]})")


def _steps(steps) -> list[dict]:
    """A pipeline's steps, a loop's inner steps too."""
    from . import pipelines as pl
    out = []
    for st in steps or []:
        if isinstance(st, dict):
            out += [st] + _steps(pl.inner_steps(st))
    return out


async def put_back(user, catalog: str, which: list[str]) -> dict:
    """Make retired forwarding names again: the shortcut reading what it read, and the share back as it was."""
    from . import audit, handover, shortcuts, sharing
    pid = lakefiles.project_of(catalog)
    await handover._admin(user, pid, "put back forwarding names")
    log, todo, done = [], [], []
    for w in which:
        s, t = w.lower().removeprefix(f"{catalog}.").split(".", 1)
        r = db.q("select * from forwarding_retired where catalog=? and schema_name=? and table_name=? and put_back_at is null order by at desc limit 1",
                 catalog, s, t)
        if not r:
            raise ApiError(f"{catalog}.{s}.{t} isn't a retired forwarding name.")
        todo.append((s, t, r[0]))
    for pj in {json.loads(r["share"])["project_id"] for _, _, r in todo if r["share"]}:
        await svc.require(user, pj, "read_grants", "share tables")              # (all checked before anything changes)
    try:
        for s, t, r in todo:
            if not shortcuts.get(catalog, "table", f"{s}.{t}"):                 # (made already by an attempt that stopped later)
                await shortcuts.create_table(user, catalog, s, t, r["source"])
            if r["share"]:
                sh = json.loads(r["share"])
                ops = await svc._ops()
                had = any(x["to_pid"] == sh["to_pid"] for x in sharing.of_table(sh["catalog"], sh["schema_name"], sh["table_name"]))
                await handover._share(sh["project_id"], sh["catalog"], sh["schema_name"], sh["table_name"], sh["to_pid"], user.username, ops)
                if not had:                                                     # (a share made since stays as it was made)
                    db.x("update table_shares set by=? where catalog=? and schema_name=? and table_name=? and to_pid=?", sh["by"], sh["catalog"],
                         sh["schema_name"], sh["table_name"], sh["to_pid"])
                    await sharing.sync_table(sh["catalog"], sh["schema_name"], sh["table_name"], ops)
            db.x("update forwarding_retired set put_back_at=?, put_back_by=? where id=?", time.time(), user.username, r["id"])
            done.append(f"{catalog}.{s}.{t}")
            log.append(f"{catalog}.{s}.{t} reads {r['source']} again" + ("; shared back again" if r["share"] else ""))
    finally:
        if done:
            audit.record(user.username, user.sub, "studio", "Put back forwarding names", pid=pid, target=catalog, detail={"names": done})
    if any(r["share"] for _, _, r in todo):
        from . import productsubs                                     # (a share made for a subscription that needs none now: not back)
        n = await productsubs.sweep_shares(await svc._ops())
        if n:
            log.append(f"{n} share{'s' if n > 1 else ''} made for a data product subscription not put back: its views run as the "
                       "producing workspace, so it needs nothing underneath")
    return {"lakehouse": catalog, "log": log}


async def repoint(user, catalog: str, which: list[str], apply: bool = False) -> dict:
    """Items (of the workspaces you can write in) naming these forwarding names, rewritten to name the moved tables: in full
    anywhere, and as schema.table in the old lakehouse's own workspace (its default lakehouse). Dataflows too (their source,
    joins and appends; a destination in their own workspace). A schema that moved whole (emptied()): CREATE SCHEMA of it and
    table names built from it in code (lakehouse.schema.{name}) name the new one. Kept, with why: apps and functions reading
    another workspace's table (the name is their shortcut), Spark notebooks where the name now reads a data product's view
    (Spark can't read one), names built in code from a schema that moved only in part. apply=False: what would change, line
    by line. Lake views and views naming them aren't rewritten here (made again by their owners)."""
    from . import audit, definitions as df, handover, nbstore
    all_names = names(catalog)
    by = {n["old"]: n for n in all_names}
    want = []
    for w in which:
        w = w.lower() if w.lower().startswith(catalog + ".") else f"{catalog}.{w.lower()}"
        if w not in by:
            raise ApiError(f"{w} isn't a forwarding name of {catalog} (plan_retire_forwarding lists them).")
        want.append(by[w])
    schemas = {n["schema"] for n in want}
    whole = {s: x for s, x in (await emptied(catalog, all_names)).items() if s in schemas}
    own = lakefiles.project_of(catalog)
    out, log, kept = [], [], []
    for wsp in await svc.workspaces(user):
        pid = wsp["project-id"]
        if not (await nbstore.access(user, pid))[1]:
            continue
        try:
            files, _ = await df.export(user, pid, items_only=True)
        except ApiError:
            continue
        changed, app_changes, mine = {}, {}, set(_catalogs(pid))
        made = _dataflow_pipelines(pid)
        files = {**files, **{k: (v["code"] + "\0" + v["draft"]).encode() for k, v in _apps(pid).items()}}
        for path, data in files.items():
            if path.startswith(("tables/", "lakehouses/")) or path == "workspace.json" or path in made:
                continue
            text = new = data.decode("utf-8", "replace")
            short_ok = pid == own and _defaults_to(text, catalog, mine)

            def keep(n, why, path=path):
                kept.append({"workspace": wsp["project-name"], "item": path, "name": n["old"], "why": why})
            for n in want:
                moved = tuple(n["moved_to"].split("."))
                names_it = handover.references(text, catalog, n["schema"], n["table"]) or (pid == own and _named(n["schema"], n["table"]).search(text))
                if path.startswith(("apps/", "functions/")) and moved[0] not in mine:
                    if names_it:
                        keep(n, "apps and functions read other workspaces' tables only through a shortcut in their own lakehouse: "
                                "this name is that shortcut, so it stays")
                    continue
                if moved[1].startswith("product_") and names_it and _spark_reads(path, text, n["old"]):
                    keep(n, f"Spark reads it here, and it reads a data product's view now ({n['moved_to']}), which Spark can't: "
                            "read it through the SQL endpoint first (poldrix.lakehouse(...).sql), then repoint")
                    continue
                new = handover.rewrite_reference(new, (catalog, n["schema"], n["table"]), moved)
                if short_ok:
                    new = _sub_short(new, catalog, n["schema"], n["table"], moved)
                if pid == own and (_short(n["schema"], n["table"]).search(new) or _after_code(n["schema"], n["table"]).search(new)):
                    keep(n, f"names {n['schema']}.{n['table']} without a lakehouse, and it isn't clear it means {catalog}'s: check it by hand"
                         if not short_ok else f"names {n['schema']}.{n['table']} after a lakehouse built in code, and it moved to another "
                         f"lakehouse ({n['moved_to']}): check it by hand")
            for old_s, new_s in whole.items():
                new = rewrite_schema(new, catalog, old_s, new_s, short_ok)
            for sch in sorted(schemas - set(whole)):
                if builds_names(new, catalog, sch, short_ok):
                    kept.append({"workspace": wsp["project-name"], "item": path, "name": f"{catalog}.{sch}",
                                 "why": f"builds table names of {catalog}.{sch} in code, and only some of its tables moved: check it by hand"})
            if new != text:
                if path.startswith("apps/"):
                    app_changes[path] = new
                else:
                    changed[path] = new.encode()
                a, b = text.splitlines(), new.splitlines()
                lines = [{"was": x.strip()[:300], "now": y.strip()[:300]} for x, y in zip(a, b) if x != y][:20]
                out.append({"workspace": wsp["project-name"], "item": path, "lines": lines})
        flows = []
        for d in _dataflows(pid):
            spec, why = repoint_dataflow(d["spec"], catalog, want, whole, mine, True)
            kept += [{"workspace": wsp["project-name"], "item": f"dataflows/{d['name']}", "name": catalog, "why": w_} for w_ in why]
            if spec != d["spec"]:
                a, b = _dataflow_text(d["spec"]).splitlines(), _dataflow_text(spec).splitlines()
                out.append({"workspace": wsp["project-name"], "item": f"dataflows/{d['name']}",
                            "lines": [{"was": x[:300], "now": y[:300]} for x, y in zip(a, b) if x != y][:20]})
                flows.append((d, spec))
        if changed and apply:
            for r in await df.apply(user, pid, wsp["project-name"], changed, schedules=True):
                log.append(f"{wsp['project-name']}: {r['path']}: {'names the moved tables' if r['ok'] else 'NOT changed (' + r['message'] + ')'}")
        if app_changes and apply:
            from . import apps
            have = _apps(pid)
            for path, new in app_changes.items():
                a = have[path]
                code, _, draft = new.partition("\0")
                try:
                    if code != a["code"] and a["code"]:
                        await apps.save(user, pid, a["id"], a["name"], code)          # (published; an unpublished draft is kept)
                    if draft != a["draft"] and a["draft"] != a["code"]:
                        await apps.save_draft(user, pid, a["id"], draft)
                    log.append(f"{wsp['project-name']}: {path}: names the moved tables")
                except ApiError as e:
                    log.append(f"{wsp['project-name']}: {path}: NOT changed ({e})")
        if flows and apply:
            from . import dataflows, pipelines as pl
            for d, spec in flows:
                try:
                    sched = pl.get(pid, d["pipeline_id"])["schedule"] if d.get("pipeline_id") else ""
                    await dataflows.save(user, pid, d["name"], spec, sched or "", d["id"])
                    log.append(f"{wsp['project-name']}: dataflows/{d['name']}: names the moved tables")
                except ApiError as e:
                    log.append(f"{wsp['project-name']}: dataflows/{d['name']}: NOT changed ({e})")
    if apply and out:
        audit.record(user.username, user.sub, "studio", "Repointed forwarding names", pid=own, target=catalog,
                     detail={"names": [n["old"] for n in want], "items": len(out)})
    return {"lakehouse": catalog, "names": {n["old"]: n["moved_to"] for n in want}, "items": out, **({"kept": kept} if kept else {}),
            **({"schemas_moved_whole": whole} if whole else {}), **({"log": log} if apply else {}),
            "next": "plan_retire_forwarding with since= now, so earlier queries don't count" if apply else "apply=true to rewrite them"}


def _defaults_to(text: str, catalog: str, catalogs: set[str]) -> bool:
    """Whether an item's names without a lakehouse mean `catalog`'s tables: the workspace has only that lakehouse, or the
    item names it and none of the workspace's other lakehouses."""
    others = catalogs - {catalog}
    if not others:
        return True
    word = lambda c: re.search(rf"(?<![\w]){re.escape(c)}(?![\w])", text, re.I)
    return bool(word(catalog)) and not any(word(c) for c in others)


def retired(catalog: str) -> list[dict]:
    return [{"name": f"{r['catalog']}.{r['schema_name']}.{r['table_name']}", "read": r["source"], "at": r["at"], "by": r["by"],
             "shared_back": bool(r["share"]), "put_back_at": r["put_back_at"]}
            for r in db.q("select * from forwarding_retired where catalog=? order by at desc", catalog)]

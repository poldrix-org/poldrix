"""Views in data products (docs/data-products.md, "Products built on views").

A product may hold views of its lakehouse (SECURITY INVOKER), not only tables: Customer 360 in Customer Service's
lakehouse joining the views of the products it subscribes to (`product_<slug>` schemas) and its own tables.

A published version's views run as the producing workspace (productdefiner.py: SECURITY DEFINER,
the producer's views put into them as sub-queries) and a subscriber is granted only those (`views_needed`); the rest of
this note is how it was, and still is for a version that couldn't be switched (productdefiner.problems).

How a subscriber's readers got through. Trino checks every view of a chain as the person reading (an invoker view runs
as its reader), and the OPA bridge asks Lakekeeper for `select` on each view (allow_view_read) and on each table at the
bottom (allow_table_read). So a reader of the subscriber's view `<sub lh>.product_c360.customers__v1_0` needs:

- select on the product's views in the producer's lakehouse and on every view they read there, including the
  producer's own subscription views (`product_sales.customers__v1_0`): Lakekeeper view grants (`/permissions/warehouse/
  {wh}/view/{view-uuid}/assignments`, type select), made here for each subscription (view_shares, view_grants), like
  sharing.py's table grants; they follow who is in the subscribing workspace;
- select on the producer's own tables the views read: table shares, as for any product (productsubs._share);
- select on the upstream products' tables: only their owners can give that, so the subscribing workspace needs its own
  subscriptions to the upstream products (productsubs asks for them when the downstream one is approved).

A view grant alone reads nothing: each view runs as its reader, so without the tables underneath it fails. Granting a
view tells its definition (SQL) and columns, never data.

What Studio knows of a lakehouse's views (view_defs): read from the catalog as the platform operator (refresh, load);
the SQL of each (Trino's), its default catalog and schema, its columns. Table shortcuts (recorded in shortcuts) and
products' own view schemas (product_*) aren't listed here.
"""
import json
import re
import time
import urllib.parse

from . import db
from .services import ApiError

SCHEMA = """
create table if not exists view_defs (catalog text, schema_name text, view_name text, view_id text, sql text, default_catalog text,
  default_schema text, columns text, at real, primary key (catalog, schema_name, view_name));
create table if not exists view_shares (sub_id integer, catalog text, schema_name text, view_name text, to_pid text,
  primary key (sub_id, catalog, schema_name, view_name));
create table if not exists view_grants (catalog text, schema_name text, view_name text, warehouse_id text, view_id text, user_id text,
  primary key (warehouse_id, view_id, user_id));
"""
VERSIONED = re.compile(r"^(?P<table>.+)__v(?P<major>\d+)_(?P<minor>\d+)$")
DEPTH = 10                                            # views of views followed at most this deep
_refreshed: dict[str, float] = {}


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def newest(schema: str, names) -> tuple[dict[str, tuple[str, str]], list[str]]:
    """A product's schema as a list of tables shows it: ({name: (without its version, "v2.0")} of each view's newest version,
    the older ones, newest first). Anywhere but in a product's schema, and for names without a version: nothing to say."""
    seen: dict[str, list] = {}
    for n in names if schema.startswith("product_") else ():
        if m := VERSIONED.match(n):
            seen.setdefault(m["table"], []).append(((int(m["major"]), int(m["minor"])), n))
    top, old = {}, []
    for table, versions in sorted(seen.items()):
        versions.sort(reverse=True)
        (major, minor), n = versions[0]
        top[n] = (table, f"v{major}.{minor}")
        old += [n for _, n in versions[1:]]
    return top, old


# ── what Studio knows of a lakehouse's views ────────────────────────────────────────────────────────────────────────
def remember(catalog: str, schema: str, view: str, meta: dict):
    """A view's definition from its catalog metadata (Iceberg view metadata)."""
    from . import contracts, datagov
    cur = next((x for x in meta.get("versions") or [] if x.get("version-id") == meta.get("current-version-id")), {}) or {}
    reps = cur.get("representations") or []
    sql = next((r.get("sql") for r in reps if r.get("dialect") == "trino"), None) or next((r.get("sql") for r in reps), "") or ""
    sch = next((x for x in meta.get("schemas") or [] if x.get("schema-id") == cur.get("schema-id")), None) or (meta.get("schemas") or [{}])[-1]
    cols = [[f["name"], contracts.spelled(datagov._typ(f.get("type")))] for f in (sch or {}).get("fields", [])]
    ns = cur.get("default-namespace") or []
    db.x("insert or replace into view_defs values (?,?,?,?,?,?,?,?,?)", catalog, schema, view, meta.get("view-uuid") or "", sql,
         cur.get("default-catalog") or "", ".".join(ns) if isinstance(ns, list) else str(ns), json.dumps(cols), time.time())


def get(catalog: str, schema: str, view: str) -> dict | None:
    r = db.q("select * from view_defs where catalog=? and schema_name=? and view_name=?", catalog, schema, view)
    if not r:
        return None
    d = dict(r[0])
    d["columns"] = json.loads(d["columns"] or "[]")
    return d


def is_view(catalog: str, schema: str, name: str) -> bool:
    return bool(db.q("select 1 from view_defs where catalog=? and schema_name=? and view_name=?", catalog, schema, name))


def columns(catalog: str, schema: str, view: str) -> list[list[str]]:
    d = get(catalog, schema, view)
    return d["columns"] if d else []


def listed(catalog: str) -> list[tuple[str, str, str]]:
    """The views of a lakehouse a product can hold: not products' view schemas, not table shortcuts."""
    cuts = {r["path"] for r in db.q("select path from shortcuts where kind='table' and catalog=?", catalog)}
    return [(catalog, r["schema_name"], r["view_name"]) for r in db.q("select schema_name, view_name from view_defs where catalog=?", catalog)
            if not r["schema_name"].lower().startswith("product_") and f"{r['schema_name']}.{r['view_name']}" not in cuts]


def _wh(catalog: str) -> str | None:
    r = db.q("select warehouse_id from lakehouses where catalog=?", catalog)
    return r[0]["warehouse_id"] if r else None


def _path(wh: str, schema: str, view: str = "") -> str:
    p = f"/{wh}/namespaces/{urllib.parse.quote(chr(31).join(schema.split('.')), safe='')}/views"
    return p + (f"/{urllib.parse.quote(view, safe='')}" if view else "")


async def load(catalog: str, schema: str, view: str, ops=None) -> bool:
    """One view's definition read again from the catalog, as the platform operator. False: no such view (forgotten)."""
    from . import datagov, services as svc
    wh = _wh(catalog)
    if not wh:
        return False
    ops = ops or await svc._ops()
    v = await svc._rest(ops, "GET", _path(wh, schema, view))
    if not (v or {}).get("metadata"):
        datagov.dropped(catalog, schema, view)
        return False
    remember(catalog, schema, view, v["metadata"])
    return True


async def column_docs(catalog: str, schema: str, view: str, ops=None) -> dict[str, str]:
    """A view's column comments, as its catalog keeps them ({} when none)."""
    from . import services as svc
    wh = _wh(catalog)
    v = await svc._rest(ops or await svc._ops(), "GET", _path(wh, schema, view)) if wh else None
    m = (v or {}).get("metadata") or {}
    cur = next((x for x in m.get("versions") or [] if x.get("version-id") == m.get("current-version-id")), {}) or {}
    sch = next((x for x in m.get("schemas") or [] if x.get("schema-id") == cur.get("schema-id")), None) or (m.get("schemas") or [{}])[-1]
    return {f["name"]: f["doc"] for f in (sch or {}).get("fields", []) if f.get("doc")}


async def create_statement(catalog: str, schema: str, view: str, ops=None, docs_apart: bool = False) -> str:
    """A view's CREATE as its catalog keeps it, read as the platform operator (the query engine's policy doesn't let anyone
    SHOW CREATE a view). A view in the catalog keeps no owner, so it runs as whoever reads it: SECURITY INVOKER. Run it in
    its default schema (get()["default_schema"]): its SQL may name tables by schema and name only. docs_apart: its column
    comments are put back by whoever makes it (column_docs, then COMMENT ON COLUMN), else they'd be lost: refused."""
    from . import services as svc
    wh = _wh(catalog)
    v = await svc._rest(ops or await svc._ops(), "GET", _path(wh, schema, view)) if wh else None
    m = (v or {}).get("metadata")
    if not m:
        raise ApiError(f"There's no view {catalog}.{schema}.{view}.")
    remember(catalog, schema, view, m)
    cur = next((x for x in m.get("versions") or [] if x.get("version-id") == m.get("current-version-id")), {}) or {}
    sch = next((x for x in m.get("schemas") or [] if x.get("schema-id") == cur.get("schema-id")), None) or (m.get("schemas") or [{}])[-1]
    if not docs_apart and any(f.get("doc") for f in (sch or {}).get("fields", [])):
        raise ApiError("its columns have comments, which making it again would lose: change it by hand")
    comment = (m.get("properties") or {}).get("comment")
    said = " COMMENT '" + comment.replace("'", "''") + "'" if comment else ""
    return f"CREATE VIEW {svc._q(catalog, schema, view)}{said} SECURITY INVOKER AS\n{get(catalog, schema, view)['sql']}"


async def refresh(pid: str, force: bool = False):
    """The views of a workspace's lakehouses, from the catalog (at most once a minute; force: now)."""
    from . import datagov, services as svc
    if not force and time.time() - _refreshed.get(pid, 0) < 60:
        return
    _refreshed[pid] = time.time()
    lhs = db.q("select catalog, warehouse_id from lakehouses where project_id=?", pid)
    if not lhs:
        return
    ops = await svc._ops()
    for lh in lhs:
        cuts = {r["path"] for r in db.q("select path from shortcuts where kind='table' and catalog=?", lh["catalog"])}
        nss = await datagov._all(ops, f"/{lh['warehouse_id']}/namespaces", "namespaces")
        if nss is None:
            continue
        seen, whole = set(), True
        for ns in nss:
            schema = ".".join(ns)
            if schema.lower().startswith("product_"):
                continue
            idents = await datagov._all(ops, _path(lh["warehouse_id"], schema), "identifiers")
            if idents is None:
                whole = False
                continue
            for ident in idents:
                if f"{schema}.{ident['name']}" in cuts:
                    continue
                seen.add((schema, ident["name"]))
                try:
                    await load(lh["catalog"], schema, ident["name"], ops)
                except ApiError as e:
                    print(f"studio: view {lh['catalog']}.{schema}.{ident['name']}: {e}", flush=True)
        if whole:
            for r in db.q("select schema_name, view_name from view_defs where catalog=?", lh["catalog"]):
                # (product_* schemas aren't listed above: their views are remembered when a subscription makes or switches
                #  them, productsubs.remember_views, and forgotten when it ends; never by this sweep)
                if (r["schema_name"], r["view_name"]) not in seen and not r["schema_name"].lower().startswith("product_"):
                    datagov.dropped(lh["catalog"], r["schema_name"], r["view_name"])


async def try_refresh(pid: str, force: bool = False):
    """refresh(), never in the way: what Studio knows will do."""
    try:
        await refresh(pid, force)
    except Exception as e:                                # noqa: BLE001
        print(f"studio: views of {pid}: {e!r}", flush=True)


# ── what a view reads ───────────────────────────────────────────────────────────────────────────────────────────────
def reads(d: dict) -> list[tuple[str, str, str]]:
    """The tables and views a view's SQL names (catalog, schema, name; lower case, as Trino resolves unquoted names), read
    with sqlglot; names without a catalog or schema take the view's defaults (else its own). Raises when it doesn't parse."""
    import sqlglot
    from sqlglot import exp
    try:
        tree = sqlglot.parse_one(d["sql"] or "", read="trino")
    except sqlglot.errors.SqlglotError as e:
        raise ApiError(f"The view {d['catalog']}.{d['schema_name']}.{d['view_name']} doesn't read as SQL ({str(e)[:200]}).") from None
    ctes = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    out = []
    for t in tree.find_all(exp.Table):
        name = (t.name or "").lower()
        if not name or (not t.db and name in ctes):
            continue
        cat = (t.catalog or d.get("default_catalog") or d["catalog"]).lower()
        sch = (t.db or d.get("default_schema") or d["schema_name"]).lower()
        ref = (cat, sch, name)
        if ref not in out:
            out.append(ref)
    return out


def chain(catalog: str, schema: str, view: str) -> dict:
    """Everything a view of a lakehouse reads, followed through the lakehouse's views:
    {"views": [(schema, view)] of the lakehouse, the view itself first; "tables": [(schema, table)] of the lakehouse;
     "products": [(schema, view)] products' subscription views in it (product_<slug>); "shortcuts": [(schema, name)];
     "outside": ["catalog.schema.name"] anything of another lakehouse}."""
    from . import shortcuts
    out = {"views": [], "tables": [], "products": [], "shortcuts": [], "outside": []}
    todo, depth = [(schema, view)], 0
    while todo and depth <= DEPTH:
        nxt = []
        for s, v in todo:
            if (s, v) in out["views"]:
                continue
            d = get(catalog, s, v)
            if d is None:
                continue
            out["views"].append((s, v))
            for c, s2, n in reads(d):
                if c != catalog.lower():
                    if f"{c}.{s2}.{n}" not in out["outside"]:
                        out["outside"].append(f"{c}.{s2}.{n}")
                elif s2.startswith("product_"):
                    if (s2, n) not in out["products"]:
                        out["products"].append((s2, n))
                elif shortcuts.get(catalog, "table", f"{s2}.{n}"):
                    if (s2, n) not in out["shortcuts"]:
                        out["shortcuts"].append((s2, n))
                elif is_view(catalog, s2, n):
                    nxt.append((s2, n))
                elif (s2, n) not in out["tables"]:
                    out["tables"].append((s2, n))
        todo, depth = nxt, depth + 1
    return out


def reach(p: dict, tables: list[dict]) -> dict:
    """What a subscriber's readers need of the producer's lakehouse for these product tables (a version's or the draft's):
    {"tables": [(schema, table)] to share, "views": [(schema, view)] to grant, "products": [(schema, view)] the producer's
    subscription views read (also granted), "shortcuts": [...], "outside": [...]}."""
    out = {"tables": [], "views": [], "products": [], "shortcuts": [], "outside": []}

    def add(k, x):
        if x not in out[k]:
            out[k].append(x)
    for t in tables:
        if not is_view(p["catalog"], t["schema"], t["table"]):
            add("tables", (t["schema"].lower(), t["table"].lower()))
            continue
        c = chain(p["catalog"], t["schema"], t["table"])
        for k in out:
            for x in c[k]:
                add(k, x)
    return out


def upstream(p: dict, tables: list[dict]) -> list[dict]:
    """The products a product's views are built on: the product_<slug> subscription views they read, in its lakehouse.
    [{"product_id", "product", "version": "major.minor", "views": ["schema.view"]}], in the order found."""
    from . import products as pr
    out: dict[tuple, dict] = {}
    for s, v in reach(p, tables)["products"]:
        slug = s[len("product_"):]
        try:
            up = pr.get(slug)
        except ApiError:
            continue
        if pr.view_schema(up) != s or up["id"] == p["id"]:
            continue
        m = VERSIONED.match(v)
        mm = f"{m['major']}.{m['minor']}" if m else ""
        x = out.setdefault((up["id"], mm), {"product_id": up["id"], "product": up["name"], "version": mm, "views": []})
        x["views"].append(f"{s}.{v}")
    return list(out.values())


def own_views_read(p: dict, tables: list[dict]) -> list[str]:
    """Views of the product's own view schema that these tables read (a product can't be built on itself)."""
    from . import products as pr
    own = pr.view_schema(p)
    return [f"{s}.{v}" for s, v in reach(p, tables)["products"] if s == own]


def why_not(p: dict, tables: list[dict]) -> str | None:
    """Why a subscriber's readers couldn't read these views, or None: a view reading another lakehouse's table directly
    (shared with the producer: Studio can't share it on), or a table shortcut."""
    r = reach(p, tables)
    if r["outside"]:
        return (f"Its views read {', '.join(r['outside'][:3])} of another lakehouse directly: subscribers' readers would need "
                "that lakehouse's own share. Read it through a data product (its product_ views) instead.")
    if r["shortcuts"]:
        return (f"Its views read the table shortcut{'s' if len(r['shortcuts']) > 1 else ''} {', '.join(f'{s}.{n}' for s, n in r['shortcuts'][:3])} "
                "(another workspace's table): subscribing needs that workspace to share it. Read it through a data product instead.")
    return None


# ── view grants for subscriptions ───────────────────────────────────────────────────────────────────────────────────
async def view_id(ops, catalog: str, schema: str, view: str) -> str | None:
    from . import services as svc
    wh = _wh(catalog)
    if not wh:
        return None
    v = await svc._rest(ops, "GET", _path(wh, schema, view))
    return ((v or {}).get("metadata") or {}).get("view-uuid")


async def _assign(ops, pid: str, wh: str, vid: str, writes=(), deletes=()):
    from . import services as svc
    body = {k: [{"type": "select", "user": u} for u in v] for k, v in (("writes", writes), ("deletes", deletes)) if v}
    if body:
        await svc.lk(ops, "POST", f"/permissions/warehouse/{wh}/view/{vid}/assignments", pid, json=body)


async def _granted(ops, pid: str, wh: str, vid: str) -> set[str]:
    from . import services as svc
    a = await svc.lk(ops, "GET", f"/permissions/warehouse/{wh}/view/{vid}/assignments", pid)
    return {x["user"] for x in (a or {}).get("assignments", []) if x.get("type") == "select" and "user" in x}


async def _take_back(ops, pid: str, wh: str, vid: str, users):
    try:
        await _assign(ops, pid, wh, vid, deletes=sorted(users))
    except ApiError as e:
        if " 404 " not in str(e):
            raise                                         # (404: the view, and its grants, are gone)
    for u in users:
        db.x("delete from view_grants where warehouse_id=? and view_id=? and user_id=?", wh, vid, u)


async def sync_view(catalog: str, schema: str, view: str, ops=None) -> int:
    """A view's grants as the subscriptions that need it want them: every reader of every workspace it's granted to. Only
    grants made here (view_grants) are taken back. Changes made."""
    from . import lakefiles, services as svc, sharing
    ops = ops or await svc._ops()
    wh, n = _wh(catalog), 0
    vid = await view_id(ops, catalog, schema, view) if wh else None
    pid = lakefiles.project_of(catalog) or ""
    want, sure = await sharing.readers_of(ops, [r["to_pid"] for r in db.q(
        "select distinct to_pid from view_shares where catalog=? and schema_name=? and view_name=?", catalog, schema, view)])
    for g in db.q("select distinct warehouse_id, view_id from view_grants where catalog=? and schema_name=? and view_name=?", catalog, schema, view):
        if (g["warehouse_id"], g["view_id"]) != (wh, vid):          # (grants on what the view was: dropped or made anew)
            ours = [r["user_id"] for r in db.q("select user_id from view_grants where warehouse_id=? and view_id=?", g["warehouse_id"], g["view_id"])]
            await _take_back(ops, pid, g["warehouse_id"], g["view_id"], ours)
            n += len(ours)
    if wh and vid:
        ours = {r["user_id"] for r in db.q("select user_id from view_grants where warehouse_id=? and view_id=?", wh, vid)}
        drop = ours - want if sure else set()
        add = want - await _granted(ops, pid, wh, vid) if want - ours else set()
        if drop:
            await _take_back(ops, pid, wh, vid, drop)
        if add:
            await _assign(ops, pid, wh, vid, writes=sorted(add))
            for u in add:
                db.x("insert or ignore into view_grants values (?,?,?,?,?,?)", catalog, schema, view, wh, vid, u)
        n += len(drop) + len(add)
    return n


async def share(sub: dict, catalog: str, views, ops=None):
    """Grant these views of the producer's lakehouse to a subscription's workspace."""
    for s, v in views:
        if not await view_id(ops, catalog, s, v):
            raise ApiError(f"There's no view {s}.{v} in {catalog} any more.")
        db.x("insert or ignore into view_shares values (?,?,?,?,?)", sub["id"], catalog, s, v, sub["to_pid"])
        await sync_view(catalog, s, v, ops)


async def unshare(sub: dict, ops=None, keep=()):
    """A subscription's view grants, except those still needed (keep: [(schema, view)] it still needs; another
    subscription of the workspace needing the same view keeps the grant too)."""
    rows = [r for r in db.q("select * from view_shares where sub_id=?", sub["id"]) if (r["schema_name"], r["view_name"]) not in set(keep)]
    for r in rows:
        db.x("delete from view_shares where sub_id=? and catalog=? and schema_name=? and view_name=?", sub["id"], r["catalog"], r["schema_name"], r["view_name"])
        try:
            await sync_view(r["catalog"], r["schema_name"], r["view_name"], ops)
        except ApiError as e:
            print(f"studio: taking back the view {r['catalog']}.{r['schema_name']}.{r['view_name']}: {e}", flush=True)


async def forget_workspace(pid: str, ops):
    """A workspace is gone: its subscriptions end, and the views they were granted are taken back."""
    import sqlite3
    import time
    try:
        db.x("delete from product_shares where to_pid=?", pid)
        db.x("update product_subs set status='ended', ended_by='studio', ended_at=?, end_reason='The workspace was deleted.' "
             "where to_pid=? and status in ('requested', 'waiting', 'active')", time.time(), pid)
    except sqlite3.OperationalError:                      # (not set up: no subscriptions)
        pass
    try:
        rows = db.q("select distinct catalog, schema_name, view_name from view_shares where to_pid=?", pid)
        db.x("delete from view_shares where to_pid=?", pid)
    except sqlite3.OperationalError:                      # (not set up: nothing granted)
        return
    for r in rows:
        try:
            await sync_view(r["catalog"], r["schema_name"], r["view_name"], ops)
        except Exception as e:                            # noqa: BLE001 — the others go on
            print(f"studio: granted view {r['catalog']}.{r['schema_name']}.{r['view_name']} (workspace {pid} gone): {e}", flush=True)


async def members_changed(pid: str):
    """Somebody joined or left a workspace: the views granted to it follow."""
    import sqlite3
    from . import services as svc
    try:
        rows = db.q("select distinct catalog, schema_name, view_name from view_shares where to_pid=?", pid)
    except sqlite3.OperationalError:                      # (not set up: nothing granted)
        return
    if not rows:
        return
    ops = await svc._ops()
    for r in rows:
        try:
            await sync_view(r["catalog"], r["schema_name"], r["view_name"], ops)
        except ApiError as e:
            print(f"studio: granted view {r['catalog']}.{r['schema_name']}.{r['view_name']}: {e}", flush=True)


async def reconcile() -> int:
    """Every granted view as it should be (membership changed outside Studio, views made anew: what they read now granted)."""
    from . import productsubs, services as svc
    if not db.q("select 1 from view_shares limit 1"):
        return 0
    ops, n = await svc._ops(), 0
    for c in [r["catalog"] for r in db.q("select distinct catalog from view_shares")]:
        await productsubs.regrant(c, ops)
    rows = db.q("select distinct catalog, schema_name, view_name from view_shares")
    for r in rows:
        try:
            n += await sync_view(r["catalog"], r["schema_name"], r["view_name"], ops)
        except ApiError as e:
            print(f"studio: granted view {r['catalog']}.{r['schema_name']}.{r['view_name']}: {e}", flush=True)
    return n


# ── freshness and interface of a view (the warranty) ────────────────────────────────────────────────────────────────
async def now(catalog: str, schema: str, view: str) -> dict | None:
    """{"columns", "changed"} of a product's view, as productwarranty.table_now gives a table's: its columns from the
    catalog; changed: the oldest last change of the tables underneath (its own lakehouse's, and the upstream products'
    tables through their subscription views), so a view is as fresh as its stalest input. None: no such view."""
    from . import productwarranty as pw
    if not await load(catalog, schema, view):
        return None
    d = get(catalog, schema, view)
    r = chain(catalog, schema, view)
    under = [(catalog, s, t) for s, t in r["tables"]]
    for s, v in r["products"]:                           # (a subscription view: SELECT cols FROM <producer table>)
        sd = get(catalog, s, v)
        if sd is None:
            try:
                await load(catalog, s, v)
                sd = get(catalog, s, v)
            except ApiError:
                sd = None
        if sd:
            try:
                under += [x for x in reads(sd)]
            except ApiError:
                pass
    changes = []
    for c, s, t in under:
        x = await pw.table_now(c, s, t)
        if x and x["changed"] is not None:
            changes.append(x["changed"])
    return {"columns": d["columns"], "changed": min(changes) if changes else None}

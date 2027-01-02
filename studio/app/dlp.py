"""Policies on private data (Fabric/Purview: data loss prevention policies): what may happen with private columns
(privatedata.py: email addresses, phone numbers, bank accounts, names…) that aren't masked (tablesecurity.py).

A policy is off, "warn" or "block". Platform admins set the platform's; a domain's owners may set a stricter one for the
tables of their domain (a table's own domain, else its workspace's). What a table falls under is the stricter of the two.
Where data leaves a workspace it's checked:
- sharing a table with another workspace (sharing.share): block refuses it while the table has unmasked private
  columns; warn shares it and says so (and the audit log has it); granting a data product's view, which runs as its
  workspace, to a subscriber: the same, for the private columns the view shows unmasked (check_product_view);
- a query's result leaving the platform: downloaded as CSV or Excel from Studio, exported from a report or SQL Lab in
  Superset (its exports ask Studio first: api.py /internal/superset/download-check), read by an AI agent over MCP
  (run_sql, describe_table's first rows, quality_failing_rows, preview_dataflow, find_anomalies, compare_period_variance, a chart's first rows, query_semantic_model, and their REST twins), by a data agent
  (agents.query: its rows go to the AI model, and over MCP ask_data_agent to the client), or by Excel through
  the OData feed (odata.py): block refuses a result that reads unmasked private columns (by name, or SELECT * from such a
  table); warn lets it through, audited. A view (SECURITY INVOKER ones too), a table shortcut or a data product's view has
  no private data finding of its own: what it reads underneath counts (bases; views as the catalog has them now: learn),
  with that table's masks and policy, so reading a table through a view is checked as reading it by name.
Sharing reports and semantic models needs no check of its own: they query as the viewer, so another workspace's people
see only tables shared with them.
"Unmasked": a column found private (and not dismissed as not private) with no mask in its table's security.
"""
import json
import time

from . import db
from .services import ApiError

LEVELS = ("off", "warn", "block")
SCHEMA = """
create table if not exists dlp_policy (scope text primary key, level text, by text, at real);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def level_of(scope: str) -> str:
    r = db.q("select level from dlp_policy where scope=?", scope)
    return r[0]["level"] if r and r[0]["level"] in LEVELS else "off"


def policy(scope: str) -> dict:
    r = db.q("select * from dlp_policy where scope=?", scope)
    return r[0] if r else {"scope": scope, "level": "off", "by": None, "at": None}


def set_level(scope: str, level: str, who: str):
    if level not in LEVELS:
        raise ApiError("A policy is off, warn or block.")
    db.x("insert or replace into dlp_policy values (?,?,?,?)", scope, level, who, time.time())


def for_table(pid: str, catalog: str, schema: str, table: str) -> str:
    """The policy a table falls under: the stricter of the platform's and its domain's."""
    from . import datagov
    d = datagov.table_domain(pid, datagov.table_ref(catalog, schema, table))
    levels = [level_of("platform")] + ([level_of(f"domain:{d['id']}")] if d else [])
    return max(levels, key=LEVELS.index)


def unmasked(catalog: str, schema: str, table: str, product: bool = False, sub: str | None = None) -> dict[str, str]:
    """{column: kind} of the table's private columns that no mask covers. A data product's masks hold only for those who
    read it through the product (its views in their workspace): they count for a product subscription (product), not for
    the table itself (a download in its workspace, a share of the table). sub: for this person, as the query engine
    applies the masks to them (the workspace's writers and a mask's exceptions see the raw values: a mask that doesn't
    hold for them covers nothing in what they take away)."""
    from . import privatedata
    cols = {r["column_name"].lower(): r["kind"] for r in privatedata.columns_of(catalog, schema, table)}
    if not cols:
        return {}
    r = db.q("select definition from table_security where catalog=? and schema_name=? and table_name=?", catalog, schema, table)
    masked = set()
    if r:
        try:
            d = json.loads(r[0]["definition"] or "{}")
            # (a data product's masks too, for its subscribers: productrules.py)
            masked = {str(c.get("column", "")).lower() for c in [*(d.get("columns") or []), *(((d.get("model") or {}).get("columns") or []) if product else [])]
                      if c.get("mask")}
        except (ValueError, AttributeError):
            masked = set()
    if sub:
        from . import tablesecurity
        mine = tablesecurity.for_person(sub, f"{catalog}.{schema}.{table}")
        masked = masked & {c.lower() for c in (mine or {}).get("masked", {})}     # (None: they see all of it raw)
    return {c: k for c, k in cols.items() if c not in masked}


def exposed() -> list[dict]:
    """The tables of every live workspace with private columns that no mask of the table covers (as unmasked(), in one query):
    [{pid, catalog, schema, table, kinds, shared: with how many workspaces now, level: its domain's own policy}]."""
    from . import privatedata, recycle
    gone = recycle.workspaces()
    out: dict[tuple, dict] = {}
    masks: dict[tuple, set[str]] = {}
    for r in db.q("select p.catalog, p.schema_name, p.table_name, p.column_name, p.kind, l.project_id, t.definition from private_columns p "
                  "join lakehouses l on l.catalog = p.catalog left join table_security t on t.catalog = p.catalog and t.schema_name = p.schema_name "
                  "and t.table_name = p.table_name where p.dismissed_by = '' order by 1, 2, 3"):
        if r["project_id"] in gone:
            continue
        k = (r["catalog"], r["schema_name"], r["table_name"])
        if k not in masks:
            try:
                cols = json.loads(r["definition"] or "{}").get("columns") or []
                masks[k] = {str(c.get("column", "")).lower() for c in cols if c.get("mask")}
            except (ValueError, AttributeError):
                masks[k] = set()
        if r["column_name"].lower() not in masks[k]:
            x = out.setdefault(k, {"pid": r["project_id"], "catalog": k[0], "schema": k[1], "table": k[2], "kinds": [], "shared": 0, "level": "off"})
            label = privatedata.KINDS.get(r["kind"], r["kind"])
            if label not in x["kinds"]:
                x["kinds"].append(label)
    for r in db.q("select catalog, schema_name, table_name, count(distinct to_pid) n from table_shares group by 1, 2, 3"):
        if (k := (r["catalog"], r["schema_name"], r["table_name"])) in out:
            out[k]["shared"] = r["n"]
    levels = {r["scope"]: r["level"] for r in db.q("select scope, level from dlp_policy where scope like 'domain:%' and level != 'off'")}
    if levels:                                             # (a table's own domain, else its workspace's: datagov.table_domain)
        of_ws = {r["project_id"]: r["domain_id"] for r in db.q("select project_id, domain_id from workspace_domains")}
        own = {(r["project_id"], r["ref"]): r["domain_id"] for r in db.q("select project_id, ref, domain_id from asset_info where domain_id is not null")}
        from . import datagov
        for x in out.values():
            did = own.get((x["pid"], datagov.table_ref(x["catalog"], x["schema"], x["table"])), of_ws.get(x["pid"]))
            x["level"] = levels.get(f"domain:{did}", "off")
    return list(out.values())


def _say(cols: dict[str, str]) -> str:
    from . import privatedata
    return ", ".join(f"{c} ({privatedata.KINDS.get(k, k)})" for c, k in sorted(cols.items())[:6])


def check_share(pid: str, catalog: str, schema: str, table: str, product: bool = False) -> str:
    """Before a table is shared with another workspace (product: for a subscription to a data product that holds it, whose
    masks then count): raises under a blocking policy; "" or a warning otherwise."""
    cols = unmasked(catalog, schema, table, product)
    if not cols:
        return ""
    lvl = for_table(pid, catalog, schema, table)
    if lvl == "block":
        raise ApiError(f"The private data policy doesn't let {schema}.{table} leave its workspace while these columns aren't masked: "
                       f"{_say(cols)}. Mask them (the table's security), or say they aren't private (its governance page).")
    return f"{schema}.{table} has private columns that aren't masked ({_say(cols)}): shared anyway, as the policy only warns." if lvl == "warn" else ""


def check_product_view(pid: str, catalog: str, schema: str, view: str) -> str:
    """Before a data product's view that runs as its workspace (productdefiner.py) is granted to another workspace: what it
    shows counts, not the tables underneath (they aren't shared): the private columns that reach its columns unmasked
    (after the masks restated on it and the product's). Under the stricter policy of the view and of the tables they come
    from: block raises, warn returns a warning, off "". """
    from . import lakefiles, productdefiner
    shown = productdefiner.private_exposed(catalog, schema, view)
    if not shown:
        return ""
    levels = [for_table(pid, catalog, schema, view)]
    for _, origin in shown.values():
        c, s, t = origin.split(".")
        levels.append(for_table(lakefiles.project_of(c) or pid, c, s, t))
    lvl = max(levels, key=LEVELS.index)
    cols = {c: k for c, (k, _) in shown.items()}
    whence = ", ".join(sorted({o for _, o in shown.values()})[:3])
    if lvl == "block":
        raise ApiError(f"The private data policy doesn't let {schema}.{view} leave its workspace while it shows these private columns "
                       f"unmasked: {_say(cols)} (from {whence}). Mask them on the table they come from (its security) or in the "
                       "product's rules, leave them out of the product, or say they aren't private (the table's governance page).")
    return (f"{schema}.{view} shows private columns that aren't masked ({_say(cols)}, from {whence}): granted anyway, as the policy "
            "only warns.") if lvl == "warn" else ""


def read_columns(sql: str, catalog: str, schema: str) -> dict[tuple[str, str, str], set[str] | None] | None:
    """{(catalog, schema, table): columns a query names (lowercase), or None when it takes all (SELECT *)}; None for the
    whole: what it reads can't be told (it doesn't parse, names no table, reads through a table function such as
    TABLE(exclude_columns(…)), or puts a * inside an expression such as row(t.*))."""
    import sqlglot
    from sqlglot import exp
    out: dict[tuple[str, str, str], set[str] | None] = {}
    try:
        trees = [t for t in sqlglot.parse(sql, read="trino") if t is not None]
    except Exception:                                     # noqa: BLE001 — (Trino will say what's wrong with it; here: unknown)
        return None
    for tree in trees:
        if tree.find(exp.TableFromRows) or any(not isinstance(t.this, exp.Identifier) for t in tree.find_all(exp.Table)):
            return None                                   # (a table function: its columns aren't named here)
        for st in tree.find_all(exp.Star):
            p = st.parent
            plain = isinstance(p, exp.Select) or (isinstance(p, exp.Column) and isinstance(p.parent, exp.Select)) or isinstance(p, exp.Count)
            if not plain:
                return None                               # (row(t.*), cast(… t.*) …: all columns, inside something)
    for tree in trees:
        tables = {}
        for t in tree.find_all(exp.Table):
            if not t.name:
                continue
            key = ((t.catalog or catalog or "").lower(), (t.db or schema or "dbo").lower(), t.name.lower())
            tables[t.alias_or_name.lower()] = key
            out.setdefault(key, set())
        names = {c.name.lower() for c in tree.find_all(exp.Column) if c.name}
        star = any(isinstance(e, exp.Star) or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star))
                   for sel in tree.find_all(exp.Select) for e in sel.expressions)      # (* or t.* selected; not count(*))
        for alias, key in tables.items():
            if out[key] is None:
                continue
            out[key] = None if star else (out[key] | names)
    return out


def _reads_nothing(sql: str) -> bool:
    """A query (SELECT, set operations, VALUES) with no table, subquery source or table function anywhere in it."""
    import sqlglot
    from sqlglot import exp
    try:
        trees = [t for t in sqlglot.parse(sql, read="trino") if t is not None]
    except Exception:                                     # noqa: BLE001
        return False
    return bool(trees) and all(isinstance(t, (exp.Select, exp.SetOperation, exp.Values)) and not t.find(exp.Table, exp.TableFromRows, exp.Lateral)
                               for t in trees)


_METADATA = __import__("re").compile(r"(?is)^(?>\s|--[^\n]*\n|/\*.*?\*/)*+(?:show\s+(?!\s*stats\b)(?!.*\bstats\s+for\b)|describe\b|desc\b)")


def _metadata_only(sql: str) -> bool:
    """SHOW SCHEMAS / TABLES / COLUMNS / CREATE …, DESCRIBE: names and definitions, no rows (not SHOW STATS: it shows a
    column's lowest and highest values)."""
    return bool(_METADATA.match(sql)) and ";" not in sql.strip().rstrip(";")


DEPTH, MOST = 10, 200                                     # views of views followed this deep; at most this many names looked at


def _shortcut_source(c: str, s: str, t: str) -> tuple[str, str, str] | None:
    import sqlite3
    try:
        r = db.q("select source from shortcuts where catalog=? and kind='table' and path=?", c, f"{s}.{t}")
    except sqlite3.OperationalError:                      # (not set up: no shortcuts)
        return None
    src = (json.loads(r[0]["source"] or "{}").get("table") or "").lower() if r else ""
    return tuple(src.split(".")) if len(src.split(".")) == 3 else None


def _product_view(c: str, s: str, t: str) -> tuple[tuple[str, str, str], set[str]] | None:
    """A subscription's view of a data product (<lakehouse>.product_<slug>.<table>__v<major>_<minor>): its product's table and
    the version's columns; None when it isn't one (as tablesecurity.underlying finds it)."""
    import re
    m = re.match(r"^(.+)__v(\d+)_(\d+)$", t) if s.startswith("product_") else None
    if not m:
        return None
    from . import products as pr, productsubs
    try:
        for p in pr.all_products():
            if pr.view_schema(p).lower() != s:
                continue
            v = productsubs.version_of(p, int(m[2]), int(m[3]))
            x = next((x for x in v["tables"] if pr.view_name(x["table"], int(m[2]), int(m[3])).lower() == t), None)
            if x:
                return ((p["catalog"].lower(), x["schema"].lower(), x["table"].lower()),
                        {str(col[0]).lower() for col in x.get("columns") or []})
            return None
    except Exception:                                     # noqa: BLE001 — (no such version, not set up: not known as one)
        return None
    return None


def _view_reads(d: dict, cols: set[str] | None) -> list[tuple[tuple[str, str, str], set[str] | None]] | None:
    """What a view's columns (cols; None: all of them) are made of: [(table or view it reads, its columns, by name)], with
    sqlglot's lineage from the view's SQL; None when it can't be told (its SQL doesn't parse, or reads through a table
    function). A column whose lineage can't be followed counts as everything the view names (when the view takes a *, by its
    own name too)."""
    from sqlglot import exp
    import sqlglot
    from sqlglot.lineage import lineage
    from sqlglot.optimizer.qualify import qualify
    from sqlglot.optimizer.scope import build_scope
    inner = read_columns(d["sql"] or "", (d.get("default_catalog") or d["catalog"]).lower(), (d.get("default_schema") or d["schema_name"]).lower())
    if inner is None:
        return None
    if cols is None:
        return list(inner.items())
    star = any(v is None for v in inner.values())
    outputs = {str(x[0]).lower() for x in d.get("columns") or []}
    names: set[str] = set()
    scope = None
    if any(not outputs or col in outputs for col in cols):
        try:                                              # (as lineage() does itself, for each column again)
            tree = qualify(sqlglot.parse_one(d["sql"], read="trino"), dialect="trino", validate_qualify_columns=False, identify=False)
            scope = build_scope(tree)
        except Exception:                                 # noqa: BLE001 — (none of them can be followed)
            scope = None
    for col in cols:
        if outputs and col not in outputs:
            continue                                      # (a name of the query that isn't this view's)
        try:
            if scope is None:
                raise ValueError("unread")
            n = lineage(col, tree, None, dialect="trino", scope=scope, trim_selects=False, copy=False)
            leaves = [x for x in n.walk() if not x.downstream]
        except Exception:                                 # noqa: BLE001
            leaves = None
        if leaves is not None and not any(isinstance(x.expression, exp.Table) for x in leaves) \
                and n.expression.find(exp.Column, exp.Star, exp.Subquery, exp.Select) is None:
            continue                                      # (a constant)
        if not leaves or not all(isinstance(x.expression, exp.Table) for x in leaves):
            if not star:
                return list(inner.items())                # (can't follow it: all the view names)
            names.add(col)                                # (through a *: the same name underneath)
            continue
        names |= {x.name.rsplit(".", 1)[-1].strip('"').lower() for x in leaves}
    return [(k, set(names)) for k in inner]


def _reads_of(c: str, s: str, t: str, cols: set[str] | None, product: bool):
    """What a named table or view reads underneath, by Studio's records: [] for a table (or what Studio doesn't know as
    anything else); a table shortcut its source, a data product's view its product's table, a view (view_defs) what its SQL
    reads; None when it can't be told. [((catalog, schema, name), columns or None, product)]."""
    import sqlite3
    src = _shortcut_source(c, s, t)
    if src:
        return [(src, cols, product)]
    pv = _product_view(c, s, t)
    if pv:
        return [(pv[0], pv[1] if cols is None else cols, True)]
    from . import productviews
    try:
        d = productviews.get(c, s, t)
    except sqlite3.OperationalError:                      # (not set up: no views known)
        d = None
    if d is None:
        return []
    r = _view_reads(d, cols)
    return None if r is None else [(k, v, product or s.startswith("product_")) for k, v in r]


def bases(read: dict) -> tuple[dict, list[tuple[str, str, str]]]:
    """The tables a query's result is made of: the relations it names (read_columns) and, for views, table shortcuts and
    data products' views among them, what they read underneath (a SECURITY INVOKER view has no private data finding of its
    own: its tables have). ({(catalog, schema, table, product): {"cols": columns or None, "via": {(catalog, schema, name)
    the query reads it by}}}, [relations whose reading can't be told])."""
    out: dict[tuple, dict] = {}
    lost: list[tuple[str, str, str]] = []
    todo = [(key, cols, False, key, 0) for key, cols in read.items()]
    n = 0
    while todo:
        key, cols, product, entry, depth = todo.pop()
        n += 1
        k = (*key, product)
        x = out.setdefault(k, {"cols": set(), "via": set()})
        x["cols"] = None if cols is None or x["cols"] is None else x["cols"] | cols
        x["via"].add(entry)
        under = _reads_of(*key, cols, product)
        if under and (depth >= DEPTH or n > MOST):
            under = None
        if under is None:
            lost.append(key)
            continue
        todo += [(k2, c2, p2, entry, depth + 1) for k2, c2, p2 in under]
    return out, lost


async def learn(sql: str, catalog: str, schema: str = "dbo") -> bool:
    """Studio's records of the views a query reads, as the catalog has them now (made a moment ago in SQL, made again, dropped):
    each name it reads in a lakehouse that isn't a table shortcut looked up, and what views read followed. False: the
    catalog couldn't say."""
    from . import productviews, services as svc
    read = read_columns(sql, catalog, schema)
    if not read:
        return True
    todo, seen, ops = list(read), set(), None
    try:
        while todo:
            key = todo.pop()
            if key in seen:
                continue
            seen.add(key)
            if len(seen) > MOST:
                return False
            c, s, t = key
            if not productviews._wh(c):
                continue                                  # (not a lakehouse: no views of Studio's there)
            if src := _shortcut_source(c, s, t):
                todo.append(src)
                continue
            ops = ops or await svc._ops()
            if await productviews.load(c, s, t, ops):
                try:
                    todo += productviews.reads(productviews.get(c, s, t))
                except ApiError:
                    pass                                  # (check_download finds it can't be told)
    except Exception as e:                                # noqa: BLE001 — couldn't look: as if it couldn't be told
        print(f"studio: private data policy: the views of a query: {e!r}", flush=True)
        return False
    return True


def _active() -> bool:
    """Is any policy on (else nothing is refused or warned about, and the catalog needn't be asked)?"""
    import sqlite3
    try:
        return bool(db.q("select 1 from dlp_policy where level in ('warn', 'block') limit 1"))
    except sqlite3.OperationalError:                      # (not set up: check_download says so)
        return False


async def check_download_now(pid: str | None, sql: str, catalog: str, schema: str = "dbo", unknown: bool = False,
                             sub: str | None = None) -> str:
    """check_download, with the views the query reads looked up in the catalog first (learn): every result leaving the
    platform goes through here. When the catalog can't say, the query counts as one whose reading can't be told."""
    if not unknown and _active() and not await learn(sql, catalog, schema):
        unknown = True
    return check_download(pid, sql, catalog, schema, unknown=unknown, sub=sub)


def check_download(pid: str | None, sql: str, catalog: str, schema: str = "dbo", unknown: bool = False,
                   sub: str | None = None) -> str:
    """Before a query's result leaves the platform: raises under a blocking policy when it reads unmasked private columns
    (sub: unmasked for the person who takes it away, as the query engine shows it to them; without it, unmasked for
    everybody); "" or a warning otherwise. Views, table shortcuts and data products' views are followed to the tables they
    read (bases), whose findings, masks and policy count (the stricter of the table's and the name read's). pid None: the
    workspace isn't known (MCP without a lakehouse), so what can't be told is checked against every lakehouse's private
    tables, and named only generally. unknown: the caller can't say what it reads (Superset couldn't find the query or
    dataset): as if it couldn't be told. A view whose reading can't be told counts as its workspace's private tables."""
    from . import lakefiles, privatedata
    pid = pid or (lakefiles.project_of(catalog) if catalog else None)
    read = None if unknown else read_columns(sql, catalog, schema)
    vague = False
    if read == {} and _reads_nothing(sql):                # (SELECT 1, SELECT current_date: no table at all)
        return ""
    if not unknown and _metadata_only(sql):               # (SHOW SCHEMAS, DESCRIBE t: no data)
        return ""
    if read is None or not read:                          # (can't tell what it reads: as if it read all of the workspace's)
        read, vague = {}, pid is None
        for key in (privatedata.tables_with(pid) if pid else privatedata.tables_all()):
            c, s, t = key.split(".", 2)
            read[(c, s, t)] = None
    found, lost = bases(read)
    for c, s, t in lost:                                  # (a view Studio can't follow: as if it read its workspace's all)
        wp = lakefiles.project_of(c) or pid
        vague = vague or wp is None
        for key in (privatedata.tables_with(wp) if wp else privatedata.tables_all()):
            c2, s2, t2 = key.split(".", 2)
            x = found.setdefault((c2, s2, t2, False), {"cols": None, "via": set()})
            x["cols"] = None
            x["via"].add((c, s, t))
    hits: dict[tuple[str, str, str], dict] = {}
    via: dict[tuple[str, str, str], set[tuple[str, str, str]]] = {}
    for (c, s, t, product), x in found.items():
        um = unmasked(c, s, t, product=product, sub=sub)
        if not um:
            continue
        cols = x["cols"]
        got = um if cols is None else {k: v for k, v in um.items() if k in cols}
        if got:
            hits.setdefault((c, s, t), {}).update(got)
            via.setdefault((c, s, t), set()).update(x["via"])
    if not hits:
        return ""
    named = {k: via[k] - {k} for k in hits}              # (the views, shortcuts, products' views it's read through)
    worst = max([for_table(lakefiles.project_of(c) or pid or "", c, s, t) for c, s, t in {*hits, *(n for ns in named.values() for n in ns)}],
                key=LEVELS.index)                         # (the table's policy, or the stricter one of the name read)
    what = "; ".join(f"{s}.{t}: {_say(v)}" + (f" (read through {', '.join(sorted(f'{n[1]}.{n[2]}' for n in named[(c, s, t)]))})" if named[(c, s, t)] else "")
                     for (c, s, t), v in hits.items())
    if vague:                                             # (other workspaces' tables: not named to whoever asked)
        what = "what it reads can't be told, and the platform has such columns: name the lakehouse, and the tables plainly"
    if worst == "block":
        raise ApiError(f"The private data policy doesn't let this result be downloaded: it holds private columns that aren't masked ({what}). "
                       "Leave them out of the query, or mask them (the table's security).")
    return f"This result holds private columns that aren't masked ({what})." if worst == "warn" else ""

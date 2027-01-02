"""A data product's views run as the producing workspace (SECURITY DEFINER): the view is the boundary (docs/data-products.md,
"Who reads what"). Subscribers are granted the version's views, never the tables underneath.

Before, a version's views ran as their reader, so subscribing shared the tables underneath whole: a subscriber could read
them directly, columns and rows the product leaves out included. Now, as in Snowflake, Databricks or BigQuery:

How a version's view is made (plan):
- its query: SELECT <the version's columns> FROM <the product's table>. When the product holds a view of its lakehouse, that
  view goes in as a sub-query, and so does every view of the lakehouse it reads (the producer's own views, and its
  subscription views of other products, product_<slug>), down to tables (inline). A view that runs as its owner can't read a
  view without one (viewsec.py: Lakekeeper's view-in-definer-view check), and the producer's own views keep running as their
  reader: only product views run as their owner. What it reads in the end: the lakehouse's tables, and other products'
  views (which run as their own workspaces). Put in as text, the views' SQL is kept word for word; only table names change.
  So a view of the product built on the producer's views is a copy of them as they were: when they change, Studio makes it
  again (reconcile, every 10 minutes), or lists why it can't for the product's owner.
- made by the workspace's identity (it owns it: Trino runs it as the identity), SECURITY DEFINER. Needs the workspace
  identity; refused without one. Every 10 minutes the catalog's owner of each view (trino.run-as-owner) is compared with
  the workspace's identity as it is now: a view replaced by someone else, or owned by an identity since made again, is
  made again. The identity may not change the security mode of a view it doesn't own (Lakekeeper checks
  change_security_mode on the view: seen live on the upgrade, over views made SECURITY INVOKER by whoever published), so
  such a view is dropped by the platform operator and made at once by the identity (_take_over); if that fails, the view
  it was is given back (Iceberg REST create, as the operator) and the failure listed; its grants are given again.

The private data policy (productsubs.grant, dlp.check_product_view) looks at what the view shows a subscriber: the private
columns of what it reads that reach its columns (as they are, or computed from) and no mask on the view covers (restated
or the product's); the tables underneath, which aren't shared, don't count.

Rules (restate): inside the view, what it reads is read as the identity, which the lakehouse's own rules exempt (OPA applies
the rules of what a SECURITY DEFINER view reads for its owner). So the rules of what it reads are put on the view's own
name, by column lineage (each reader gets them, as the engine applies rules on a view per reader), and stay in step:
tablesecurity.refresh asks sync() every minute and after every change.
- a mask on a column the view shows as it is (renamed or not): the same mask on that column of the view;
- a row rule: the same filter, on the view's columns that show the rule's columns as they are;
- refused (strict; the reason says what to change): a mask on a column the view computes with (an expression, a WHERE,
  a JOIN, GROUP BY, DISTINCT…), and a row rule whose column the product doesn't show as it is, or whose rows the view
  aggregates (other than by those columns), puts through a window function, LIMIT, a UNION, or reads in a sub-query: the
  owner would compute it from rows or values the reader may not see. A table read that the lineage can't follow (SQL Studio
  can't analyse) can't have rules.
- other products' views it reads: their rules hold for the identity (it reads them), and are restated too, per reader; a
  product's rule written through its model's relationships (a sub-query over its other views, which this view's readers
  aren't granted) can't be: refused (naming that product and rule), and closes a view made before it.
- the product's own rules (productrules.py, on its model) are put on the version's views as well (compiled onto them);
  both hold, the stricter wins (a row must pass both; a mask of either applies).
- a rule that can't be restated any more (a base table's rules changed after the view was made) closes the view (no rows
  for anyone it limits) and is listed for the product's owner: never silently open.

Existing products (reconcile, at start and every 10 minutes): each live version's views are made SECURITY DEFINER with
their rules, then each active subscription is switched: its views in the subscriber's lakehouse read the producer's
views, the subscriber is granted those, and the table shares and view grants that only subscriptions needed are taken
back (a share made for another reason stays). A version that can't be switched is listed (product page, governance to-do)
and its subscriptions keep working as before until its owner fixes it.
"""
import json
import logging
import re
import time

from . import db, products as pr, sqlguard
from .services import ApiError

log = logging.getLogger("studio.productdefiner")
SCHEMA = """
create table if not exists product_definer (catalog text, schema_name text, view_name text, product_id integer, major integer,
  minor integer, state text, problem text, sql text, lineage text, types text, at real, owner text, owner_id text,
  primary key (catalog, schema_name, view_name));
"""
DEFINER, BLOCKED = "definer", "blocked"
PLACE = re.compile(r"\{\{\s*(email|username)\s*\}\}")


class Refused(ApiError):
    """Why a version's view can't run as its workspace (said to the product's owner)."""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        subs = {r[1] for r in c.execute("pragma table_info(product_subs)")}
        if subs and "runs_as" not in subs:                          # (a subscription switched to the producer's views)
            c.execute("alter table product_subs add column runs_as text")
        have = {r[1] for r in c.execute("pragma table_info(product_definer)")}
        for col in ("owner", "owner_id"):                             # (who the catalog says it runs as; the identity then)
            if col not in have:
                c.execute(f"alter table product_definer add column {col} text")


def _q(*parts) -> str:
    return ".".join('"' + str(x).replace('"', '""') + '"' for x in parts)


def _parse(sql: str, what: str):
    import sqlglot
    try:
        tree = sqlglot.parse_one(sql or "", read="trino")
    except sqlglot.errors.SqlglotError as e:
        raise Refused(f"Studio can't read the SQL of {what} ({str(e).splitlines()[0][:160]}).") from None
    if tree is None:
        raise Refused(f"{what} has no query.")
    return tree


def _rules_row(catalog: str, schema: str, table: str) -> dict | None:
    import sqlite3
    try:
        r = db.q("select definition from table_security where catalog=? and schema_name=? and table_name=?", catalog, schema, table)
    except sqlite3.OperationalError as e:                            # (row and column security not set up: no rules)
        if "no such table" not in str(e):
            raise
        return None
    return json.loads(r[0]["definition"] or "{}") if r else None


# ── one query: the product's table, with the lakehouse's views it reads put in ─────────────────────────────────────
LONGEST = 300_000
WIDEST = 15_000                                                      # columns it reads × SELECTs in it (lineage: each column on each level)


def inline(p: dict, sql: str, dcat: str, dsch: str, rels: dict, depth: int = 0, via_sub: bool = False, what: str = "") -> str:
    """The query with every view of the product's lakehouse it reads put in as a sub-query (their SQL as written), and every
    table named in full. rels gets what it reads in the end: {"catalog.schema.name": "table" (the lakehouse's), "product"
    (another product's view), "upstream" (another lakehouse's table, read by an older subscription view)}."""
    from sqlglot import exp
    from . import productviews as pv, shortcuts
    own, mine = p["catalog"].lower(), pr.view_schema(p).lower()
    if depth > pv.DEPTH:
        raise Refused(f"Its views read views more than {pv.DEPTH} deep.")
    tree = _parse(sql, what or "its view")
    ctes = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    for c in tree.find_all(exp.Column):
        if c.args.get("db") is not None or c.args.get("catalog") is not None:
            raise Refused(f"{what or 'Its view'} names a column with its schema ({c.sql(dialect='trino')[:80]}): write it as table.column.")
    edits = []
    for t in tree.find_all(exp.Table):
        if not isinstance(t.this, exp.Identifier):
            raise Refused(f"{what or 'Its view'} reads through a table function ({t.sql(dialect='trino')[:80]}): Studio can't follow its columns.")
        name = t.name.lower()
        if t.args.get("db") is None and name in ctes:
            continue
        cat, sch = (t.catalog or dcat).lower(), (t.db or dsch).lower()
        parts = [x for x in (t.args.get("catalog"), t.args.get("db"), t.this) if x is not None]
        if any("start" not in (x.meta or {}) for x in parts):
            raise Refused(f"Studio can't place {t.sql(dialect='trino')[:80]} in {what or 'its view'}.")
        start, end = min(x.meta["start"] for x in parts), max(x.meta["end"] for x in parts)
        fq = f"{cat}.{sch}.{name}"
        if cat == own:
            if sch == mine:
                raise Refused(f"{sch}.{name} is this product's own view: a product can't be built on itself.")
            if shortcuts.get(cat, "table", f"{sch}.{name}"):
                raise Refused(f"It reads the table shortcut {sch}.{name} (another workspace's table): read it through a data product instead.")
            if pv.is_view(cat, sch, name):
                own_rules = _rules_row(cat, sch, name) or {}
                if own_rules.get("rows") or own_rules.get("columns"):
                    raise Refused(f"The view {sch}.{name} has row or column rules of its own: a product's view reading it can't carry "
                                  "them. Put the rules on the tables it reads instead.")
                d = pv.get(cat, sch, name)
                inner = inline(p, d["sql"], (d.get("default_catalog") or cat), (d.get("default_schema") or sch), rels, depth + 1,
                               via_sub=sch.startswith("product_"), what=f"the view {sch}.{name}")
                rep = f"({inner})" + ("" if t.alias else f" AS {_q(name)}")
            elif sch.startswith("product_"):
                raise Refused(f"Studio doesn't know the view {sch}.{name} (a subscription's view): open the lakehouse once, then try again.")
            else:
                rep, rels[fq] = _q(cat, sch, name), "table"
        elif sch.startswith("product_") and via_sub:
            rep, rels[fq] = _q(cat, sch, name), "product"
        elif via_sub:
            rep, rels[fq] = _q(cat, sch, name), "upstream"
        else:
            raise Refused(f"It reads {fq} of another lakehouse directly: read it through a data product (its product_ views) instead.")
        edits.append((start, end + 1, rep))
        if len(sql) + sum(len(x[2]) for x in edits) > LONGEST:       # (views that read each other many times, put in every time)
            raise Refused(f"{what or 'Its view'} is too long with the views it reads put in.")
    for start, end, rep in sorted(edits, reverse=True):
        sql = sql[:start] + rep + sql[end:]
    return sql


def body(p: dict, t: dict, rels: dict) -> str:
    """The view's query: the version's columns of the product's table (a view: put in)."""
    from . import productviews as pv
    cols = ", ".join(_q(c[0] if isinstance(c, (list, tuple)) else c) for c in t["columns"])
    cat, sch, name = p["catalog"].lower(), t["schema"].lower(), t["table"].lower()
    outer = f"SELECT {cols} FROM {_q(cat, sch, name)}"
    if pv.is_view(cat, sch, name) or sch.startswith("product_"):
        return inline(p, outer, cat, sch, rels, what=f"the product's table {sch}.{name}")
    if (src := _shortcut(cat, sch, name)):
        raise Refused(f"{sch}.{name} is a table shortcut (to {src}): read it through a data product instead.")
    rels[f"{cat}.{sch}.{name}"] = "table"
    return outer


def _shortcut(cat, sch, name):
    from . import shortcuts
    s = shortcuts.get(cat, "table", f"{sch}.{name}")
    return ((s or {}).get("source") or {}).get("table") or (s and f"{sch}.{name}")


# ── lineage: where each column of the view comes from, and how what it reads is used ──────────────────────────────────
def _own_nodes(sel):
    from sqlglot import exp
    return sel.walk(prune=lambda n: n is not sel and isinstance(n, (exp.Select, exp.Subquery, exp.SetOperation)))


def _clause(c, sel) -> str:
    from sqlglot import exp
    for kind, said in ((exp.Window, "in a window function"), (exp.Where, "in a WHERE"), (exp.Join, "in a JOIN"), (exp.Group, "in GROUP BY"),
                       (exp.Having, "in HAVING"), (exp.Order, "in ORDER BY"), (exp.Qualify, "in QUALIFY")):
        a = c.find_ancestor(kind, exp.Select)
        if isinstance(a, kind):
            return said
    return "in an expression"


def lineage(sql: str, cols: dict[str, list], outputs: list[str]) -> dict:
    """{"occ": [{"rel", "pass": {column: [view columns showing it as it is]}, "distinct": [columns], "used": {column: where it's
    computed with}, "rows": why a row rule can't be restated, or None}], "unknown": why it can't be told, or None}, one entry
    per time the query reads each relation. cols: {"catalog.schema.name": [[column, type]]} of what it reads."""
    from sqlglot import exp
    from sqlglot.optimizer.qualify import qualify
    from sqlglot.optimizer.scope import build_scope
    schema: dict = {}
    for fq, cs in cols.items():
        c, s, t = fq.split(".")
        schema.setdefault(c, {}).setdefault(s, {})[t] = {str(x[0]).lower(): (str(x[1]) if len(x) > 1 and x[1] else "varchar") for x in cs}
    try:
        read = _parse(sql, "the view")
        levels = sum(1 for _ in read.find_all(exp.Select))
        if levels > 300:
            raise ValueError("it has too many levels")
        if sum(len(c) for c in cols.values()) * levels > WIDEST:
            raise ValueError("it has too many columns on too many levels")
        tree = qualify(read.copy(), schema=schema, dialect="trino", validate_qualify_columns=True)
        root = build_scope(tree)
        if root is None:
            raise ValueError("no query")
        scopes = list(root.traverse())
    except Refused:
        raise
    except Exception as e:                                           # noqa: BLE001 — sqlglot can't follow it
        return {"occ": [], "unknown": f"Studio can't follow its columns ({str(e).splitlines()[0][:160]})"}
    occ: dict[int, dict] = {}
    home: dict[int, object] = {}
    for sc in scopes:
        for src in sc.sources.values():
            if isinstance(src, exp.Table) and id(src) not in occ:
                fq = ".".join(x.lower() for x in (src.catalog, src.db, src.name))
                occ[id(src)] = {"rel": fq, "pass": {}, "distinct": set(), "used": {}, "rows": None}
                home[id(src)] = sc
    done: set[int] = set()
    been: set[tuple] = set()                                         # (each column of each scope once: CTEs read twice by the next would double the work)

    named: dict[int, dict] = {}                                      # (per scope, once: its columns by name, and which are its own)
    own: dict[int, set[int]] = {}

    def proj(sc, name):
        sel = sc.expression
        if not isinstance(sel, exp.Select):
            return None
        if id(sc) not in named:
            named[id(sc)] = {e.alias_or_name.lower(): e for e in reversed(sel.selects)}
        return named[id(sc)].get(name.lower())

    def mine_of(sc):
        if id(sc) not in own:
            own[id(sc)] = {id(c) for c in sc.columns}
        return own[id(sc)]

    def branches(sc):
        return [x for x in scopes if x.parent is sc and x.is_set_operation]

    def resolve(sc, col, out, distinct, where):
        src, up = sc.sources.get(col.table), sc.parent
        while src is None and up is not None:                       # (a correlated sub-query: the outer query's)
            src, up = up.sources.get(col.table), up.parent
        if isinstance(src, exp.Table):
            o, c = occ[id(src)], col.name.lower()
            if out is not None:
                o["pass"].setdefault(c, [])
                if out not in o["pass"][c]:
                    o["pass"][c].append(out)
                if distinct:
                    o["distinct"].add(c)
            else:
                o["used"].setdefault(c, where)
        elif src is not None and hasattr(src, "expression"):
            down(src, col.name, out, distinct, where)
        else:                                                        # (not known: as if every relation's column of that name were used)
            for o in occ.values():
                o["used"].setdefault(col.name.lower(), where)

    def through_union(sc):
        if (id(sc),) in been:
            return
        been.add((id(sc),))
        for b in branches(sc):
            if isinstance(b.expression, exp.Select):
                for c in b.columns:
                    done.add(id(c))
                    resolve(b, c, None, False, "in a UNION")
            else:
                through_union(b)

    def down(sc, name, out, distinct, where):
        if not isinstance(sc.expression, exp.Select):                # (a UNION: everything that goes in counts as computed with)
            through_union(sc)
            return
        e = proj(sc, name)
        if e is None:
            return
        if (k := (id(sc), name.lower(), out, distinct)) in been:
            return
        been.add(k)
        x = e.unalias()
        d = distinct or bool(sc.expression.args.get("distinct"))
        mine = mine_of(sc)
        if out is not None and isinstance(x, exp.Column) and id(x) in mine:
            done.add(id(x))
            resolve(sc, x, out, d, where)
            return
        for c in x.find_all(exp.Column):
            if id(c) in mine:
                done.add(id(c))
                resolve(sc, c, None, d, where or _clause(c, sc.expression))

    for name in outputs:
        down(root, name, name, False, "")
    for sc in scopes:
        sel = sc.expression
        skip: set[int] = set()
        shown = {id(y) for e in sel.selects for y in e.find_all(exp.Column)} if isinstance(sel, exp.Select) and sel.args.get("distinct") else set()
        if isinstance(sel, exp.Select) and (sc.is_root or sc.is_derived_table or sc.is_cte or sc.is_set_operation) and not sel.args.get("distinct"):
            skip = {id(c) for e in sel.selects for c in e.find_all(exp.Column)}       # (they count where they're read from above)
        for c in sc.columns:
            if id(c) in done or id(c) in skip:
                continue
            resolve(sc, c, None, False, "in DISTINCT" if id(c) in shown else _clause(c, sel) if isinstance(sel, exp.Select) else "in a UNION")

    users: dict[int, list] = {}
    for sc in scopes:
        for src in sc.sources.values():
            if not isinstance(src, exp.Table) and hasattr(src, "expression"):
                users.setdefault(id(src), []).append(sc)

    def own_reason(sc) -> str | None:
        sel = sc.expression
        if not isinstance(sel, exp.Select):
            return "puts it through a UNION, INTERSECT or EXCEPT"
        if sel.args.get("limit") or sel.args.get("offset") or sel.args.get("fetch"):
            return "limits it (LIMIT, OFFSET or FETCH)"
        nodes = list(_own_nodes(sel))
        if any(isinstance(n, exp.Window) for n in nodes):
            return "puts it through a window function"
        if any(isinstance(n, exp.TableSample) for n in nodes):
            return "samples it (TABLESAMPLE)"
        g = sel.args.get("group")
        if g is not None and any(g.args.get(k) for k in ("grouping_sets", "cube", "rollup")):
            return "groups it with GROUPING SETS, CUBE or ROLLUP"
        if g is None and any(isinstance(n, exp.AggFunc) for n in nodes):
            return "aggregates all of its rows"
        return None

    def path_reason(sc, seen) -> str | None:
        if id(sc) in seen:
            return None
        seen.add(id(sc))
        if (r := own_reason(sc)):
            return r
        if sc.is_root:
            return None
        if sc.is_subquery:
            return "reads it in a sub-query (IN, EXISTS or a value)"
        if sc.is_set_operation:
            return "puts it through a UNION, INTERSECT or EXCEPT"
        if sc.is_udtf:
            return "reads it through a table function"
        for u in users.get(id(sc), []):
            if (r := path_reason(u, seen)):
                return r
        return None

    for k, o in occ.items():
        o["rows"] = path_reason(home[k], set())
    return {"occ": [{**o, "distinct": sorted(o["distinct"])} for o in occ.values()], "unknown": None}


# ── restating rules on the view ─────────────────────────────────────────────────────────────────────────────────────
def _filter_tree(f: str):
    """(the filter parsed, with {{ email }} and {{ username }} as stand-in strings), or None."""
    import sqlglot
    text = PLACE.sub(lambda m: f"'__poldrix_{m[1]}__'", f or "")
    try:
        return text, sqlglot.parse_one(text, read="trino")
    except (sqlglot.errors.SqlglotError, RecursionError):  # (too deep to read: it can't be told)
        return text, None


def filter_columns(f: str) -> set[str] | None:
    """The columns a row filter names outside sub-queries (lower case); None: it doesn't parse."""
    from sqlglot import exp
    _, tree = _filter_tree(f)
    if tree is None:
        return None
    return {c.name.lower() for c in tree.find_all(exp.Column) if c.find_ancestor(exp.Select) is None}


def has_subquery(f: str) -> bool:
    from sqlglot import exp
    _, tree = _filter_tree(f)
    return tree is None or tree.find(exp.Select) is not None


def rename(f: str, names: dict[str, str]) -> str:
    """A row filter with its columns (outside sub-queries) named as the view names them."""
    from sqlglot import exp
    text, tree = _filter_tree(f)
    edits = []
    for c in tree.find_all(exp.Column):
        if c.find_ancestor(exp.Select) is not None or c.name.lower() not in names:
            continue
        parts = [x for x in (c.args.get("table"), c.this) if x is not None]
        edits.append((min(x.meta["start"] for x in parts), max(x.meta["end"] for x in parts) + 1, _q(names[c.name.lower()])))
    for start, end, rep in sorted(edits, reverse=True):
        text = text[:start] + rep + text[end:]
    return re.sub(r"'__poldrix_(email|username)__'", lambda m: "{{ " + m[1] + " }}", text)


def groups_of(fq: str, own_catalog: str) -> list[dict]:
    """The rules of what a view reads that hold inside it, as groups (each group's rows OR'ed, the groups AND'ed, as
    tablesecurity.resolve does): the table's own; what another product's view holds (its own, what it restated, and its
    product's rules)."""
    c, s, t = fq.split(".")
    d = _rules_row(c, s, t)
    if not d:
        return []
    out = [{"from": fq, "rows": d.get("rows") or [], "columns": d.get("columns") or []}]
    for part in d.get("restated") or []:
        out.append({"from": part.get("from") or fq, "rows": part.get("rows") or [], "columns": part.get("columns") or []})
    if c != own_catalog and d.get("model"):                         # (another product's own rules: theirs to hold; ours are compiled on)
        m = d["model"]
        out.append({"from": f"{fq} (rules of the data product {m.get('product', '')})", "rows": m.get("rows") or [],
                    "columns": m.get("columns") or [], "model": True, "product": m.get("product") or ""})
    return [g for g in out if g["rows"] or g["columns"]]


def restate(summary: dict, own_catalog: str, out_types: dict[str, str]) -> tuple[list[dict], list[str], list[str]]:
    """(parts to put on the view, problems: rules that can't be restated, notes). A part: {"from", "rows": [{people, filter}], "columns": [{column, mask, except}]}."""
    from . import tablesecurity as ts
    parts, problems, notes = [], [], []
    occs = summary.get("occ") or []
    if summary.get("unknown"):
        rels = {o["rel"] for o in occs} | set(summary.get("rels") or [])
        ruled = [r for r in sorted(rels) if groups_of(r, own_catalog)]
        if ruled:
            problems.append(f"{summary['unknown']}, and {', '.join(ruled[:3])} {'has' if len(ruled) == 1 else 'have'} row or column rules: "
                            "write the view so each column comes from one table as it is, or take the rules off.")
        return [], problems, notes
    for o in occs:
        for g in groups_of(o["rel"], own_catalog):
            part = {"from": g["from"], "rows": [], "columns": []}
            for r in g["rows"]:
                f = r.get("filter") or ""
                if g.get("model") and has_subquery(f):
                    problems.append(f"{o['rel']} is a view of the data product {g.get('product') or '?'}, whose rule "
                                    f"{r.get('rule') or '(unnamed)'!r} ({f[:80]}) reaches it through its model's relationships: that can't "
                                    "hold for each reader of this view (only for this workspace). Ask the owner of "
                                    f"{g.get('product') or 'that product'} to write the rule on a column of that table itself, or don't build on it.")
                    continue
                need = filter_columns(f)
                if need is None:
                    problems.append(f"Studio can't read the row rule on {o['rel']} ({f[:80]}).")
                    continue
                if o["rows"]:
                    problems.append(f"{o['rel']}'s rows are limited by a row rule ({f[:80]}), and the view {o['rows']}: running as its "
                                    "owner it would compute from rows the reader may not see. Make the product hold the rows as they are "
                                    "(an aggregate: a table of its own, made by a pipeline), or take the rule off.")
                    continue
                missing = sorted(c for c in need if c not in o["pass"])
                if missing:
                    problems.append(f"{o['rel']}'s rows are limited by a row rule on {', '.join(missing)} ({f[:80]}), which the product "
                                    "doesn't show as it is: add it to the product's columns (unchanged), so the rule can hold on its view.")
                    continue
                part["rows"].append({"people": r["people"], "filter": rename(f, {c: o["pass"][c][0] for c in need})})
            for m in g["columns"]:
                c = str(m.get("column") or "").lower()
                if c in o["used"]:
                    problems.append(f"{c} of {o['rel']} is masked ({m.get('mask')}), and the view uses it {o['used'][c]}: running as its owner "
                                    "it would compute with the raw values. Show it as it is, or leave it out of the view's SQL.")
                    continue
                if c in o["distinct"]:
                    problems.append(f"{c} of {o['rel']} is masked ({m.get('mask')}), and the view makes its rows DISTINCT on it: drop the "
                                    "DISTINCT, or leave the column out.")
                    continue
                for out in o["pass"].get(c, []):
                    typ = out_types.get(out) or ""
                    if typ and not ts.fits(m.get("mask") or "null", typ):
                        problems.append(f"{out} of the view is {typ}: the mask {m.get('mask')} of {o['rel']}.{c} doesn't fit it.")
                        continue
                    part["columns"].append({"column": out, "mask": m.get("mask") or "null", "except": list(m.get("except") or [])})
            if part["rows"] or part["columns"]:
                parts.append(part)
    return parts, problems, notes


# ── a version's views: planned, made, recorded ──────────────────────────────────────────────────────────────────────
def _key(p: dict, t: dict) -> tuple[str, str, str]:
    return (p["catalog"].lower(), pr.view_schema(p).lower(), str(t.get("view") or "").lower())


def record(catalog: str, schema: str, view: str) -> dict | None:
    r = db.q("select * from product_definer where catalog=? and schema_name=? and view_name=?", catalog.lower(), schema.lower(), view.lower())
    if not r:
        return None
    x = dict(r[0])
    x["lineage"] = json.loads(x["lineage"] or "{}")
    x["types"] = json.loads(x["types"] or "{}")
    return x


def ready(p: dict, v: dict) -> bool:
    """Do all the version's views run as the workspace (with their rules)?"""
    return bool(v.get("tables")) and all((record(*_key(p, t)) or {}).get("state") == DEFINER for t in v["tables"])


def problems(p: dict) -> list[dict]:
    """[{"version", "view", "problem", "state"}] of the product's live versions: views that can't (or can't any more) run as
    the workspace as they should."""
    from . import productlife
    out = []
    for x in productlife.live(p["id"]):
        for t in x.get("tables") or []:
            r = record(*_key(p, t))
            if r and r.get("problem"):
                out.append({"version": x["mm"], "view": f"{r['schema_name']}.{r['view_name']}", "problem": r["problem"], "state": r["state"]})
    return out


def _cols_of(fq: str) -> list:
    from . import datagov, productviews as pv
    c, s, t = fq.split(".")
    return pv.columns(c, s, t) or datagov.known_columns(c, s, t) or _product_view_cols(c, s, t)


def _product_view_cols(c: str, s: str, t: str) -> list:
    m = re.match(r"^(.+)__v(\d+)_(\d+)$", t)
    if not m or not s.startswith("product_"):
        return []
    for q in pr.all_products():
        if q["catalog"].lower() == c and pr.view_schema(q).lower() == s:
            for v in pr.versions(q["id"]):
                if (v["major"], v["minor"]) == (int(m[2]), int(m[3])):
                    x = next((x for x in v["tables"] if str(x.get("view") or "").lower() == t), None)
                    return [list(cc) for cc in x["columns"]] if x else []
    return []


def plan(p: dict, v: dict, t: dict) -> dict:
    """{"sql": the view's query, "rels": what it reads, "lineage", "types": {column: type}, "parts", "notes"}; raises Refused."""
    rels: dict[str, str] = {}
    sql = body(p, t, rels)
    for fq, kind in rels.items():
        if kind == "product":
            c, s, n = fq.split(".")
            r = record(c, s, n)
            if not r or r["state"] != DEFINER:
                raise Refused(f"It reads {fq}, another product's view that doesn't run as its workspace yet: Studio switches that "
                              "product first; try again in a few minutes (its owner sees why, when it can't).")
    cols = {fq: _cols_of(fq) for fq in rels}
    unknown = [fq for fq, cs in cols.items() if not cs]
    if unknown:
        raise Refused(f"Studio doesn't know the columns of {', '.join(unknown[:3])} yet: open it once, then try again.")
    outputs = [c[0] if isinstance(c, (list, tuple)) else c for c in t["columns"]]
    types = {c[0]: c[1] for c in t["columns"] if isinstance(c, (list, tuple)) and len(c) > 1}
    lin = lineage(sql, cols, outputs)
    lin["rels"] = sorted(rels)
    parts, probs, notes = restate(lin, p["catalog"].lower(), types)
    if probs:
        raise Refused(" ".join(dict.fromkeys(probs)))
    return {"sql": sql, "rels": rels, "lineage": lin, "types": types, "parts": parts, "notes": sorted(set(notes))}


async def _run(p: dict, sqls: list[str]):
    """As the workspace's identity: it owns the views (they run as it)."""
    from . import maintenance, pipelines as pl
    if pl.identity(p["project_id"]) is None:
        raise Refused("The workspace has no identity: a product's views run as their workspace's identity, so turn it on first "
                      "(the workspace's settings, or enable_workspace_identity), then publish.")
    tok = maintenance.Token(p["project_id"])
    for s in sqls:
        await maintenance._sql(tok, s, p["catalog"])


async def _wait(catalog: str, schema: str, view: str):
    from . import tablesecurity as ts
    if db.q("select 1 from table_security where catalog=? and schema_name=? and table_name=?", catalog, schema, view):
        await ts._wait_opa(catalog, schema, view)


def _note(key, p: dict, v: dict, state: str, problem: str | None, **kw):
    have = record(*key)
    vals = {"state": state, "problem": problem, "sql": kw.get("sql", (have or {}).get("sql")),
            "lineage": json.dumps(kw["lineage"]) if "lineage" in kw else json.dumps((have or {}).get("lineage") or {}),
            "types": json.dumps(kw["types"]) if "types" in kw else json.dumps((have or {}).get("types") or {})}
    db.x("insert into product_definer (catalog, schema_name, view_name, product_id, major, minor, state, problem, sql, lineage, types, at) "
         "values (?,?,?,?,?,?,?,?,?,?,?,?) on conflict(catalog, schema_name, view_name) do update set "
         "product_id=excluded.product_id, major=excluded.major, minor=excluded.minor, state=excluded.state, problem=excluded.problem, "
         "sql=excluded.sql, lineage=excluded.lineage, types=excluded.types, at=excluded.at",
         *key, p["id"], v["major"], v["minor"], state, problem, vals["sql"], vals["lineage"], vals["types"], time.time())


async def make(p: dict, v: dict, t: dict, pl_: dict | None = None):
    """One view of a version, SECURITY DEFINER as the workspace's identity: its rules first (on its name: they hold for the
    view as it is too), then the view."""
    from . import tablesecurity as ts, services as svc
    key = _key(p, t)
    pl_ = pl_ or plan(p, v, t)
    was = record(*key)
    lin = pl_["lineage"]
    if was and was["state"] == DEFINER:                              # (the view as it is holds both until it's made again)
        lin = {"occ": (was["lineage"].get("occ") or []) + (lin.get("occ") or []), "unknown": was["lineage"].get("unknown") or lin.get("unknown"),
               "rels": sorted(set(was["lineage"].get("rels") or []) | set(lin.get("rels") or []))}
    _note(key, p, v, DEFINER if was and was["state"] == DEFINER else "making", None, sql=(was or {}).get("sql"), lineage=lin, types=pl_["types"])
    if changed := sync_rules():                                      # (the new lineage's rules on the name, before the view runs as its owner)
        await ts.refresh(sorted(changed | {p["project_id"]}))
        svc.write_opa_data()
        await _wait(*key)
    sqls = [f"CREATE SCHEMA IF NOT EXISTS {_q(p['catalog'], pr.view_schema(p))}",
            f"CREATE OR REPLACE VIEW {_q(*key)} SECURITY DEFINER AS {pl_['sql']}"]
    whose, meta = await _existing(p, *key)
    if whose == "other":                                             # (not the identity's: it may not replace it)
        await _take_over(p, key, meta, sqls)
    else:
        try:
            await _run(p, sqls)
        except Refused:
            raise
        except Exception:
            whose, meta = await _existing(p, *key)
            if whose != "other":
                raise
            await _take_over(p, key, meta, sqls)                     # (it turned out to be someone else's)
    _note(key, p, v, DEFINER, None, sql=pl_["sql"], lineage=pl_["lineage"], types=pl_["types"])


async def _existing(p: dict, catalog: str, schema: str, view: str) -> tuple[str, dict | None]:
    """The view as the catalog has it, read as the platform operator: ("absent", None), ("mine", metadata) when it runs as the
    workspace's identity as it is now, ("other", metadata) when it doesn't (made before as SECURITY INVOKER by whoever
    published, replaced by someone, or owned by an identity since made again: the identity may not change its security
    mode, Lakekeeper's change_security_mode on the view), ("unknown", None) when that can't be told."""
    from . import pipelines as pl, productviews as pv, services as svc
    wh = pv._wh(catalog)
    if not wh:
        return "unknown", None
    try:
        got = await svc._rest(await svc._ops(), "GET", pv._path(wh, schema, view))
    except Exception:                                                # noqa: BLE001
        return "unknown", None
    m = (got or {}).get("metadata")
    if not m:
        return "absent", None
    try:
        ident = pl.identity(p["project_id"])
    except Exception:                                                # noqa: BLE001 — (identities not set up)
        ident = None
    if ident is None:
        return "unknown", m
    owner = str((m.get("properties") or {}).get("trino.run-as-owner") or "")
    r = record(catalog, schema, view) or {}
    if owner and (owner.lower() in _names(ident) or (r.get("owner") == owner and r.get("owner_id") == str(ident.get("sa_user_id") or ""))):
        return "mine", m
    return "other", m


def _restore_body(view: str, m: dict) -> dict:
    """An Iceberg REST create-view request giving the view back as it was (its current version, schema and properties)."""
    vid = m.get("current-version-id")
    ver = next((x for x in m.get("versions") or [] if x.get("version-id") == vid), (m.get("versions") or [{}])[-1])
    sch = next((x for x in m.get("schemas") or [] if x.get("schema-id") == ver.get("schema-id")), (m.get("schemas") or [{}])[-1])
    return {"name": view, "schema": sch, "view-version": ver, "properties": dict(m.get("properties") or {}),
            **({"location": m["location"]} if m.get("location") else {})}


async def _take_over(p: dict, key: tuple[str, str, str], meta: dict, sqls: list[str]):
    """A view the identity may not replace made the identity's: dropped as the platform operator, made at once as the
    identity; if that fails, given back as it was (as the operator), so what reads it keeps working, and the failure is
    raised (recorded, listed). Then its grants are given again (a view made anew is a new one to the catalog)."""
    from . import productviews as pv, services as svc
    catalog, schema, view = key
    ops = await svc._ops()
    path = pv._path(pv._wh(catalog), schema, view)
    log.warning("view %s.%s.%s isn't the workspace identity's to replace: dropped and made again as it", *key)
    await svc._rest(ops, "DELETE", path)
    try:
        await _run(p, sqls)
    except Exception as e:
        try:
            await svc._rest(ops, "POST", pv._path(pv._wh(catalog), schema), json=_restore_body(view, meta))
            log.warning("LOUD: making %s.%s.%s as the workspace failed (%s): the view it was is back", catalog, schema, view, e)
        except Exception as e2:                                      # noqa: BLE001
            log.error("LOUD: making %s.%s.%s as the workspace failed (%s), and giving the view back failed too (%s): its readers "
                      "can't read it until it's made again", catalog, schema, view, e, e2)
        await _regrant(catalog, schema, view, ops)
        raise
    await _regrant(catalog, schema, view, ops)


async def _regrant(catalog: str, schema: str, view: str, ops):
    from . import productviews as pv
    if db.q("select 1 from view_shares where catalog=? and schema_name=? and view_name=?", catalog, schema, view) or \
            db.q("select 1 from view_grants where catalog=? and schema_name=? and view_name=?", catalog, schema, view):
        try:
            await pv.sync_view(catalog, schema, view, ops)
        except Exception as e:                                       # noqa: BLE001 — productviews.reconcile tries again
            log.warning("granting %s.%s.%s again: %s", catalog, schema, view, e)


async def make_version(p: dict, v: dict, strict: bool = True) -> list[str]:
    """Every view of a version made to run as the workspace (planned first, all of them: one that can't stops publishing).
    Problems recorded and returned (strict: raised)."""
    from . import productviews as pv
    if any(pv.is_view(p["catalog"], t["schema"], t["table"]) for t in v["tables"]):
        await pv.try_refresh(p["project_id"])
    plans, probs = {}, []
    for t in v["tables"]:
        try:
            plans[t["view"]] = plan(p, v, t)
        except Refused as e:
            probs.append(f"{t['view']}: {e}")
            r = record(*_key(p, t))
            _note(_key(p, t), p, v, (r or {}).get("state") if r and r.get("state") == DEFINER else BLOCKED, str(e))
    if probs and strict:
        raise Refused("Its views can't run as the workspace, which they must for subscribers to read them and nothing underneath: "
                      + " ".join(probs))
    for t in v["tables"]:
        if t["view"] in plans:
            try:
                await make(p, v, t, plans[t["view"]])
            except Exception as e:
                _note(_key(p, t), p, v, (record(*_key(p, t)) or {}).get("state") or BLOCKED, f"making it: {str(e)[:300]}")
                if strict:
                    raise
                probs.append(f"{t['view']}: {e}")
    return probs


async def _owner(catalog: str, schema: str, view: str) -> str | None:
    """Whom the catalog holds the view as running as (Trino keeps a definer view's owner as trino.run-as-owner): "" for
    nobody (it runs as its reader, or is gone), None when that can't be told now."""
    from . import productviews as pv, services as svc
    wh = pv._wh(catalog)
    if not wh:
        return None
    try:
        m = ((await svc._rest(await svc._ops(), "GET", pv._path(wh, schema, view))) or {}).get("metadata")
    except Exception:                                                # noqa: BLE001 — (can't tell now: next round)
        return None
    return str(((m or {}).get("properties") or {}).get("trino.run-as-owner") or "")


def _names(ident: dict) -> set[str]:
    """What the workspace identity is called to the engine (its user: the token's sub; its client)."""
    cid = str(ident.get("client_id") or "").lower()
    return {x for x in (str(ident.get("sa_user_id") or "").lower(), cid, f"service-account-{cid}" if cid else "") if x}


async def _still_definer(p: dict, catalog: str, schema: str, view: str) -> bool | None:
    """Does the catalog still hold the view as running as the workspace's identity as it is now (not someone who replaced
    it, not an identity since made again)? None: can't tell."""
    from . import pipelines as pl
    owner = await _owner(catalog, schema, view)
    if owner is None:
        return None
    if not owner:
        return False
    ident = pl.identity(p["project_id"])
    if ident is None:
        return None                                                  # (no identity to make it as: listed when it's made again)
    if owner.lower() in _names(ident):
        return True
    r = record(catalog, schema, view) or {}
    return bool(r.get("owner") and r.get("owner") == owner and r.get("owner_id") == str(ident.get("sa_user_id") or ""))


async def _accept_owner(p: dict, catalog: str, schema: str, view: str):
    """After making it again: whom it runs as now, remembered with the identity it was made as (so an engine naming the
    identity some other way isn't taken for a stranger every round)."""
    from . import pipelines as pl
    owner, ident = await _owner(catalog, schema, view), pl.identity(p["project_id"])
    if owner and ident:
        if owner.lower() not in _names(ident):
            log.warning("view %s.%s.%s runs as %r, which isn't how Studio names the workspace's identity: taken as it", catalog, schema, view, owner)
        db.x("update product_definer set owner=?, owner_id=? where catalog=? and schema_name=? and view_name=?", owner,
             str(ident.get("sa_user_id") or ""), catalog, schema, view)


async def ensure(p: dict, v: dict, look: bool = False) -> bool:
    """The version's views as they should be now (made, or made again when what they read changed; look: or when the catalog
    holds one that doesn't run as its owner any more, someone replaced it); problems recorded for the owner. True when they
    all run as the workspace."""
    from . import productviews as pv
    if any(pv.is_view(p["catalog"], t["schema"], t["table"]) for t in v["tables"]):
        await pv.try_refresh(p["project_id"])
    for t in v["tables"]:
        key = _key(p, t)
        r = record(*key)
        try:
            pl_ = plan(p, v, t)
        except Refused as e:
            _note(key, p, v, DEFINER if r and r["state"] == DEFINER else BLOCKED,
                  (f"It runs as the workspace as it was made last; what it reads changed and it can't follow: {e}"
                   if r and r["state"] == DEFINER else str(e)))
            continue
        if r and r["state"] == DEFINER and r["sql"] == pl_["sql"] and json.dumps(r["lineage"], sort_keys=True) == json.dumps(pl_["lineage"], sort_keys=True):
            if not look or await _still_definer(p, *key) is not False:
                if (r.get("problem") or "").startswith(("making it", "It runs as the workspace as it was made last")):
                    _note(key, p, v, DEFINER, None)
                continue
            log.warning("view %s.%s.%s doesn't run as the workspace's identity (any more): made again", *key)
        try:
            await make(p, v, t, pl_)
            if look:
                await _accept_owner(p, *key)
        except Exception as e:                                       # noqa: BLE001 — recorded, listed; tried again next round
            _note(key, p, v, (record(*key) or {}).get("state") or BLOCKED, f"making it: {str(e)[:300]}")
    return ready(p, v)


def forget(catalog: str, schema: str, view: str):
    """A version's view dropped: its record and the rules on its name go."""
    import sqlite3
    db.x("delete from product_definer where catalog=? and schema_name=? and view_name=?", catalog.lower(), schema.lower(), view.lower())
    try:
        db.x("delete from table_security where catalog=? and schema_name=? and table_name=?", catalog.lower(), schema.lower(), view.lower())
    except sqlite3.OperationalError:                                 # (row and column security not set up: none)
        pass


def forget_lakehouse(catalog: str):
    db.x("delete from product_definer where catalog=?", catalog.lower())


# ── the rules on the views, kept in step (tablesecurity.refresh) ──────────────────────────────────────────────────────
def _model_parts(p: dict) -> dict[str, dict]:
    """The product's own rules (productrules.py) compiled onto each live version's views: {"lh.product_x.view": part}."""
    from . import productlife, productrules, semantic
    try:
        d = productrules.get(p["id"])
    except Exception:                                                # noqa: BLE001 — (not set up)
        return {}
    if not (d.get("rows") or d.get("columns")) or not p.get("model_id"):
        return {}
    try:
        model = semantic.get(p["project_id"], p["model_id"])["definition"]
    except Exception:                                                # noqa: BLE001 — (its model is gone: its rules can't be told)
        model = None
    out = {}
    for x in productlife.live(p["id"]):
        views = {f"{p['catalog']}.{t['schema']}.{t['table']}".lower(): f"{p['catalog']}.{pr.view_schema(p)}.{t['view']}".lower()
                 for t in x.get("tables") or []}
        if model is None:
            for fq in views.values():
                out[fq] = {"rows": [{"people": ["*"], "filter": "false", "rule": "its model is gone"}], "columns": [], "product": p["name"],
                           "product_id": p["id"], "owner": p.get("owner_name") or ""}
            continue
        m2 = {**model, "tables": [{**t, "table": views[t["table"].lower()]} for t in model.get("tables") or [] if t["table"].lower() in views]}
        keep = {t["name"] for t in m2["tables"]}
        m2["relationships"] = [r for r in model.get("relationships") or [] if r["from"].split(".", 1)[0] in keep and r["to"].split(".", 1)[0] in keep]
        # A version without one of the model's tables: that table's masks don't reach it (it isn't shown); a row rule on it
        # could still limit the version's tables through relationships in the full model, which can't be told here: closed.
        cols = [c for c in d.get("columns") or [] if c.get("on") in keep]
        lost = [x for x in d.get("rows") or [] if x.get("on") not in keep]
        who = {"product": p["name"], "product_id": p["id"], "owner": p.get("owner_name") or ""}
        if lost:
            for fq in views.values():
                out[fq] = {"rows": [{"people": ["*"], "filter": "false",
                                     "rule": f"{lost[0].get('name') or 'a row rule'} is on a table this version doesn't show"}],
                           "columns": [], **who}
            continue
        try:
            c = productrules.compile(p, {**d, "columns": cols}, m2, mine=set(views.values()))
        except Exception as e:                                       # noqa: BLE001 — this version's views only: closed
            log.warning("product rules of %s on version %s's views: %r", p["name"], x.get("version"), e)
            for fq in views.values():
                out[fq] = {"rows": [{"people": ["*"], "filter": "false", "rule": "can't be worked out"}], "columns": [], **who}
            continue
        for fq, part in c["tables"].items():
            out[fq] = {**part, **who}
    return out


def sync_rules() -> set[str]:
    """Every product view that runs as its workspace gets the rules of what it reads (restated) and its product's rules, as
    they are now; one whose rules can't be restated any more is closed (and listed). The workspaces whose rules changed."""
    import sqlite3
    try:
        rows = db.q("select * from product_definer where state in (?, 'making')", DEFINER)
    except sqlite3.OperationalError:
        return set()
    changed: set[str] = set()
    by_product: dict[int, dict] = {}
    shares: dict[str, list] = {}
    for r in rows:
        try:
            p = pr.get(r["product_id"])
        except ApiError:
            continue
        try:
            with sqlguard.account(shares, p["project_id"]):          # (a workspace's rules can't close another's products)
                _sync(r, p, by_product, changed)
        except Exception as e:                                       # noqa: BLE001 — whatever it is: this view is closed, the others go on
            log.warning("the rules of %s.%s.%s: %r", r["catalog"], r["schema_name"], r["view_name"], e)
            try:
                _shut(r, p)
                changed.add(p["project_id"])
            except Exception as e2:                                  # noqa: BLE001 — (the database itself: its rules stay as they were)
                log.warning("closing it: %r", e2)
    return changed


def _shut(r: dict, p: dict) -> None:
    """A view whose rules can't be worked out: no rows for anyone, until the next sync that can. The rules people set on it stay."""
    have = _rules_row(r["catalog"], r["schema_name"], r["view_name"]) or {}
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types, changed_by, changed) values (?,?,?,?,?,?,?,?) "
         "on conflict(catalog, schema_name, table_name) do update set definition=excluded.definition, resolved=''",
         p["project_id"], r["catalog"], r["schema_name"], r["view_name"],
         json.dumps({**have, "rows": have.get("rows") or [], "columns": have.get("columns") or [],
                     "restated": [{"from": "Studio (its rules can't be worked out)",
                                                              "rows": [{"people": ["*"], "filter": "false"}], "columns": []}]}),
         r["types"] or "{}", "studio", time.time())
    db.x("update product_definer set problem=? where catalog=? and schema_name=? and view_name=?",
         "Closed (no rows for anyone the rules limit): Its rules can't be worked out.", r["catalog"], r["schema_name"], r["view_name"])


def _sync(r: dict, p: dict, by_product: dict, changed: set) -> None:
    """sync_rules for one view."""
    if r["product_id"] not in by_product:
        try:
            by_product[r["product_id"]] = _model_parts(p)
        except Exception as e:                                   # noqa: BLE001 — its rules can't be told: closed below
            log.warning("product rules of %s on its views: %r", p["name"], e)
            by_product[r["product_id"]] = {"*": {"rows": [{"people": ["*"], "filter": "false", "rule": "can't be worked out"}], "columns": []}}
    lin = json.loads(r["lineage"] or "{}")
    types = json.loads(r["types"] or "{}")
    fq = f"{r['catalog']}.{r['schema_name']}.{r['view_name']}"
    model = by_product[r["product_id"]].get(fq) or by_product[r["product_id"]].get("*")
    try:
        parts, probs, _ = restate(lin, r["catalog"], types)
    except Exception as e:                                       # noqa: BLE001 — this view is closed; the others go on
        log.warning("the rules of %s can't be restated: %r", fq, e)
        parts, probs = [], ["Its rules can't be worked out."]
    if model:                                                    # (a product rule on a column this version doesn't show: closed)
        for x in model.get("rows") or []:
            need = filter_columns(x.get("filter") or "")
            if need is None or need - {k.lower() for k in types}:
                probs.append(f"The product's rule {x.get('rule')} filters on {', '.join(sorted(need or {'?'}))}, which this version doesn't show.")
    if probs:
        parts = [{"from": "Studio (its rules can't be restated: see the product's page)", "rows": [{"people": ["*"], "filter": "false"}], "columns": []}]
        problem = "Closed (no rows for anyone the rules limit): " + " ".join(dict.fromkeys(probs))
    else:
        problem = None
    cur = r["problem"] or None
    new = problem or (None if (cur or "").startswith("Closed") else cur)
    if new != cur:
        db.x("update product_definer set problem=? where catalog=? and schema_name=? and view_name=?", new, r["catalog"], r["schema_name"], r["view_name"])
    have = _rules_row(r["catalog"], r["schema_name"], r["view_name"])
    d = {"rows": (have or {}).get("rows") or [], "columns": (have or {}).get("columns") or [], "restated": parts}
    if model:
        d["model"] = model
    if not (d["rows"] or d["columns"] or d["restated"] or d.get("model")):
        if have is not None:
            db.x("delete from table_security where catalog=? and schema_name=? and table_name=?", r["catalog"], r["schema_name"], r["view_name"])
            changed.add(p["project_id"])
        return
    if have is not None and json.dumps(have, sort_keys=True) == json.dumps(d, sort_keys=True):
        return
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types, changed_by, changed) values (?,?,?,?,?,?,?,?) "
         "on conflict(catalog, schema_name, table_name) do update set project_id=excluded.project_id, definition=excluded.definition, "
         "types=excluded.types, resolved=''", p["project_id"], r["catalog"], r["schema_name"], r["view_name"], json.dumps(d),
         json.dumps(types), "studio", time.time())
    changed.add(p["project_id"])


def _private_reaching(catalog: str, schema: str, view: str, depth: int = 0, known: dict | None = None) -> dict[str, tuple[str, str]]:
    """{column of the view: (kind, the table it comes from)}: the private columns (privatedata.py) of what the view reads that
    reach its columns, as they are or computed from (an expression), down through other products' views; masks aside."""
    import sqlite3
    from . import privatedata
    r = record(catalog, schema, view)
    if not r:
        return {}
    lin = r.get("lineage") or {}
    known = {} if known is None else known                           # (each relation once per depth)

    def source(rel: str) -> dict[str, tuple[str, str]]:
        if (rel, depth) not in known:
            known[rel, depth] = look(rel)
        return known[rel, depth]

    def look(rel: str) -> dict[str, tuple[str, str]]:
        c, s, t = rel.split(".")
        if depth < 8 and record(c, s, t):                            # (another product's view: what reaches its columns)
            return _private_reaching(c, s, t, depth + 1, known)
        try:
            return {x["column_name"].lower(): (x["kind"], rel) for x in privatedata.columns_of(c, s, t)}
        except sqlite3.OperationalError:                             # (private data not set up: none found)
            return {}
    out: dict[str, tuple[str, str]] = {}
    if lin.get("unknown"):                                           # (can't be followed: every private column counts)
        for rel in lin.get("rels") or []:
            for col, v in source(rel).items():
                out.setdefault(col, v)
        return out
    for o in lin.get("occ") or []:
        for col, v in source(o["rel"]).items():
            for x in o.get("pass", {}).get(col, []):
                out[x.lower()] = v
            if (o.get("used") or {}).get(col) == "in an expression":
                out.setdefault(f"{col} (computed from)", v)
    return out


def private_exposed(catalog: str, schema: str, view: str) -> dict[str, tuple[str, str]]:
    """What of _private_reaching no mask on the view covers (its own, restated, the product's): what a subscriber's people
    can see of private data through it."""
    d = _rules_row(catalog, schema, view) or {}
    masked = {str(m.get("column") or "").lower() for part in [d, *(d.get("restated") or []), d.get("model") or {}]
              for m in part.get("columns") or [] if m.get("mask")}
    return {c: v for c, v in _private_reaching(catalog, schema, view).items() if c not in masked}


def closed_by(catalog: str, schema: str, table: str) -> list[str]:
    """Product views closed because the rules of this table can't be restated on them (said when the rules are saved)."""
    fq = f"{catalog}.{schema}.{table}".lower()
    out = []
    for r in db.q("select * from product_definer where state=? and problem like 'Closed%'", DEFINER):
        if fq in (r["lineage"] or ""):
            out.append(f"{r['catalog']}.{r['schema_name']}.{r['view_name']}")
    return out


# ── subscriptions switched to the producer's views ─────────────────────────────────────────────────────────────────
async def switch(s: dict, p: dict, v: dict, ops=None, user=None) -> bool:
    """An active subscription made before: its views read the producer's views now, it's granted those, and the table shares
    and view grants only subscriptions needed are taken back (a share made for another reason stays). False: the version's
    views don't run as the workspace (the subscription stays as it was)."""
    from . import productsubs as ps, productviews as pv, services as svc
    if not ready(p, v):
        return False
    ops = ops or await svc._ops()
    views = ps.consumer_views(p, s, v)
    await ps.grant(p, s, v, ops, switching=True)               # (what it had, in another form: not a new share)
    await ps._fresh_grants(lambda: ps._run_in(s["to_pid"], s["lakehouse"], [f"CREATE SCHEMA IF NOT EXISTS {_q(s['lakehouse'], pr.view_schema(p))}"]
                                              + [q for _, q in views], user))
    await ps.remember_views(p, s, [n for n, _ in views], ops)
    db.x("update product_subs set runs_as=? where id=?", DEFINER, s["id"])
    await ps.drop_base_shares(s, ops)
    await pv.unshare(s, ops, keep=ps.views_needed(p, v))
    return True


def _order(products: list[dict]) -> list[dict]:
    """Products a product is built on first (their views must run as their workspace before its own can read them)."""
    by_id = {p["id"]: p for p in products}
    ups: dict[int, set[int]] = {}
    for p in products:
        ups[p["id"]] = {u["product_id"] for v in pr.versions(p["id"]) for u in (v.get("upstream") or [])} & set(by_id)
    out, done = [], set()

    def visit(i, path):
        if i in done or i in path:
            return
        for u in sorted(ups.get(i, ())):
            visit(u, path | {i})
        done.add(i)
        out.append(by_id[i])
    for i in sorted(by_id):
        visit(i, set())
    return out


async def reconcile() -> dict:
    """At start and every 10 minutes: every live version's views run as their workspace with their rules (made, or made again
    when what they read changed), and every active subscription on such a version reads them (switched). What can't be done
    is recorded for the product's owner; those subscriptions keep working as before."""
    from . import productlife, productsubs as ps, productviews as pv, services as svc
    out = {"views": 0, "switched": 0, "problems": 0}
    ops = None
    try:                                                             # (the rules on views already made, as they are now: a semantic
        if changed := sync_rules():                                  #  model or a fix changes them without a view being made again,
            from . import tablesecurity as ts                        #  and the private data policy below reads them)
            await ts.refresh(sorted(changed))
    except Exception as e:                                           # noqa: BLE001 — next round
        log.warning("rules of data products' views: %r", e)
    shares: dict[str, list] = {}
    for p in _order(pr.all_products()):
        if not pr.versions(p["id"]):
            continue
        with sqlguard.account(shares, p["project_id"]):
            for x in productlife.live(p["id"]):
                try:
                    v = ps.version_of(p, x["major"], x["minor"])
                    was = ready(p, v)
                    if await ensure(p, v, look=True) and not was:
                        out["views"] += len(v["tables"])
                except Exception as e:                                   # noqa: BLE001 — the others go on
                    log.warning("views of %s %s: %s", p["name"], x["mm"], e)
            for s in ps.of_product(p["id"], ("active",)):
                if s.get("runs_as") == DEFINER:                          # (switched: what Studio knows of its views is noted again
                    names = s.get("views") or []                         #  when lost: a product built on it plans through them)
                    names = json.loads(names) if isinstance(names, str) else names
                    gone = [n.rsplit(".", 1)[-1] for n in names if not pv.is_view(s["lakehouse"], pr.view_schema(p), n.rsplit(".", 1)[-1])]
                    if gone:
                        try:
                            ops = ops or await svc._ops()
                            await ps.remember_views(p, s, gone, ops)
                        except Exception as e:                           # noqa: BLE001 — next round
                            log.warning("noting subscription %s's views again: %r", s["id"], e)
                    continue
                try:
                    v = ps.version_of(p, s["major"], s["minor"])
                    if ready(p, v):
                        ops = ops or await svc._ops()
                        if await switch(s, p, v, ops):
                            out["switched"] += 1
                            log.info("subscription %s to %s switched to its views that run as the workspace", s["id"], p["name"])
                    else:
                        out["problems"] += 1
                        log.warning("LOUD: subscription %s to %s %s still reads the tables underneath (shared whole): its views can't run "
                                    "as the workspace yet: %s", s["id"], p["name"], s["version"], "; ".join(x["problem"] for x in problems(p)) or "not made yet")
                except Exception as e:                                   # noqa: BLE001
                    out["problems"] += 1
                    log.warning("LOUD: switching subscription %s to %s failed, so it still reads the tables underneath (shared whole): %s",
                                s["id"], p["name"], e)
    try:
        ops = ops or await svc._ops()
        out["taken_back"] = await ps.sweep_shares(ops)
    except Exception as e:                                           # noqa: BLE001 — next round
        log.warning("taking back shares no subscription needs: %s", e)
    if out["views"] or out["switched"]:
        from . import tablesecurity as ts
        await ts.refresh()
    return out


async def loop():
    """Once Studio is up (the catalog and the engine answer), then every 10 minutes."""
    import asyncio
    await asyncio.sleep(30)
    while True:
        try:
            r = await reconcile()
            if r["views"] or r["switched"] or r["problems"]:
                print(f"studio: data products' views running as their workspace: {r['views']} made, {r['switched']} subscription(s) "
                      f"switched, {r['problems']} can't be yet (listed for their owners)", flush=True)
        except Exception as e:                                       # noqa: BLE001 — tried again in 10 minutes
            print(f"studio: data products' views as their workspace: {e!r}", flush=True)
        await asyncio.sleep(600)

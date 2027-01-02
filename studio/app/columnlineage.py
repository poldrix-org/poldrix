# SPDX-License-Identifier: AGPL-3.0-only
"""End-to-End Column-Level Lineage & Upstream Schema Blast-Radius Analysis (CORE-05).

Parses SQL ASTs (Materialized Lake Views in Trino/Spark dialects), OpenLineage table writes,
Semantic Model definitions (measures, dimensions, relationships), Published Data Products,
Data Quality Checks, and Data Agents to answer:
  "If I drop, rename, or retype `lakehouse.schema.table.column`, what breaks downstream?"
and
  "Where does `lakehouse.schema.table.column` come from upstream?"

A column a view only filters, joins, groups or sorts by is a dependency too (kind "filter"): without it the whole view
fails. A view whose SQL can't be read counts as a consumer of every table its text names.
"""
from __future__ import annotations

import json
import logging
import re
from collections import deque
from functools import lru_cache

import sqlglot
from sqlglot import exp

from . import db, lakefiles, sqlguard
from .services import ApiError

log = logging.getLogger("studio.columnlineage")
HIDDEN = "(in a workspace you can't open)"

TARGET_RE = re.compile(r"^[A-Za-z_][\w$-]*\.[A-Za-z_][\w$-]*\.[A-Za-z_][\w$-]*(?:\.[A-Za-z_][\w$-]*)?$")


def parse_target(target: str) -> tuple[str, str | None]:
    """Parse 'lakehouse.schema.table.column' or 'lakehouse.schema.table' -> (table_ref, col_or_none)."""
    raw = str(target or "").strip().strip('"').strip("`")
    parts = [p.strip().strip('"').strip("`").lower() for p in raw.split(".") if p.strip()]
    if len(parts) == 3:
        return ".".join(parts), None
    if len(parts) == 4:
        return ".".join(parts[:3]), parts[3]
    raise ApiError("Target must be lakehouse.schema.table or lakehouse.schema.table.column.")


def _qualify_table(tbl: exp.Table, default_catalog: str, default_schema: str) -> str:
    cat = (tbl.catalog or default_catalog or "").lower()
    sch = (tbl.db or default_schema or "dbo").lower()
    name = (tbl.name or "").lower()
    return f"{cat}.{sch}.{name}" if cat else f"{sch}.{name}"


MOST_PAIRS = 200_000                  # (output, source column) pairs of one statement


def _short(e) -> str:
    """An expression's first 160 characters; "" when it can't be written out."""
    try:
        return e.sql(dialect="trino")[:160]
    except (sqlglot.errors.SqlglotError, RecursionError):
        return ""


class _Reader:
    """What one statement's columns are made of, by its scopes (sqlglot's: CTEs, subqueries, unions, correlated ones)."""

    def __init__(self, tree, catalog: str, schema: str):
        from sqlglot.optimizer.scope import traverse_scope
        self.catalog, self.schema, self.tree, self.found = catalog, schema, tree, 0
        self.scopes = traverse_scope(tree)
        self.of: dict[int, object] = {}                    # column node -> its innermost scope
        for sc in self.scopes:
            for c in self.inside(sc):
                self.of.setdefault(id(c), sc)
        self.made: dict[int, dict] = {}

    @staticmethod
    def inside(scope) -> list:
        """The columns a scope names itself (ORDER BY one of its own outputs isn't a table's column)."""
        own = set(scope.expression.named_selects) if isinstance(scope.expression, exp.Query) else set()
        return [c for c in scope.find_all(exp.Column) if not c.is_star and not (not c.table and c.name in own and isinstance(c.find_ancestor(exp.Order, exp.Select), exp.Order))]

    def few(self, pairs: list) -> list:
        """The pairs; TooComplex when all those found are too many to follow (every output made of every column)."""
        self.found += len(pairs)
        if self.found > MOST_PAIRS:
            raise sqlguard.TooComplex
        return pairs

    def source(self, src, name: str) -> list[tuple[str, str]]:
        """The table columns that make column `name` ("*": all) of a scope's source."""
        if isinstance(src, exp.Table):
            return [(_qualify_table(src, self.catalog, self.schema), name)]
        if not isinstance(src.expression, exp.Query):     # (unnest, lateral: whatever it's made of)
            return [x for c in src.expression.find_all(exp.Column) for x in self.column(c, src)]
        out = self.outputs(src)
        if name == "*":
            return [x for v in out.values() for x in v]
        return out.get(name) or [(t, name if c == "*" else c) for t, c in out.get("*", [])]

    def column(self, c, scope=None) -> list[tuple[str, str]]:
        scope, q = self.of.get(id(c)) or scope, c.table
        while scope is not None:
            if q and q in scope.sources:
                return self.source(scope.sources[q], c.name)
            if not q and scope.selected_sources:
                return [x for _, src in scope.selected_sources.values() for x in self.source(src, c.name)]
            scope = scope.parent                           # (a correlated subquery: its outer query's)
        return []

    def outputs(self, scope) -> dict[str, list[tuple[str, str]]]:
        """{output column: the table columns it's made of}, in order; "*" for what a wildcard over a table brings."""
        if id(scope) in self.made:
            return self.made[id(scope)]
        out = self.made[id(scope)] = {}                    # (there already for a recursive CTE that reads itself)
        if scope.set_operation_scopes:                             # (a union's columns go by their place, named by its first part)
            parts = [self.outputs(u) for u in scope.set_operation_scopes]
            for i, name in enumerate(parts[0]):
                out[name] = list(parts[0][name])
                for other in parts[1:]:
                    out[name] += other["*"] if "*" in other else list(other.values())[i] if i < len(other) else []
                out[name] = list(dict.fromkeys(out[name]))
            return out
        for i, e in enumerate(scope.expression.selects):
            inner = e.unalias()
            if inner.is_star:
                srcs = [scope.sources[inner.table]] if isinstance(inner, exp.Column) and inner.table in scope.sources else \
                    [src for _, src in scope.selected_sources.values()]
                for src in srcs:
                    if isinstance(src, exp.Table) or not isinstance(src.expression, exp.Query):
                        out.setdefault("*", []).extend(self.source(src, "*"))
                    else:
                        for k, v in self.outputs(src).items():
                            out.setdefault(k, []).extend(self.few(v))
                continue
            out.setdefault(e.alias_or_name or f"col_{i + 1}", []).extend(x for c in inner.find_all(exp.Column) if not c.is_star for x in self.few(self.column(c)))
            # (each once: a CTE read twice by the next, and so on, would double the list every time)
        for k, v in out.items():
            out[k] = list(dict.fromkeys(v))
        return out

    def needed(self) -> list[tuple[str, str]]:
        """The table columns the statement can't run without, besides what its own columns show: those in WHERE, JOIN, GROUP BY,
        HAVING, ORDER BY, and in subqueries."""
        root, out = self.scopes[-1], []
        in_list = {id(c) for s in self.tree.find_all(exp.Select) for e in s.expressions           # (in the list of the select nearest to it)
                   for c in e.walk(prune=lambda n: isinstance(n, exp.Select)) if isinstance(c, exp.Column)}
        shown = {x for v in self.outputs(root).values() for x in v}
        for sc in self.scopes:
            for c in self.inside(sc):
                if self.of.get(id(c)) is not sc:
                    continue
                out += self.few([x for x in self.column(c) if id(c) not in in_list or x not in shown])
            for j in (sc.expression.args.get("joins") or []) if isinstance(sc.expression, exp.Select) else []:
                for u in j.args.get("using") or []:
                    out += [x for _, src in sc.selected_sources.values() for x in self.source(src, u.name)]
        return list(dict.fromkeys(out))


def _edges(sql: str, target_table: str, default_catalog: str = "", default_schema: str = "dbo", dialect: str = "trino") -> list[dict] | None:
    """A statement's column edges; None when its SQL can't be read."""
    if not sql or not sql.strip():
        return []
    dst = target_table.strip().lower()
    tree = None
    for d in dict.fromkeys(["spark" if str(dialect or "").lower() == "spark" else "trino", "trino"]):
        try:
            tree = sqlglot.parse_one(sql, read=d)
            break
        except Exception:                                 # noqa: BLE001 — the next dialect, or unknown
            continue
    if isinstance(tree, exp.Create):
        tree = tree.expression
    if isinstance(tree, exp.Subquery):
        tree = tree.unnest()
    if not isinstance(tree, exp.Query):
        return None
    for i in tree.find_all(exp.Identifier):
        i.set("this", i.name.lower())                     # (names are found whatever their case, as Trino does)
    try:
        with sqlguard.climbing():
            r = _Reader(tree, (default_catalog or "").lower(), (default_schema or "dbo").lower())
            root = r.scopes[-1]
            outputs, needed = r.outputs(root), r.needed()
    except (sqlglot.errors.SqlglotError, RecursionError) as e:   # (valid for the engine, not understood here)
        log.info("the lineage of %s can't be read: %s", dst, e)
        return None
    first = tree
    while isinstance(first, exp.SetOperation):
        first = first.this.unnest()
    said = {e.alias_or_name or f"col_{i + 1}": e.unalias() for i, e in enumerate(first.selects)}
    out: dict[tuple, dict] = {}
    for col, pairs in outputs.items():
        inner = said.get(col)
        kind, text = ("wildcard", "*") if inner is None or inner.is_star else ("direct" if isinstance(inner, exp.Column) else "derived", _short(inner))
        for t, c in pairs:
            out.setdefault((t, c, col), {"src_table": t, "src_col": c, "dst_table": dst, "dst_col": col,
                                         "kind": kind, "expression": text})
    return [*out.values(), *({"src_table": t, "src_col": c, "dst_table": dst, "dst_col": "*", "kind": "filter", "expression": ""} for t, c in needed)]


def sql_column_edges(sql: str, target_table: str, default_catalog: str = "", default_schema: str = "dbo",
                     dialect: str = "trino") -> list[dict]:
    """Column-to-column edges of a SELECT / WITH / CTAS ([] when it can't be read). Kind "filter": a column the whole result
    needs without showing it there (dst_col "*")."""
    return _edges(sql, target_table, default_catalog, default_schema, dialect) or []


# ── Workspace / Platform Graph Loaders ────────────────────────────────────
def _safe_q(sql: str, *args) -> list[dict]:
    try:
        return db.q(sql, *args)
    except Exception:                                     # noqa: BLE001 — optional tables in minimal unit tests
        return []


class _Later(Exception):
    pass


@lru_cache(maxsize=2000)                                  # (a view's SQL reads the same until it changes; what it gives is only read)
def _edges_once(*a):
    got = _edges(*a)
    if got is None and sqlguard.tired():                  # (not for its own sake: not kept)
        raise _Later
    return got


def _edges_kept(*a):
    try:
        return _edges_once(*a)
    except _Later:
        return None


def _lake_view_edges() -> tuple[list[dict], list[dict]]:
    """(the lake views' column edges, [{view, words}] of the views whose SQL can't be read)."""
    edges, unread = [], []
    for r in _safe_q("select catalog, schema_name, name, select_sql, dialect from lake_views"):
        dst = f"{r['catalog']}.{r['schema_name']}.{r['name']}".lower()
        got = _edges_kept(r.get("select_sql") or "", dst, r["catalog"], r["schema_name"], r.get("dialect") or "trino")
        if got is None:
            unread.append({"view": dst, "words": set(re.findall(r"\w+", (r["select_sql"] or "").lower()))})
        edges += [{**e, "via": f"lake_view:{dst}"} for e in got or []]
    return edges, unread


def beside(catalog: str, schema: str, table: str, column: str) -> list[str]:
    """The other columns of a lake view that hold what one of its columns is worked out from (margin = profit / revenue: profit,
    revenue, cost), as they stand in its expression; [] for a plain column and where the SQL isn't known."""
    column, by = column.lower(), {}
    for r in _safe_q("select select_sql, dialect from lake_views where catalog=? and schema_name=? and name=?", catalog, schema, table):
        for e in _edges_kept(r["select_sql"] or "", f"{catalog}.{schema}.{table}".lower(), catalog, schema, r["dialect"] or "trino") or []:
            by.setdefault(e["dst_col"], []).append(e)
    if not any(e["kind"] == "derived" for e in by.get(column, [])):
        return []
    at = {(e["src_table"], e["src_col"]): i for i, e in enumerate(by[column])}
    found = {c: [at.get((e["src_table"], e["src_col"]), -1) for e in es] for c, es in by.items() if c not in (column, "*")}
    return sorted((c for c, places in found.items() if min(places) >= 0), key=lambda c: (max(found[c]), len(found[c])))


def _openlineage_table_edges() -> list[dict]:
    out: list[dict] = []
    for r in _safe_q("select out_catalog, out_schema, out_table, src_kind, src, via_kind, via from lineage_writes where src_kind='table'"):
        dst = f"{r['out_catalog']}.{r['out_schema']}.{r['out_table']}".lower()
        src = str(r["src"] or "").lower()
        if src and dst and src != dst:
            out.append({"src_table": src, "dst_table": dst, "via": f"{r['via_kind']}:{r['via']}"})
    return out


def _expr_columns(expr_sql: str) -> set[str]:
    cols: set[str] = set()
    if not expr_sql:
        return cols
    try:
        tree = sqlglot.parse_one(expr_sql, read="trino")
        for c in tree.find_all(exp.Column):
            if not isinstance(c.this, exp.Star):
                cols.add((f"{c.table}.{c.name}" if c.table else c.name).lower())
    except Exception:                                     # noqa: BLE001
        for m in re.findall(r"\b[a-zA-Z_]\w*\b", expr_sql):
            cols.add(m.lower())
    return cols


def _semantic_impacts(impacted_cols: dict[str, set[str]], whole_tables: set[str]) -> list[dict]:
    """Find semantic model measures, dimensions, and relationships referencing any impacted table/column."""
    from . import marks
    hits: list[dict] = []
    for r in _safe_q("select id, project_id, name, definition from semantic_models"):
        try:
            defn = json.loads(r["definition"] or "{}")
        except ValueError:
            continue
        aliases: dict[str, str] = {}
        for t in defn.get("tables") or []:
            if isinstance(t, dict) and t.get("name") and t.get("table"):
                aliases[str(t["name"]).lower()] = str(t["table"]).lower()
        if not any(tbl in impacted_cols or tbl in whole_tables for tbl in aliases.values()):
            continue
        try:
            m = marks.get(r["project_id"], f"semantic:{r['id']}")
            certified = bool(m.get("state") == "certified" and not m.get("expired"))
        except Exception:                                 # noqa: BLE001
            certified = False

        def _matches(alias_name: str, col_name: str) -> bool:
            tbl = aliases.get(alias_name.lower())
            if not tbl:
                return False
            if tbl in whole_tables:
                return True
            cols = impacted_cols.get(tbl) or set()
            return "*" in cols or col_name.lower() in cols

        # Measures
        for ms in defn.get("measures") or []:
            if not isinstance(ms, dict):
                continue
            mname = str(ms.get("name") or "")
            mtbl_alias = str(ms.get("table") or "").lower()
            mcol = str(ms.get("column") or "").lower()
            matched_col = None
            if mcol and mtbl_alias and _matches(mtbl_alias, mcol):
                matched_col = f"{aliases[mtbl_alias]}.{mcol}"
            elif ms.get("expression"):
                for ref in _expr_columns(str(ms["expression"])):
                    if "." in ref:
                        a_, c_ = ref.split(".", 1)
                        if _matches(a_, c_):
                            matched_col = f"{aliases[a_]}.{c_}"
                            break
                    elif mtbl_alias and _matches(mtbl_alias, ref):
                        matched_col = f"{aliases[mtbl_alias]}.{ref}"
                        break
            if matched_col:
                hits.append({"model_id": r["id"], "name": r["name"], "project_id": r["project_id"],
                             "certified": certified, "item_kind": "measure", "item_name": mname, "source_column": matched_col})

        # Dimensions
        for dim in defn.get("dimensions") or []:
            if not isinstance(dim, dict):
                continue
            dname = str(dim.get("name") or "")
            dtbl = str(dim.get("table") or "").lower()
            dcol = str(dim.get("column") or "").lower()
            named = [dcol] if dcol else sorted(_expr_columns(str(dim.get("expression") or "")))
            dcol = next((c for c in named if dtbl and _matches(dtbl, c.rpartition(".")[2])), "")
            if dcol:
                hits.append({"model_id": r["id"], "name": r["name"], "project_id": r["project_id"],
                             "certified": certified, "item_kind": "dimension", "item_name": dname,
                             "source_column": f"{aliases[dtbl]}.{dcol}"})

        # Relationships
        for rel in defn.get("relationships") or []:
            if not isinstance(rel, dict):
                continue
            for side in ("from", "to"):
                spec = str(rel.get(side) or "")
                if "." in spec:
                    a_, c_ = spec.split(".", 1)
                    if _matches(a_, c_):
                        hits.append({"model_id": r["id"], "name": r["name"], "project_id": r["project_id"],
                                     "certified": certified, "item_kind": "relationship",
                                     "item_name": f"{rel.get('from')} -> {rel.get('to')}",
                                     "source_column": f"{aliases[a_.lower()]}.{c_.lower()}"})
                        break
    return hits


def _product_impacts(impacted_tables: set[str]) -> list[dict]:
    """Find published Data Products exposing any impacted table."""
    from . import marks
    hits: list[dict] = []
    seen: set[tuple[int, str]] = set()
    for r in _safe_q("select id, project_id, name, slug, catalog, tables, status, owner_name from products where status='published'"):
        try:
            m = marks.get(r["project_id"], f"product:{r['id']}")
            certified = bool(m.get("state") == "certified" and not m.get("expired"))
        except Exception:                                 # noqa: BLE001
            certified = False
        for item in json.loads(r["tables"] or "[]"):
            if not isinstance(item, dict) or not item.get("schema") or not item.get("table"):
                continue
            ref = f"{r['catalog']}.{item['schema']}.{item['table']}".lower()
            if ref in impacted_tables and (r["id"], ref) not in seen:
                seen.add((r["id"], ref))
                hits.append({"product_id": r["id"], "name": r["name"], "project_id": r["project_id"],
                             "table": ref, "status": r["status"], "certified": certified,
                             "owner": r.get("owner_name") or ""})
    return hits


def _quality_impacts(impacted_cols: dict[str, set[str]], whole_tables: set[str]) -> list[dict]:
    """Find data quality checks referencing any impacted table/column."""
    from . import qualityrules as qr
    hits: list[dict] = []
    for r in _safe_q("select c.id, c.kind, c.columns, c.params, c.severity, t.project_id, t.catalog, t.schema_name, t.table_name "
                     "from quality_checks c join quality_tables t on t.id=c.table_id"):
        tbl = f"{r['catalog']}.{r['schema_name']}.{r['table_name']}".lower()
        if tbl not in impacted_cols and tbl not in whole_tables:
            continue
        cols = [str(x).lower() for x in json.loads(r["columns"] or "[]")]
        params = json.loads(r["params"] or "{}")
        target_cols = impacted_cols.get(tbl) or set()
        hit = tbl in whole_tables or "*" in target_cols or any(c in target_cols for c in cols)
        if not hit:
            for expr_key in ("where", "condition", "expression", "sql"):
                if params.get(expr_key) and (_expr_columns(str(params[expr_key])) & target_cols):
                    hit = True
                    break
        if hit:
            check_obj = {"kind": r["kind"], "columns": cols, "params": params, "severity": r["severity"]}
            hits.append({"check_id": r["id"], "project_id": r["project_id"], "table": tbl, "kind": r["kind"],
                         "description": qr.describe(check_obj)})
    return hits


def _agent_impacts(impacted_tables: set[str], impacted_model_ids: set[int]) -> list[dict]:
    """Find Data Agents reading any impacted table or semantic model."""
    hits: list[dict] = []
    for r in _safe_q("select id, project_id, name, tables, model_id, certified_only from agents"):
        atables = [str(t).lower() for t in json.loads(r["tables"] or "[]")]
        matched_tables = [t for t in atables if t in impacted_tables]
        mid = r.get("model_id")
        if matched_tables or (mid and mid in impacted_model_ids):
            hits.append({"agent_id": r["id"], "name": r["name"], "project_id": r["project_id"],
                         "certified_only": bool(r.get("certified_only")),
                         "via": "semantic_model" if (mid and mid in impacted_model_ids and not matched_tables) else ", ".join(matched_tables)})
    return hits


def render_markdown(report: dict) -> str:
    """Render a blast-radius impact report as a clean GitHub PR comment in Markdown."""
    t = report["target"]
    label = f"{t['table']}.{t['column']}" if t["column"] else t["table"]
    badge = {"breaking": "🔴 **BREAKING**", "warning": "🟡 **WARNING**", "none": "🟢 **SAFE**"}.get(report["severity"], report["severity"])
    lines = [f"### Poldrix Schema Impact: `{label}`", "", f"{badge} — {report['summary']}", ""]
    if report["downstream_columns"]:
        lines += ["#### Downstream Columns", "| Target | Hop | Kind | Path |", "|---|---:|---|---|"]
        for d in report["downstream_columns"]:
            lines.append(f"| `{d['table']}.{d['column']}` | {d['hop']} | {d['kind']} | `{' -> '.join(d['path'])}` |")
        lines.append("")
    if report["semantic_models"]:
        lines += ["#### Semantic Models", "| Model | Type | Item | Source Column | Certified |", "|---|---|---|---|---|"]
        for s in report["semantic_models"]:
            lines.append(f"| {s['name']} | {s['item_kind']} | `{s['item_name']}` | `{s['source_column']}` | {'Yes' if s['certified'] else 'No'} |")
        lines.append("")
    if report["data_products"]:
        lines += ["#### Published Data Products (Contract Impact)", "| Product | Table | Certified | Owner |", "|---|---|---|---|"]
        for p in report["data_products"]:
            lines.append(f"| {p['name']} | `{p['table']}` | {'Yes' if p['certified'] else 'No'} | {p['owner'] or '—'} |")
        lines.append("")
    if report["data_agents"]:
        lines += ["#### Data Agents", "| Agent | Certified-Only | Dependency |", "|---|---|---|"]
        for a in report["data_agents"]:
            lines.append(f"| {a['name']} | {'Yes' if a['certified_only'] else 'No'} | `{a['via']}` |")
        lines.append("")
    if report["quality_checks"]:
        lines += ["#### Data Quality Checks", "| Table | Kind | Check |", "|---|---|---|"]
        for q in report["quality_checks"]:
            lines.append(f"| `{q['table']}` | {q['kind']} | {q['description']} |")
        lines.append("")
    if report["downstream_tables_unparsed"]:
        lines += ["#### Table-Level Consumers (OpenLineage / Notebooks / Pipelines)", "| Target Table | Via |", "|---|---|"]
        for u in report["downstream_tables_unparsed"]:
            lines.append(f"| `{u['table']}` | `{u['via']}` |")
        lines.append("")
    return "\n".join(lines).strip() + "\n"


def _seen_by(allowed: set[str] | None, target: str):
    """Whether a person may see a table's name: those of their workspaces, and the one they asked about."""
    known: dict[str, bool] = {}

    def may(table: str) -> bool:
        cat = table.split(".")[0]
        if allowed is None or table == target:
            return True
        if cat not in known:
            known[cat] = lakefiles.project_of(cat) in allowed
        return known[cat]
    return may


def _path(path: list[str], may) -> list[str]:
    return [x if may(".".join(x.split(".")[:3])) else HIDDEN for x in path]


def impact(target: str, *, max_depth: int = 10, allowed_projects: set[str] | None = None) -> dict:
    """End-to-end downstream blast radius of a table or table.column. allowed_projects: the workspaces the person belongs to. How
    bad it is counts every consumer; those elsewhere are only a number ("hidden")."""
    table, col = parse_target(target)
    edges, unread = _lake_view_edges()
    ol_edges = _openlineage_table_edges()

    # Build forward adjacency for column edges
    by_src: dict[str, list[dict]] = {}
    for e in edges:
        by_src.setdefault(e["src_table"], []).append(e)

    # BFS over (table, col) nodes
    impacted_cols: dict[str, set[str]] = {table: {col} if col else {"*"}}
    whole_tables: set[str] = {table} if col is None else set()
    downstream_columns: list[dict] = []
    start_label = f"{table}.{col}" if col else table
    q: deque[tuple[str, str, int, list[str]]] = deque([(table, col or "*", 0, [start_label])])
    visited: set[tuple[str, str]] = {(table, col or "*")}

    while q:
        cur_t, cur_c, depth, path = q.popleft()
        if depth >= max_depth:
            continue
        for e in by_src.get(cur_t) or []:
            matches = (cur_c == "*") or (e["src_col"] == "*") or (e["src_col"] == cur_c)
            if not matches:
                continue
            next_c = cur_c if e["dst_col"] == "*" and cur_c != "*" and e["kind"] != "filter" else e["dst_col"]
            node = (e["dst_table"], next_c)
            if node in visited:
                continue
            visited.add(node)
            impacted_cols.setdefault(e["dst_table"], set()).add(next_c)
            if next_c == "*":
                whole_tables.add(e["dst_table"])
            next_path = [*path, f"{e['dst_table']}.{next_c}" if next_c != "*" else e["dst_table"]]
            downstream_columns.append({
                "table": e["dst_table"], "column": next_c, "hop": depth + 1,
                "kind": e["kind"], "via": e["via"], "path": next_path,
            })
            q.append((e["dst_table"], next_c, depth + 1, next_path))

    # Table-level OpenLineage consumers (notebooks/pipelines without parsed SQL)
    parsed_dsts = {d["table"] for d in downstream_columns}
    ol_by_src: dict[str, list[dict]] = {}
    for e in ol_edges:
        ol_by_src.setdefault(e["src_table"], []).append(e)
    downstream_unparsed: list[dict] = []
    seen_ol: set[str] = set(impacted_cols) | whole_tables
    reached: set[str] = set()                              # written from an affected table: which columns isn't known, so all of it
    tq: deque[tuple[str, int]] = deque((t, 0) for t in list(seen_ol))
    while tq:
        ct, d = tq.popleft()
        if d >= max_depth:
            continue
        word = ct.rsplit(".", 1)[-1]
        for e in [*(ol_by_src.get(ct) or []), *({"dst_table": u["view"], "via": "lake view (its SQL couldn't be read)"} for u in unread if word in u["words"])]:
            dt = e["dst_table"]
            if dt not in seen_ol:
                seen_ol.add(dt)
                whole_tables.add(dt)
                reached.add(dt)
                if dt not in parsed_dsts:
                    downstream_unparsed.append({"table": dt, "via": e["via"], "hop": d + 1})
                tq.append((dt, d + 1))
        for e in (by_src.get(ct) or []) if ct in reached else []:       # (the lake views that read such a table)
            dt = e["dst_table"]
            if dt not in reached and dt != table:
                reached.add(dt)
                seen_ol.add(dt)
                whole_tables.add(dt)
                if dt not in parsed_dsts:
                    downstream_unparsed.append({"table": dt, "via": e["via"], "hop": d + 1})
                tq.append((dt, d + 1))

    all_impacted_tables = set(impacted_cols) | whole_tables
    sem_hits = _semantic_impacts(impacted_cols, whole_tables)
    prod_hits = _product_impacts(all_impacted_tables)
    qual_hits = _quality_impacts(impacted_cols, whole_tables)
    agent_hits = _agent_impacts(all_impacted_tables, {s["model_id"] for s in sem_hits})

    if prod_hits or any(s["certified"] for s in sem_hits) or agent_hits:
        severity = "breaking"
    elif downstream_columns or downstream_unparsed or sem_hits or qual_hits:
        severity = "warning"
    else:
        severity = "none"

    counts = []
    if downstream_columns:
        counts.append(f"{len(downstream_columns)} downstream column{'s' if len(downstream_columns) != 1 else ''}")
    if sem_hits:
        counts.append(f"{len(sem_hits)} semantic model item{'s' if len(sem_hits) != 1 else ''}")
    if prod_hits:
        counts.append(f"{len(prod_hits)} published data product{'s' if len(prod_hits) != 1 else ''}")
    if agent_hits:
        counts.append(f"{len(agent_hits)} data agent{'s' if len(agent_hits) != 1 else ''}")
    if qual_hits:
        counts.append(f"{len(qual_hits)} quality check{'s' if len(qual_hits) != 1 else ''}")
    if downstream_unparsed:
        counts.append(f"{len(downstream_unparsed)} table-level consumer{'s' if len(downstream_unparsed) != 1 else ''}")

    hidden = 0
    if allowed_projects is not None:
        may = _seen_by(allowed_projects, table)
        every = [downstream_columns, downstream_unparsed, sem_hits, prod_hits, qual_hits, agent_hits]
        mine = [[{**d, "path": _path(d["path"], may)} for d in downstream_columns if may(d["table"])], [d for d in downstream_unparsed if may(d["table"])],
                *([h for h in hits if h["project_id"] in allowed_projects] for hits in every[2:])]
        hidden = sum(map(len, every)) - sum(map(len, mine))
        downstream_columns, downstream_unparsed, sem_hits, prod_hits, qual_hits, agent_hits = mine

    lbl = f"{table}.{col}" if col else table
    summary = (f"{severity.upper()}: {', '.join(counts)} depend on {lbl}." + (f" {hidden} of them {'is' if hidden == 1 else 'are'} in workspaces you can't open." if hidden else "") if counts
               else f"No downstream consumers found for {lbl}.")

    rep = {
        "target": {"table": table, "column": col},
        "severity": severity,
        "summary": summary,
        "downstream_columns": downstream_columns,
        "downstream_tables_unparsed": downstream_unparsed,
        "semantic_models": sem_hits,
        "data_products": prod_hits,
        "quality_checks": qual_hits,
        "data_agents": agent_hits,
        "hidden": hidden,
    }
    rep["markdown"] = render_markdown(rep)
    return rep


def lineage_of(target: str, *, max_depth: int = 10, allowed_projects: set[str] | None = None, needs: bool = True) -> dict:
    """Return both upstream origins and downstream impact for a table or table.column. needs=False: upstream only what it's made
    of, not the columns its rows are filtered, joined or sorted by."""
    table, col = parse_target(target)
    edges, unread = _lake_view_edges()
    by_dst: dict[str, list[dict]] = {}
    for e in edges:
        by_dst.setdefault(e["dst_table"], []).append(e)

    upstream: list[dict] = []
    start_label = f"{table}.{col}" if col else table
    q: deque[tuple[str, str, int, list[str]]] = deque([(table, col or "*", 0, [start_label])])
    visited: set[tuple[str, str]] = {(table, col or "*")}
    while q:
        cur_t, cur_c, depth, path = q.popleft()
        if depth >= max_depth:
            continue
        for e in by_dst.get(cur_t) or []:
            if not needs and e["kind"] == "filter":
                continue
            matches = (cur_c == "*") or (e["dst_col"] == "*") or (e["dst_col"] == cur_c)
            if not matches:
                continue
            prev_c = cur_c if e["src_col"] == "*" and cur_c != "*" and e["kind"] != "filter" else e["src_col"]
            node = (e["src_table"], prev_c)
            if node in visited:
                continue
            visited.add(node)
            prev_path = [f"{e['src_table']}.{prev_c}" if prev_c != "*" else e["src_table"], *path]
            upstream.append({
                "table": e["src_table"], "column": prev_c, "hop": depth + 1,
                "kind": e["kind"], "via": e["via"], "expression": e.get("expression") or "", "path": prev_path, "of": cur_t,
            })
            q.append((e["src_table"], prev_c, depth + 1, prev_path))

    may = _seen_by(allowed_projects, table)
    seen = [{**u, "path": _path(u["path"], may), **({} if may(u["of"]) else {"via": HIDDEN, "expression": ""})} for u in upstream if may(u["table"])]
    for u in seen:
        del u["of"]
    down = impact(target, max_depth=max_depth, allowed_projects=allowed_projects)
    return {"target": down["target"], "upstream_columns": seen, "upstream_hidden": len(upstream) - len(seen),
            "upstream_unknown": any(u["view"] in {table, *(x["table"] for x in upstream)} for u in unread), "downstream": down}

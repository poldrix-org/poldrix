# SPDX-License-Identifier: AGPL-3.0-only
"""End-to-End Column-Level Lineage & Upstream Schema Blast-Radius Analysis (CORE-05).

Parses SQL ASTs (Materialized Lake Views in Trino/Spark dialects), OpenLineage table writes,
Semantic Model definitions (measures, dimensions, relationships), Published Data Products,
Data Quality Checks, and Data Agents to answer:
  "If I drop, rename, or retype `lakehouse.schema.table.column`, what breaks downstream?"
and
  "Where does `lakehouse.schema.table.column` come from upstream?"
"""
from __future__ import annotations

import json
import re
from collections import deque

import sqlglot
from sqlglot import exp

from . import db
from .services import ApiError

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


def _extract_select_edges(select: exp.Select, dst_table: str, default_catalog: str, default_schema: str,
                          cte_maps: dict[str, dict[str, list[tuple[str, str]]]]) -> list[dict]:
    """Map each output column of a SELECT to its source (table, column) pairs, resolving aliases & CTEs."""
    alias_to_source: dict[str, tuple[str, str]] = {}      # alias -> ("table"|"cte", name)
    ordered_sources: list[tuple[str, str]] = []

    def _register(node):
        if isinstance(node, exp.Table):
            raw_name = (node.name or "").lower()
            alias = (node.alias or raw_name).lower()
            if not node.db and not node.catalog and raw_name in cte_maps:
                src = ("cte", raw_name)
            else:
                src = ("table", _qualify_table(node, default_catalog, default_schema))
            alias_to_source[alias] = src
            if src not in ordered_sources:
                ordered_sources.append(src)
        elif isinstance(node, exp.Subquery) and node.alias:
            sub = node.this
            if isinstance(sub, exp.Select):
                sub_edges = _extract_select_edges(sub, "__sub__", default_catalog, default_schema, cte_maps)
                sub_map: dict[str, list[tuple[str, str]]] = {}
                for e in sub_edges:
                    sub_map.setdefault(e["dst_col"], []).append((e["src_table"], e["src_col"]))
                sub_key = f"__sub_{node.alias.lower()}"
                cte_maps[sub_key] = sub_map
                src = ("cte", sub_key)
                alias_to_source[node.alias.lower()] = src
                ordered_sources.append(src)

    frm = select.args.get("from_")
    if frm is not None:
        _register(frm.this)
    for j in select.args.get("joins") or []:
        _register(j.this)

    def _resolve_col(table_qualifier: str, col_name: str) -> list[tuple[str, str]]:
        cname = col_name.lower()
        q = table_qualifier.lower()
        targets: list[tuple[str, str]] = []
        if q and q in alias_to_source:
            targets = [alias_to_source[q]]
        elif len(ordered_sources) == 1:
            targets = [ordered_sources[0]]
        else:
            targets = list(ordered_sources)
        resolved: list[tuple[str, str]] = []
        for kind, ref in targets:
            if kind == "cte":
                cmap = cte_maps.get(ref) or {}
                if cname in cmap:
                    resolved.extend(cmap[cname])
                elif "*" in cmap:
                    resolved.extend((t, cname if c == "*" else c) for t, c in cmap["*"])
            else:
                resolved.append((ref, cname))
        return resolved

    edges: list[dict] = []
    seen: set[tuple[str, str, str, str]] = set()
    for idx, proj in enumerate(select.expressions):
        # Wildcard SELECT * or SELECT t.*
        if isinstance(proj, exp.Star):
            for kind, ref in ordered_sources:
                if kind == "cte":
                    for dst_c, pairs in (cte_maps.get(ref) or {}).items():
                        for st, sc in pairs:
                            key = (st, sc, dst_table, dst_c)
                            if key not in seen:
                                seen.add(key)
                                edges.append({"src_table": st, "src_col": sc, "dst_table": dst_table, "dst_col": dst_c,
                                              "kind": "wildcard", "expression": "*"})
                else:
                    key = (ref, "*", dst_table, "*")
                    if key not in seen:
                        seen.add(key)
                        edges.append({"src_table": ref, "src_col": "*", "dst_table": dst_table, "dst_col": "*",
                                      "kind": "wildcard", "expression": "*"})
            continue
        if isinstance(proj, exp.Column) and isinstance(proj.this, exp.Star):
            q = (proj.table or "").lower()
            src = alias_to_source.get(q)
            if src:
                kind, ref = src
                if kind == "cte":
                    for dst_c, pairs in (cte_maps.get(ref) or {}).items():
                        for st, sc in pairs:
                            key = (st, sc, dst_table, dst_c)
                            if key not in seen:
                                seen.add(key)
                                edges.append({"src_table": st, "src_col": sc, "dst_table": dst_table, "dst_col": dst_c,
                                              "kind": "wildcard", "expression": f"{q}.*"})
                else:
                    key = (ref, "*", dst_table, "*")
                    if key not in seen:
                        seen.add(key)
                        edges.append({"src_table": ref, "src_col": "*", "dst_table": dst_table, "dst_col": "*",
                                      "kind": "wildcard", "expression": f"{q}.*"})
            continue

        if isinstance(proj, exp.Alias):
            dst_col = proj.alias.lower()
            inner = proj.this
        elif isinstance(proj, exp.Column):
            dst_col = proj.name.lower()
            inner = proj
        else:
            dst_col = f"col_{idx + 1}"
            inner = proj

        is_direct = isinstance(inner, exp.Column)
        expr_sql = inner.sql(dialect="trino")[:160]
        cols = list(inner.find_all(exp.Column))
        for c in cols:
            if isinstance(c.this, exp.Star):
                continue
            for st, sc in _resolve_col(c.table or "", c.name):
                key = (st, sc, dst_table, dst_col)
                if key not in seen:
                    seen.add(key)
                    edges.append({
                        "src_table": st, "src_col": sc, "dst_table": dst_table, "dst_col": dst_col,
                        "kind": "direct" if is_direct else "derived", "expression": expr_sql,
                    })
    return edges


def sql_column_edges(sql: str, target_table: str, default_catalog: str = "", default_schema: str = "dbo",
                     dialect: str = "trino") -> list[dict]:
    """Parse a SQL SELECT / WITH / CTAS statement and extract column-to-column lineage edges."""
    if not sql or not sql.strip():
        return []
    dst = target_table.strip().lower()
    read_dialect = "spark" if str(dialect or "").lower() == "spark" else "trino"
    try:
        tree = sqlglot.parse_one(sql, read=read_dialect)
    except Exception:                                     # noqa: BLE001 — fallback to trino or empty
        try:
            tree = sqlglot.parse_one(sql, read="trino")
        except Exception:                                 # noqa: BLE001
            return []
    if isinstance(tree, exp.Create) and tree.expression is not None:
        tree = tree.expression

    cte_maps: dict[str, dict[str, list[tuple[str, str]]]] = {}
    with_ = tree.args.get("with_")
    if with_ is not None:
        for cte in with_.expressions:
            cname = (cte.alias or "").lower()
            if not cname:
                continue
            cbody = cte.this
            if isinstance(cbody, exp.Select):
                cedges = _extract_select_edges(cbody, f"__cte_{cname}", default_catalog, default_schema, cte_maps)
                cmap: dict[str, list[tuple[str, str]]] = {}
                for e in cedges:
                    cmap.setdefault(e["dst_col"], []).append((e["src_table"], e["src_col"]))
                cte_maps[cname] = cmap

    selects = []
    if isinstance(tree, exp.Union):
        selects = [s for s in tree.find_all(exp.Select) if s.parent is tree or isinstance(s.parent, exp.Union)]
    elif isinstance(tree, exp.Select):
        selects = [tree]
    edges: list[dict] = []
    seen: set[tuple[str, str, str, str]] = set()
    for sel in selects:
        for e in _extract_select_edges(sel, dst, default_catalog, default_schema, cte_maps):
            key = (e["src_table"], e["src_col"], e["dst_table"], e["dst_col"])
            if key not in seen:
                seen.add(key)
                edges.append(e)
    return edges


# ── Workspace / Platform Graph Loaders ────────────────────────────────────
def _safe_q(sql: str, *args) -> list[dict]:
    try:
        return db.q(sql, *args)
    except Exception:                                     # noqa: BLE001 — optional tables in minimal unit tests
        return []


def _lake_view_edges() -> list[dict]:
    edges: list[dict] = []
    for r in _safe_q("select catalog, schema_name, name, select_sql, dialect from lake_views"):
        dst = f"{r['catalog']}.{r['schema_name']}.{r['name']}".lower()
        for e in sql_column_edges(r.get("select_sql") or "", dst, r["catalog"], r["schema_name"], r.get("dialect") or "trino"):
            edges.append({**e, "via": f"lake_view:{dst}"})
    return edges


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
            if dtbl and dcol and _matches(dtbl, dcol):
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


def impact(target: str, *, max_depth: int = 10, allowed_projects: set[str] | None = None) -> dict:
    """Compute end-to-end downstream blast radius for a table or table.column."""
    table, col = parse_target(target)
    edges = _lake_view_edges()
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
            next_c = cur_c if e["dst_col"] == "*" and cur_c != "*" else e["dst_col"]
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
    tq: deque[tuple[str, int]] = deque((t, 0) for t in list(seen_ol))
    while tq:
        ct, d = tq.popleft()
        if d >= max_depth:
            continue
        for e in ol_by_src.get(ct) or []:
            dt = e["dst_table"]
            if dt not in seen_ol:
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

    if allowed_projects is not None:
        sem_hits = [s for s in sem_hits if s["project_id"] in allowed_projects]
        prod_hits = [p for p in prod_hits if p["project_id"] in allowed_projects]
        qual_hits = [qc for qc in qual_hits if qc["project_id"] in allowed_projects]
        agent_hits = [a for a in agent_hits if a["project_id"] in allowed_projects]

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

    lbl = f"{table}.{col}" if col else table
    summary = (f"{severity.upper()}: {', '.join(counts)} depend on {lbl}." if counts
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
    }
    rep["markdown"] = render_markdown(rep)
    return rep


def lineage_of(target: str, *, max_depth: int = 10, allowed_projects: set[str] | None = None) -> dict:
    """Return both upstream origins and downstream impact for a table or table.column."""
    table, col = parse_target(target)
    edges = _lake_view_edges()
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
            matches = (cur_c == "*") or (e["dst_col"] == "*") or (e["dst_col"] == cur_c)
            if not matches:
                continue
            prev_c = cur_c if e["src_col"] == "*" and cur_c != "*" else e["src_col"]
            node = (e["src_table"], prev_c)
            if node in visited:
                continue
            visited.add(node)
            prev_path = [f"{e['src_table']}.{prev_c}" if prev_c != "*" else e["src_table"], *path]
            upstream.append({
                "table": e["src_table"], "column": prev_c, "hop": depth + 1,
                "kind": e["kind"], "via": e["via"], "expression": e.get("expression") or "", "path": prev_path,
            })
            q.append((e["src_table"], prev_c, depth + 1, prev_path))

    down = impact(target, max_depth=max_depth, allowed_projects=allowed_projects)
    return {"target": down["target"], "upstream_columns": upstream, "downstream": down}

"""Moving a subscriber to another version of a data product, and what it built on the old one (docs/data-products.md).

A major version says how to move to it (its "changes", stated by the owner): for each table or column the previous
version had and this one doesn't, renamed to (a new name), made from (an expression over this version's columns, like
an address put together from its new parts), or removed (with a note saying what to use instead).

The subscriber's items that name the old version's views (saved queries, notebooks, pipelines, lake views, semantic
models, data agents, reports, apps; table shortcuts reading them, and the lakehouse's own views over them) are
rewritten to the new views:
- a renamed column keeps its old name where it's an output (`phone_number AS phone`), so what reads the result
  (a chart, a dataframe) doesn't notice;
- a column made from an expression becomes that expression (also kept under its old name);
- `SELECT *` over a changed view reads it through a small subquery that gives the old names;
- a removed column still used stops that item: it's listed with the owner's note, for its people to change by hand.
Edits are made in place in the text, so formatting and comments stay as they were.
"""
import asyncio
import io
import json
import re
import time
import tokenize

import sqlglot
from sqlglot import exp
from sqlglot.optimizer.scope import traverse_scope

from . import limits, sqlguard


# ── what changed between two versions ──────────────────────────────────────────────────────────────────────────────
# changes: {"tables": {old_table: {"to": new_table} | {"gone": note}},
#           "columns": {old_table: {old_column: {"to": new} | {"expr": sql} | {"gone": note}}}}


def compose(first: dict, then: dict) -> dict:
    """Changes from A to C, given A→B and B→C (a move across several majors)."""
    first, then = first or {}, then or {}
    tables, columns = {}, {}
    t1, t2 = first.get("tables") or {}, then.get("tables") or {}
    c1, c2 = first.get("columns") or {}, then.get("columns") or {}
    for old in set(t1) | set(c1) | {t for t in set(t2) | set(c2) if t not in {x.get("to") for x in t1.values()}}:
        ch = t1.get(old)
        if ch and "gone" in ch:
            tables[old] = ch
            continue
        mid = ch["to"] if ch else old                                # (its name in B)
        ch2 = t2.get(mid)
        if ch2 and "gone" in ch2:
            tables[old] = ch2
            continue
        end = ch2["to"] if ch2 else mid
        if end != old:
            tables[old] = {"to": end}
        a, b = c1.get(old) or {}, c2.get(mid) or {}
        cols = {}
        for col, x in a.items():
            if "gone" in x:
                cols[col] = x
            elif "to" in x:
                cols[col] = b.get(x["to"], {"to": x["to"]})
            else:
                e, gone = _apply_to_expr(x["expr"], b)
                cols[col] = {"gone": gone} if gone else {"expr": e}
        for col, x in b.items():
            if col not in cols and col not in {y.get("to") for y in a.values()}:
                cols[col] = x
        cols = {k: v for k, v in cols.items() if v != {"to": k}}
        if cols:
            columns[old] = cols
    return {"tables": tables, "columns": columns}


def _apply_to_expr(sql: str, changes: dict) -> tuple[str, str]:
    """An expression over B's columns, made one over C's: (expression, "" or why it can't be)."""
    if not changes:
        return sql, ""
    e = sqlglot.parse_one(sql, read="trino")
    for c in list(e.find_all(exp.Column)):
        x = changes.get(c.name)
        if not x:
            continue
        if "gone" in x:
            return sql, f"made from {c.name}, which is gone: {x['gone']}"
        c.replace(exp.column(x["to"]) if "to" in x else exp.paren(sqlglot.parse_one(x["expr"], read="trino")))
    return e.sql(dialect="trino"), ""


# ── SQL ────────────────────────────────────────────────────────────────────────────────────────────────────────────
class Moves:
    """Which views move where: {(catalog, schema, old_view) lowercased: {"view": new view or None (gone), "gone": note,
    "columns": [old columns in order], "changes": {old column: change}}}, plus the default catalog and schema an
    unqualified name resolves in."""

    def __init__(self, views: dict, catalog: str = "", schema: str = ""):
        self.views = {tuple(x.lower() for x in k): v for k, v in views.items()}
        self.catalog, self.schema = (catalog or "").lower(), (schema or "").lower()
        self.names = sorted({k[2] for k in self.views}, key=len, reverse=True)

    def of(self, t: exp.Table) -> tuple | None:
        k = ((t.catalog or self.catalog).lower(), (t.db or self.schema).lower(), t.name.lower())
        return k if k in self.views else None

    def mentioned(self, text: str) -> bool:
        low = (text or "").lower()
        return any(n in low for n in self.names)


def _span(node) -> tuple[int, int] | None:
    m = getattr(node, "meta", None) or {}
    return (m["start"], m["end"] + 1) if "start" in m and "end" in m else None


_DIALECT = {"d": "trino"}


def _ident(name: str, like: exp.Identifier | None = None) -> str:
    plain = re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) is not None
    if plain and not (like is not None and like.quoted):
        return name
    return "`" + name.replace("`", "``") + "`" if _DIALECT["d"] == "spark" else '"' + name.replace('"', '""') + '"'


def _expr_sql(sql: str, qualifier: str) -> str:
    e = sqlglot.parse_one(sql, read="trino")
    if qualifier:
        for c in e.find_all(exp.Column):
            if not c.table:
                c.set("table", exp.to_identifier(qualifier))
    return e.sql(dialect=_DIALECT["d"])


def rewrite(sql: str, moves: Moves, dialect: str = "trino") -> dict:
    try:
        with sqlguard.climbing():
            return _rewrite(sql, moves, dialect)
    except sqlglot.errors.ParseError as e:                 # (too deep to go through)
        return _by_text(sql, moves, {"sql": sql, "changed": False, "problems": [f"{e} Change it by hand."], "notes": []})


def _rewrite(sql: str, moves: Moves, dialect: str = "trino") -> dict:
    """{"sql", "changed", "problems": [what stops it], "notes": [worth a look]} for one piece of SQL (one or more statements)."""
    out = {"sql": sql, "changed": False, "problems": [], "notes": []}
    if not sql or not moves.mentioned(sql):
        return out
    _DIALECT["d"] = "spark" if dialect == "spark" else "trino"
    try:
        trees = [t for t in sqlglot.parse(sql, read=_DIALECT["d"]) if t is not None]
    except sqlglot.errors.SqlglotError:
        return _by_text(sql, moves, out)
    lower: dict[tuple, tuple] = {}

    def low(k):                                            # (a view's columns and changes by name in lower case, worked out once)
        if k not in lower:
            lower[k] = ({c.lower() for c in moves.views[k]["columns"]}, {c.lower(): v for c, v in moves.views[k]["changes"].items()})
        return lower[k]
    edits: dict[tuple[int, int], str] = {}
    shimmed: set[int] = set()
    for tree in trees:
        for scope in traverse_scope(tree):
            mine = {alias: (src, moves.of(src)) for alias, src in scope.sources.items() if isinstance(src, exp.Table) and moves.of(src)}
            if not mine:
                continue
            sel = scope.expression if isinstance(scope.expression, exp.Select) else None
            projections = list(sel.expressions) if sel is not None else []
            many = len(scope.sources) > 1
            # a star over a changed view: read it through a subquery with the old names
            starred = set()
            for e in projections:
                if isinstance(e, exp.Star):
                    starred |= set(mine)
                elif isinstance(e, exp.Column) and isinstance(e.this, exp.Star) and e.table in mine:
                    starred.add(e.table)
            for alias, (t, key) in mine.items():
                mv = moves.views[key]
                if mv.get("view") is None:
                    out["problems"].append(f"reads {t.name}, which is gone: {mv.get('gone') or 'no note'}")
                    continue
                if alias in starred and mv["changes"]:
                    shim = _shim(t, alias, mv, out)
                    if shim:
                        edits[shim[0]] = shim[1]
                        shimmed.add(id(t))
            for col in scope.columns:
                hit = None
                if col.table:
                    hit = mine.get(col.table)
                else:
                    cands = [a for a, (_, k) in mine.items() if col.name.lower() in low(k)[0]]
                    if len(cands) == 1:
                        hit = mine[cands[0]]
                if not hit or id(hit[0]) in shimmed:
                    continue
                t, key = hit
                mv = moves.views[key]
                if mv.get("view") is None:
                    continue
                ch = low(key)[1].get(col.name.lower())
                if not ch:
                    continue
                bare = col.parent is sel and col in projections
                if "gone" in ch:
                    out["problems"].append(f"uses {col.name} of {t.name}, which is gone: {ch['gone'] or 'no note'}")
                elif "to" in ch:
                    sp = _span(col.this)
                    if sp:
                        edits[sp] = _ident(ch["to"], col.this) + (f" AS {_ident(col.name, col.this)}" if bare else "")
                else:
                    first = _span(col.args.get("table")) if col.table else None
                    sp = _span(col.this)
                    if sp:
                        start = first[0] if first else sp[0]
                        q = col.table or (t.alias_or_name if many else "")
                        edits[(start, sp[1])] = f"({_expr_sql(ch['expr'], q)})" + (f" AS {_ident(col.name, col.this)}" if bare else "")
        for t in tree.find_all(exp.Table):
            key = moves.of(t)
            if key is None or id(t) in shimmed or moves.views[key].get("view") is None:
                continue
            sp = _span(t.this)
            if sp:
                edits[sp] = _ident(moves.views[key]["view"], t.this)
    out["problems"], out["notes"] = list(dict.fromkeys(out["problems"])), list(dict.fromkeys(out["notes"]))
    if not edits:
        return out
    text = sql
    for (a, b), new in sorted(edits.items(), reverse=True):
        text = text[:a] + new + text[b:]
    out.update(sql=text, changed=text != sql)
    return out


def _shim(t: exp.Table, alias: str, mv: dict, out: dict):
    """((start, end), "(SELECT … FROM new) alias") in place of a table reference read with *."""
    parts = [p for p in t.parts]
    first, last = _span(parts[0]), _span(parts[-1])
    if not first or not last:
        return None
    end = last[1]
    if t.args.get("alias") is not None:                          # (the alias is kept as it is: the shim goes before it)
        alias_txt = ""
    else:
        alias_txt = f" AS {_ident(t.name, t.this)}"
    cols = []
    changes = {k.lower(): v for k, v in mv["changes"].items()}
    for c in mv["columns"]:
        ch = changes.get(c.lower())
        if not ch:
            cols.append(_ident(c))
        elif "to" in ch:
            cols.append(f"{_ident(ch['to'])} AS {_ident(c)}")
        elif "expr" in ch:
            cols.append(f"({_expr_sql(ch['expr'], '')}) AS {_ident(c)}")
        else:
            out["notes"].append(f"SELECT * from {t.name}: {c} is gone ({ch['gone'] or 'no note'}), so the result no longer has it")
    new_parts = [_ident(p.name, p) for p in parts[:-1]] + [_ident(mv["view"], t.this)]
    return (first[0], end), f"(SELECT {', '.join(cols)} FROM {'.'.join(new_parts)}){alias_txt}"


def _by_text(text: str, moves: Moves, out: dict) -> dict:
    """SQL that doesn't parse (or isn't SQL): view names replaced as words; columns that changed, if named, are for people."""
    new = text
    for (cat, sch, old), mv in moves.views.items():
        pat = re.compile(rf'(?<![\w"]){re.escape(old)}(?![\w"])|"{re.escape(old)}"', re.I)
        if not pat.search(new):
            continue
        if mv.get("view") is None:
            out["problems"].append(f"names {old}, which is gone: {mv.get('gone') or 'no note'}")
            continue
        new = pat.sub(lambda m: f'"{mv["view"]}"' if m.group(0).startswith('"') else mv["view"], new)
        named = sorted(c for c in mv["changes"] if re.search(rf"\b{re.escape(c)}\b", new, re.I))
        if named:
            out["notes"].append(f"names columns of {old} that changed ({', '.join(named)}): check them by hand")
    out.update(sql=new, changed=new != text)
    return out


# ── Python (notebook cells, apps) ──────────────────────────────────────────────────────────────────────────────────
def rewrite_python(code: str, moves: Moves, dialect: str = "trino") -> dict:
    """SQL inside string literals rewritten as SQL; other mentions of the views (spark.table("…")) renamed; columns that
    changed and appear elsewhere in the code are listed to check."""
    out = {"sql": code, "changed": False, "problems": [], "notes": []}
    if not code or not moves.mentioned(code):
        return out
    try:
        toks = list(tokenize.generate_tokens(io.StringIO(code).readline))
    except (tokenize.TokenError, IndentationError, SyntaxError):
        return _by_text(code, moves, out)
    lines = code.splitlines(keepends=True)
    offs = [0]
    for ln in lines:
        offs.append(offs[-1] + len(ln))
    edits = []
    for tk in toks:
        if tk.type != tokenize.STRING or not moves.mentioned(tk.string):
            continue
        m = re.match(r"(?is)([rbuf]*)('''|\"\"\"|'|\")(.*)\2$", tk.string)
        if not m or "f" in m.group(1).lower() or "b" in m.group(1).lower():
            r = _by_text(tk.string, moves, {"sql": tk.string, "changed": False, "problems": [], "notes": []})
        else:
            body = m.group(3)
            r = rewrite(body, moves, dialect) if re.search(r"(?i)\b(select|with|insert|create|merge|delete|update)\b", body) else _by_text(body, moves, {"sql": body, "changed": False, "problems": [], "notes": []})
            r = {**r, "sql": m.group(1) + m.group(2) + r["sql"] + m.group(2)}
        out["problems"] += r["problems"]
        out["notes"] += r["notes"]
        if r["changed"]:
            a = offs[tk.start[0] - 1] + tk.start[1]
            b = offs[tk.end[0] - 1] + tk.end[1]
            edits.append((a, b, r["sql"]))
    new = code
    for a, b, s in sorted(edits, reverse=True):
        new = new[:a] + s + new[b:]
    renamed = sorted({c for mv in moves.views.values() for c, ch in mv["changes"].items() if "gone" not in ch})
    used = [c for c in renamed if re.search(rf"""['"]{re.escape(c)}['"]|\.{re.escape(c)}\b""", new)]
    if used and new != code:
        out["notes"].append(f"the code may read columns by their old names ({', '.join(used)}): the rewritten SQL keeps those names, "
                            "but a table read without SQL (spark.table) has the new ones")
    out.update(sql=new, changed=new != code)
    return out


def rewrite_cell(cell_source: str, moves: Moves) -> dict:
    """A notebook cell: %%sql cells are SQL, the rest Python."""
    src = cell_source or ""
    head = src.lstrip().split("\n", 1)
    if head and head[0].strip().lower().startswith("%%sql"):
        first, _, body = src.partition("\n")
        r = rewrite(body, moves, "spark")
        return {**r, "sql": first + "\n" + r["sql"] if r["changed"] else src}
    return rewrite_python(src, moves, "spark")


def diff(before: str, after: str, until: float | None = None) -> str:  # noqa: E302
    from . import linediff
    # a line per line, also when the text doesn't end in a newline (a one-line query: "-old" and "+new" ran together)
    try:
        return "".join(ln + "\n" for ln in linediff.unified(before.splitlines(), after.splitlines(), "before", "after", n=1, until=until))
    except linediff.TooLong:
        return "Too long to show the difference.\n"


def dumps(x) -> str:
    return json.dumps(x, ensure_ascii=False)


# ── a subscription's move: what moves where, what's built on it, the plan, applying it, undoing it ─────────────────
SCHEMA = """
create table if not exists product_migrations (id integer primary key autoincrement, sub_id integer, product_id integer, to_pid text,
  from_mm text, to_mm text, items text, by text, by_sub text, at real, undone_at real, undone_by text);
"""
KINDS = {"query": "Saved query", "notebook": "Notebook", "pipeline": "Pipeline", "lakeview": "Lake view", "model": "Semantic model",
         "agent": "Data agent", "app": "App", "report": "Report",
         "shortcut": "Table shortcut", "view": "View"}


def init():
    from . import db
    with db.conn() as c:
        c.executescript(SCHEMA)


def moves_for(p: dict, s: dict, major: int, minor: int) -> Moves:
    """Where the subscription's current views go at major.minor: the owner's changes of every major in between, composed."""
    from . import products as pr, productsubs as ps
    src, dst = ps.version_of(p, s["major"], s["minor"]), ps.version_of(p, major, minor)
    changes: dict = {}
    if (major, minor) > (s["major"], s["minor"]):
        for v in sorted(pr.versions(p["id"]), key=lambda v: (v["major"], v["minor"], v["patch"])):
            if v["minor"] == 0 and v["patch"] == 0 and s["major"] < v["major"] <= major:
                changes = compose(changes, v.get("changes") or {})
    dst_tables = {t["table"]: t for t in dst["tables"]}
    views, schema = {}, pr.view_schema(p)
    for t in src["tables"]:
        key = (s["lakehouse"], schema, pr.view_name(t["table"], s["major"], s["minor"]))
        tch = (changes.get("tables") or {}).get(t["table"]) or {}
        to = tch.get("to") or t["table"]
        cols = [c[0] for c in t["columns"]]
        if "gone" in tch or to not in dst_tables:
            views[key] = {"view": None, "gone": tch.get("gone") or f"not in {major}.{minor}", "columns": cols, "changes": {}}
            continue
        cch = dict((changes.get("columns") or {}).get(t["table"]) or {})
        have = {c[0] for c in dst_tables[to]["columns"]}
        for c in cols:                                               # (moving back, or a column gone without a word)
            if c not in have and c not in cch:
                cch[c] = {"gone": f"not in {major}.{minor}"}
        views[key] = {"view": pr.view_name(to, major, minor), "columns": cols, "changes": cch}
    return Moves(views, catalog=s["lakehouse"])


def _r(**kw) -> dict:
    return {"sql": "", "changed": False, "problems": [], "notes": [], **kw}


def _merge(into: dict, r: dict):
    into["problems"] += [x for x in r["problems"] if x not in into["problems"]]
    into["notes"] += [x for x in r["notes"] if x not in into["notes"]]


def _expr(expr: str, fq: str, moves: Moves) -> dict:
    """A semantic model's expression over a view: rewritten as if it were SELECT (expr) FROM view."""
    head = "SELECT ("
    r = rewrite(f"{head}{expr}) FROM {fq}", moves)
    if not r["changed"]:
        return {**r, "sql": expr}
    body = r["sql"][len(head):]
    return {**r, "sql": body[:body.rindex(") FROM ")], "changed": body[:body.rindex(") FROM ")] != expr}


COL_KEYS = {"groupby", "columns", "all_columns", "x_axis", "series", "entity", "granularity_sqla", "subject", "column_name", "order_by_cols",
            "groupby_columns", "x", "y", "size", "dimension", "all_columns_x", "all_columns_y", "longitude", "latitude", "name"}


def _chart_cols(x, mv: dict, out: dict, key: str = ""):
    """A chart's params (or query) with the columns of a moved view renamed; an expression where a plain column was
    named becomes an ad-hoc SQL column; a removed one is a problem."""
    ch = {k.lower(): v for k, v in mv["changes"].items()}
    if isinstance(x, dict):
        res = {}
        for k, v in x.items():
            if k == "sqlExpression" and isinstance(v, str):
                r = rewrite(f"SELECT ({v}) FROM t", Moves({("", "", "t"): {**mv, "view": "t"}}))
                _merge(out, r)
                res[k] = r["sql"][len("SELECT ("):r["sql"].rindex(") FROM ")] if r["changed"] else v
            elif k in COL_KEYS and (key != "" or k != "name"):
                res[k] = _chart_cols(v, mv, out, k)
            else:
                res[k] = _chart_cols(v, mv, out, key)
        return res
    if isinstance(x, list):
        return [_chart_cols(v, mv, out, key) for v in x]
    if isinstance(x, str) and key == "order_by_cols":             # (a raw table's sort: '["col", ascending]')
        try:
            col, asc = json.loads(x)
        except (ValueError, TypeError):
            return x
        c = ch.get(str(col).lower()) if isinstance(col, str) else None
        if not c:
            return x
        if "to" in c:
            return json.dumps([c["to"], asc])
        out["problems"].append(f"a chart sorts by {col}, which " + (f"is gone: {c['gone']}" if "gone" in c else f"is now made from {c['expr']}: change it by hand"))
        return x
    if isinstance(x, str) and key in COL_KEYS and x.lower() in ch:
        c = ch[x.lower()]
        if "to" in c:
            return c["to"]
        if "gone" in c:
            out["problems"].append(f"a chart uses {x}, which is gone: {c['gone']}")
            return x
        if key in ("subject", "column_name", "granularity_sqla"):
            out["problems"].append(f"a chart filters or measures {x}, now made from {c['expr']}: change it by hand")
            return x
        return {"expressionType": "SQL", "sqlExpression": _expr_sql(c["expr"], ""), "label": x}
    return x


async def found(pid: str, moves: Moves, user) -> list[dict]:
    """The workspace's items that name a moving view: each {kind, ref, name, before, after, show_before, show_after,
    problems, notes}. before/after are what's written (text); show_* what a person reads in the diff."""
    from . import agents, apps, db, lakeviews, nbstore, pipelines, reportdefs, semantic
    out = []

    def add(kind, ref, name, before, after, r, show_before=None, show_after=None):
        if before != after or r["problems"] or r["notes"]:
            out.append({"kind": kind, "ref": ref, "name": name, "before": before, "after": after, "problems": r["problems"], "notes": r["notes"],
                        "show_before": before if show_before is None else show_before, "show_after": after if show_after is None else show_after})

    for q in db.q("select * from queries where project_id=? order by name", pid):
        await asyncio.sleep(0)                             # (others' requests in between)
        r = rewrite(q["sql"] or "", moves)
        add("query", str(q["id"]), q["name"], q["sql"] or "", r["sql"], r)
    for f in await nbstore.list_files(pid):
        if not f["name"].endswith(".ipynb"):
            continue
        data, _ = await nbstore.read(pid, f["name"])
        text = data.decode("utf-8", "replace")
        if not moves.mentioned(text):
            continue
        try:
            nb = json.loads(limits.light(text))
        except ValueError:
            continue
        acc, sb, sa = _r(), [], []
        for i, cell in enumerate(nb.get("cells") or []):
            if cell.get("cell_type") != "code":
                continue
            src = "".join(cell.get("source") or []) if isinstance(cell.get("source"), list) else (cell.get("source") or "")
            r = rewrite_cell(src, moves)
            _merge(acc, r)
            if r["changed"]:
                cell["source"] = r["sql"].splitlines(keepends=True)
                sb.append(f"# cell {i + 1}\n{src}\n")
                sa.append(f"# cell {i + 1}\n{r['sql']}\n")
        after = json.dumps(nb, indent=1, ensure_ascii=False) + "\n" if sa else text
        add("notebook", f["name"], f["name"].removesuffix(".ipynb"), text, after, acc, "".join(sb), "".join(sa))
    for pl in pipelines.list_for(pid):
        acc, sb, sa = _r(), [], []

        def fix(step, acc=acc, sb=sb, sa=sa):
            for field in ("sql", "condition", "items"):
                v = step.get(field)
                if isinstance(v, str) and moves.mentioned(v):
                    r = rewrite(v, moves)
                    _merge(acc, r)
                    if r["changed"]:
                        sb.append(f"-- step {step.get('name') or step.get('kind')}: {field}\n{v}\n")
                        sa.append(f"-- step {step.get('name') or step.get('kind')}: {field}\n{r['sql']}\n")
                        step[field] = r["sql"]
            return step
        steps = pipelines.map_steps(json.loads(json.dumps(pl["steps"])), fix)
        add("pipeline", str(pl["id"]), pl["name"], json.dumps(pl["steps"]), json.dumps(steps) if sa else json.dumps(pl["steps"]), acc,
            "".join(sb), "".join(sa))
    for (catalog,) in [(r["catalog"],) for r in db.q("select catalog from lakehouses where project_id=?", pid)]:
        for v in lakeviews.list_for(catalog):
            src = v.get("source") or ""
            if not moves.mentioned(src):
                continue
            dialect = v.get("dialect") or "trino"
            sel = v.get("select_sql") or ""
            r = rewrite(sel, moves, dialect)
            after = src.replace(sel, r["sql"]) if r["changed"] and sel and sel in src else src
            if r["changed"] and after == src:
                r = rewrite(src, moves, dialect)
                after = r["sql"]
            add("lakeview", json.dumps([catalog, v["schema"], v["name"], dialect]), f"{v['schema']}.{v['name']}", src, after, r)
    for catalog in [r["catalog"] for r in db.q("select catalog from lakehouses where project_id=?", pid)]:
        await _shortcuts_and_views(catalog, moves, user, add)
    for m in semantic.list_for(pid):
        if m.get("product_sub_id"):
            continue                                               # (a product's copy follows the subscription)
        d = json.loads(json.dumps(m["definition"]))
        acc, moved = _r(), {}
        for t in d.get("tables") or []:
            parts = str(t.get("table") or "").split(".")
            if len(parts) == 3 and tuple(x.lower() for x in parts) in moves.views:
                mv = moves.views[tuple(x.lower() for x in parts)]
                if mv.get("view") is None:
                    acc["problems"].append(f"reads {parts[2]}, which is gone: {mv.get('gone')}")
                    continue
                moved[t["name"]] = (t["table"], mv)
                t["table"] = ".".join(parts[:2] + [mv["view"]])
                ch = {k.lower(): v for k, v in mv["changes"].items()}
                if isinstance(t.get("columns"), dict):
                    t["columns"] = {(ch[k.lower()]["to"] if "to" in ch.get(k.lower(), {}) else k): v for k, v in t["columns"].items()}
        for group in ("dimensions", "measures", "draft_measures"):
            for x in d.get(group) or []:
                if x.get("table") in moved and isinstance(x.get("expression"), str):
                    r = _expr(x["expression"], moved[x["table"]][0], moves)
                    _merge(acc, r)
                    x["expression"] = r["sql"]
        for rel in d.get("relationships") or []:
            for k, v in list(rel.items()):
                if isinstance(v, str) and "." in v and v.split(".", 1)[0] in moved:
                    a, col = v.split(".", 1)
                    c = {k2.lower(): v2 for k2, v2 in moved[a][1]["changes"].items()}.get(col.lower())
                    if c and "to" in c:
                        rel[k] = f"{a}.{c['to']}"
                    elif c:
                        acc["problems"].append(f"a relationship joins on {col}, which " + ("is gone" if "gone" in c else "is now made from an expression"))
        before, after = json.dumps(m["definition"], indent=1, sort_keys=True), json.dumps(d, indent=1, sort_keys=True)
        add("model", str(m["id"]), m["name"], before, after, acc)
    for a in agents.list_for(pid):
        acc = _r()
        tables = []
        for t in a["tables"]:
            k = tuple(x.lower() for x in t.split("."))
            mv = moves.views.get(k)
            if mv and mv.get("view") is None:
                acc["problems"].append(f"reads {k[2]}, which is gone: {mv.get('gone')}")
                tables.append(t)
            elif mv:
                tables.append(".".join(t.split(".")[:2] + [mv["view"]]))
            else:
                tables.append(t)
        ex = []
        for e in a["examples"] or []:                              # (example questions: words, so only view names change)
            r = _by_text(str(e), moves, _r(sql=str(e)))
            _merge(acc, r)
            ex.append(r["sql"])
        ins = _by_text(a.get("instructions") or "", moves, _r(sql=a.get("instructions") or ""))
        _merge(acc, ins)
        b = json.dumps({"tables": a["tables"], "instructions": a.get("instructions") or "", "examples": a["examples"]}, indent=1)
        af = json.dumps({"tables": tables, "instructions": ins["sql"], "examples": ex}, indent=1)
        add("agent", str(a["id"]), a["name"], b, af, acc)
    for row in apps.list_for(pid):
        x = apps.get(pid, row["id"])
        code, draft = x.get("code") or "", x.get("draft") or ""
        if not (moves.mentioned(code) or moves.mentioned(draft)):
            continue
        acc = _r()
        rc = rewrite_python(code, moves)
        _merge(acc, rc)
        rd = rc if draft == code else rewrite_python(draft, moves)
        _merge(acc, rd)
        add("app", str(row["id"]), row["name"], json.dumps({"code": code, "draft": draft}), json.dumps({"code": rc["sql"], "draft": rd["sql"]}), acc,
            code, rc["sql"])
    try:
        defs, _notes = await reportdefs.export(pid)
    except Exception:                                              # noqa: BLE001 — the reports service is away: said in the plan
        defs, _notes = {}, []
        if db.q("select 1 from reports where project_id=?", pid):
            out.append({"kind": "report", "ref": "", "name": "(reports)", "before": "", "after": "", "problems": [],
                        "notes": ["The reports service didn't answer, so reports weren't checked: look again later."], "show_before": "", "show_after": ""})
    for title, d in defs.items():
        acc, d2 = _r(), json.loads(json.dumps(d))
        for c in (d2.get("charts") or {}).values():
            k = tuple(x.lower() for x in str(c.get("table") or "").split("."))
            mv = moves.views.get(k)
            if not mv:
                continue
            if mv.get("view") is None:
                acc["problems"].append(f"a chart reads {k[2]}, which is gone: {mv.get('gone')}")
                continue
            c["table"] = ".".join(c["table"].split(".")[:2] + [mv["view"]])
            c["params"] = _chart_cols(c.get("params") or {}, mv, acc)
            c["query"] = _chart_cols(c.get("query") or [], mv, acc)
        cols = {}
        for t, cs in (d2.get("columns") or {}).items():
            mv = moves.views.get(tuple(x.lower() for x in t.split(".")))
            if mv and mv.get("view"):
                ch = {k.lower(): v for k, v in mv["changes"].items()}
                t = ".".join(t.split(".")[:2] + [mv["view"]])
                cs = {(ch[n.lower()]["to"] if "to" in ch.get(n.lower(), {}) else n): typ for n, typ in cs.items() if "gone" not in ch.get(n.lower(), {})}
            cols[t] = cs
        if "columns" in d2:
            d2["columns"] = cols
        for f in ((d2.get("settings") or {}).get("filters") or []):
            for t in (f.get("targets") or []) if isinstance(f, dict) else []:
                mv = moves.views.get(tuple(x.lower() for x in str(t.get("table") or "").split("."))) if isinstance(t, dict) else None
                if mv and mv.get("view"):
                    t["table"] = ".".join(t["table"].split(".")[:2] + [mv["view"]])
                    if isinstance(t.get("column"), dict):
                        t["column"] = _chart_cols(t["column"], mv, acc, "")
                        n = t["column"].get("name")
                        c = {k.lower(): v for k, v in mv["changes"].items()}.get(str(n).lower())
                        if c and "to" in c:
                            t["column"]["name"] = c["to"]
        b, af = json.dumps(d, indent=1, sort_keys=True), json.dumps(d2, indent=1, sort_keys=True)
        add("report", title, title, b, af, acc)
    return out


async def _shortcuts_and_views(catalog: str, moves: Moves, user, add):
    """Table shortcuts that read a moving view (a workspace switched to the product reads it through its shortcuts:
    productswitch.py), and the lakehouse's own views reading one (a product built on this one: Customer 360 over Sales'
    views). Both would break when the old views go."""
    from . import db, productviews
    for r in db.q("select path, source from shortcuts where kind='table' and catalog=? order by path", catalog):
        src = json.loads(r["source"] or "{}").get("table") or ""
        mv = moves.views.get(tuple(x.lower() for x in src.split(".")))
        if not mv:
            continue
        acc = _r()
        if mv.get("view") is None:
            acc["problems"].append(f"reads {src.split('.')[-1]}, which is gone: {mv.get('gone')}")
            after = src
        else:
            after = ".".join(src.split(".")[:2] + [mv["view"]])
            for c, x in mv["changes"].items():
                if "gone" in x:
                    acc["problems"].append(f"shows {c}, which is gone: {x['gone']}")
                else:
                    acc["notes"].append(f"{c} is {_said(x)}: what reads the shortcut sees the new column")
        add("shortcut", json.dumps([catalog, r["path"]]), f"{catalog}.{r['path']}", src, after, acc)
    for _, schema, name in productviews.listed(catalog):
        if not moves.mentioned((productviews.get(catalog, schema, name) or {}).get("sql") or ""):
            continue
        try:
            ddl = await productviews.create_statement(catalog, schema, name)
        except Exception as e:                                     # noqa: BLE001
            add("view", json.dumps([catalog, schema, name]), f"{schema}.{name}", "", "", _r(problems=[f"it can't be read to change it: {str(e)[:200]}"]))
            continue
        r = rewrite(ddl, moves)
        add("view", json.dumps([catalog, schema, name]), f"{schema}.{name}", ddl, r["sql"], r)


async def _put(kind: str, pid: str, ref: str, text: str, user):
    """Write an item's text (as found() gave it) back."""
    from . import agents, apps, items as _items, lakeviews, nbstore, pipelines, reportdefs, semantic
    if kind == "query":
        from . import db
        q = db.q("select * from queries where project_id=? and id=?", pid, int(ref))[0]
        _items.save_query(pid, int(ref), q["name"], q["target"], text, user, json.loads(q.get("params") or "[]"))
    elif kind == "notebook":
        await nbstore.write(pid, ref, text.encode(), by=user.username)
    elif kind == "pipeline":
        pl = pipelines.get(pid, int(ref))
        pipelines.update(pid, int(ref), pl["name"], json.loads(text), pl.get("schedule"), pl["settings"])
    elif kind == "lakeview":
        catalog, _schema, _name, dialect = json.loads(ref)
        await lakeviews.execute(await lakeviews.as_owner(catalog, user), replacing(text), catalog, dialect)
    elif kind == "model":
        m = semantic.get(pid, int(ref))
        await semantic.save(user, pid, int(ref), m["name"], json.loads(text))
    elif kind == "agent":
        a = agents.get(pid, int(ref))
        x = json.loads(text)
        agents.save(pid, int(ref), a["name"], x["tables"], x["instructions"], x["examples"], user, a.get("model_id"))
    elif kind == "app":
        a = apps.get(pid, int(ref))
        x = json.loads(text)
        await apps.save(user, pid, int(ref), a["name"], x["code"])
        if x["draft"] != x["code"]:
            await apps.save_draft(user, pid, int(ref), x["draft"])
    elif kind == "report":
        await reportdefs.apply(user, pid, ref, json.loads(text))
    elif kind == "shortcut":
        from . import db, handover
        lh, path = json.loads(ref)
        row = db.q("select source from shortcuts where catalog=? and kind='table' and path=?", lh, path)
        src = {**json.loads((row[0]["source"] if row else None) or "{}"), "table": text}
        db.x("update shortcuts set source=? where catalog=? and kind='table' and path=?", json.dumps(src), lh, path)
        await handover._remake(lh, *path.split(".", 1), user)
    elif kind == "view":
        from . import productviews, services as svc
        catalog, schema, name = json.loads(ref)
        d = productviews.get(catalog, schema, name) or {}
        await svc.run_sql(user, replacing(text), catalog=d.get("default_catalog") or catalog, schema=d.get("default_schema") or None, limit=1)
        await productviews.load(catalog, schema, name)


def replacing(source: str) -> str:
    """A lake view's stored CREATE, made to replace the view that's there (the stored text itself stays as it was)."""
    s = re.sub(r"(?is)^(\s*(?:--[^\n]*\n\s*)*)CREATE\s+(?!OR\s+REPLACE)", r"\1CREATE OR REPLACE ", source, count=1)
    return re.sub(r"(?is)(MATERIALIZED\s+LAKE\s+VIEW\s+)IF\s+NOT\s+EXISTS\s+", r"\1", s, count=1)


async def _current(kind: str, pid: str, ref: str, user) -> str | None:
    """An item's text now (None: gone, or can't be read): undoing writes only what nobody changed since."""
    try:
        from . import agents, apps, db, lakeviews, nbstore, pipelines, semantic
        if kind == "query":
            r = db.q("select sql from queries where project_id=? and id=?", pid, int(ref))
            return r[0]["sql"] if r else None
        if kind == "notebook":
            return (await nbstore.read(pid, ref))[0].decode("utf-8", "replace")
        if kind == "pipeline":
            return json.dumps(pipelines.get(pid, int(ref))["steps"])
        if kind == "lakeview":
            catalog, schema, name, _ = json.loads(ref)
            v = lakeviews.get(catalog, schema, name)
            return v["source"] if v else None
        if kind == "model":
            return json.dumps(semantic.get(pid, int(ref))["definition"], indent=1, sort_keys=True)
        if kind == "agent":
            a = agents.get(pid, int(ref))
            return json.dumps({"tables": a["tables"], "instructions": a.get("instructions") or "", "examples": a["examples"]}, indent=1)
        if kind == "app":
            a = apps.get(pid, int(ref))
            return json.dumps({"code": a.get("code") or "", "draft": a.get("draft") or ""})
        if kind == "shortcut":
            lh, path = json.loads(ref)
            r = db.q("select source from shortcuts where catalog=? and kind='table' and path=?", lh, path)
            return json.loads(r[0]["source"] or "{}").get("table") if r else None
        if kind == "view":
            from . import productviews
            catalog, schema, name = json.loads(ref)
            return await productviews.create_statement(catalog, schema, name)
    except Exception:                                              # noqa: BLE001
        return None
    return None


def _plan_id(items: list[dict], target: str = "") -> str:
    """The plan's items, and what it moves to (the subscription and version): a plan for another move doesn't pass."""
    import hashlib
    return hashlib.sha256(dumps([target, [[i["kind"], i["ref"], i["after"], i["problems"]] for i in items]]).encode()).hexdigest()[:16]


def shown(items: list[dict]) -> list[dict]:
    """The plan as people and agents read it."""
    out, until = [], time.monotonic() + 4                  # (for all the comparisons together)
    for i in items:
        state = "needs you" if i["problems"] else "moves" if i["before"] != i["after"] else "check"
        out.append({"kind": KINDS.get(i["kind"], i["kind"]), "name": i["name"], "state": state, "problems": i["problems"], "notes": i["notes"],
                    "diff": diff(i["show_before"], i["show_after"], until) if i["show_before"] != i["show_after"] else ""})
    return out


async def plan(user, s: dict, p: dict, version: str) -> dict:
    """What moving the subscription to `version` would do: the views, the owner's changes, every item rewritten (with its
    diff), what needs its people. Nothing changes."""
    from . import productlife
    major, minor = productlife._mm(version)
    if (major, minor) == (s["major"], s["minor"]):
        raise _err(f"It's on {major}.{minor} already.")
    productlife.subscribable(p, major, minor)
    moves = moves_for(p, s, major, minor)
    items = await found(s["to_pid"], moves, user)
    views = [{"from": ".".join(k), "to": ".".join(k[:2] + (v["view"],)) if v.get("view") else None,
              "changes": {c: _said(x) for c, x in v["changes"].items()}, **({"gone": v["gone"]} if v.get("view") is None else {})}
             for k, v in moves.views.items()]
    sh = shown(items)
    return {"product": p["name"], "from": s["version"], "to": f"{major}.{minor}", "views": views, "items": sh, "plan_id": _plan_id(items, f"{s['id']}>{major}.{minor}"),
            "moves": sum(1 for x in sh if x["state"] == "moves"), "needs_you": sum(1 for x in sh if x["state"] == "needs you"),
            "check": sum(1 for x in sh if x["state"] == "check")}


def _said(x: dict) -> str:
    return f"renamed to {x['to']}" if "to" in x else f"made from {x['expr']}" if "expr" in x else f"removed: {x['gone']}"


def _err(msg):
    from .services import ApiError
    return ApiError(msg)


async def apply(user, s: dict, p: dict, version: str, plan_id: str = "", leave_broken: bool = False) -> dict:
    """Move the subscription and repoint its items, as planned: the new views first, then each item rewritten (as this
    person), then the old views go. An item that fails puts back the ones done and leaves the subscription where it was.
    plan_id (from plan): refused when anything changed since. Items with problems are written too (their other
    references move) only with leave_broken; they're listed to change by hand."""
    import time
    from . import db, productlife
    major, minor = productlife._mm(version)
    moves = moves_for(p, s, major, minor)
    items = await found(s["to_pid"], moves, user)
    if not plan_id:
        raise _err("Look at the plan first (plan_product_move), then pass its plan_id.")
    if plan_id != _plan_id(items, f"{s['id']}>{major}.{minor}"):
        raise _err("Something changed since the preview (an item, or the product): look at the plan again.")
    broken = [i for i in items if i["problems"]]
    if broken and not leave_broken:
        raise _err("Some items use what the new version removed: " + "; ".join(f"{KINDS[i['kind']]} {i['name']}: {i['problems'][0]}" for i in broken[:5])
                   + ". Change them first, or move anyway and change them after.")
    todo = [i for i in items if i["before"] != i["after"]]
    done: list[dict] = []

    async def between(ctx):
        try:
            for i in todo:
                await _put(i["kind"], s["to_pid"], i["ref"], i["after"], user)
                done.append(i)
        except Exception as e:
            stuck = []                                   # (put back failed too: said, never "nothing moved")
            for i in reversed(done):
                try:
                    await _put(i["kind"], s["to_pid"], i["ref"], i["before"], user)
                except Exception as back:                          # noqa: BLE001
                    stuck.append(i)
                    print(f"studio: product move of subscription {s['id']}: putting {i['kind']} {i['ref']} back failed: {back!r}", flush=True)
            failed = todo[len(done)]
            if stuck:
                raise _err(f"{KINDS[failed['kind']]} {failed['name']} couldn't be changed ({str(e)[:300]}), and these are left changed: "
                           + ", ".join(f"{KINDS[i['kind']]} {i['name']}" for i in stuck) + ". Change them back by hand (their history has the version before).") from e
            raise _err(f"{KINDS[failed['kind']]} {failed['name']} couldn't be changed ({str(e)[:300]}): nothing moved.") from e

    from_mm = s["version"]
    s2 = await productlife.move(s, p, f"{major}.{minor}", user, between=between)
    await _regrant(s, todo)
    mid = db.x("insert into product_migrations (sub_id, product_id, to_pid, from_mm, to_mm, items, by, by_sub, at) values (?,?,?,?,?,?,?,?,?)",
               s["id"], p["id"], s["to_pid"], from_mm, s2["version"],
               json.dumps([{k: i[k] for k in ("kind", "ref", "name", "before", "after", "problems")} for i in todo]),
               getattr(user, "name", "") or user.username, user.sub, time.time())
    return {"subscription": s2, "migration": mid, "rewritten": [f"{KINDS[i['kind']]} {i['name']}" for i in todo],
            "change_by_hand": [{"item": f"{KINDS[i['kind']]} {i['name']}", "why": i["problems"]} for i in broken],
            "check": [{"item": f"{KINDS[i['kind']]} {i['name']}", "notes": i["notes"]} for i in items if i["notes"]]}


async def _regrant(s: dict, items: list[dict]):
    """The workspace's own views read other views now: subscribers of its products are granted those (productsubs.regrant)."""
    from . import productsubs
    for catalog in sorted({json.loads(i["ref"])[0] for i in items if i["kind"] == "view"}):
        await productsubs.regrant(catalog)


def migrations(sub_id: int) -> list[dict]:
    from . import db
    return [{**r, "items": json.loads(r["items"] or "[]")} for r in db.q("select * from product_migrations where sub_id=? order by id desc", sub_id)]


async def undo(user, s: dict, p: dict, mid: int) -> dict:
    """Back to the version before a move, with the items as they were (those changed since are left, and listed)."""
    import time
    from . import db, productlife
    rows = [m for m in migrations(s["id"]) if m["id"] == mid]
    if not rows:
        raise _err("No such move.")
    m = rows[0]
    if m["undone_at"]:
        raise _err("It's undone already.")
    if s["version"] != m["to_mm"]:
        raise _err(f"The subscription is on {s['version']} now, not {m['to_mm']}: only the last move is undone.")
    x = productlife.line(p["id"], m["from_mm"])
    if x["state"] == "retired":
        raise _err(f"{m['from_mm']} is retired: there's nothing to go back to.")
    left: list[str] = []

    async def between(ctx):
        for i in m["items"]:
            now = await _current(i["kind"], s["to_pid"], i["ref"], user)
            if i["kind"] != "report" and now != i["after"]:
                left.append(f"{KINDS[i['kind']]} {i['name']}")
                continue
            await _put(i["kind"], s["to_pid"], i["ref"], i["before"], user)

    s2 = await productlife.move(s, p, m["from_mm"], user, between=between, back=True)
    await _regrant(s, m["items"])
    db.x("update product_migrations set undone_at=?, undone_by=? where id=?", time.time(), getattr(user, "name", "") or user.username, mid)
    return {"subscription": s2, "left_as_they_are": left}


QUIET = ("query", "notebook", "pipeline", "agent")                  # (what Studio itself rewrites: text it keeps, run as nobody)


AS_IDENTITY = ("lakeview", "shortcut", "view")                    # (made again in the lakehouse: as the workspace's identity)


def quiet_kinds(pid: str) -> tuple[str, ...]:
    """What Studio rewrites on its own in a workspace: its text items, and, when the workspace has an identity, its lake
    views, table shortcuts and views (made again as it, so what they store and read is what the workspace may)."""
    from . import pipelines as pl
    return QUIET + (AS_IDENTITY if pl.identity(pid) is not None else ())


async def unquiet(s: dict, p: dict, version: str, user) -> list[str]:
    """The items a quiet move to `version` would leave naming the old views (Studio can't rewrite them on its own)."""
    from . import productlife
    major, minor = productlife._mm(version)
    kinds = quiet_kinds(s["to_pid"])
    return [f"{KINDS[i['kind']]} {i['name']}" for i in await found(s["to_pid"], moves_for(p, s, major, minor), user)
            if (i["before"] != i["after"] or i["problems"]) and (i["kind"] not in kinds or i["problems"])]


async def quietly(s: dict, p: dict, version: str, user) -> dict:
    """On retirement and following a major's newest minor (Studio moves the subscription within its major, so only view
    names change): the items Studio can rewrite on its own are repointed, the rest listed for the workspace's people.
    Never raises."""
    import time
    from . import db, productlife
    try:
        major, minor = productlife._mm(version)
        items = await found(s["to_pid"], moves_for(p, s, major, minor), user)
    except Exception as e:                                         # noqa: BLE001
        return {"rewritten": [], "left": [f"(couldn't look: {str(e)[:200]})"]}
    done, left = [], []
    kinds = quiet_kinds(s["to_pid"])
    ident = None
    for i in [i for i in items if i["before"] != i["after"] or i["problems"]]:
        if i["kind"] in kinds and not i["problems"]:
            try:
                if i["kind"] in AS_IDENTITY and ident is None:
                    from . import pipelines as pl
                    ident = await pl.identity_user(s["to_pid"])
                await _put(i["kind"], s["to_pid"], i["ref"], i["after"], ident if i["kind"] in AS_IDENTITY else user)
                done.append(i)
                continue
            except Exception:                                      # noqa: BLE001
                pass
        left.append(f"{KINDS[i['kind']]} {i['name']}")
    if done:
        db.x("insert into product_migrations (sub_id, product_id, to_pid, from_mm, to_mm, items, by, by_sub, at) values (?,?,?,?,?,?,?,?,?)",
             s["id"], p["id"], s["to_pid"], s["version"], f"{major}.{minor}",
             json.dumps([{k: i[k] for k in ("kind", "ref", "name", "before", "after", "problems")} for i in done]), "Studio", "studio", time.time())
    return {"rewritten": [f"{KINDS[i['kind']]} {i['name']}" for i in done], "left": left}

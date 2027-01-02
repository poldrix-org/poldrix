"""The demand map (docs/demand-map.md): what other workspaces need from a lakehouse's tables.

For a lakehouse (or a workspace: its lakehouses; or a domain: its workspaces' lakehouses), every table other workspaces
read (shared with them, through a table shortcut, a data product's views, or named in full), with
- who reads it: the workspaces; people and queries over the last 90 days of the query history (insights.py); the items
  that read it (their saved queries, notebooks, pipelines, lake views, semantic models, reports, data agents, apps; and
  what lineage saw write from it);
- which columns each workspace uses, and how they join it: parsed from their items' SQL (and the SQL of their queries in
  the history) with sqlglot, names resolved through their shortcuts and product views to the table they read;
- measures rebuilt: the same aggregate or arithmetic over the same columns (normalised), in two or more workspaces;
- candidate products: tables the same consumers join (or always read) together, grouped, each with its joins as
  relationships, its repeated measures and its consumers: what the owner could draft as a product.

Who sees it: platform admins (everything), a domain's owners and stewards (their domain's workspaces), a workspace's
admins (their own lakehouses). It's read from the consumers' items as Studio, so it gives names and counts only: which
columns, which keys, which expressions over the owner's columns; never the consumers' data, their SQL as written, or
tables of theirs outside the scope.
"""
import asyncio
import io
import json
import itertools
import logging
import re
import time
import tokenize

import sqlglot
from sqlglot import exp
from sqlglot.optimizer.scope import traverse_scope

from . import db, limits, sqlguard
from .services import ApiError

log = logging.getLogger("studio.demand")
DAYS = 90                         # the query history looked at (insights.KEEP_DAYS)
MIN_CONSUMERS = 2                 # a join, a measure or a table read together counts for candidates when this many workspaces do it
WIDE = 3                          # a table on its own is a candidate when this many workspaces read it (the sharing plan's rule)
MOST_IN_GROUP = 8                 # a bigger group is split at its most joined tables (shared dimensions go into each part)
MOST_HISTORY = 5_000              # query shapes looked at (the most run first)
ARITH = (exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Mod)
COMMUTES = (exp.Add, exp.Mul)


# ── reading SQL ──────────────────────────────────────────────────────────────────────────────────────────────────
def empty() -> dict:
    """What a piece of SQL reads: {tables: {fqn}, columns: {fqn: {column | "*"}}, joins: {(fqn, col, fqn, col)},
    measures: {key: {"text", "tables"}}, together: [{fqn}] (the tables of each statement)}."""
    return {"tables": set(), "columns": {}, "joins": set(), "measures": {}, "together": []}


def merge(into: dict, r: dict) -> dict:
    into["tables"] |= r["tables"]
    for t, cs in r["columns"].items():
        into["columns"].setdefault(t, set()).update(cs)
    into["joins"] |= r["joins"]
    for k, m in r["measures"].items():
        into["measures"].setdefault(k, m)
    into["together"] += r["together"]
    return into


def _parts(t: exp.Table) -> tuple[str, ...]:
    return tuple(p.name.lower() for p in t.parts)


def join_key(a: str, ca: str, b: str, cb: str) -> tuple[str, str, str, str]:
    """A join the same whichever way round it was written."""
    x, y = (a, ca.lower()), (b, cb.lower())
    return (*min(x, y), *max(x, y))


def short(fqn: str) -> str:
    """schema.table of lakehouse.schema.table."""
    return fqn.split(".", 1)[1] if fqn.count(".") == 2 else fqn


def _normal(x: exp.Expression, where) -> tuple[str, str, set[str]] | None:
    """(key, text, tables) of an expression over the source tables' columns: columns named by their table, commutative
    operands in one order, no aliases, lowercase; None when it uses a column that isn't a source table's."""
    cols = list(x.find_all(exp.Column))
    if not cols:
        return None
    at = []
    for c in cols:
        s = where(c)
        if not s:
            return None
        at.append(s)
    y = x.copy()
    for c, s in zip(list(y.find_all(exp.Column)), at):
        c.replace(exp.Column(this=exp.to_identifier(c.name.lower()), table=exp.to_identifier(s, quoted=True)))

    def order(n):
        if isinstance(n, COMMUTES):
            a, b = n.this, n.expression
            if a.sql(dialect="trino") > b.sql(dialect="trino"):
                return n.__class__(this=b, expression=a)
        return n
    if sum(1 for _ in itertools.islice(y.walk(), 500)) < 500:     # (writing out each level takes its length squared; nobody has such a figure twice)
        for _ in range(3):                                # (nested sums: a few rounds put them in order)
            y = y.transform(order)
    key = y.sql(dialect="trino").lower()
    text = key
    for s in set(at):
        text = text.replace(f'"{s}".', f"{s.rsplit('.', 1)[-1]}.")
    return key, text, set(at)


def analyse(sql: str, resolve, known=lambda fqn: set(), dialect: str = "trino") -> dict:
    """_analyse(); of SQL that's too deep to go through, the tables it names."""
    try:
        with sqlguard.climbing():
            return _analyse(sql, resolve, known, dialect)
    except (sqlglot.errors.ParseError, RecursionError):
        return _by_names(sql, resolve, empty())


def _analyse(sql: str, resolve, known, dialect: str) -> dict:
    """What one piece of SQL (one or more statements) reads of the source tables. resolve(parts) gives the source table
    (lakehouse.schema.table) a table reference stands for, or None; known(fqn) the source table's columns (for columns
    named without their table)."""
    out, low = empty(), {}

    def has(f: str, name: str) -> bool:                    # (does the table have this column? its columns in lower case once)
        if f not in low:
            low[f] = {k.lower() for k in known(f)}
        return name in low[f]
    if not sql or not sql.strip():
        return out
    try:
        trees = [t for t in sqlglot.parse(sql, read="spark" if dialect == "spark" else "trino") if t is not None]
    except (sqlglot.errors.SqlglotError, RecursionError, ValueError):
        return _by_names(sql, resolve, out)
    for tree in trees:
        seen = set()
        try:
            scopes = list(traverse_scope(tree))
        except (sqlglot.errors.SqlglotError, RecursionError, ValueError):
            scopes = []
        for scope in scopes:
            srcs = {alias: f for alias, src in scope.sources.items() if isinstance(src, exp.Table) and (f := resolve(_parts(src)))}
            if not srcs:
                continue
            seen |= set(srcs.values())
            only = len(scope.sources) == 1

            def where(col, srcs=srcs, only=only):
                if col.table:
                    return srcs.get(col.table)
                name = col.name.lower()
                cands = {f for f in srcs.values() if has(f, name)}
                if len(cands) == 1:
                    return cands.pop()
                if only and len(set(srcs.values())) == 1:      # (one table: its column, even when its columns aren't known)
                    f = next(iter(srcs.values()))
                    return f if not known(f) else None
                return None
            for col in scope.columns:
                if isinstance(col.this, exp.Star):
                    continue
                f = where(col)
                if f:
                    out["columns"].setdefault(f, set()).add(col.name.lower())
            sel = scope.expression if isinstance(scope.expression, exp.Select) else None
            for e in sel.expressions if sel is not None else []:
                if isinstance(e, exp.Star):
                    for f in srcs.values():
                        out["columns"].setdefault(f, set()).add("*")
                elif isinstance(e, exp.Column) and isinstance(e.this, exp.Star) and e.table in srcs:
                    out["columns"].setdefault(srcs[e.table], set()).add("*")
            if sel is None:
                continue
            # joins: equalities between two tables' columns, in ON and in WHERE (this select's own, not its subqueries')
            conds = [j.args.get("on") for j in sel.args.get("joins") or []] + [sel.args.get("where")]
            for cond in (c for c in conds if c is not None):
                for eq in cond.walk(prune=lambda n: isinstance(n, exp.Select)):
                    if not isinstance(eq, exp.EQ) or not (isinstance(eq.this, exp.Column) and isinstance(eq.expression, exp.Column)):
                        continue
                    a, b = where(eq.this), where(eq.expression)
                    if a and b and a != b:
                        out["joins"].add(join_key(a, eq.this.name, b, eq.expression.name))
            for j in sel.args.get("joins") or []:
                using = j.args.get("using") or []
                right = srcs.get(j.this.alias_or_name) if isinstance(j.this, exp.Table) else None
                if not (using and right):
                    continue
                for u in using:
                    name = u.name.lower()
                    lefts = {f for a, f in srcs.items() if f != right and a != j.this.alias_or_name}
                    fit = {f for f in lefts if has(f, name)} or (lefts if len(lefts) == 1 else set())
                    if len(fit) == 1:
                        left = fit.pop()
                        out["joins"].add(join_key(left, name, right, name))
                        for f in (left, right):
                            out["columns"].setdefault(f, set()).add(name)
            # measures: what the select computes over the tables' columns (an aggregate, or arithmetic)
            for e in sel.expressions:
                x = e.this if isinstance(e, exp.Alias) else e
                if not (x.find(exp.AggFunc) or isinstance(x, ARITH) or x.find(*ARITH)) or isinstance(x, exp.Column):
                    continue
                if x.find(exp.Select) or x.find(exp.Window):
                    continue
                n = _normal(x, where)
                if n:
                    out["measures"].setdefault(n[0], {"text": n[1], "tables": n[2]})
        out["tables"] |= seen
        if seen:
            out["together"].append(seen)
    return out


def _by_names(text: str, resolve, out: dict) -> dict:
    """SQL that doesn't parse: the tables it names (dotted words), nothing more."""
    names = set()
    for m in re.finditer(r'(?<![\w."])((?:"?[A-Za-z_][\w$]*"?\.){1,2}"?[A-Za-z_][\w$]*"?)', text):
        f = resolve(tuple(p.strip('"').lower() for p in m.group(1).split(".")))
        if f:
            names.add(f)
    out["tables"] |= names
    if names:
        out["together"].append(names)
    return out


SQLISH = re.compile(r"(?is)^\s*(select|with|insert|create|merge|delete|update)\b")
DOTTED = re.compile(r"^[A-Za-z_][\w$]*(\.[A-Za-z_][\w$]*){1,2}$")


def analyse_python(code: str, resolve, known=lambda fqn: set(), dialect: str = "spark") -> dict:
    """Python (notebook cells, apps): SQL inside string literals is read as SQL; a string that is a table's name
    (spark.table("…"), pd.read_sql_table) reads that table."""
    out = empty()
    if not code:
        return out
    try:
        toks = list(tokenize.generate_tokens(io.StringIO(code).readline))
    except (tokenize.TokenError, IndentationError, SyntaxError):
        return _by_names(code, resolve, out)
    offs = [0]
    for ln in code.splitlines(keepends=True):
        offs.append(offs[-1] + len(ln))
    strings, depth, start = [], 0, None
    fs_start, fs_end = getattr(tokenize, "FSTRING_START", -1), getattr(tokenize, "FSTRING_END", -1)
    for tk in toks:                                       # (Python 3.12 splits an f-string into parts: it's taken whole)
        if tk.type == fs_start:
            depth += 1
            if depth == 1:
                start = tk.start
        elif tk.type == fs_end:
            depth -= 1
            if depth == 0 and start:
                strings.append(code[offs[start[0] - 1] + start[1]:offs[tk.end[0] - 1] + tk.end[1]])
        elif tk.type == tokenize.STRING and depth == 0:
            strings.append(tk.string)
    for text in strings:
        m = re.match(r"(?is)([rbuf]*)('''|\"\"\"|'|\")(.*)\2$", text)
        if not m or "b" in m.group(1).lower():
            continue
        body = m.group(3)
        if "f" in m.group(1).lower():
            body = re.sub(r"\{[^{}]*\}", "x", body)                 # (an f-string's values: placeholders)
        if SQLISH.match(body):
            merge(out, analyse(body, resolve, known, dialect))
        elif DOTTED.match(body.strip()):
            f = resolve(tuple(p.lower() for p in body.strip().split(".")))
            if f:
                out["tables"].add(f)
                out["together"].append({f})
    return out


def analyse_cell(src: str, resolve, known=lambda fqn: set()) -> dict:
    """A notebook cell: %%sql cells are SQL (Spark's), the rest Python."""
    first, _, body = (src or "").lstrip().partition("\n")
    if first.strip().lower().startswith("%%sql"):
        return analyse(body, resolve, known, "spark")
    return analyse_python(src or "", resolve, known)


# ── names: what a consumer's table reference stands for ──────────────────────────────────────────────────────────
class Names:
    """A consumer workspace's names for the source tables: its table shortcuts and product views (lakehouse, schema,
    name) -> the source table, and the source tables themselves by their full names."""

    def __init__(self, sources: set[str], aliases: dict[tuple, str], own: set[str]):
        self.sources, self.aliases, self.own = sources, aliases, own
        self.keys = {tuple(s.split(".")): s for s in sources}
        self.keys.update(aliases)

    def resolver(self, default: str | None = None):
        """resolve(parts) for SQL whose default lakehouse is `default` (None: not known; a name without its lakehouse then
        counts when it fits one table shortcut or product view of the workspace's lakehouses only)."""
        default = (default or "").lower() or None

        def resolve(parts):
            parts = tuple(p.lower() for p in parts)
            if len(parts) == 3:
                return self.keys.get(parts)
            if len(parts) == 2:
                if default:
                    return self.keys.get((default, *parts))
                hits = {v for k, v in self.keys.items() if k[1:] == parts and k[0] in self.own}
            elif len(parts) == 1:
                if default:
                    hit = self.keys.get((default, "dbo", parts[0]))
                    if hit:
                        return hit
                hits = {v for k, v in self.keys.items() if k[2] == parts[0] and (k[0] == default if default else k[0] in self.own)}
            else:
                return None
            return hits.pop() if len(hits) == 1 else None
        return resolve


# ── putting it together ──────────────────────────────────────────────────────────────────────────────────────────
class Map:
    """What's collected for a scope: the source tables, and per consumer workspace what it reads."""

    def __init__(self, sources: dict[str, dict]):
        self.sources = sources                         # fqn -> {"pid", "catalog", "schema", "table", "columns": [names]}
        self.reads: dict[str, dict[str, dict]] = {}    # fqn -> ws -> {"items": {kind: {name}}, "columns": {c}, "queries", "runs", "people", "last"}
        self.joins: dict[tuple, dict[str, int]] = {}   # join key -> ws -> uses
        self.measures: dict[str, dict] = {}            # key -> {"text", "tables", "ws": {ws: uses}}
        self.together: dict[tuple, dict[str, int]] = {}   # (fqn, fqn) -> ws -> statements reading both
        self.shared: dict[str, dict[str, set]] = {}    # fqn -> {"share" | "shortcut" | "product": {ws}}

    def _read(self, fqn: str, ws: str) -> dict:
        return self.reads.setdefault(fqn, {}).setdefault(ws, {"items": {}, "columns": set(), "queries": 0, "runs": 0, "people": set(), "last": None})

    def reach(self, fqn: str, ws: str, how: str):
        if fqn in self.sources and ws != self.sources[fqn]["pid"]:
            self.shared.setdefault(fqn, {}).setdefault(how, set()).add(ws)

    def item(self, ws: str, kind: str, name: str, fqn: str):
        if fqn in self.sources and ws != self.sources[fqn]["pid"]:
            self._read(fqn, ws)["items"].setdefault(kind, set()).add(name)

    def add(self, ws: str, r: dict, kind: str = "", name: str = ""):
        """What one item (or query) of a consumer workspace reads."""
        mine = {f for f in r["tables"] if f in self.sources and ws != self.sources[f]["pid"]}
        if not mine:
            return
        for f in mine:
            rd = self._read(f, ws)
            if kind:
                rd["items"].setdefault(kind, set()).add(name)
            rd["columns"] |= r["columns"].get(f, set())
        for k in r["joins"]:
            if k[0] in mine and k[2] in mine:
                self.joins.setdefault(k, {}).setdefault(ws, 0)
                self.joins[k][ws] += 1
        for key, m in r["measures"].items():
            if m["tables"] <= mine:
                x = self.measures.setdefault(key, {"text": m["text"], "tables": set(m["tables"]), "ws": {}})
                x["ws"][ws] = x["ws"].get(ws, 0) + 1
        for group in r["together"]:
            g = sorted(f for f in group if f in mine)
            for i, a in enumerate(g):
                for b in g[i + 1:]:
                    d = self.together.setdefault((a, b), {})
                    d[ws] = d.get(ws, 0) + 1

    def queried(self, fqn: str, ws: str, n: int, sub: str, last: float, person: bool):
        if fqn in self.sources and ws != self.sources[fqn]["pid"]:
            rd = self._read(fqn, ws)
            rd["queries"] += 1
            rd["runs"] += n
            if person and sub:
                rd["people"].add(sub)
            rd["last"] = max(rd["last"] or 0, last or 0) or None


def candidates(m: Map, least: int = MIN_CONSUMERS) -> list[dict]:
    """Groups of tables the same consumers join or always read together: connected parts of the graph whose edges are
    joins made (or tables read together) by `least` workspaces or more (fewer when fewer read at all); a group bigger than
    MOST_IN_GROUP is split at its most joined tables, which go into each part. A table on its own when WIDE workspaces
    read it."""
    consumers = {ws for by in m.reads.values() for ws in by}
    need = max(1, min(least, len(consumers)))
    edges: dict[tuple, set[str]] = {}
    for (a, _, b, _), by in m.joins.items():
        if len(by) >= need:
            edges.setdefault(tuple(sorted((a, b))), set()).update(by)
    for (a, b), by in m.together.items():                 # (always read together: by everyone who reads either)
        ra, rb = set(m.reads.get(a, {})), set(m.reads.get(b, {}))
        if len(by) >= need and ra == rb == set(by):
            edges.setdefault((a, b), set()).update(by)
    nodes = {x for e in edges for x in e}

    def parts(ns: set[str]) -> list[set[str]]:
        left, out = set(ns), []
        while left:
            todo, comp = [left.pop()], set()
            while todo:
                n = todo.pop()
                comp.add(n)
                for a, b in edges:
                    o = b if a == n else a if b == n else None
                    if o and o in left:
                        left.discard(o)
                        todo.append(o)
            out.append(comp)
        return out

    def split(comp: set[str]) -> list[set[str]]:
        if len(comp) <= MOST_IN_GROUP:
            return [comp]
        def cut(n):                                       # (the table whose taking out leaves the smallest biggest part, few strays)
            ps = parts(comp - {n})
            return max(len(p) for p in ps), sum(1 for p in ps if len(p) == 1), n
        hub = min(cut(n) for n in sorted(comp))[2]
        rest = parts(comp - {hub})
        if len(rest) < 2:
            return [comp]                                 # (tightly knit: kept whole)
        out = []
        for p in rest:
            joined = any(hub in e and (e[0] in p or e[1] in p) for e in edges)
            out += split(p | ({hub} if joined else set()))
        return out
    groups = [g for c in parts(nodes) for g in split(c) if len(g) >= 2]
    singles = [{f} for f, by in m.reads.items() if len(by) >= WIDE and not any(f in g for g in groups)]
    out = []
    for g in groups + singles:
        rels = [{"from": f"{a}.{ca}", "to": f"{b}.{cb}", "workspaces": sorted(by)} for (a, ca, b, cb), by in sorted(m.joins.items())
                if a in g and b in g and len(by) >= need]
        meas = [{"expression": x["text"], "workspaces": sorted(x["ws"])} for x in m.measures.values() if x["tables"] <= g and len(x["ws"]) >= 2]
        who = sorted({ws for f in g for ws in m.reads.get(f, {})})
        lhs = sorted({m.sources[f]["catalog"] for f in g})
        out.append({"tables": sorted(g), "lakehouses": lhs, "owners": sorted({m.sources[f]["pid"] for f in g}), "relationships": rels,
                    "measures": sorted(meas, key=lambda x: (-len(x["workspaces"]), x["expression"])), "consumers": who,
                    "columns": {f: sorted({c for by in m.reads.get(f, {}).values() for c in by["columns"]} - {"*"}) for f in sorted(g)},
                    "all_columns": sorted(f for f in g if any("*" in by["columns"] for by in m.reads.get(f, {}).values()))})
    return sorted(out, key=lambda c: (-len(c["consumers"]), -len(c["tables"]), c["tables"]))


def report(m: Map, names: dict[str, str]) -> dict:
    """The map as lists: names of workspaces instead of ids."""
    nm = lambda ws: names.get(ws, ws)                  # noqa: E731
    tables = []
    for f in sorted(set(m.reads) | set(m.shared)):
        s, by = m.sources[f], m.reads.get(f, {})
        used: dict[str, int] = {}
        for rd in by.values():
            for c in rd["columns"]:
                used[c] = used.get(c, 0) + 1
        cons = []
        for ws, rd in sorted(by.items(), key=lambda x: nm(x[0]).lower()):
            cons.append({"workspace": nm(ws), "people": len(rd["people"]), "queries": rd["queries"], "runs": rd["runs"],
                         "last": rd["last"], "items": {k: sorted(v) for k, v in sorted(rd["items"].items())},
                         "columns": sorted(rd["columns"] - {"*"}), "all_columns": "*" in rd["columns"]})
        joins = []
        for (a, ca, b, cb), wsx in sorted(m.joins.items()):
            if f in (a, b):
                other, mine, theirs = (b, ca, cb) if a == f else (a, cb, ca)
                joins.append({"with": other, "on": f"{short(f)}.{mine} = {short(other)}.{theirs}", "workspaces": sorted(nm(w) for w in wsx),
                              "uses": sum(wsx.values())})
        meas = [{"expression": x["text"], "workspaces": sorted(nm(w) for w in x["ws"]), "uses": sum(x["ws"].values())}
                for x in m.measures.values() if f in x["tables"]]
        known = s.get("columns") or []
        tables.append({"table": f, "workspace": nm(s["pid"]), "lakehouse": s["catalog"],
                       "reach": {k: sorted(nm(w) for w in v) for k, v in sorted(m.shared.get(f, {}).items())},
                       "consumers": cons, "readers": len(by),
                       "people": len({p for rd in by.values() for p in rd["people"]}), "queries": sum(rd["queries"] for rd in by.values()),
                       "runs": sum(rd["runs"] for rd in by.values()),
                       "columns_used": dict(sorted(used.items(), key=lambda x: (-x[1], x[0]))),
                       "columns_unused": [c for c in known if c.lower() not in used] if known and "*" not in used else [],
                       "joins": sorted(joins, key=lambda j: (-len(j["workspaces"]), j["on"])),
                       "measures": sorted(meas, key=lambda x: (-len(x["workspaces"]), x["expression"]))})
    tables.sort(key=lambda t: (-t["readers"], t["table"]))
    rebuilt = sorted(({"expression": x["text"], "tables": sorted(x["tables"]), "workspaces": sorted(nm(w) for w in x["ws"])}
                      for x in m.measures.values() if len(x["ws"]) >= 2), key=lambda x: (-len(x["workspaces"]), x["expression"]))
    cands = []
    for c in candidates(m):
        name = " & ".join(t.rsplit(".", 1)[-1] for t in c["tables"][:3]) + (" …" if len(c["tables"]) > 3 else "")
        cands.append({**c, "name": name, "owners": [nm(p) for p in c["owners"]], "owner_ids": c["owners"],
                      "consumers": [nm(w) for w in c["consumers"]],
                      "relationships": [{**r, "workspaces": [nm(w) for w in r["workspaces"]]} for r in c["relationships"]],
                      "measures": [{**x, "workspaces": [nm(w) for w in x["workspaces"]]} for x in c["measures"]]})
    return {"tables": tables, "measures": rebuilt, "candidates": cands}


# ── gathering from Studio ────────────────────────────────────────────────────────────────────────────────────────
def _lakehouses(pids) -> list[dict]:
    pids = list(pids)
    if not pids:
        return []
    return db.q(f"select catalog, project_id from lakehouses where project_id in ({','.join('?' * len(pids))}) order by catalog", *pids)


async def may_see(user, kind: str, ref: str) -> tuple[str, list[str], list[str]]:
    """(what it's called, the workspaces, the lakehouses) of a scope this person may see the demand map of; ApiError if not."""
    from . import datagov, lakefiles, services as svc
    admin = getattr(user, "kind", "") == "admin"
    if kind == "domain":
        try:
            d = datagov.domain(ref)
        except ApiError:
            raise ApiError("No such domain.") from None
        if not datagov.may_view_domain(user, d):
            raise ApiError("A domain's demand map is for its owners and stewards, and platform admins.")
        pids = datagov.workspaces_of(d["id"])
        return d["name"], pids, [r["catalog"] for r in _lakehouses(pids)]
    if kind == "lakehouse":
        pid = lakefiles.project_of(ref)
        if not pid:
            raise ApiError(f"No lakehouse {ref!r}.")
        cats = [ref]
    elif kind == "workspace":
        pid = ref
        cats = [r["catalog"] for r in _lakehouses([pid])]
    else:
        raise ApiError("The demand map of a lakehouse, a workspace or a domain.")
    names = await datagov.workspace_names(pid)
    if pid not in names:
        raise ApiError("No such workspace.")
    if not admin:
        d = datagov.domain_of(pid)
        ok = bool(d and datagov.roles_of(user.sub).get(d["id"]))
        if not ok:
            try:
                ok = "read_grants" in await svc.allowed(user, pid)
            except ApiError:
                ok = False
        if not ok:
            raise ApiError("A demand map is for the workspace's admins, its domain's owners and stewards, and platform admins.")
    return (ref if kind == "lakehouse" else names[pid]), [pid], cats


def _sources(pids, cats) -> dict[str, dict]:
    from . import datagov
    out = {}
    for pid in pids:
        for c, s, t in datagov.inventory(pid):
            if c in cats and not s.lower().startswith("product_"):
                out[f"{c}.{s}.{t}".lower()] = {"pid": pid, "catalog": c, "schema": s, "table": t,
                                               "columns": [x[0] for x in datagov.known_columns(c, s, t)]}
    return out


def in_products(cats) -> set[str]:
    """The tables (lakehouse.schema.table, lower case) of these lakehouses in the latest version of a published product; not of
    one whose versions are all retired."""
    from . import productlife, products as pr
    out: set[str] = set()
    try:
        for p in pr.all_products():
            if p["catalog"] not in cats:
                continue
            v = pr.latest(p["id"])
            if v and any(x["state"] != "retired" for x in productlife.lines(p["id"])):
                out |= {f"{p['catalog']}.{t['schema']}.{t['table']}".lower() for t in v["tables"]}
    except Exception as e:                                # noqa: BLE001 — (no products yet)
        log.info("demand: products: %s", e)
    return out


def _consumers(m: Map) -> tuple[set[str], dict[str, dict[tuple, str]]]:
    """The workspaces the shares, shortcuts and product subscriptions reach, and each one's names for the source tables."""
    from . import lakefiles
    cats = sorted({s["catalog"] for s in m.sources.values()})
    found: set[str] = set()
    aliases: dict[str, dict[tuple, str]] = {}
    if not cats:
        return found, aliases
    marks = ",".join("?" * len(cats))
    try:
        for r in db.q(f"select * from table_shares where catalog in ({marks}) and table_id is not null", *cats):
            f = f"{r['catalog']}.{r['schema_name']}.{r['table_name']}".lower()
            m.reach(f, r["to_pid"], "product" if r["by"] == "data product" else "share")
            found.add(r["to_pid"])
    except Exception as e:                                # noqa: BLE001 — (sharing not set up)
        log.info("demand: shares: %s", e)
    try:
        for r in db.q("select catalog, path, source from shortcuts where kind='table'"):
            src = str((json.loads(r["source"] or "{}") or {}).get("table") or "").lower()
            if src not in m.sources:
                continue
            pid = lakefiles.project_of(r["catalog"])
            if not pid or pid == m.sources[src]["pid"]:
                continue
            sch, _, name = r["path"].partition(".")
            aliases.setdefault(pid, {})[(r["catalog"].lower(), sch.lower(), name.lower())] = src
            m.reach(src, pid, "shortcut")
            found.add(pid)
    except Exception as e:                                # noqa: BLE001
        log.info("demand: shortcuts: %s", e)
    try:
        from . import products as pr, productsubs as ps
        for r in db.q(f"select s.* from product_subs s join products p on p.id=s.product_id where s.status='active' and p.catalog in ({marks})", *cats):
            s = ps._row(r)
            p = pr.get(s["product_id"])
            try:
                v = ps.version_of(p, s["major"], s["minor"])
            except ApiError:
                continue
            for t in v["tables"]:
                src = f"{p['catalog']}.{t['schema']}.{t['table']}".lower()
                aliases.setdefault(s["to_pid"], {})[(s["lakehouse"].lower(), pr.view_schema(p).lower(), pr.view_name(t["table"], s["major"], s["minor"]).lower())] = src
                m.reach(src, s["to_pid"], "product")
            found.add(s["to_pid"])
    except Exception as e:                                # noqa: BLE001 — (no products yet)
        log.info("demand: products: %s", e)
    return found, aliases


def _history(m: Map, aliases: dict[str, dict[tuple, str]], days: int = DAYS) -> list[tuple[str, str, str]]:
    """The query history's queries of other workspaces on the source tables: counted, and [(workspace, sql, catalog)] to read
    (one per query shape and workspace)."""
    pids = sorted({s["pid"] for s in m.sources.values()})
    if not pids:
        return []
    by_name = {tuple(f.split(".")): f for f in m.sources}
    for al in aliases.values():
        by_name.update(al)
    ids = {r["sa_user_id"]: r["project_id"] for r in db.q("select sa_user_id, project_id from identities")}
    try:
        rows = db.q("select shape, sub, projects, catalog, count(*) n, max(at) last, min(sql) sql, tables from trino_queries where at >= ? and ("
                    + " or ".join("projects like ?" for _ in pids) + ") group by shape, sub, projects, catalog order by n desc limit ?",
                    time.time() - days * 86400, *[f"%,{p},%" for p in pids], MOST_HISTORY)
    except Exception as e:                                # noqa: BLE001 — (no history kept here)
        log.info("demand: history: %s", e)
        return []
    out, done = [], set()
    for r in rows:
        hit = {by_name[k] for t in (r["tables"] or "").split(", ") if (k := tuple(t.strip().lower().split("."))) in by_name}
        if not hit:
            continue
        wss = {p for p in (r["projects"] or "").strip(",").split(",") if p}
        if r["sub"] in ids:
            wss.add(ids[r["sub"]])
        for f in hit:
            for ws in wss - {m.sources[f]["pid"]}:
                m.queried(f, ws, r["n"], r["sub"], r["last"], r["sub"] not in ids)
        for ws in wss:
            if any(m.sources[f]["pid"] != ws for f in hit) and (ws, r["shape"]) not in done:
                done.add((ws, r["shape"]))
                out.append((ws, r["sql"] or "", r["catalog"] or ""))
    return out


def _lineage(m: Map, aliases: dict[str, dict[tuple, str]]) -> set[str]:
    """What lineage saw other workspaces write from the source tables: items by kind. The workspaces it found."""
    from . import lakefiles
    name_of = {".".join(k): v for al in aliases.values() for k, v in al.items()}
    srcs = list(m.sources) + list(name_of)
    found = set()
    for i in range(0, len(srcs), 400):
        chunk = srcs[i:i + 400]
        for r in db.q(f"select * from lineage_writes where src_kind='table' and lower(src) in ({','.join('?' * len(chunk))})", *chunk):
            src = name_of.get(r["src"].lower(), r["src"].lower())
            pid = lakefiles.project_of(r["out_catalog"])
            if not pid or src not in m.sources or pid == m.sources[src]["pid"]:
                continue
            kind = {"notebook": "notebook", "pipeline": "pipeline"}.get(r["via_kind"], "sql")
            label = r["via"]
            if kind == "pipeline":
                pl = db.q("select name from pipelines where id=?", str(r["via"]).split(":")[0]) if str(r["via"]).split(":")[0].isdigit() else []
                label = pl[0]["name"] if pl else label
            elif kind == "notebook":
                label = str(label).rsplit("/", 1)[-1].removesuffix(".ipynb")
            m.item(pid, kind, f"{label} → {r['out_schema']}.{r['out_table']}", src)
            found.add(pid)
    return found


LAKEHOUSE_IN_CODE = re.compile(r"""poldrix\.lakehouse\(\s*["']([A-Za-z0-9_]+)["']""")


async def _walk(m: Map, ws: str, names: Names, skipped: list[str]):
    """A consumer workspace's items: what each reads of the source tables."""
    from . import agents, apps, lakeviews, nbstore, pipelines, semantic
    known = lambda f: set(m.sources.get(f, {}).get("columns") or [])      # noqa: E731
    for q in db.q("select id, name, target, sql from queries where project_id=?", ws):
        await asyncio.sleep(0)                              # (others' requests in between)
        if str(q["target"] or "").startswith("lakehouse:"):
            m.add(ws, analyse(q["sql"] or "", names.resolver(q["target"].split(":", 1)[1]), known), "query", q["name"])
    try:
        files = [f for f in await nbstore.list_files(ws) if f["name"].endswith(".ipynb")]
    except Exception as e:                                # noqa: BLE001 — the notebooks' store is away: said
        files = []
        skipped.append(f"notebooks of a workspace weren't read ({e.__class__.__name__})")
    for f in files:
        await asyncio.sleep(0)
        try:
            data, _ = await nbstore.read(ws, f["name"])
            nb = json.loads(limits.light(data.decode("utf-8", "replace")))
        except Exception:                                 # noqa: BLE001
            continue
        cells = [c for c in nb.get("cells") or [] if c.get("cell_type") == "code"]
        srcs = ["".join(c.get("source") or []) if isinstance(c.get("source"), list) else (c.get("source") or "") for c in cells]
        lh = next((x.group(1) for s in srcs for x in [LAKEHOUSE_IN_CODE.search(s)] if x), None)
        acc = empty()
        for s in srcs:
            merge(acc, analyse_cell(s, names.resolver(lh), known))
        m.add(ws, acc, "notebook", f["name"].removesuffix(".ipynb"))
    for pl in pipelines.list_for(ws):
        await asyncio.sleep(0)
        acc = empty()
        for st in pipelines.all_steps(pl["steps"]):
            res = names.resolver(st.get("lakehouse") or None)
            for field in ("sql", "condition", "items"):
                v = st.get(field)
                if isinstance(v, str) and v.strip():
                    merge(acc, analyse(v, res, known))
            for field in ("source", "table", "source_table"):
                v = st.get(field)
                if isinstance(v, str) and DOTTED.match(v.strip()):
                    f = res(tuple(v.strip().lower().split(".")))
                    if f:
                        acc["tables"].add(f)
        m.add(ws, acc, "pipeline", pl["name"])
    for r in _lakehouses([ws]):
        for v in lakeviews.list_for(r["catalog"]):
            await asyncio.sleep(0)
            text = v.get("select_sql") or v.get("source") or ""
            m.add(ws, analyse(text, names.resolver(r["catalog"]), known, v.get("dialect") or "trino"), "lake view", f"{v['schema']}.{v['name']}")
    for sm in semantic.list_for(ws):
        await asyncio.sleep(0)
        if sm.get("product_sub_id"):
            continue                                      # (a product's own copy of its model)
        d = sm["definition"] or {}
        res = names.resolver(None)
        by = {}
        for t in d.get("tables") or []:
            f = res(tuple(str(t.get("table") or "").lower().split(".")))
            if f:
                by[t.get("name")] = (f, t.get("table"))
        acc = empty()
        acc["tables"] |= {f for f, _ in by.values()}
        if len(by) > 1:
            acc["together"].append({f for f, _ in by.values()})
        for group in ("measures", "dimensions"):
            for x in d.get(group) or []:
                if x.get("table") in by and isinstance(x.get("expression"), str):
                    f, written = by[x["table"]]
                    merge(acc, analyse(f"SELECT {x['expression']} AS x FROM {written}", res, known))
        for rel in d.get("relationships") or []:
            a, b = str(rel.get("from") or ""), str(rel.get("to") or "")
            if "." in a and "." in b and a.split(".", 1)[0] in by and b.split(".", 1)[0] in by:
                (ta, ca), (tb, cb) = a.split(".", 1), b.split(".", 1)
                fa, fb = by[ta][0], by[tb][0]
                if fa != fb:
                    acc["joins"].add(join_key(fa, ca, fb, cb))
                    acc["columns"].setdefault(fa, set()).add(ca.lower())
                    acc["columns"].setdefault(fb, set()).add(cb.lower())
        m.add(ws, acc, "semantic model", sm["name"])
    for a in agents.list_for(ws):
        res = names.resolver(None)
        acc = empty()
        acc["tables"] |= {f for t in a["tables"] if (f := res(tuple(str(t).lower().split("."))))}
        m.add(ws, acc, "data agent", a["name"])
    for row in apps.list_for(ws):
        await asyncio.sleep(0)
        x = apps.get(ws, row["id"])
        m.add(ws, analyse_python(x.get("code") or "", names.resolver(None), known, "trino"), "app", row["name"])
    await _reports(m, ws, names, skipped)


def _chart_measures(x, out: list[str]):
    """A chart's metrics as SQL: ad-hoc SQL, or an aggregate of a column."""
    if isinstance(x, dict):
        if isinstance(x.get("sqlExpression"), str) and x.get("expressionType") == "SQL":
            out.append(x["sqlExpression"])
        elif x.get("aggregate") and isinstance(x.get("column"), dict) and x["column"].get("column_name"):
            out.append(f'{x["aggregate"]}("{x["column"]["column_name"]}")')
        for v in x.values():
            _chart_measures(v, out)
    elif isinstance(x, list):
        for v in x:
            _chart_measures(v, out)


REPORTS_WAIT = 15                                          # seconds the reports service has for one workspace


async def _reports(m: Map, ws: str, names: Names, skipped: list[str]):
    from . import reportdefs
    if not db.q("select 1 from reports where project_id=? limit 1", ws):
        return
    try:
        defs, _ = await asyncio.wait_for(reportdefs.export(ws), REPORTS_WAIT)
    except Exception as e:                                # noqa: BLE001 — the reports service is away: said
        skipped.append(f"reports of a workspace weren't read ({e.__class__.__name__}); their queries in the history still count")
        return
    known = lambda f: set(m.sources.get(f, {}).get("columns") or [])      # noqa: E731
    res = names.resolver(None)
    for title, d in defs.items():
        acc = empty()
        for t, cols in (d.get("columns") or {}).items():
            f = res(tuple(t.lower().split(".")))
            if f:
                acc["tables"].add(f)
                acc["columns"].setdefault(f, set()).update(c.lower() for c in cols)
        for c in (d.get("charts") or {}).values():
            f = res(tuple(str(c.get("table") or "").lower().split(".")))
            if not f:
                continue
            acc["tables"].add(f)
            exprs: list[str] = []
            _chart_measures([c.get("params"), c.get("query")], exprs)
            for e in exprs:
                merge(acc, analyse(f"SELECT {e} AS x FROM {c['table']}", res, known))
        m.add(ws, acc, "report", title)


SCOPES = ("lakehouse", "workspace", "domain")


async def demand_map(user, scope: str) -> dict:
    """The demand map of "lakehouse:<name>", "workspace:<id>" or "domain:<id>", as this person may see it (may_see)."""
    kind, _, ref = str(scope or "").partition(":")
    if kind not in SCOPES or not ref:
        raise ApiError('A scope: "lakehouse:<name>", "workspace:<id>" or "domain:<id>".')
    label, pids, cats = await may_see(user, kind, ref)
    hit = _made.get(f"{kind}:{ref}")
    if hit and time.time() - hit[0] < KEEP:
        return hit[1]
    out = await _make(kind, ref, label, pids, cats)
    _made[f"{kind}:{ref}"] = (time.time(), out)
    return out


KEEP = 60                                                  # seconds a map is kept (a page reloaded, then the agent asking)
_made: dict[str, tuple[float, dict]] = {}


_read_by: dict[str, dict[str, dict[str, dict]]] = {}        # (with each map: {table: {workspace id: {"columns", "all"}}})


def forget():
    _made.clear()
    _read_by.clear()


async def readers(user, catalog: str) -> dict:
    """Who reads each table of a lakehouse, for its workspace's own people: {"see": may they open the demand map, "tables":
    {"schema.table" (lower case): {"workspaces": n, "hidden": how many of them this person can't see, "of": its columns
    or None, "by": [{"name", "columns", "all"}] of the others}}}. Everyone who may write in the workspace asks this; they get names of
    the workspaces they're in, whoever may see the demand map gets them all (as there), and a workspace they can't see
    only counts."""
    from . import datagov, lakefiles, nbstore, services as svc
    pid = lakefiles.project_of(catalog)
    if not pid:
        raise ApiError(f"No lakehouse {catalog!r}.")
    try:
        label, pids, cats = await may_see(user, "lakehouse", catalog)
        see = True
    except ApiError:
        see = False
        if not (await nbstore.access(user, pid))[1]:
            raise ApiError("The people who may write in its workspace see who reads its tables.") from None
        label, pids, cats = catalog, [pid], [catalog]
    key = f"lakehouse:{catalog}"
    if key not in _read_by or time.time() - _made.get(key, (0,))[0] >= KEEP:
        _made[key] = (time.time(), await _make("lakehouse", catalog, label, pids, cats))
    names = await datagov.workspace_names()
    seen = set(names) if see else {w["project-id"] for w in await svc.my_workspaces(user)}
    out = {}
    for f, by in _read_by[key].items():
        _, schema, table = f.split(".", 2)
        known = datagov.known_columns(catalog, schema, table)
        out[f"{schema}.{table}"] = {"workspaces": len(by), "hidden": sum(1 for ws in by if ws not in seen), "of": len(known) or None,
                                    "used": None if any(x["all"] for x in by.values()) else len({c for x in by.values() for c in x["columns"]}),
                                    "by": sorted(({"name": names.get(ws, "") if ws in seen else "", "columns": x["columns"], "all": x["all"]} for ws, x in by.items()),
                                                 key=lambda x: (not x["name"], x["name"].lower()))}
    return {"see": see, "tables": out}


async def _make(kind: str, ref: str, label: str, pids: list[str], cats: list[str]) -> dict:
    from . import datagov
    names = dict(await datagov.workspace_names())
    m = Map(_sources(pids, cats))
    skipped: list[str] = []
    reached, aliases = _consumers(m)
    texts = _history(m, aliases)
    reached |= {ws for ws, _, _ in texts}
    reached |= _lineage(m, aliases)
    new = sorted(reached - set(names))
    if new:                                               # (a workspace made in the last minute: the list is read again for it)
        names = dict(await datagov.workspace_names(new[0]))
    reached = {ws for ws in reached if ws in names}              # (not workspaces in the recycle bin; one of the scope's may read another's)
    own = {ws: {r["catalog"].lower() for r in _lakehouses([ws])} for ws in reached}
    sources = set(m.sources)
    for ws in sorted(reached):
        n = Names(sources, aliases.get(ws, {}), own[ws])
        try:
            await _walk(m, ws, n, skipped)
        except Exception as e:                            # noqa: BLE001 — one workspace's odd item doesn't stop the map
            log.warning("demand: walking %s: %r", ws, e)
            skipped.append(f"a workspace's items were read in part ({e.__class__.__name__})")
    known = lambda f: set(m.sources.get(f, {}).get("columns") or [])      # noqa: E731

    def read_history():                                   # (parsing thousands of queries: off the event loop)
        for ws, sql, catalog in texts:
            if ws in reached:
                n = Names(sources, aliases.get(ws, {}), own.get(ws, set()))
                m.add(ws, analyse(sql, n.resolver(catalog or None), known))
    await asyncio.to_thread(read_history)
    out = report(m, names)
    _read_by[f"{kind}:{ref}"] = {f: {ws: {"columns": sorted(rd["columns"] - {"*"}), "all": "*" in rd["columns"]}
                                     for ws, rd in m.reads.get(f, {}).items()} for f in m.sources}
    held = in_products(cats)                              # (a candidate whose tables are all in a product: not made again)
    old = [c for c in out["candidates"] if held.issuperset(c["tables"])]
    out["candidates"] = [c for c in out["candidates"] if c not in old]
    out["in_products"] = list(dict.fromkeys(t for c in old for t in c["tables"]))
    return {"scope": {"kind": kind, "ref": ref, "name": label, "workspaces": [names.get(p, p) for p in pids], "lakehouses": cats},
            "days": DAYS, **out, "limits": list(dict.fromkeys(skipped)) + LIMITS}


LIMITS = [
    "Columns, joins and measures come from SQL Studio keeps (saved queries, notebooks, pipelines, lake views, semantic models, "
    "reports) and from the query history (90 days); SQL built at run time (f-strings, dataframe code without SQL) shows its "
    "tables at most.",
    "A column named without its table, in SQL over several tables, counts only when one of them has that column (as Studio last saw them).",
    "Reads outside Studio's SQL engine (Spark reading the files directly) are seen only as lineage, when they write somewhere.",
    "Inside CTEs and subqueries columns, joins and measures count; a join between two CTEs isn't followed back to the tables.",
    "Joins with tables outside this scope (the consumers' own) aren't shown.",
]

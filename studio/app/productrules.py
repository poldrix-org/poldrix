"""Rules on a data product's model (docs/data-products.md, "Rules on the product's model"): row rules and masks written
once, on the product's semantic model, and held on every table of the product — and so for everyone who reads it,
through its views, in SQL, reports, agents and downloads.

    rows     [{"name": "Territory", "on": "customers", "people": ["group:Southeast sales"] or ["*"], "filter": "sales_territory = 'Southeast'"}]
    columns  [{"name": "No names", "on": "customers", "column": "customer_name", "mask": "redact", "except": ["group:Customer care"]}]

A row rule is on one table of the model ("on", by its name in the model) and holds on every table related to it, through
the model's relationships (many rows to one): a rule on customers' sales_territory filters sales through customer_id
(`customer_id IN (SELECT customer_id FROM customers WHERE sales_territory = 'Southeast')`), and the table that relates to
sales, through both. A table the rule's table can't be reached from (no relationship path) isn't limited by it: compile()
says so. A mask holds on its own table's column.

The people are groups (the platform's, Configuration > People & Groups), workspaces ("workspace:WWI Finance": that workspace's own
identity, which its pipelines and the lake views it refreshes on change run as; groups hold people only), or everyone
("*"): a product's readers are other workspaces' people, whom no workspace's member list holds. Rules of one product are ORed per person like a table's own row rules, and
the table's own rules (its workspace admins') hold as well: both must let a row through.

Explained: every table they hold on lists them (tablesecurity.for_person: "why"), with the product and its owner, so a
person who sees fewer rows, or a masked column, is told which rule and whom to ask."""
import json
import time

from . import db, products as pr, semantic, services as svc
from .services import ApiError, _q

SCHEMA = """
create table if not exists product_rules (product_id integer primary key, definition text, compiled text, by text, at real);
"""
GROUP = "group:"
WORKSPACE = "workspace:"


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def get(product_id: int) -> dict:
    r = db.q("select * from product_rules where product_id=?", product_id)
    if not r:
        return {"rows": [], "columns": [], "compiled": {}, "by": None, "at": None}
    return {**json.loads(r[0]["definition"]), "compiled": json.loads(r[0]["compiled"] or "{}"), "by": r[0]["by"], "at": r[0]["at"]}


def _model(p: dict) -> dict:
    if not p.get("model_id"):
        raise ApiError(f"{p['name']} has no semantic model: rules are written on a product's model (give it one first).")
    return semantic.get(p["project_id"], p["model_id"])["definition"]


def _people(v, groups: dict[str, str], workspaces: dict[str, str] | None = None) -> list[str]:
    """Groups (by id or name), workspaces' identities (workspace:<name or id>), or everyone; nobody else: a product's
    readers aren't members of its workspace."""
    v = [x.strip() for x in v.split(",")] if isinstance(v, str) else [str(x).strip() for x in (v or [])]
    by_name = {n.lower(): ref for ref, n in groups.items()}
    out = []
    for x in v:
        if not x:
            continue
        if x == "*":
            return ["*"]
        if x.lower().startswith(WORKSPACE):
            w = x[len(WORKSPACE):].strip()
            pid = w if w in (workspaces or {}) else next((k for k, n in (workspaces or {}).items() if n.lower() == w.lower()), None)
            if not pid:
                raise ApiError(f"There's no workspace {w[:80]!r}.")
            ref = WORKSPACE + pid
            if ref not in out:
                out.append(ref)
            continue
        ref = x if x in groups else by_name.get(x.removeprefix(GROUP).strip().lower())
        if not ref:
            raise ApiError(f"A product's rules name groups (Configuration > People & Groups), workspaces (workspace:<name>: its pipelines and lake views) "
                           f"or everyone (*): not {x[:80]!r}.")
        if ref not in out:
            out.append(ref)
    return out


def paths(model: dict) -> dict[str, dict[str, list[tuple[str, str, str]]]]:
    """{table: {table it reaches: [(from column, to table, to column), …]}}: the shortest chain of many-to-one relationships
    (active ones) from each model table to each it reaches."""
    edges: dict[str, list[tuple[str, str, str]]] = {}
    for r in model.get("relationships") or []:
        if r.get("inactive"):
            continue
        a, ac = r["from"].split(".", 1)
        b, bc = r["to"].split(".", 1)
        edges.setdefault(a, []).append((ac, b, bc))
    out = {}
    for t in [x["name"] for x in model.get("tables") or []]:
        seen, frontier, got = {t}, [(t, [])], {}
        while frontier:
            nxt = []
            for at, chain in frontier:
                for ac, b, bc in edges.get(at, []):
                    if b in seen:
                        continue
                    seen.add(b)
                    got[b] = chain + [(ac, b, bc)]
                    nxt.append((b, got[b]))
            frontier = nxt
        out[t] = got
    return out


def through(chain: list[tuple[str, str, str]], fq: dict[str, str], filt: str) -> str:
    """The filter of the chain's last table as a filter on its first: col IN (SELECT key FROM next WHERE …)."""
    inner = filt
    for i in range(len(chain) - 1, -1, -1):
        ac, b, bc = chain[i]
        inner = f"{ac} IN (SELECT {bc} FROM {_q(*fq[b].split('.'))} WHERE ({inner}))"
    return inner


def compile(p: dict, d: dict, model: dict | None = None, mine: set[str] | None = None) -> dict:
    """{"lh.schema.table": {"rows": [{people, filter, rule}], "columns": [{column, mask, except, rule}]}} for the product's
    tables (mine: other names, as a version's views: productdefiner.py), and "unreached": [(rule, table)] — tables a row
    rule can't reach through the model's relationships."""
    model = model or _model(p)
    fq = {t["name"]: t["table"].lower() for t in model.get("tables") or []}
    mine = mine if mine is not None else {f"{p['catalog']}.{t['schema']}.{t['table']}".lower() for t in p.get("tables") or []}
    reach = paths(model)
    out: dict = {t: {"rows": [], "columns": []} for t in fq.values() if t in mine}
    unreached = []
    for r in d.get("rows") or []:
        for name, t in fq.items():
            if t not in out:
                continue
            if name == r["on"]:
                out[t]["rows"].append({"people": r["people"], "filter": r["filter"], "rule": r["name"]})
            elif r["on"] in reach.get(name, {}):
                out[t]["rows"].append({"people": r["people"], "filter": through(reach[name][r["on"]], fq, r["filter"]), "rule": r["name"]})
            else:
                unreached.append((r["name"], name))
    for c in d.get("columns") or []:
        t = fq[c["on"]]
        if t in out:
            out[t]["columns"].append({"column": c["column"], "mask": c["mask"], "except": c["except"], "rule": c["name"]})
    return {"tables": {t: x for t, x in out.items() if x["rows"] or x["columns"]}, "unreached": unreached}


def clean(p: dict, d, model: dict, groups: dict[str, str], types: dict[str, dict[str, str]], workspaces: dict[str, str] | None = None) -> dict:
    """The rules, checked: names, the model's tables and columns, groups, expressions, masks that fit their columns."""
    from . import tablesecurity as ts
    d = d if isinstance(d, dict) else {}
    names = {t["name"] for t in model.get("tables") or []}
    rows, cols, seen = [], [], set()
    if len(d.get("rows") or []) > 50 or len(d.get("columns") or []) > 200:
        raise ApiError("At most 50 row rules and 200 masks.")
    for r in d.get("rows") or []:
        r = r or {}
        n, on, f = str(r.get("name") or "").strip()[:80], str(r.get("on") or "").strip(), ts.QUOTED_PLACE.sub(r"\2", str(r.get("filter") or "").strip())
        if not n or n.lower() in seen:
            raise ApiError("Each rule needs a name of its own (people are told it).")
        seen.add(n.lower())
        if on not in names:
            raise ApiError(f"Rule {n}: on one of the model's tables ({', '.join(sorted(names))}), not {on[:80]!r}.")
        if not f:
            raise ApiError(f"Rule {n}: a filter on {on}'s columns.")
        semantic.check_expression(ts.PLACE.sub("''", f), f"Rule {n}")
        from . import productdefiner
        if productdefiner.filter_columns(f) is None:          # (its views would be closed)
            raise ApiError(f"Rule {n}: this filter can't be read: write it simpler (fewer brackets).")
        who = _people(r.get("people"), groups, workspaces)
        if not who:
            raise ApiError(f"Rule {n}: whom it's for (groups, or * for everyone).")
        rows.append({"name": n, "on": on, "people": who, "filter": f})
    for c in d.get("columns") or []:
        c = c or {}
        n, on, col, mask = str(c.get("name") or "").strip()[:80], str(c.get("on") or "").strip(), str(c.get("column") or "").strip(), str(c.get("mask") or "null")
        if not n or n.lower() in seen:
            raise ApiError("Each rule needs a name of its own (people are told it).")
        seen.add(n.lower())
        if on not in names:
            raise ApiError(f"Rule {n}: on one of the model's tables, not {on[:80]!r}.")
        typ = (types.get(on) or {}).get(col)
        if typ is None:
            raise ApiError(f"Rule {n}: {on} has no column {col[:80]}.")
        if not ts.fits(mask, typ):
            raise ApiError(f"Rule {n}: a {col} ({typ}) can't be masked as {mask!r} ({', '.join(m for m in ts.MASKS if ts.fits(m, typ))}).")
        cols.append({"name": n, "on": on, "column": col, "mask": mask, "except": _people(c.get("except"), groups, workspaces) if c.get("except") else []})
    return {"rows": rows, "columns": cols}


async def save(user, p: dict, definition) -> dict:
    """The product's rules, all of them (none: its tables aren't limited by it any more): its owner, its workspace's admins
    and its domain's owners, who may write in its workspace (they're the boundary its subscribers were given: not any
    contributor's to loosen)."""
    from . import audit, datagov, groups as grp, productsubs as ps, tablesecurity as ts
    if not (await pr.powers(user, p))["edit"] or not (await ps.decides(user, p) or (await datagov.powers(user, p["project_id"]))["admin"]):
        raise ApiError("The product's owner, its workspace's admins and its domain's owners set its rules (writing in its workspace).")
    model = _model(p)
    types = {}
    for t in model.get("tables") or []:
        cat, sch, tbl = t["table"].split(".")
        types[t["name"]] = {c["name"]: c["type"] for c in await svc.describe(user, cat, sch, tbl)}
    d = clean(p, definition, model, grp.names(), types, await datagov.workspace_names())
    c = compile(p, d, model)
    for t, x in c["tables"].items():                    # each filter tried as it will run: one that can't would close the table
        for r in x["rows"]:
            try:
                await svc.run_sql(user, f"EXPLAIN (TYPE VALIDATE) SELECT 1 FROM {_q(*t.split('.'))} WHERE ({ts.filled(r['filter'], {'email': 'a@b.c', 'username': 'a'})})",
                                  catalog=t.split(".")[0], limit=1)
            except ApiError as e:
                raise ApiError(f"Rule {r['rule']} on {t}: {e}") from None
    old = get(p["id"])["compiled"].get("tables", {})
    db.x("insert into product_rules values (?,?,?,?,?) on conflict(product_id) do update set definition=excluded.definition, compiled=excluded.compiled, "
         "by=excluded.by, at=excluded.at", p["id"], json.dumps(d), json.dumps(c), user.username, time.time())
    owner = p.get("owner_name") or ""
    for t in set(old) | set(c["tables"]):
        part = c["tables"].get(t)
        await ts.set_model_part(user, p["project_id"], t, {**part, "product": p["name"], "product_id": p["id"], "owner": owner} if part else None)
    await ts.refresh([p["project_id"]])
    svc.write_opa_data()
    audit.record(user.username, user.sub, "studio", "Set a data product's rules", pid=p["project_id"], target=p["name"],
                 detail={"rows": [r["name"] for r in d["rows"]], "masks": [x["name"] for x in d["columns"]]})
    return {**get(p["id"]), "product": p["name"]}


def shown(p: dict) -> dict:
    g = get(p["id"])
    return {"product": p["name"], "rows": g["rows"], "columns": g["columns"],
            "holds_on": {t: {"rows": [{"rule": r["rule"], "filter": r["filter"]} for r in x["rows"]], "masks": [{"rule": m["rule"], "column": m["column"], "mask": m["mask"]} for m in x["columns"]]}
                         for t, x in (g["compiled"].get("tables") or {}).items()},
            "not_reached": [{"rule": r, "table": t} for r, t in g["compiled"].get("unreached") or []], "by": g["by"], "at": g["at"]}

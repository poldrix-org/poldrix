"""Data products (docs/data-products.md): what the Data Products area is made of.

- A product is a named bundle of tables of one lakehouse, with an owner, a stated warranty (freshness, quality checks,
  support), acceptable-use terms (text and tags) and a description. Its domain is its workspace's: the domain warrants it.
- Anyone who may write in the workspace drafts and edits it. A draft goes to review; a domain owner or steward (not
  whoever sent it) publishes it, or sends it back with a reason. A domain owner may publish their own draft at once:
  the version then shows "published without review".
- Publishing makes a version. Versions are major.minor.patch, worked out from what changed since the last one: a table
  or column gone, or retyped, is a new major; something added, a new minor; nothing a query could notice (the
  description, warranty, terms), a patch. Each major.minor is a set of views over the tables, in the lakehouse's schema
  product_<slug>, one per table: <table>__v<major>_<minor>, with exactly that version's columns. They run as the
  workspace (SECURITY DEFINER, owned by its identity), with the rules of what they read restated on them per reader
  (productdefiner.py): subscribers are granted the views, never the tables underneath. Old versions stay; patches
  change no view.
- Found in the catalog (Data Products) and over MCP (search_products, get_product): published products by
  anyone signed in; drafts by the workspace's members and the domain's people.
- Round 1 states the warranty and doesn't measure it ("stated, not yet measured"); access, subscribing, measuring,
  deprecation and retirement come in later rounds.
"""
import json
import re
import time

from . import db
from .services import ApiError

SCHEMA = """
create table if not exists products (id integer primary key autoincrement, slug text unique, name text unique collate nocase,
  project_id text, catalog text, description text, owner_sub text, owner_name text, tables text, warranty text, terms text,
  tags text, status text, sent_by_sub text, sent_by text, sent_at real, answer text, answered_by text, created_by text,
  created_at real, updated_by text, updated_at real);
create table if not exists product_versions (product_id integer, version text, major integer, minor integer, patch integer,
  tables text, description text, warranty text, terms text, tags text, note text, published_by text, published_by_sub text,
  reviewed_by text, self_published integer, at real, primary key (product_id, version));
"""
NAME = re.compile(r"^\S(?:.{0,78}\S)?$")
IDENT = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_ .\-]{0,127}$")
TAGS = {"internal": "Internal use only", "no-export": "No export", "no-external-ai": "No external AI", "no-resharing": "No re-sharing"}
STATUSES = {"draft": "Draft", "review": "In review", "published": "Published"}
WARRANTY = ("fresh_by", "fresh_mode", "fresh_at", "weekdays", "fresh_hours", "checks", "support", "response")
MOST_TABLES = 50


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
    from . import marks                                              # (a product's certification is a mark)
    with db.conn() as c:
        c.executescript(marks.SCHEMA)
    with db.conn() as c:
        if "model_id" not in {r[1] for r in c.execute("pragma table_info(products)")}:
            c.execute("alter table products add column model_id integer")              # (a semantic model of its workspace, or none)
        if "model" not in {r[1] for r in c.execute("pragma table_info(product_versions)")}:
            c.execute("alter table product_versions add column model text")             # (a version's own copy of the model)
        for t in ("products", "product_versions"):                   # (how to move to a major: renamed, made from, removed)
            if "changes" not in {r[1] for r in c.execute(f"pragma table_info({t})")}:
                c.execute(f"alter table {t} add column changes text")
        if "upstream" not in {r[1] for r in c.execute("pragma table_info(product_versions)")}:
            c.execute("alter table product_versions add column upstream text")          # (the products its views are built on)
    from . import productlife, productmigrate, productscore, productviews, productwarranty, quality, semantic
    productviews.init()                                              # (views a product may hold, and their grants)
    from . import productdefiner
    productdefiner.init()                                            # (its versions' views run as the workspace)
    semantic.init()
    productscore.init()
    productwarranty.init()
    productlife.init()                                               # (deprecation and retirement columns on versions)
    productmigrate.init()                                            # (subscribers moved with their items, for undo)
    quality.init()                                                   # (the checks a warranty picks from)


# ── reading ─────────────────────────────────────────────────────────────────────────────────────────────────────────
def _row(r: dict) -> dict:
    p = dict(r)
    for k, empty in (("tables", []), ("warranty", {}), ("tags", []), ("changes", {})):
        p[k] = json.loads(p[k]) if p.get(k) else empty
    p["warranty"] = {k: p["warranty"].get(k, "") for k in WARRANTY}
    return p


def _version(r: dict) -> dict:
    v = dict(r)
    v["model"] = json.loads(v["model"]) if v.get("model") else None
    for k, empty in (("tables", []), ("warranty", {}), ("tags", []), ("changes", {}), ("upstream", [])):
        v[k] = json.loads(v[k]) if v.get(k) else empty
    v["warranty"] = {k: v["warranty"].get(k, "") for k in WARRANTY}
    return v


def versions(product_id: int) -> list[dict]:
    """Newest first."""
    return [_version(r) for r in db.q("select * from product_versions where product_id=? order by major desc, minor desc, patch desc", product_id)]


def latest(product_id: int) -> dict | None:
    v = versions(product_id)
    return v[0] if v else None


def get(ref) -> dict:
    """A product by id, slug or exact name."""
    s = str(ref or "").strip()
    rows = db.q("select * from products where id=?", int(s)) if s.isdigit() else []
    rows = rows or db.q("select * from products where slug=? or name=? collate nocase", s.lower(), s)
    if not rows:
        raise ApiError(f"No data product {s[:80]!r}.")
    return _row(rows[0])


def domain(p: dict) -> dict | None:
    from . import datagov
    return datagov.domain_of(p["project_id"])


# ── certification (the domain's; a public product needs it) ────────────────────────────────────────────────────────
def cert(p: dict) -> dict:
    """The product's endorsement (marks: "product:<id>"): state "", "promoted" or "certified", who, reason, until, expired."""
    from . import marks
    return marks.get(p["project_id"], f"product:{p['id']}")


def certified(p: dict) -> bool:
    c = cert(p)
    return c["state"] == "certified" and not c["expired"]


def may_certify(user, p: dict) -> bool:
    """The domain certifies its products: its owners and stewards."""
    return bool(_domain_roles(user, p) & {"owner", "steward"})


def certify(user, p: dict, state: str, reason: str | None = None, until: str | None = None) -> dict:
    """Certify (reason, until: a year by default), promote, or take it back. Certifying, or changing a certification: the
    domain's owners and stewards; promoting: the product's owner too. Taking certification back makes a public product
    ask first again."""
    import datetime as dt
    from . import marks
    if latest(p["id"]) is None:
        raise ApiError("Publish it first.")
    from . import productlife
    lines = productlife.lines(p["id"])
    if state and lines and all(x["state"] == "retired" for x in lines):
        raise ApiError("Every version of it is retired: there's nothing left to rely on.")
    old = cert(p)
    domain_ok = may_certify(user, p)
    if domain(p) is None and "certified" in (state, old["state"]):
        raise ApiError("Its workspace has no domain: a domain's owners and stewards certify its products (Settings › Domain).")
    if not (domain_ok or (user.sub == p["owner_sub"] and "certified" not in (state, old["state"]))):
        raise ApiError("The domain's owners and stewards certify its products; its owner may promote it.")
    if state == "certified" and not (until or old["until"]) and until is None:
        until = (productlife.today() + dt.timedelta(days=365)).isoformat()      # (a year from today where the products' dates are kept)
    m = marks.save(p["project_id"], f"product:{p['id']}", state, old["tags"], getattr(user, "name", "") or user.username, domain_ok,
                   reason=reason, until=until, product_ok=True)
    if state != "certified" and p.get("public"):
        db.x("update products set public=0 where id=?", p["id"])
    return m


def all_products() -> list[dict]:
    return [_row(r) for r in db.q("select * from products order by name collate nocase")]


def search(q: str = "", domain_id=None, published_only: bool = True) -> list[dict]:
    """Products matching words in their name, description, tags, terms or table and column names (each word somewhere)."""
    from . import datagov
    words = [w for w in str(q or "").lower().split() if w]
    out = []
    for p in all_products():
        v = latest(p["id"])
        if published_only and v is None:
            continue
        if v is not None and published_only:
            from . import productlife
            if all(x["state"] == "retired" for x in productlife.lines(p["id"])):
                continue                                           # (ended: every version retired)
        d = datagov.domain_of(p["project_id"])
        if domain_id not in (None, "") and str((d or {}).get("id")) != str(domain_id):
            continue
        shown = v or p
        hay = " ".join([p["name"], shown.get("description") or "", " ".join(shown["tags"]), shown.get("terms") or "",
                        " ".join(f"{t['table']} " + " ".join(c[0] if isinstance(c, list) else c for c in (t.get("columns") or []))
                                 for t in shown["tables"])]).lower()
        if all(w in hay for w in words):
            out.append({**p, "version": v, "domain": d})
    return out


# ── who may do what ─────────────────────────────────────────────────────────────────────────────────────────────────
def _domain_roles(user, p: dict) -> set[str]:
    from . import datagov
    d = domain(p)
    return datagov.roles_of(user.sub).get(d["id"], set()) if d else set()


async def powers(user, p: dict) -> dict:
    """{see, edit, review, self_publish} for this person on this product."""
    from . import datagov
    wp = await datagov.powers(user, p["project_id"])
    roles = _domain_roles(user, p)
    admin = getattr(user, "kind", "") == "admin"
    mine = _own_work(user, p)
    return {"see": bool(latest(p["id"])) or wp["member"] or bool(roles) or admin,
            "see_draft": wp["member"] or bool(roles) or admin,
            "edit": wp["write"],
            # (four eyes: not whoever sent it, nor whoever made its last change)
            "review": p["status"] == "review" and bool(roles & {"owner", "steward"}) and not mine,
            # (a domain owner's own draft: the last change, or sending it, was theirs; never someone else's work unreviewed)
            "self_publish": "owner" in roles and ((p["status"] == "review" and mine)
                                                  or (p["status"] == "draft" and p.get("updated_by") == user.username)),
            "delete": wp["write"] and latest(p["id"]) is None}


def _own_work(user, p: dict) -> bool:
    """They sent it for review, or made its last change: publishing it isn't a review of someone else's work."""
    return p.get("sent_by_sub") == user.sub or (bool(p.get("updated_by")) and p.get("updated_by") == user.username)


def to_review(user) -> list[dict]:
    """Products in review that this person may publish: the domain's owners and stewards, not whoever sent it."""
    from . import datagov
    mine = {did for did, roles in datagov.roles_of(user.sub).items() if roles & {"owner", "steward"}}
    if not mine:
        return []                                        # (most people: no domain to review for, no lookups per product)
    out = []
    for p in all_products():
        if p["status"] != "review" or _own_work(user, p):
            continue
        d = datagov.domain_of(p["project_id"])
        if d and d["id"] in mine:
            out.append({**p, "domain": d})
    return out


# ── drafting ────────────────────────────────────────────────────────────────────────────────────────────────────────
def slug_of(name: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")[:40].strip("_")
    return s or "product"


def _clean(text, most: int) -> str:
    return str(text or "").strip()[:most]


def columns_of(catalog: str, schema: str, table: str) -> list[list[str]]:
    """[[name, type]] of a table as Studio knows it; a table shortcut's are its source's (another workspace's table comes
    into a product that way); a view's are the view's (productviews.py)."""
    from . import datagov, productviews
    if productviews.is_view(catalog, schema, table):
        return productviews.columns(catalog, schema, table)
    known = datagov.known_columns(catalog, schema, table)
    if not known and (src := datagov.shortcut_source(catalog, schema, table)):
        known = datagov.known_columns(*src[1])
    return known


def pickable(pid: str) -> list[tuple[str, str, str]]:
    """The tables a product of this workspace can hold: its tables, table shortcuts and views (no product views)."""
    from . import datagov, productviews
    cats = [r["catalog"] for r in db.q("select catalog from lakehouses where project_id=?", pid)]
    out = set(datagov.inventory(pid))
    for c in cats:
        out |= {(c, *r["path"].split(".", 1)) for r in db.q("select path from shortcuts where kind='table' and catalog=?", c) if "." in r["path"]}
        out |= set(productviews.listed(c))
    return sorted(x for x in out if not x[1].lower().startswith("product_"))


def _tables(catalog: str, tables, p: dict | None = None) -> list[dict]:
    """[{schema, table, columns: [names] or None (all)}] checked: tables (or views) of this lakehouse Studio knows, columns
    they have, one table per name (the versions' views are named after the tables). A view may read other products'
    subscription views (product_<slug>: the product is built on them), never this product's own."""
    from . import productviews
    out, names = [], set()
    for t in tables or []:
        if isinstance(t, str):
            parts = t.strip().split(".")
            if len(parts) == 3 and parts[0] == catalog:
                parts = parts[1:]
            if len(parts) != 2:
                raise ApiError(f'A table as "schema.table" of {catalog}: not {t[:80]!r}.')
            t = {"schema": parts[0], "table": parts[1], "columns": None}
        schema, table = str(t.get("schema") or ""), str(t.get("table") or "")
        if not (IDENT.match(schema) and IDENT.match(table)):
            raise ApiError(f"Not a table name: {schema}.{table}"[:120])
        if schema.lower().startswith("product_"):
            raise ApiError(f"{schema}.{table} is a data product's view: a product holds tables, or views of its own that read "
                           "other products' views.")
        known = columns_of(catalog, schema, table)
        if not known:
            raise ApiError(f"Studio doesn't know {catalog}.{schema}.{table} (or its columns yet): open it once first.")
        if table.lower() in names:
            raise ApiError(f"Two tables named {table}: a product shows its tables by name, so one per name.")
        names.add(table.lower())
        cols = t.get("columns")
        if cols is not None:
            have = {c[0] for c in known}
            cols = [str(c) for c in cols]
            bad = [c for c in cols if c not in have]
            if bad:
                raise ApiError(f"No column {bad[0]!r} in {schema}.{table}.")
            if not cols:
                raise ApiError(f"{schema}.{table}: pick at least one column (or leave it to all).")
            cols = [c[0] for c in known if c[0] in set(cols)]                    # (in the table's order)
        out.append({"schema": schema, "table": table, "columns": cols})
    if p is not None and (own := productviews.own_views_read(p, out)):
        raise ApiError(f"{own[0]} is this product's own view: a product can't be built on itself.")
    if len(out) > MOST_TABLES:
        raise ApiError(f"At most {MOST_TABLES} tables in one product.")
    return out


def _warranty(w) -> dict:
    """The warranty as stated: freshness by a daily deadline (fresh_mode "deadline", fresh_at "HH:MM", weekdays) or a maximum
    age (fresh_mode "age", fresh_hours), quality checks (ids of checks on its tables; older free-text names are kept, not
    measured), support and response. fresh_by: what it says in words (worked out when measurable)."""
    from . import productwarranty as pw
    w = w or {}
    out = {"support": _clean(w.get("support"), 300), "response": _clean(w.get("response"), 120), "fresh_mode": "", "fresh_at": "",
           "weekdays": False, "fresh_hours": ""}
    mode = str(w.get("fresh_mode") or "")
    if mode == "deadline":
        if not pw._hhmm(w.get("fresh_at")):
            raise ApiError('Fresh by: a time of day, like 07:00.')
        h, m = pw._hhmm(w["fresh_at"])
        out.update(fresh_mode="deadline", fresh_at=f"{h:02d}:{m:02d}", weekdays=bool(w.get("weekdays")) and str(w.get("weekdays")).lower() not in ("0", "false", "off"))
    elif mode == "age":
        try:
            hours = float(w.get("fresh_hours"))
        except (TypeError, ValueError):
            hours = 0
        if not 0 < hours <= 24 * 366:
            raise ApiError("Fresh within: a number of hours, more than 0.")
        out.update(fresh_mode="age", fresh_hours=hours)
    elif mode not in ("", "none"):
        raise ApiError('Freshness: "deadline", "age" or none.')
    out["fresh_by"] = pw.describe(out) or _clean(w.get("fresh_by"), 120)
    checks = w.get("checks") or []
    if isinstance(checks, str):
        checks = [c for c in re.split(r"[,\n]", checks)]
    picked = []
    for c in checks:
        c = c if isinstance(c, int) else str(c).strip()
        if isinstance(c, int) or c.isdigit():
            if not db.q("select 1 from quality_checks where id=?", int(c)):
                raise ApiError(f"No quality check #{c}: pick one of the checks on the product's tables.")
            picked.append(int(c))
        elif c:
            picked.append(c[:120])                                   # (named in words before checks could be picked: shown, not measured)
    out["checks"] = list(dict.fromkeys(picked))[:30]
    least = w.get("min_score")
    if least not in (None, "", 0, "0"):
        try:
            least = float(least)
        except (TypeError, ValueError):
            least = -1
        if not 0 < least <= 100:
            raise ApiError("Minimum quality score: a % above 0, at most 100.")
        out["min_score"] = least
    return out


def _tags(tags) -> list[str]:
    if isinstance(tags, str):
        tags = [t for t in re.split(r"[,\s]+", tags) if t]
    bad = [t for t in tags or [] if t not in TAGS]
    if bad:
        raise ApiError(f"No tag {bad[0]!r}: {', '.join(TAGS)}.")
    return [t for t in TAGS if t in set(tags or [])]


def create(user, pid: str, catalog: str, name: str, description: str = "", tables=None, warranty=None, terms: str = "", tags=None, model=None) -> dict:
    """A new draft (the caller checked this person may write in the workspace). Its owner: whoever made it."""
    from . import lakefiles
    name = " ".join(str(name or "").split())
    if not NAME.match(name):
        raise ApiError("A product's name: 1 to 80 characters.")
    if lakefiles.project_of(catalog) != pid:
        raise ApiError(f"No lakehouse {catalog!r} in this workspace.")
    if db.q("select 1 from products where name=? collate nocase", name):
        raise ApiError(f"There's a data product {name} already.")
    slug, n = slug_of(name), 2
    while db.q("select 1 from products where slug=?", slug):
        slug, n = f"{slug_of(name)[:37]}_{n}", n + 1
    now = time.time()
    pid_ = db.x("insert into products (slug, name, project_id, catalog, description, owner_sub, owner_name, tables, warranty, terms, tags, status,"
                " created_by, created_at, updated_by, updated_at) values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                slug, name, pid, catalog, _clean(description, 4000), user.sub, getattr(user, "name", "") or user.username,
                json.dumps(_tables(catalog, tables, {"id": None, "catalog": catalog, "slug": slug})), json.dumps(_warranty(warranty)), _clean(terms, 8000), json.dumps(_tags(tags)),
                "draft", user.username, now, user.username, now)
    if model not in (None, "", 0, "0"):
        try:
            return update(user, get(pid_), model=model)
        except ApiError:
            db.x("delete from products where id=?", pid_)
            raise
    return get(pid_)


def update(user, p: dict, **changes) -> dict:
    """Change the draft (name, description, tables, warranty, terms, tags). A product in review goes back to draft: the
    reviewer would otherwise publish something they didn't see."""
    sets: dict = {}
    if "name" in changes and changes["name"] is not None:
        name = " ".join(str(changes["name"]).split())
        if not NAME.match(name):
            raise ApiError("A product's name: 1 to 80 characters.")
        clash = db.q("select id from products where name=? collate nocase", name)
        if clash and clash[0]["id"] != p["id"]:
            raise ApiError(f"There's a data product {name} already.")
        sets["name"] = name
    if changes.get("description") is not None:
        sets["description"] = _clean(changes["description"], 4000)
    if changes.get("tables") is not None:
        sets["tables"] = json.dumps(_tables(p["catalog"], changes["tables"], p))
    if changes.get("warranty") is not None:
        sets["warranty"] = json.dumps(_warranty({**p["warranty"], **changes["warranty"]}))
    if changes.get("terms") is not None:
        sets["terms"] = _clean(changes["terms"], 8000)
    if changes.get("tags") is not None:
        sets["tags"] = json.dumps(_tags(changes["tags"]))
    if changes.get("changes") is not None:
        sets["changes"] = json.dumps(_changes({**p, "tables": json.loads(sets["tables"]) if "tables" in sets else p["tables"]}, changes["changes"]))
    if changes.get("model") is not None:
        sets["model_id"] = model_of({**p, "tables": json.loads(sets["tables"]) if "tables" in sets else p["tables"]}, changes["model"])
    if "tables" in sets and (p.get("model_id") and "model_id" not in sets):
        model_of({**p, "tables": json.loads(sets["tables"])}, p["model_id"])     # (the model's tables must stay in the product)
    if not sets:
        return p
    sets.update(status="draft", updated_by=user.username, updated_at=time.time())
    db.x(f"update products set {', '.join(k + '=?' for k in sets)} where id=?", *sets.values(), p["id"])
    q = get(p["id"])
    if q["status"] == "draft" and _same_as_latest(q):
        db.x("update products set status='published' where id=?", p["id"])       # (changed back to what's published)
        q = get(p["id"])
    return q


def delete(p: dict):
    if latest(p["id"]):
        raise ApiError("A published product isn't deleted: it's deprecated and retired (a later round).")
    db.x("delete from products where id=?", p["id"])


def model_of(p: dict, ref) -> int | None:
    """A semantic model of the product's workspace (id or name; "" or 0: none) whose tables are all among the product's."""
    from . import semantic
    if ref in ("", 0, "0", None):
        return None
    ms = semantic.list_for(p["project_id"])
    m = next((x for x in ms if str(x["id"]) == str(ref) or x["name"] == str(ref).strip().lower()), None)
    if m is None:
        raise ApiError(f"No semantic model {str(ref)[:60]!r} in this workspace.")
    if m.get("product_sub_id"):
        raise ApiError(f"{m['name']} is another data product's copy: a product offers a model of its own workspace.")
    have = {f"{p['catalog']}.{t['schema']}.{t['table']}" for t in p["tables"]}
    missing = [t["table"] for t in m["definition"]["tables"] if t["table"] not in have]
    if missing:
        raise ApiError(f"{m['name']} reads {', '.join(missing)}: add {'it' if len(missing) == 1 else 'them'} to the product first "
                       "(a product's model reads only the product's tables).")
    return m["id"]


def _model_now(p: dict) -> dict | None:
    """The draft's model as it would be published: {"name", "definition", "types", "tables": {alias: product table}}."""
    from . import semantic
    if not p.get("model_id"):
        return None
    try:
        m = semantic.get(p["project_id"], p["model_id"])
    except ApiError:
        raise ApiError("The product's semantic model is gone: pick another or none.") from None
    by_ref = {f"{p['catalog']}.{t['schema']}.{t['table']}": t["table"] for t in p["tables"]}
    d = json.loads(json.dumps(m["definition"]))
    d.pop("draft_measures", None)                                    # (drafts aren't promised)
    aliases = {}
    for t in d["tables"]:
        if t["table"] not in by_ref:
            raise ApiError(f"The model {m['name']} reads {t['table']}, which isn't in the product.")
        aliases[t["name"]] = by_ref[t["table"]]
    return {"name": m["name"], "definition": d, "types": m["types"], "tables": aliases}


def model_at(model: dict, lakehouse: str, p: dict, major: int, minor: int) -> dict:
    """A version's model pointed at a lakehouse's views of that version (the owner's, or a subscriber's)."""
    d = json.loads(json.dumps(model["definition"]))
    for t in d["tables"]:
        t["table"] = f"{lakehouse}.{view_schema(p)}.{view_name(model['tables'][t['name']], major, minor)}"
    return d


def model_bump(before: dict | None, now: dict | None) -> tuple[list[str], list[str]]:
    """(why major, why minor) between two versions' models: a measure or dimension gone or changed is major, added is minor."""
    if not before and not now:
        return [], []
    if before and not now:
        return [f"the model {before['name']} is gone"], []
    if now and not before:
        return [], [f"the model {now['name']} is new"]
    def items(m):
        return {f"{k[:-1]} {x['name']}": (x.get("expression"), x.get("table")) for k in ("measures", "dimensions") for x in m["definition"].get(k) or []}
    a, b = items(before), items(now)
    return ([f"{k} is gone" for k in a if k not in b] + [f"{k} changed" for k in a if k in b and a[k] != b[k]],
            [f"{k} is new" for k in b if k not in a])


# ── review ──────────────────────────────────────────────────────────────────────────────────────────────────────────
def _ready(p: dict):
    if not p["tables"]:
        raise ApiError("Add at least one table first.")
    if not (p.get("description") or "").strip():
        raise ApiError("Describe the product first: what it holds and who it's for.")
    if not (p.get("terms") or "").strip():
        raise ApiError("Write its acceptable-use terms first: consumers accept them to get access.")
    if domain(p) is None:
        raise ApiError("Put the workspace in a domain first: a product is warranted by its domain.")
    try:
        untold = [g for g in gaps(p) if not g["told"]]
    except ApiError:
        untold = []
    if untold:
        raise ApiError("Say how subscribers move to the new version: " + "; ".join(_gap_text(g) for g in untold[:8])
                       + " (renamed to, made from, or removed with a note: the draft's What changed).")


def send(user, p: dict) -> dict:
    """Ask the domain to review the draft."""
    if p["status"] == "published":
        raise ApiError("Nothing changed since the last version.")
    if p["status"] == "review":
        raise ApiError("It's in review already.")
    _ready(p)
    db.x("update products set status='review', sent_by_sub=?, sent_by=?, sent_at=?, answer=null, answered_by=null where id=?",
         user.sub, getattr(user, "name", "") or user.username, time.time(), p["id"])
    return get(p["id"])


def decline(user, p: dict, reason: str) -> dict:
    if p["status"] != "review":
        raise ApiError("It isn't in review.")
    reason = _clean(reason, 2000)
    if not reason:
        raise ApiError("Say why, so they know what to change.")
    db.x("update products set status='draft', answer=?, answered_by=? where id=?", reason, getattr(user, "name", "") or user.username, p["id"])
    return get(p["id"])


# ── versions ────────────────────────────────────────────────────────────────────────────────────────────────────────
def interface(p: dict) -> dict[str, list[list[str]]]:
    """{table: [[column, type]]} the draft would publish: its columns as Studio knows them now."""
    from . import contracts
    out = {}
    for t in p["tables"]:
        known = [[c[0], contracts.spelled(c[1])] for c in columns_of(p["catalog"], t["schema"], t["table"])]
        out[t["table"]] = [c for c in known if t["columns"] is None or c[0] in t["columns"]]
    return out


def bump(before: dict | None, now: dict[str, list[list[str]]], model: dict | None | bool = False) -> tuple[str, list[str]]:
    """("major"|"minor"|"patch", why) going from the last version's interface (and model) to this one. model False: leave
    the model out of it (the warranty's interface check)."""
    from . import contracts
    if before is None:
        return "major", ["first version"]
    old = {t["table"]: t["columns"] for t in before["tables"]}
    why_major, why_minor = [], []
    for table, cols in old.items():
        if table not in now:
            why_major.append(f"{table} is gone")
            continue
        have = {c[0]: c[1] for c in now[table]}
        for n, typ in cols:
            if n not in have:
                why_major.append(f"{table}.{n} is gone")
            elif contracts.kind(have[n]) != contracts.kind(typ):
                why_major.append(f"{table}.{n} is {have[n]}, was {typ}")
        why_minor += [f"{table}.{c[0]} is new" for c in now[table] if c[0] not in {n for n, _ in cols}]
    why_minor += [f"{t} is new" for t in now if t not in old]
    if model is not False:
        mj, mn = model_bump(before.get("model"), model)
        why_major += mj
        why_minor += mn
    if why_major:
        return "major", why_major
    if why_minor:
        return "minor", why_minor
    return "patch", ["nothing a query could notice"]


# ── how to move to a major (what changed, for subscribers: productmigrate.py) ──────────────────────────────────────
def gaps(p: dict, raw: dict | None = None) -> list[dict]:
    """What the draft leaves out that the latest version had (a table, or a column), each with what the owner said about it
    ("told") and names that might be it ("suggest"): what subscribers' items need to know to move."""
    import difflib
    from . import contracts
    left = [8_000]                                                    # (names compared, some 170 µs each: then no more suggestions)

    def like(n: str, among: list[str], least: float) -> list[str]:
        left[0] -= len(among)
        return difflib.get_close_matches(n, among, 3, least) if left[0] >= 0 else []
    before = latest(p["id"])
    if before is None:
        return []
    ch = raw if raw is not None else (p.get("changes") or {})
    t_ch, c_ch = ch.get("tables") or {}, ch.get("columns") or {}
    now = interface(p)
    old = {t["table"]: t["columns"] for t in before["tables"]}
    out = []
    for table, cols in old.items():
        target = (t_ch.get(table) or {}).get("to") or table
        if table not in now and (target == table or target not in now):
            fresh = [t for t in now if t not in old]
            out.append({"table": table, "column": None, "told": t_ch.get(table) if "gone" in (t_ch.get(table) or {}) else None,
                        "suggest": like(table, fresh, 0.4), "options": fresh})
            continue
        have, had = {c[0]: c[1] for c in now[target]}, {x for x, _ in cols}
        fresh = [c for c in have if c not in had]
        for n, typ in cols:
            if n in have:
                continue
            same_kind = [c for c in fresh if contracts.kind(have[c]) == contracts.kind(typ)]
            out.append({"table": table, "column": n, "told": (c_ch.get(table) or {}).get(n),
                        "suggest": like(n, same_kind, 0.5) or like(n, fresh, 0.5),
                        "options": same_kind + [c for c in fresh if c not in same_kind]})
    return out


def _gap_text(g: dict) -> str:
    return f"{g['table']}.{g['column']} is gone" if g["column"] else f"{g['table']} is gone"


def _changes(p: dict, raw) -> dict:
    """The owner's "what changed", checked: {"tables": {old: {"to": new} | {"gone": note}}, "columns": {old table: {old
    column: {"to": new} | {"expr": SQL over the new version's columns} | {"gone": note}}}}. Only what's gone is said."""
    import sqlglot
    from sqlglot import exp
    if isinstance(raw, str):
        try:
            raw = json.loads(raw or "{}")
        except ValueError:
            raise ApiError("What changed: JSON like {\"columns\": {\"customers\": {\"phone\": {\"to\": \"phone_number\"}}}}.") from None
    if not isinstance(raw, dict) or set(raw) - {"tables", "columns"}:
        raise ApiError('What changed: {"tables": {...}, "columns": {...}}.')
    before = latest(p["id"])
    if before is None:
        raise ApiError("A first version has nothing to move from.")
    now = interface(p)
    old = {t["table"]: [c[0] for c in t["columns"]] for t in before["tables"]}
    out: dict = {"tables": {}, "columns": {}}
    for table, x in (raw.get("tables") or {}).items():
        if table not in old:
            raise ApiError(f"{table} isn't in {before['version']}.")
        if not isinstance(x, dict) or len(x) != 1 or next(iter(x)) not in ("to", "gone"):
            raise ApiError(f'{table}: {{"to": "new table"}} or {{"gone": "what to use instead"}}.')
        if "to" in x:
            if x["to"] not in now or x["to"] in old:
                raise ApiError(f"{table} renamed to {x['to']}: that's a table the new version adds.")
            out["tables"][table] = {"to": x["to"]}
        else:
            note = _clean(x["gone"], 1000)
            if not note:
                raise ApiError(f"{table} removed: say what subscribers use instead.")
            out["tables"][table] = {"gone": note}
    for table, cols in (raw.get("columns") or {}).items():
        if table not in old:
            raise ApiError(f"{table} isn't in {before['version']}.")
        target = out["tables"].get(table, {}).get("to") or table
        if target not in now:
            raise ApiError(f"{table} isn't in the new version: say where it went (tables) first.")
        have = [c[0] for c in now[target]]
        for col, x in (cols or {}).items():
            if col not in old[table]:
                raise ApiError(f"{table}.{col} isn't in {before['version']}.")
            if col in have:
                raise ApiError(f"{table}.{col} is still there: only what's gone needs saying.")
            if not isinstance(x, dict) or len(x) != 1 or next(iter(x)) not in ("to", "expr", "gone"):
                raise ApiError(f'{table}.{col}: {{"to": "new column"}}, {{"expr": "SQL over the new columns"}} or {{"gone": "what to use instead"}}.')
            k, v = next(iter(x.items()))
            if k == "to":
                if v not in have or v in old[table]:
                    raise ApiError(f"{table}.{col} renamed to {v}: that's a column the new version adds to {target}.")
                out["columns"].setdefault(table, {})[col] = {"to": v}
            elif k == "expr":
                try:
                    e = sqlglot.parse_one(str(v), read="trino")
                except sqlglot.errors.SqlglotError as err:
                    raise ApiError(f"{table}.{col}: the expression doesn't read as SQL ({str(err)[:200]}).") from None
                if any(isinstance(n, (exp.Select, exp.Subquery, exp.Table)) for n in e.walk()):
                    raise ApiError(f"{table}.{col}: an expression over the row's columns, not a query.")
                unknown = sorted({c.name for c in e.find_all(exp.Column)} - set(have))
                if unknown:
                    raise ApiError(f"{table}.{col}: {', '.join(unknown)} isn't a column of {target} in the new version.")
                if not list(e.find_all(exp.Column)):
                    raise ApiError(f"{table}.{col}: made from which of the new columns?")
                out["columns"].setdefault(table, {})[col] = {"expr": e.sql(dialect="trino")}
            else:
                note = _clean(v, 1000)
                if not note:
                    raise ApiError(f"{table}.{col} removed: say what subscribers use instead.")
                out["columns"].setdefault(table, {})[col] = {"gone": note}
    return {k: v for k, v in out.items() if v}


def _told(p: dict, before: dict | None, now) -> dict:
    """The changes kept with a major: what the owner said about what's gone (a rename of a table counts too)."""
    ch = p.get("changes") or {}
    if before is None or not ch:
        return {}
    gone = {(g["table"], g["column"]) for g in gaps(p, ch)}
    out = {"tables": {t: x for t, x in (ch.get("tables") or {}).items() if (t, None) in gone or "to" in x},
           "columns": {t: {c: x for c, x in cols.items() if (t, c) in gone} for t, cols in (ch.get("columns") or {}).items()}}
    out["columns"] = {t: c for t, c in out["columns"].items() if c}
    return {k: v for k, v in out.items() if v}


def next_version(before: dict | None, kind: str) -> tuple[int, int, int]:
    if before is None:
        return 1, 0, 0
    if kind == "major":
        return before["major"] + 1, 0, 0
    if kind == "minor":
        return before["major"], before["minor"] + 1, 0
    return before["major"], before["minor"], before["patch"] + 1


def if_gone(p: dict) -> dict | None:
    """What leaving out a table or column of the latest version makes of the next one, by the same rule as publishing (bump):
    {"now": "1.0", "next": "2.0.0", "tables": {table: [columns]}} of those that make a new major. None before a first version."""
    v = latest(p["id"])
    if v is None:
        return None
    was = {t["table"]: t["columns"] for t in v["tables"]}
    major = lambda now: bump(v, now)[0] == "major"                                                   # noqa: E731
    return {"now": f"{v['major']}.{v['minor']}", "next": ".".join(map(str, next_version(v, "major"))),
            "tables": {f"{t['schema']}.{t['table']}".lower(): [c[0] for c in t["columns"]
                                                               if major({**was, t["table"]: [x for x in t["columns"] if x[0] != c[0]]})]
                       for t in v["tables"] if major({k: c for k, c in was.items() if k != t["table"]})}}


def view_name(table: str, major: int, minor: int) -> str:
    return f"{table}__v{major}_{minor}"


def model_copy_name(p: dict, major: int, minor: int) -> str:
    """A subscribing workspace's copy of a version's model (semantic model names: lowercase, digits, _)."""
    base = re.sub(r"[^a-z0-9_]", "_", p["slug"].lower())
    return f"{'p_' if not base[:1].isalpha() else ''}{base}_v{major}_{minor}"


def view_schema(p: dict) -> str:
    return f"product_{p['slug']}"


def _same_as_latest(p: dict) -> bool:
    v = latest(p["id"])
    if v is None:
        return False
    try:
        model = _model_now(p)
    except ApiError:
        return False
    return (bump(v, interface(p), model)[0] == "patch" and [t["table"] for t in v["tables"]] == [t["table"] for t in p["tables"]]
            and (model or {}).get("definition") == (v.get("model") or {}).get("definition")
            and (v.get("description") or "") == (p.get("description") or "") and v["warranty"] == p["warranty"]
            and (v.get("terms") or "") == (p.get("terms") or "") and v["tags"] == p["tags"])


def _q(*parts) -> str:
    return ".".join('"' + str(x).replace('"', '""') + '"' for x in parts)


def view_sql(p: dict, table: dict, cols: list[list[str]], major: int, minor: int) -> str:
    return (f"CREATE OR REPLACE VIEW {_q(p['catalog'], view_schema(p), view_name(table['table'], major, minor))} SECURITY INVOKER AS "
            f"SELECT {', '.join(_q(c[0]) for c in cols)} FROM {_q(p['catalog'], table['schema'], table['table'])}")


async def _run(p: dict, user, sqls: list[str]):
    """As the workspace's identity (a reviewer needn't be a member), else as this person when they may write there."""
    from . import maintenance, pipelines as pl, services as svc
    if pl.identity(p["project_id"]) is not None:
        tok = maintenance.Token(p["project_id"])
        for s in sqls:
            await maintenance._sql(tok, s, p["catalog"])
        return
    from . import nbstore
    _, write = await nbstore.access(user, p["project_id"])
    if not write:
        raise ApiError("The workspace has no identity to make the product's views as, and you can't write there: "
                       "ask someone who can to publish it.")
    for s in sqls:
        await svc.run_sql(user, s, p["catalog"])


async def _checker(p: dict, user):
    """Who checks a model against the product's views: the workspace's identity (a reviewer needn't read the data), else the person."""
    from . import maintenance, pipelines as pl
    if pl.identity(p["project_id"]) is not None:
        import types
        return types.SimpleNamespace(token=await maintenance.Token(p["project_id"]).get(), username="data product", sub="studio", name="Studio")
    return user


async def publish(user, p: dict, note: str = "") -> dict:
    """Publish the draft as its next version (the caller checked this person may: powers review or self_publish)."""
    from . import datagov
    if p["status"] == "published":
        raise ApiError("Nothing changed since the last version.")
    _ready(p)
    from . import productviews
    if any(productviews.is_view(p["catalog"], t["schema"], t["table"]) for t in p["tables"]):
        await productviews.try_refresh(p["project_id"], force=True)  # (views as they are now: their columns, what they read)
        if own := productviews.own_views_read(p, p["tables"]):
            raise ApiError(f"{own[0]} is this product's own view: a product can't be built on itself.")
    for t in p["tables"]:                                          # (columns as they are now, not as last remembered)
        if productviews.is_view(p["catalog"], t["schema"], t["table"]):
            continue
        src = datagov.shortcut_source(p["catalog"], t["schema"], t["table"])
        try:
            await datagov.reload_columns(*(src[1] if src else (p["catalog"], t["schema"], t["table"])))
        except Exception:                                         # noqa: BLE001 — what Studio knows will do
            pass
    now = interface(p)
    for t in p["tables"]:
        if not now[t["table"]]:
            raise ApiError(f"{t['schema']}.{t['table']} has none of the product's columns any more.")
        if t["columns"] and len(now[t["table"]]) < len(t["columns"]):
            gone = set(t["columns"]) - {c[0] for c in now[t["table"]]}
            raise ApiError(f"{t['schema']}.{t['table']} no longer has {', '.join(sorted(gone))}: take them off the product first.")
    before = latest(p["id"])
    model = _model_now(p)
    kind, _why = bump(before, now, model)
    major, minor, patch = next_version(before, kind)
    tables = [{"schema": t["schema"], "table": t["table"], "columns": now[t["table"]], "view": view_name(t["table"], major, minor)} for t in p["tables"]]
    definer = False
    if kind != "patch":
        if cant_subscribe(p, tables):                                # (no other workspace can read it: its views run as their reader)
            await _run(p, user, [f"CREATE SCHEMA IF NOT EXISTS {_q(p['catalog'], view_schema(p))}"]
                       + [view_sql(p, t, now[t["table"]], major, minor) for t in p["tables"]])
        else:                                                        # (they run as the workspace: productdefiner.py)
            from . import productdefiner
            await productdefiner.make_version(p, {"major": major, "minor": minor, "tables": tables})
            definer = True
    if model is not None:                                            # (checked against this version's views: what it may read)
        from . import semantic
        d, types = await semantic.checked(await _checker(p, user), p["project_id"], model_at(model, p["catalog"], p, major, minor))
        model = {**model, "types": types}
    self_pub = p["status"] != "review" or _own_work(user, p)
    who = getattr(user, "name", "") or user.username
    version = f"{major}.{minor}.{patch}"
    told = _told(p, before, now) if kind == "major" else {}
    up = built_on(p, p["tables"])
    db.x("insert into product_versions (product_id, version, major, minor, patch, tables, description, warranty, terms, tags, note, published_by,"
         " published_by_sub, reviewed_by, self_published, at, model, changes, upstream) values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", p["id"], version,
         major, minor, patch, json.dumps(tables), p.get("description") or "", json.dumps(p["warranty"]), p.get("terms") or "", json.dumps(p["tags"]),
         _clean(note, 2000), who, user.sub, None if self_pub else who, 1 if self_pub else 0, time.time(), json.dumps(model) if model else None,
         json.dumps(told) if told else None, json.dumps(up) if up else None)
    db.x("update products set status='published', answer=null, answered_by=?, changes=null where id=?", None if self_pub else who, p["id"])
    if definer:                                                      # (its product rules on the new views too, now it's a version)
        from . import productdefiner, tablesecurity
        if productdefiner.sync_rules():
            await tablesecurity.refresh([p["project_id"]])
    from . import readiness
    return {**get(p["id"]), "published": version, "kind": kind, **({"not_ready": r} if (r := readiness.of_product(p)) else {})}


def built_on(p: dict, tables: list[dict]) -> list[dict]:
    """The products a product's views read (its upstream), as kept with a version: [{"product_id", "product", "version"}]
    (version: the major.minor of the producer's subscription views they read)."""
    from . import productviews
    try:
        return [{k: x[k] for k in ("product_id", "product", "version")} for x in productviews.upstream(p, tables)]
    except ApiError:
        return []


def cant_subscribe(p: dict, tables: list[dict]) -> str | None:
    """Why no other workspace could subscribe to these tables of the product (a table shortcut, a view reading another
    lakehouse directly), or None: said on the draft and the version, before anyone asks for it."""
    from . import productsubs
    try:
        return productsubs.blocked(p, {"tables": tables}) if tables else None
    except Exception:                                              # noqa: BLE001 — not knowing isn't a reason
        return None


def out(p: dict, see_draft: bool = False) -> dict:
    """What a product says about itself (pages and MCP)."""
    from . import datagov
    v = latest(p["id"])
    d = datagov.domain_of(p["project_id"])
    from . import productlife
    lines = productlife.lines(p["id"]) if v else []
    status = ("Retired" if lines and all(x["state"] == "retired" for x in lines) else
              "Ending" if lines and all(x["state"] != "live" for x in lines) else STATUSES.get(p["status"], p["status"]))
    o = {"id": p["id"], "name": p["name"], "slug": p["slug"], "status": status,
         "domain": d["name"] if d else None, "owner": p["owner_name"], "workspace_id": p["project_id"], "lakehouse": p["catalog"],
         "schema": view_schema(p), "public": bool(p.get("public"))}
    if v:
        c = cert(p)
        o["certification"] = ({"state": "certified" if not c["expired"] else "certification ran out", "by": c["who"], "until": c["until"],
                               "reason": c["reason"]} if c["state"] == "certified" else {"state": "promoted", "by": c["who"]}
                              if c["state"] == "promoted" else {"state": "uncertified"})
    if v:
        from . import productwarranty as pw
        st = pw.shown(p)
        o["warranty_status"] = {"state": st["label"], "problems": [x["text"] for x in st["problems"]], "since": st["since"],
                                "measured": st["checked"], "owner_left": st["owner_left"]}
    if v:
        o["version"] = {"version": v["version"], "description": v["description"], "terms": v["terms"],
                        "tags": [TAGS[t] for t in v["tags"] if t in TAGS], "warranty": v["warranty"],
                        "published": v["at"], "published_by": v["published_by"], "reviewed_by": v["reviewed_by"] or "published without review",
                        "tables": [{"name": t["table"], "query_as": f"{p['catalog']}.{view_schema(p)}.{t['view']}", "columns": t["columns"]} for t in v["tables"]]}
        if v.get("model"):
            m = v["model"]["definition"]
            o["version"]["model"] = {"name": v["model"]["name"], "measures": [{"name": x["name"], "description": x.get("description") or "", "format": x.get("format") or ""}
                                                                             for x in m.get("measures") or []],
                                     "dimensions": [x["name"] for x in m.get("dimensions") or []],
                                     "subscribers_get": f"a read-only semantic model {model_copy_name(p, v['major'], v['minor'])} in their workspace"}
        if v.get("changes"):
            o["version"]["changes"] = v["changes"]
        if v.get("upstream"):                                        # (its views read these products: subscribing asks for them too)
            o["version"]["built_on"] = [{"product": x["product"], "version": x["version"]} for x in v["upstream"]]
        if why := cant_subscribe(p, v["tables"]):
            o["version"]["cant_subscribe"] = why
        from . import productdefiner                                 # (who its views run as: subscribers read them, nothing underneath)
        try:
            o["version"]["views_run_as"] = ("the workspace (owner's rights): subscribers are granted its views only; the rules of what they "
                                            "read hold on them per reader" if productdefiner.ready(p, v) else
                                            "their reader: other workspaces can't subscribe to it" if why else
                                            "their reader, NOT switched yet: its subscribers still read the tables underneath (see access_problems)")
            if probs := productdefiner.problems(p):
                o["access_problems"] = [{"version": x["version"], "view": x["view"], "problem": x["problem"]} for x in probs]
        except Exception:                                            # noqa: BLE001 — (not set up)
            pass
        o["versions"] = [{"version": x["version"], "published": x["at"], "reviewed_by": x["reviewed_by"] or "published without review",
                          "note": x["note"], **({"changes": x["changes"]} if x.get("changes") else {})} for x in versions(p["id"])]
    if see_draft:
        from . import productwarranty as pw
        o["checks_available"] = [{"id": c["id"], "table": c["table"], "check": c["text"]} for c in pw.checks_for(p)]
    if see_draft and p["status"] != "published":
        o["draft"] = {"model_id": p.get("model_id"), "description": p["description"], "terms": p["terms"], "tags": p["tags"], "warranty": p["warranty"],
                      "tables": [f"{t['schema']}.{t['table']}" + (f" ({', '.join(t['columns'])})" if t["columns"] else "") for t in p["tables"]],
                      "sent_by": p.get("sent_by") if p["status"] == "review" else None, "sent_back": p.get("answer")}
        if p.get("changes"):
            o["draft"]["changes"] = p["changes"]
        if up := built_on(p, p["tables"]):
            o["draft"]["built_on"] = [{"product": x["product"], "version": x["version"]} for x in up]
        if why := cant_subscribe(p, p["tables"]):
            o["draft"]["cant_subscribe"] = why
        from . import readiness
        if r := readiness.of_product(p):                             # (warned, not blocking: the reviewer decides)
            o["draft"]["not_ready"] = r
        if p["tables"]:
            try:
                o["draft"]["next"] = dict(zip(("kind", "why"), bump(v, interface(p), _model_now(p))))
                g = gaps(p)
                if g:
                    o["draft"]["what_changed"] = [{"gone": f"{x['table']}.{x['column']}" if x["column"] else x["table"], "told": x["told"],
                                                   "maybe": x["suggest"], "new": x["options"]} for x in g]
            except Exception:                                      # noqa: BLE001
                pass
    return o

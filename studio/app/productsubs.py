"""Subscribing to data products (docs/data-products.md).

- The subscriber is a workspace. Someone who may write there asks for a product's major version (it gets the newest
  minor; patches flow through, and a new minor, which only adds, moves it along: productlife.follow) into one of its
  lakehouses, accepting the product's acceptable-use terms on the workspace's behalf: Studio
  records who, when, and which terms.
- The product owner approves or declines. A public product needs no approval: accepting the terms is enough.
- Active: the workspace (everyone there and its identity) is granted the version's views in the producer's lakehouse,
  which run as the producing workspace (productdefiner.py), never the tables underneath: a column or row left out of a
  product can't be read. The tables' row and column rules are restated on those views and hold for each reader. The
  workspace's lakehouse gets its own views in its schema product_<slug>: `<table>__v<major>_<minor>`, reading the
  producer's (as their reader). A version whose views couldn't be switched (productdefiner.problems) keeps the old way
  for the subscriptions it already has: its tables shared whole (product_shares), listed loudly for its owner; nobody new
  subscribes to it.
- A product holding a table shortcut (another workspace's table) can't be subscribed to yet: that table's own workspace
  would have to share it.
- Ended by the subscribing workspace, the product owner or the domain's owners (the last two with a reason, mailed to
  the workspace's admins): the views go, and the grants and shares only subscriptions needed.
- When a later version changes the terms, the workspace is asked to accept them again (shown, not enforced, yet).
- A product built on other products (its views read their subscription views: the version's upstream, productviews.py):
  approving a subscription to it asks for the subscribing workspace's own subscriptions to the upstream products (or
  reuses those it has), each answered by its own owner on its own terms; it is "waiting" until all of them are active,
  then becomes active itself (each owner decides who uses their product; inside, the producer's view reads the upstream
  ones as the producing workspace). Ending an upstream subscription that another one needs is allowed, with a warning
  (and the governance to-do lists the broken one).
"""
import hashlib
import json
import logging
import time

from . import db, products as pr
from .services import ApiError

log = logging.getLogger("studio.productsubs")
SCHEMA = """
create table if not exists product_subs (id integer primary key autoincrement, product_id integer, to_pid text, lakehouse text,
  major integer, minor integer, status text, terms_version text, terms_hash text, accepted_by_sub text, accepted_by text,
  accepted_at real, note text, decided_by text, decided_at real, answer text, ended_by text, ended_at real, end_reason text,
  views text);
create table if not exists product_shares (sub_id integer, catalog text, schema_name text, table_name text, to_pid text,
  primary key (sub_id, catalog, schema_name, table_name));
create table if not exists product_sub_needs (sub_id integer, product_id integer, primary key (sub_id, product_id));
"""
STATUSES = {"requested": "Requested", "waiting": "Approved, waiting for the products it's built on", "active": "Active",
            "declined": "Declined", "ended": "Ended", "retired": "Retired (its version)"}
OPEN = ("requested", "waiting", "active")              # (a workspace has at most one of these per product)
BY = "data product"                                   # (table_shares.by: shares Studio made for subscriptions)


def init():
    pr.init()
    with db.conn() as c:
        c.executescript(SCHEMA)
        have = {r[1] for r in c.execute("pragma table_info(products)")}
        if "public" not in have:
            c.execute("alter table products add column public integer default 0")
        subs = {r[1] for r in c.execute("pragma table_info(product_subs)")}
        if "busy" not in subs:                                       # (a change under way: _claim)
            c.execute("alter table product_subs add column busy text")
            c.execute("alter table product_subs add column busy_at real")
    from . import productdefiner
    productdefiner.init()                                            # (views that run as the workspace; subscriptions switched to them)


BUSY_FOR = 900                                       # seconds: a claim older than this was left by a Studio that stopped mid-way


def _claim(s: dict, statuses=None) -> str:
    """One change at a time: approving, activating, declining, ending (withdrawing) and moving a subscription each claim it
    first, while it still has the status they read (else two of them race: a withdrawn request becomes active with its
    shares and views, or an end tears down what an activation is making). The loser is told; the winner releases it."""
    import secrets
    statuses = tuple(statuses or (s["status"],))
    tok, now = secrets.token_hex(8), time.time()
    if not db.claim(f"update product_subs set busy=?, busy_at=? where id=? and status in ({','.join('?' * len(statuses))}) "
                    "and (busy is null or busy_at < ?)", tok, now, s["id"], *statuses, now - BUSY_FOR):
        raise ApiError("Someone is changing this subscription right now, or just changed it: look again in a moment.")
    return tok


def _release(sid: int, tok: str):
    db.x("update product_subs set busy=null, busy_at=null where id=? and busy=?", sid, tok)


def _hash(text: str) -> str:
    return hashlib.sha256((text or "").strip().encode()).hexdigest()[:16]


def _row(r: dict) -> dict:
    s = dict(r)
    s["views"] = json.loads(s["views"]) if s.get("views") else []
    s["version"] = f"{s['major']}.{s['minor']}"
    return s


def get(sid: int) -> dict:
    r = db.q("select * from product_subs where id=?", int(sid))
    if not r:
        raise ApiError("No such subscription.")
    return _row(r[0])


def of_product(product_id: int, statuses=OPEN) -> list[dict]:
    marks = ",".join("?" * len(statuses))
    return [_row(r) for r in db.q(f"select * from product_subs where product_id=? and status in ({marks}) order by accepted_at", product_id, *statuses)]


def of_workspaces(pids, statuses=("requested", "waiting", "active", "declined", "retired")) -> list[dict]:
    pids = list(pids)
    if not pids:
        return []
    return [_row(r) for r in db.q(f"select * from product_subs where to_pid in ({','.join('?' * len(pids))}) and status in ({','.join('?' * len(statuses))})"
                                  " order by accepted_at desc", *pids, *statuses)]


def current(product_id: int, to_pid: str) -> dict | None:
    r = db.q("select * from product_subs where product_id=? and to_pid=? and status in ('requested', 'waiting', 'active')", product_id, to_pid)
    return _row(r[0]) if r else None


def is_public(p: dict) -> bool:
    return bool(p.get("public"))


def version_of(p: dict, major: int, minor: int) -> dict:
    """The newest published version of major.minor (patches never change what a query sees)."""
    for v in pr.versions(p["id"]):
        if (v["major"], v["minor"]) == (major, minor):
            return v
    raise ApiError(f"{p['name']} has no version {major}.{minor}.")


def pick_version(p: dict, version: str = "") -> dict:
    """The version asked for (major.minor), or the newest live one; never a deprecated or retired one."""
    from . import productlife
    if pr.latest(p["id"]) is None:
        raise ApiError(f"{p['name']} isn't published yet.")
    if not str(version or "").strip():
        x = productlife.suggest(p)
        if x is None:
            raise ApiError(f"Every version of {p['name']} is deprecated or retired.")
        return version_of(p, x["major"], x["minor"])
    major, minor = productlife._mm(version)
    if (x := productlife.older_minor(p, major, minor)) is not None:     # (a subscription follows its major: the newest minor)
        major, minor = x["major"], x["minor"]
    v = version_of(p, major, minor)
    productlife.subscribable(p, major, minor)
    return v


def blocked(p: dict, v: dict) -> str | None:
    """Why this version can't be subscribed to, or None."""
    from . import datagov, productviews
    held = [t["table"] for t in v["tables"] if datagov.shortcut_source(p["catalog"], t["schema"], t["table"])]
    if held:
        return (f"{', '.join(held)} {'is' if len(held) == 1 else 'are'} another workspace's table (a shortcut): subscribing needs that "
                "workspace to share it, which Studio can't ask for yet. Ask the product's owner.")
    views = [t for t in v["tables"] if productviews.is_view(p["catalog"], t["schema"], t["table"])]
    return productviews.why_not(p, views) if views else None


def terms_changed(s: dict, p: dict) -> bool:
    v = pr.latest(p["id"])
    return bool(v and s["status"] == "active" and s["terms_hash"] != _hash(v["terms"]))


# ── asking ──────────────────────────────────────────────────────────────────────────────────────────────────────────
async def request(user, p: dict, to_pid: str, lakehouse: str, version: str = "", accept: bool = False, note: str = "") -> dict:
    """Ask for a product into a workspace's lakehouse (the caller checked this person may write in to_pid), accepting its
    terms. A public product's subscription is active at once."""
    from . import lakefiles, tenant
    tenant.require("sharing")
    v = pick_version(p, version)
    if to_pid == p["project_id"]:
        raise ApiError("Its own workspace reads its tables already.")
    if lakefiles.project_of(lakehouse) != to_pid:
        raise ApiError(f"No lakehouse {lakehouse!r} in that workspace.")
    if not accept:
        raise ApiError("Accept the product's terms for the workspace first: they say what the data may be used for.")
    if why := blocked(p, v):
        raise ApiError(why)
    if (had := current(p["id"], to_pid)) is not None:
        raise ApiError(f"That workspace {'subscribes to' if had['status'] == 'active' else 'has asked for'} {p['name']} already "
                       f"({had['version']}).")
    who = getattr(user, "name", "") or user.username
    sid = db.x("insert into product_subs (product_id, to_pid, lakehouse, major, minor, status, terms_version, terms_hash, accepted_by_sub,"
               " accepted_by, accepted_at, note) values (?,?,?,?,?,?,?,?,?,?,?,?)", p["id"], to_pid, lakehouse, v["major"], v["minor"],
               "requested", v["version"], _hash(v["terms"]), user.sub, who, time.time(), " ".join(str(note or "").split())[:1000])
    if is_public(p):
        try:
            return await approve(user, get(sid), p, "public")
        except Exception:
            db.x("delete from product_subs where id=?", sid)
            db.x("delete from product_sub_needs where sub_id=?", sid)
            raise
    await _mail_owner(p, get(sid), who)
    return get(sid)


# ── products built on products (their upstream) ─────────────────────────────────────────────────────────────────────
def upstream(p: dict, s: dict) -> list[dict]:
    """The products a subscription's version is built on: [{"product_id", "product", "version"}]."""
    try:
        return version_of(p, s["major"], s["minor"]).get("upstream") or []
    except ApiError:
        return []


async def _needs(user, s: dict, p: dict, v: dict) -> list[dict]:
    """The subscribing workspace's subscriptions to the products the version is built on: the ones it has (any lakehouse,
    any version: they share the upstream product's tables with the workspace), else asked for now into the same
    lakehouse, at the version the product's views read (else the newest live one), with the terms accepted by whoever
    accepted this one's (the request listed them). Public ones are active at once; the others wait for their owners."""
    out = []
    for up in v.get("upstream") or []:
        try:
            q = pr.get(up["product_id"])
        except ApiError:
            raise ApiError(f"{p['name']} is built on {up['product']}, which is gone: ask its owner.") from None
        if q["project_id"] == s["to_pid"]:
            continue                                                 # (the workspace's own product: it reads its tables)
        db.x("insert or ignore into product_sub_needs values (?,?)", s["id"], q["id"])
        had = current(q["id"], s["to_pid"])
        if had is None:
            try:
                uv = pick_version(q, up.get("version") or "")
            except ApiError:
                uv = pick_version(q)
            if why := blocked(q, uv):
                raise ApiError(f"{q['name']}: {why}")
            sid = db.x("insert into product_subs (product_id, to_pid, lakehouse, major, minor, status, terms_version, terms_hash, accepted_by_sub,"
                       " accepted_by, accepted_at, note) values (?,?,?,?,?,?,?,?,?,?,?,?)", q["id"], s["to_pid"], s["lakehouse"], uv["major"], uv["minor"],
                       "requested", uv["version"], _hash(uv["terms"]), s["accepted_by_sub"], s["accepted_by"], time.time(),
                       f"For {p['name']} {s['version']}, which is built on it.")
            had = get(sid)
            if is_public(q):
                had = await approve(user, had, q, "public")
            else:
                await _mail_owner(q, had, s["accepted_by"] or "")
        out.append({**had, "product": q["name"]})
    return out


def needs(s: dict) -> list[dict]:
    """What a subscription needs of the workspace's subscriptions to the products it's built on: [{"product", "product_id",
    "status": the workspace's subscription's status, or None (it has none)}]."""
    out = []
    for r in db.q("select product_id from product_sub_needs where sub_id=?", s["id"]):
        try:
            q = pr.get(r["product_id"])
        except ApiError:
            continue
        had = current(q["id"], s["to_pid"])
        out.append({"product": q["name"], "product_id": q["id"], "status": had["status"] if had else None})
    return out


def broken(pids) -> list[dict]:
    """Active subscriptions of these workspaces that need a subscription the workspace no longer has (it was ended):
    [{"sub", "product", "missing": [product names]}]: their views fail for the workspace's readers."""
    out = []
    for s in of_workspaces(pids, ("active", "waiting")):
        gone = [x["product"] for x in needs(s) if x["status"] is None]
        if gone:
            try:
                name = pr.get(s["product_id"])["name"]
            except ApiError:
                continue
            out.append({"sub": s, "product": name, "missing": gone})
    return out


async def approve(user, s: dict, p: dict, decided_by: str) -> dict:
    """The owner's yes (or a public product's): active now, or, when the version is built on other products, "waiting"
    until the workspace's subscriptions to those are active (asked for here when it has none). Approving a waiting one
    again tries again (its upstream became active, but making it active failed then: the reason is said now)."""
    from . import productlife
    if s["status"] not in ("requested", "waiting"):
        raise ApiError("It isn't waiting for an answer.")
    productlife.subscribable(p, s["major"], s["minor"])              # (deprecated or retired meanwhile: no new subscriptions)
    v = version_of(p, s["major"], s["minor"])
    if why := blocked(p, v):
        raise ApiError(why)
    tok = _claim(s)
    try:
        ups = await _needs(user, s, p, v)
        go = all(x["status"] == "active" for x in ups)
        if not go and s["status"] == "requested":
            db.x("update product_subs set status='waiting', decided_by=?, decided_at=? where id=? and busy=?", decided_by, time.time(), s["id"], tok)
    finally:
        _release(s["id"], tok)
    if go:                                                           # (activate claims it again: still as it was read, or refused)
        return await activate(s, p, s["decided_by"] or decided_by if s["status"] == "waiting" else decided_by, user)
    return get(s["id"])


async def _after_active(s: dict):
    """A subscription became active: the workspace's subscriptions waiting for it (and for nothing else) become active."""
    for r in db.q("select n.sub_id from product_sub_needs n join product_subs d on d.id=n.sub_id where n.product_id=? and d.to_pid=?"
                  " and d.status='waiting'", s["product_id"], s["to_pid"]):
        d = get(r["sub_id"])
        if all(x["status"] == "active" for x in needs(d)):
            try:
                await activate(d, pr.get(d["product_id"]), d["decided_by"] or "")
            except Exception as e:                                   # noqa: BLE001 — it stays waiting; approving again retries
                log.warning("activating subscription %s after its upstream: %s", d["id"], e)


def dependents(s: dict) -> list[dict]:
    """The workspace's other subscriptions that need this one's product (they're built on it)."""
    return [get(r["sub_id"]) for r in db.q("select n.sub_id from product_sub_needs n join product_subs d on d.id=n.sub_id where n.product_id=?"
                                            " and d.to_pid=? and d.id!=? and d.status in ('waiting', 'active')", s["product_id"], s["to_pid"], s["id"])]


def accept_again(user, s: dict, p: dict) -> dict:
    """Accept the current version's terms again (they changed)."""
    v = pr.latest(p["id"])
    db.x("update product_subs set terms_version=?, terms_hash=?, accepted_by_sub=?, accepted_by=?, accepted_at=? where id=?",
         v["version"], _hash(v["terms"]), user.sub, getattr(user, "name", "") or user.username, time.time(), s["id"])
    return get(s["id"])


def decline(user, s: dict, reason: str, statuses=("requested",)) -> dict:
    if s["status"] not in statuses:
        raise ApiError("It isn't waiting for an answer.")
    reason = " ".join(str(reason or "").split())[:1000]
    if not reason:
        raise ApiError("Say why, so they know.")
    now = time.time()
    if not db.claim(f"update product_subs set status='declined', decided_by=?, decided_at=?, answer=? where id=? and status in ({','.join('?' * len(statuses))}) "
                    "and (busy is null or busy_at < ?)", getattr(user, "name", "") or user.username, now, reason, s["id"], *statuses, now - BUSY_FOR):
        raise ApiError("Someone answered this request just now, or it was withdrawn: look again.")
    return get(s["id"])


# ── granting and taking back ────────────────────────────────────────────────────────────────────────────────────────
def _q(*parts) -> str:
    return pr._q(*parts)


async def _share(p: dict, s: dict, t: dict, ops):
    """The table shared with the subscribing workspace (unless shared already), noted as needed by this subscription."""
    from . import audit, dlp, sharing
    schema, table = t["schema"].lower(), t["table"].lower()
    warning = dlp.check_share(p["project_id"], p["catalog"], schema, table, product=True)    # (the private data policy: raises when it blocks)
    if warning:
        audit.record("studio", "", "studio", "Shared unmasked private data", pid=p["project_id"], target=f"{p['catalog']}.{schema}.{table}",
                     detail={"why": warning[:500], "product": p["name"]})
    if not db.q("select 1 from table_shares where catalog=? and schema_name=? and table_name=? and to_pid=?", p["catalog"], schema, table, s["to_pid"]):
        from . import tenant
        tenant.require("sharing")                                    # (every new share: approving, activating, moving, following)
        tid = await sharing._table_id(ops, p["catalog"], schema, table)
        if not tid:
            raise ApiError(f"There's no table {schema}.{table} in {p['catalog']} any more.")
        db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, warehouse_id, table_id, policy) values (?,?,?,?,?,?,?,?,?,?)",
             p["project_id"], p["catalog"], schema, table, s["to_pid"], BY, time.time(), sharing._warehouse(p["catalog"]), tid, "exempt")   # (outside the share policy)
        db.x("delete from table_shares_ended where catalog=? and schema_name=? and table_name=? and to_pid=?", p["catalog"], schema, table, s["to_pid"])
    db.x("insert or ignore into product_shares values (?,?,?,?,?)", s["id"], p["catalog"], schema, table, s["to_pid"])
    await sharing.sync_table(p["catalog"], schema, table, ops)


async def _unshare(s: dict, ops):
    """Shares only subscriptions needed, and none needs any more, go (and the views granted for it)."""
    from . import productviews
    rows = db.q("select * from product_shares where sub_id=?", s["id"])
    db.x("delete from product_shares where sub_id=?", s["id"])
    for r in rows:
        await _unshare_one(r, ops)
    await productviews.unshare(s, ops)


def views_needed(p: dict, v: dict) -> list[tuple[str, str]]:
    """The views of the producer's lakehouse a subscription to this version is granted: the version's own views when they
    run as the workspace (productdefiner.py), else (switching not done yet) the views of the chain underneath."""
    from . import productdefiner, productviews
    if productdefiner.ready(p, v):
        return [(pr.view_schema(p).lower(), str(t["view"]).lower()) for t in v["tables"]]
    r = productviews.reach(p, v["tables"])
    return [(a.lower(), b.lower()) for a, b in r["views"] + r["products"]]


def tables_needed(p: dict, v: dict) -> list[tuple[str, str]]:
    """The producer's tables shared with a subscription to this version: none when its views run as the workspace."""
    from . import productdefiner, productviews
    if productdefiner.ready(p, v):
        return []
    return [(a.lower(), b.lower()) for a, b in productviews.reach(p, v["tables"])["tables"]]


async def drop_base_shares(s: dict, ops, keep=()):
    """The table shares Studio made for this subscription, taken back (a share also made for another reason, or still needed by
    another subscription of the workspace, stays: _unshare_one)."""
    keep = {(a.lower(), b.lower()) for a, b in keep}
    for r in db.q("select * from product_shares where sub_id=?", s["id"]):
        if (r["schema_name"].lower(), r["table_name"].lower()) in keep:
            continue
        db.x("delete from product_shares where sub_id=? and catalog=? and schema_name=? and table_name=?", s["id"], r["catalog"], r["schema_name"], r["table_name"])
        await _unshare_one(r, ops)


async def sweep_shares(ops) -> int:
    """Table shares marked as made for subscriptions (BY) that no subscription needs (no product_shares row): taken back. A
    subscription whose product's views run as its workspace needs none, so one that came back (a forwarding name put back
    with the share it had, say) doesn't stay. The number taken back."""
    import sqlite3
    try:
        rows = db.q("select * from table_shares t where by=? and not exists (select 1 from product_shares x where x.catalog=t.catalog "
                    "and x.schema_name=t.schema_name and x.table_name=t.table_name and x.to_pid=t.to_pid)", BY)
    except sqlite3.OperationalError:
        return 0
    for r in rows:
        log.warning("taking back %s.%s.%s from %s: shared for a subscription, which doesn't need it (any more)", r["catalog"],
                    r["schema_name"], r["table_name"], r["to_pid"])
        await _unshare_one(r, ops)
    return len(rows)


async def grant(p: dict, s: dict, v: dict, ops, switching: bool = False):
    """What the subscription's readers need of the producer's lakehouse. Its views run as the workspace (productdefiner.py):
    the version's views granted, nothing underneath (the private data policy looks at what the views show). Not
    switched yet (a version whose views can't run as the workspace, until its owner fixes it): as before, its tables shared,
    and, for a product holding views, the tables underneath shared and the views of the chain granted."""
    from . import productdefiner, productviews
    if productdefiner.ready(p, v):
        from . import audit, dlp
        want = views_needed(p, v)
        for a, b in want:                                            # (what the view shows: the tables underneath aren't shared)
            warning = dlp.check_product_view(p["project_id"], p["catalog"], a, b)    # (raises when the policy blocks)
            if warning:
                log.warning("subscription %s to %s: %s", s["id"], p["name"], warning)
                audit.record("studio", "", "studio", "Shared unmasked private data", pid=p["project_id"], target=f"{p['catalog']}.{a}.{b}",
                             detail={"why": warning[:500], "product": p["name"], "to": s["to_pid"]})
        if not switching and any(not db.q("select 1 from view_shares where sub_id=? and catalog=? and schema_name=? and view_name=?",
                                          s["id"], p["catalog"], a, b) for a, b in want):
            from . import tenant
            tenant.require("sharing")                                # (every new grant to another workspace, as every new share)
        await productviews.share(s, p["catalog"], want, ops)
        from . import tablesecurity                                  # (the views' rules list the subscriber's people now, not in a minute)
        if any(tablesecurity.has_rules(p["catalog"], a, b) for a, b in want):
            await tablesecurity.refresh([p["project_id"]])
        return
    views = [t for t in v["tables"] if productviews.is_view(p["catalog"], t["schema"], t["table"])]
    for t in views:
        try:
            await productviews.load(p["catalog"], t["schema"], t["table"], ops)
        except ApiError as e:
            log.warning("reading the view %s.%s.%s: %s", p["catalog"], t["schema"], t["table"], e)
    r = productviews.reach(p, v["tables"])
    held = {(t["schema"].lower(), t["table"].lower()) for t in v["tables"]}
    for schema, table in r["tables"]:
        try:
            await _share(p, s, {"schema": schema, "table": table}, ops)
        except ApiError as e:
            if (schema.lower(), table.lower()) in held or not views:
                raise
            raise ApiError(f"{e} ({schema}.{table} isn't in the product itself: its view reads it, and a reader of a view needs the "
                           "whole table underneath, so subscribing shares all of it, columns the view leaves out included.)") from None
    if r["views"] or r["products"]:
        await productviews.share(s, p["catalog"], r["views"] + r["products"], ops)


async def regrant(catalog: str, ops=None) -> int:
    """A workspace's own views were made again (its subscription to another product moved, so they read that product's new
    views): every active subscription to a product of this lakehouse gets what its views read now granted, and the grants
    on what they read before taken back. Subscriptions dealt with."""
    from . import productviews, services as svc
    ops, n = ops or await svc._ops(), 0
    for p in [x for x in pr.all_products() if x.get("catalog") == catalog]:
        for s in of_product(p["id"], ("active",)):
            try:
                v = version_of(p, s["major"], s["minor"])
                await grant(p, s, v, ops)
                want = set(views_needed(p, v))
                for x in db.q("select schema_name, view_name from view_shares where sub_id=? and catalog=?", s["id"], catalog):
                    if (x["schema_name"].lower(), x["view_name"].lower()) not in want:
                        db.x("delete from view_shares where sub_id=? and catalog=? and schema_name=? and view_name=?", s["id"], catalog,
                             x["schema_name"], x["view_name"])
                        await productviews.sync_view(catalog, x["schema_name"], x["view_name"], ops)
                n += 1
            except Exception as e:                                   # noqa: BLE001 — the hourly reconcile tries again
                log.warning("granting %s's views to subscription %s again: %s", p["name"], s["id"], e)
    return n


async def _unshare_one(r: dict, ops):
    """One table's share, when no subscription needs it any more (and Studio made it for one)."""
    from . import sharing
    if db.q("select 1 from product_shares where catalog=? and schema_name=? and table_name=? and to_pid=?", r["catalog"], r["schema_name"], r["table_name"], r["to_pid"]):
        return                                                       # (another subscription still needs it)
    db.x("delete from table_shares where catalog=? and schema_name=? and table_name=? and to_pid=? and by=?",
         r["catalog"], r["schema_name"], r["table_name"], r["to_pid"], BY)
    try:
        await sharing.sync_table(r["catalog"], r["schema_name"], r["table_name"], ops)
    except ApiError as e:
        log.warning("taking back %s.%s.%s from %s: %s", r["catalog"], r["schema_name"], r["table_name"], r["to_pid"], e)


async def _run_in(pid: str, catalog: str, sqls: list[str], user=None):
    """SQL in the subscribing workspace: as its identity, else as the person (who may write there)."""
    from . import maintenance, pipelines as pl, services as svc
    if pl.identity(pid) is not None:
        tok = maintenance.Token(pid)
        for q in sqls:
            await maintenance._sql(tok, q, catalog)
    elif user is not None:
        for q in sqls:
            await svc.run_sql(user, q, catalog)
    else:
        raise ApiError("The subscribing workspace has no identity to make the views as.")


def consumer_views(p: dict, s: dict, v: dict) -> list[tuple[str, str]]:
    """[(view name in the subscriber's lakehouse, its SQL)] for a subscription's version: each reads the producer's view of
    that version, which runs as the producing workspace (its readers are granted that view only); while the version's views
    can't run as the workspace yet, the product's table, as before. The subscriber's own view runs as its reader."""
    from . import productdefiner
    definer = productdefiner.ready(p, v)
    out = []
    for t in v["tables"]:
        name = pr.view_name(t["table"], s["major"], s["minor"])
        src = _q(p["catalog"], pr.view_schema(p), t["view"]) if definer else _q(p["catalog"], t["schema"], t["table"])
        out.append((name, f"CREATE OR REPLACE VIEW {_q(s['lakehouse'], pr.view_schema(p), name)} SECURITY INVOKER AS "
                          f"SELECT {', '.join(_q(c[0]) for c in t['columns'])} FROM {src}"))
    return out


GRANT_WAIT = 30                                       # seconds a new share may take to be seen


async def _fresh_grants(make, wait: float = GRANT_WAIT, every: float = 2):
    """Run make() once a new share's grants are seen: a recent "denied" is remembered for a few seconds (in the WWI test,
    someone who had just tried to read the table waited 6 s), so access denied is tried again until `wait` runs out."""
    import asyncio
    t0 = time.monotonic()
    while True:
        try:
            return await make()
        except Exception as e:                                       # noqa: BLE001 — only access denied is waited out
            if not any(x in str(e) for x in ("PERMISSION_DENIED", "Access Denied")) or time.monotonic() - t0 > wait:
                raise
            await asyncio.sleep(every)


def model_copy(s: dict, p: dict, v: dict):
    """The subscribing workspace's read-only copy of the version's semantic model, over its views (none when the version has
    no model): made, or changed to this version, in place (agents and scorecards keep pointing at it)."""
    from . import semantic
    had = db.q("select id from semantic_models where product_sub_id=?", s["id"])
    if not v.get("model"):
        drop_model_copy(s)
        return None
    name = pr.model_copy_name(p, s["major"], s["minor"])
    if any(x["name"] == name and x.get("product_sub_id") != s["id"] for x in semantic.list_for(s["to_pid"])):
        name = f"{name}_product"                                     # (a model of the workspace's own has that name)
    d = pr.model_at(v["model"], s["lakehouse"], p, s["major"], s["minor"])
    vals = (name, semantic.dumps(d), json.dumps(v["model"].get("types") or {}), f"data product {p['name']}", time.time())
    if had:
        db.x("update semantic_models set name=?, definition=?, types=?, updated_by=?, updated_at=? where id=?", *vals, had[0]["id"])
        return had[0]["id"]
    return db.x("insert into semantic_models (name, definition, types, updated_by, updated_at, project_id, product_sub_id) values (?,?,?,?,?,?,?)",
                *vals, s["to_pid"], s["id"])


def drop_model_copy(s: dict):
    for r in db.q("select id, project_id from semantic_models where product_sub_id=?", s["id"]):
        db.x("delete from semantic_drafts where project_id=? and mid=?", r["project_id"], r["id"])
        db.x("delete from semantic_models where id=?", r["id"])


async def remember_views(p: dict, s: dict, names, ops=None):
    """Note what a subscription's views (just made) say now: what Studio knows of views (productviews) is how a hand-over,
    a move and retiring a forwarding name find their readers, and its refresh leaves product_ schemas alone."""
    from . import productviews
    for n in names:
        try:
            await productviews.load(s["lakehouse"], pr.view_schema(p), n, ops)
        except Exception as e:                                       # noqa: BLE001 — (a note: never in the way)
            log.warning("noting the view %s.%s.%s: %s", s["lakehouse"], pr.view_schema(p), n, e)


async def activate(s: dict, p: dict, decided_by: str, user=None) -> dict:
    """Share the tables and make the views; on failure, what was done is taken back and the subscription stays asked.
    Claimed for the while: a withdrawal or a second approval meanwhile is refused."""
    from . import productlife, services as svc
    if s["status"] not in ("requested", "waiting"):
        raise ApiError("It isn't waiting for an answer.")
    productlife.subscribable(p, s["major"], s["minor"])
    v = version_of(p, s["major"], s["minor"])
    if why := blocked(p, v):
        raise ApiError(why)
    from . import productdefiner                                     # (subscribers read the version's views only: they must run as
    if not await productdefiner.ensure(p, v):                        #  the workspace, with the rules underneath restated on them)
        why = "; ".join(f"{x['view']}: {x['problem']}" for x in productdefiner.problems(p) if x["version"] == s["version"]) or "not made yet"
        raise ApiError(f"{p['name']} {s['version']}'s views don't run as its workspace yet, so nobody new can subscribe: {why} "
                       "(its owner sees this on the product's page).")
    tok = _claim(s)
    try:
        ops = await svc._ops()
        views = consumer_views(p, s, v)
        try:
            await grant(p, s, v, ops)
            await _fresh_grants(lambda: _run_in(s["to_pid"], s["lakehouse"], [f"CREATE SCHEMA IF NOT EXISTS {_q(s['lakehouse'], pr.view_schema(p))}"]
                                                 + [q for _, q in views], user))
        except Exception:
            await _unshare(s, ops)
            raise
        await remember_views(p, s, [n for n, _ in views], ops)
        db.x("update product_subs set status='active', decided_by=?, decided_at=?, views=?, runs_as=? where id=? and busy=?", decided_by, time.time(),
             json.dumps([f"{s['lakehouse']}.{pr.view_schema(p)}.{n}" for n, _ in views]), productdefiner.DEFINER, s["id"], tok)
    finally:
        _release(s["id"], tok)
    model_copy(get(s["id"]), p, v)
    from . import productscore
    productscore.forget(p["id"])
    await _after_active(get(s["id"]))
    return get(s["id"])


async def _drop_views(s: dict, p: dict):
    """The subscription's views, then their schema if nothing else is in it: through the catalog as the platform operator
    (a workspace identity may make views but not drop them; whoever ends it, it ends the same way). Gone already: fine."""
    import urllib.parse
    from . import services as svc, sharing
    ops = await svc._ops()
    wh = sharing._warehouse(s["lakehouse"])
    if not wh:
        return                                                       # (the lakehouse is gone, and its views with it)
    schema = urllib.parse.quote(pr.view_schema(p), safe="")
    for v in s["views"]:
        await svc._rest(ops, "DELETE", f"/{wh}/namespaces/{schema}/views/{urllib.parse.quote(v.split('.')[-1], safe='')}")   # (404: gone)
        db.x("delete from view_defs where catalog=? and schema_name=? and view_name=?", s["lakehouse"], pr.view_schema(p), v.split(".")[-1])
    left = await svc._rest(ops, "GET", f"/{wh}/namespaces/{schema}/views") or {}
    tables = await svc._rest(ops, "GET", f"/{wh}/namespaces/{schema}/tables") or {}
    if not left.get("identifiers") and not tables.get("identifiers"):
        try:
            await svc._rest(ops, "DELETE", f"/{wh}/namespaces/{schema}")
        except ApiError as e:                                        # (the catalog keeps dropped views a while: an empty schema stays)
            if "not empty" not in str(e):
                log.warning("dropping the schema of subscription %s: %s", s["id"], e)


async def end(user, s: dict, p: dict, reason: str = "", by_consumer: bool = False) -> dict:
    """End a subscription (or withdraw a request): its views go, then the shares only it needed."""
    from . import services as svc
    if s["status"] not in OPEN:
        raise ApiError("It has ended already.")
    reason = " ".join(str(reason or "").split())[:1000]
    if not by_consumer and not reason:
        raise ApiError("Say why: the workspace's admins get it by mail.")
    tok = _claim(s)                                                  # (an approval under way finishes first: then it ends)
    try:
        if s["status"] == "active":
            drop_model_copy(s)
            await _drop_views(s, p)
            await _unshare(s, await svc._ops())
            from . import productlife                                # (the dropped views wait in the recycle bin, so the schema
            productlife.drop_schema_later(s["to_pid"], s["lakehouse"], pr.view_schema(p))   # couldn't go yet: now it does)
        who = getattr(user, "name", "") or user.username
        db.x("update product_subs set status='ended', ended_by=?, ended_at=?, end_reason=? where id=? and busy=?", who, time.time(), reason,
             s["id"], tok)
    finally:
        _release(s["id"], tok)
    db.x("delete from product_sub_needs where sub_id=?", s["id"])
    hit = [d for d in dependents(s) if d["status"] == "active"]
    warning = ""
    if hit:                                                          # (allowed: the workspace may have meant it; told, not blocked)
        names = [pr.get(d["product_id"])["name"] for d in hit]
        warning = (f"{', '.join(names)} in this workspace {'is' if len(names) == 1 else 'are'} built on {p['name']}: "
                   f"{'its' if len(names) == 1 else 'their'} views stop working for the workspace's readers until it subscribes to "
                   f"{p['name']} again.")
    if not by_consumer:
        await _mail_admins(s["to_pid"], f"{who} ended your workspace's subscription to {p['name']}",
                           f"{who} ended the subscription to the data product {p['name']} ({s['version']}).\n\nWhy: {reason}\n\n"
                           f"Its views in {s['lakehouse']}.{pr.view_schema(p)} are gone.\n")
    from . import productscore
    productscore.forget(p["id"])
    return {**get(s["id"]), **({"warning": warning} if warning else {})}


# ── who may do what ─────────────────────────────────────────────────────────────────────────────────────────────────
def may_decide(user, p: dict) -> bool:
    """Approve or decline requests, make it public: its owner while they're still in the producing workspace (a domain
    owner too, so it doesn't wait on someone who left). For lists: the owner's leaving as last measured (decides() asks
    the workspace's roles now)."""
    if "owner" in pr._domain_roles(user, p):
        return True
    return user.sub == p["owner_sub"] and not _left_as_measured(p)


def _left_as_measured(p: dict) -> bool:
    try:
        r = db.q("select owner_left from product_status where product_id=?", p["id"])
    except Exception:                                    # noqa: BLE001 — (not measured yet: no table)
        return False
    return bool(r and r[0]["owner_left"])


async def decides(user, p: dict) -> bool:
    """may_decide, with the owner's role in the producing workspace looked up now: an owner who left it no longer
    decides for the product (else they'd approve their new workspace's subscription themselves, or hand it to anyone)."""
    from . import productwarranty
    if "owner" in pr._domain_roles(user, p):
        return True
    return user.sub == p["owner_sub"] and not await productwarranty.owner_left(p)


def may_end(user, p: dict) -> bool:
    """End someone's subscription: the product's owner and the domain's owners (a workspace ends its own: by_consumer)."""
    return may_decide(user, p)


def set_public(p: dict, public: bool):
    if public and pr.latest(p["id"]) is None:
        raise ApiError("Publish it first.")
    if public and not pr.certified(p):
        raise ApiError(f"A public product must be certified first: {p['name']}'s domain owners or stewards certify it "
                       "(the product page's Certification, or certify_product).")
    db.x("update products set public=? where id=?", 1 if public else 0, p["id"])


def to_decide(user) -> list[dict]:
    """Requests waiting for this person (the owner of the product, or one of its domain's owners)."""
    out = []
    for r in db.q("select s.* from product_subs s where s.status='requested'"):
        try:
            p = pr.get(r["product_id"])
        except ApiError:
            continue
        if may_decide(user, p):
            out.append({**_row(r), "product": p})
    return out


# ── mail ────────────────────────────────────────────────────────────────────────────────────────────────────────────
async def _mail_owner(p: dict, s: dict, who: str):
    from . import config, datagov, mailer, people
    if not mailer.enabled():
        return
    try:
        person = next((x for x in await people.people() if x["sub"] == p["owner_sub"]), None)
        names = await datagov.workspace_names(s["to_pid"])
        if person and person.get("email"):
            await mailer.send(p["project_id"], [person["email"]], f"{who} asks for {p['name']}",
                              f"{who} asks for the data product {p['name']} ({s['version']}) for the workspace "
                              f"{names.get(s['to_pid'], s['to_pid'])}, and accepted its terms.\n\n{s['note'] or ''}\n\n"
                              f"{config.PUBLIC_URL}/products/{p['id']}#subscribers\n")
    except Exception as e:                                           # noqa: BLE001 — the request stands
        log.warning("mailing the owner of %s: %s", p["name"], e)


async def asks_for(user, p: dict, s: dict, names: dict) -> dict:
    """What a request means, for who answers it: who asked and as what, how many people get to read it, what they'd see (the
    version's own row rules and masks, worked out for that workspace's people as the query engine will: tablesecurity.resolve),
    and the terms accepted for them. Counts only: who the people are is their workspace's. What can't be worked out is said."""
    from . import dataroles, datagov, productdefiner, sharing, services as svc, tablesecurity as ts
    where = names.get(s["to_pid"], "that workspace")
    v = version_of(p, s["major"], s["minor"])
    # (the terms they accepted, as that version has them; not today's)
    said = next((x["terms"] for x in pr.versions(p["id"]) if x["version"] == s["terms_version"] and _hash(x["terms"]) == s["terms_hash"]), None)
    dom = datagov.domain_of(s["to_pid"])
    tables = v.get("tables") or []
    ncols = sum(len(t["columns"] or []) for t in tables)
    out = {"where": where, "domain": dom["name"] if dom else "", "role": "", "people": None, "pipelines": False, "terms": said,
           "holds": f"{len(tables)} table{'' if len(tables) == 1 else 's'}, {ncols} column{'' if ncols == 1 else 's'}.", "sees": []}
    try:
        roles = await dataroles.workspace_roles(s["to_pid"])
        out["role"] = roles.get(f"oidc~{s['accepted_by_sub']}", "")
        gets = await sharing.readers(await svc._ops(), s["to_pid"])
        own = {f"oidc~{r['sa_user_id']}" for r in db.q("select sa_user_id from identities where project_id=? and coalesce(sa_user_id, '') <> ''", s["to_pid"])}
        there = await dataroles.workspace_roles(p["project_id"])
    except Exception as e:                                           # noqa: BLE001
        log.warning("who a request for %s is for: %s", p["name"], e)
        out["sees"] = ["Who is in the workspace can't be read right now, so what they'd see isn't known."]
        return out
    folk = sorted(m for m in gets if m not in own)
    out["people"], out["pipelines"] = len(folk), bool(own)
    if not productdefiner.ready(p, v):
        out["sees"] = ["Its views don't carry its tables' row rules and masks yet, so what they'd see can't be worked out."]
        return out
    masked, spared, limited, nothing, pipes = {}, {}, {}, {}, False
    ruled = False
    members = ts.member_of()
    for t in tables:
        r = db.q("select definition, types from table_security where catalog=? and schema_name=? and table_name=?", *productdefiner._key(p, t))
        if not r:
            continue
        ruled = True
        d, types = json.loads(r[0]["definition"]), json.loads(r[0]["types"])
        x = ts.resolve(d, types, {m: there.get(m) or "viewer" for m in [*folk, *own]}, {}, [], members)
        for m in folk:
            mine = x["users"].get(m.removeprefix("oidc~")) or {"rows": [], "masks": {}}      # (none: they write in the product's workspace, so no rule holds)
            for c in mine["masks"]:
                masked.setdefault(c, set()).add(m)
            if mine["rows"]:
                (nothing if "false" in mine["rows"] else limited).setdefault(t["table"], set()).add(m)
        for m in own:
            mine = x["users"].get(m.removeprefix("oidc~")) or {"rows": [], "masks": {}}
            pipes = pipes or bool(mine["rows"] or mine["masks"])
        for part in [d, d.get("model") or {}, *(d.get("restated") or [])]:
            for c in part.get("columns") or []:
                spared.setdefault(c["column"], set()).update(c.get("except") or [])
    n = len(folk)

    def who(k: int) -> str:
        return ("for them" if n == 1 else f"for all {n} of them") if k == n else f"for {k} of the {n}"
    if masked:
        from . import groups
        known = {f"group:{g['id']}": g["name"] for g in await groups.visible(user)}
        for k in sorted({len(x) for x in masked.values()}, reverse=True):
            cols = sorted(c for c, x in masked.items() if len(x) == k)
            text = f"{', '.join(cols[:6])}{f' and {len(cols) - 6} more' if len(cols) > 6 else ''} {'stays' if len(cols) == 1 else 'stay'} masked {who(k)}"
            let = set().union(*(spared.get(c, set()) for c in cols))
            if k == n and let and let <= set(known):             # (only groups this person sees are named)
                text += f": nobody there is in {' or '.join(sorted(known[g] for g in let))}"
            out["sees"].append(text + ".")
    out["sees"] += [f"{t}: no rows {who(len(x))}." for t, x in sorted(nothing.items())]
    out["sees"] += [f"{t}: only some rows {who(len(x))}." for t, x in sorted(limited.items())]
    if n and not ruled:
        out["sees"].append("No row rules or masks: they see everything in it.")
    elif n and not (masked or limited or nothing):
        out["sees"].append("Its row rules and masks don't hold for anybody there: they see everything in it.")
    if own and ruled:
        out["sees"].append("Its pipelines are held to rules too." if pipes else "Its pipelines see everything in it.")
    return out


async def _mail_admins(pid: str, subject: str, text: str):
    from . import dataroles, mailer, people
    if not mailer.enabled():
        return
    try:
        roles = await dataroles.workspace_roles(pid)
        everyone = {x["sub"]: x for x in await people.people()}
        to = [everyone[k.removeprefix("oidc~")]["email"] for k, role in roles.items()
              if role == "admin" and everyone.get(k.removeprefix("oidc~"), {}).get("email")]
        if to:
            await mailer.send(pid, to, subject, text)
    except Exception as e:                                           # noqa: BLE001
        log.warning("mailing the admins of %s: %s", pid, e)


def out(s: dict, names: dict | None = None) -> dict:
    names = names or {}
    m = db.q("select name from semantic_models where product_sub_id=?", s["id"])
    o = {"model": m[0]["name"] if m else None, "id": s["id"], "workspace": names.get(s["to_pid"], s["to_pid"]), "workspace_id": s["to_pid"], "lakehouse": s["lakehouse"],
         "version": s["version"], "status": STATUSES.get(s["status"], s["status"]), "terms_accepted_by": s["accepted_by"],
         "terms_version": s["terms_version"], "asked": s["accepted_at"], "note": s["note"], "decided_by": s["decided_by"],
         "answer": s["answer"], "views": s["views"], "ended_by": s["ended_by"], "end_reason": s["end_reason"]}
    if s["status"] == "active":
        o["reads"] = ("the product's views only (they run as the producing workspace)" if s.get("runs_as") == "definer" else
                      "the product's tables underneath, shared whole: not switched yet (the product's page says why)")
    try:
        p = pr.get(s["product_id"])
        up = upstream(p, s)
    except ApiError:
        up = []
    if up:                                                           # (built on other products: the workspace subscribes to them too)
        o["built_on"] = [f"{x['product']} {x['version']}".strip() for x in up]
        n = needs(s)
        if n:
            o["upstream_subscriptions"] = [{"product": x["product"], "status": STATUSES.get(x["status"], "none: ended or never asked")}
                                           for x in n]
            if s["status"] == "active" and any(x["status"] is None for x in n):
                o["broken"] = ("Its views fail for the workspace's readers: it no longer subscribes to "
                               + ", ".join(x["product"] for x in n if x["status"] is None) + " (subscribe again).")
    if s.get("warning"):
        o["warning"] = s["warning"]
    return o

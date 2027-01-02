"""Tables shared with other workspaces (Fabric: sharing a lakehouse's table, read-only).

A workspace admin shares a table with named workspaces. Everyone there (and their workspace identity, so their pipelines too)
may then read that table, and only that: a table-level grant in Lakekeeper (select), the same check for SQL, reports, agents
and the catalog. The table's row and column rules hold for them as for its own viewers. There they use it through a shortcut,
which "New shortcut" offers under "Shared with this workspace".

Who is in a workspace changes: the grants follow (when Studio changes membership, and every 10 minutes for changes made
elsewhere). Grants made here are noted, so a share that ends takes back exactly those.

The share policy (docs/sharing.md, "Data products before table shares"): a share *across domains* (the table's domain,
its own or else its workspace's, isn't the receiving workspace's) needs a reason and an end date (POLICY_DAYS ahead by
default, at most MOST_DAYS); the sharing workspace's admins renew it. Two workspaces both without a domain count as
within one (a platform without domains shares as before). Shares that subscriptions (productsubs.BY) and hand-overs
("hand-over…") make are outside the policy. Shares from before the policy are kept as they are (policy "before"), never
asked anything. reconcile() ends shares past their end date (the grants go, as for unshare); ended shares stay listed
KEEP_ENDED_DAYS for both sides. Tables shared with SPREAD workspaces or more, and every share across domains, are
flagged: make this a data product."""
import datetime as dt
import json
import time
import urllib.parse

from . import db, lakefiles, services as svc
from .services import ApiError

SCHEMA = """
create table if not exists table_shares (id integer primary key autoincrement, project_id text, catalog text, schema_name text, table_name text,
  to_pid text, by text, at real, warehouse_id text, table_id text, reason text, until text, policy text,
  unique (catalog, schema_name, table_name, to_pid));          -- (warehouse_id, table_id: the very table shared, a new one of that name isn't)
create table if not exists table_grants (catalog text, schema_name text, table_name text, warehouse_id text, table_id text, user_id text,
  primary key (warehouse_id, table_id, user_id));                   -- the grants Studio made for shares (only these are taken back)
create table if not exists table_shares_ended (id integer primary key autoincrement, share_id integer, project_id text, catalog text,
  schema_name text, table_name text, to_pid text, by text, at real, reason text, until text, policy text, ended_at real, why text);
"""
POLICY_DAYS, MOST_DAYS, SOON_DAYS, KEEP_ENDED_DAYS, SPREAD = 90, 365, 14, 30, 3
POLICIES = {"before": "from before the policy", "across": "across domains", "within": "within a domain", "exempt": "kept by a data product or hand-over"}


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def of_table(catalog: str, schema: str, table: str) -> list[dict]:
    return db.q("select * from table_shares where catalog=? and schema_name=? and table_name=? order by at", catalog, schema.lower(), table.lower())


def shared_with(pid: str) -> list[dict]:
    """The tables other workspaces share with this one (not the suspended ones)."""
    return db.q("select * from table_shares where to_pid=? and table_id is not null order by catalog, schema_name, table_name", pid)


def refs_shared_with(pid: str) -> set[str]:
    """The same, as lakehouse.schema.table."""
    import sqlite3
    try:
        rows = shared_with(pid)
    except sqlite3.OperationalError:                      # (not set up: nothing is shared)
        return set()
    return {f"{r['catalog']}.{r['schema_name']}.{r['table_name']}" for r in rows}


def is_shared(ref: str) -> bool:
    """A table (lakehouse.schema.table) some workspace shares with another."""
    import sqlite3
    p = str(ref or "").lower().split(".")
    try:
        return len(p) == 3 and bool(db.q("select 1 from table_shares where catalog=? and schema_name=? and table_name=? and table_id is not null", *p))
    except sqlite3.OperationalError:
        return False


def usable(pid: str, ref: str) -> bool:
    """A table (lakehouse.schema.table) this workspace's agents and models may name: one of its own lakehouses', or one another
    workspace shares with it (read as the person who asks, with the share's grant: no shortcut needed)."""
    p = str(ref or "").lower().split(".")
    if len(p) != 3:
        return False
    return lakefiles.project_of(p[0]) == pid or ".".join(p) in refs_shared_with(pid)


def _warehouse(catalog: str) -> str | None:
    r = db.q("select warehouse_id from lakehouses where catalog=?", catalog)
    return r[0]["warehouse_id"] if r else None


async def _table_id(ops, catalog: str, schema: str, table: str) -> str | None:
    wh = _warehouse(catalog)
    if not wh:
        return None
    t = await svc._rest(ops, "GET", f"/{wh}/namespaces/{urllib.parse.quote(schema, safe='')}/tables/{urllib.parse.quote(table, safe='')}")
    return (t or {}).get("metadata", {}).get("table-uuid")


async def readers(ops, pid: str) -> set[str]:
    """Who of a workspace reads what's shared with it: its people and its identity."""
    out = {m for m, role in (await svc.roles(ops, pid)).items() if role != "reader"}   # (a reader's data is what data access roles give)
    out |= {f"oidc~{r['sa_user_id']}" for r in db.q("select sa_user_id from identities where project_id=?", pid)}
    return out


async def readers_of(ops, pids) -> tuple[set[str], bool]:
    """(who reads in any of these workspaces, whether that's everybody). One that's gone has nobody; one that can't be read for
    another reason leaves it open: give what's known, and take nothing back from anyone who isn't."""
    out, sure = set(), True
    for pid in pids:
        try:
            out |= await readers(ops, pid)
        except Exception as e:                            # noqa: BLE001 — the other workspaces' people go on
            try:
                there = {w["project-id"] for w in (await svc.lk(ops, "GET", "/project-list"))["projects"]}
            except Exception:                             # noqa: BLE001
                there = {pid}
            if pid in there or not there:
                sure = False
                print(f"studio: who reads in workspace {pid}: {e}", flush=True)
    return out, sure


async def _assign(ops, pid: str, wh: str, tid: str, writes=(), deletes=()):
    body = {k: [{"type": "select", "user": u} for u in v] for k, v in (("writes", writes), ("deletes", deletes)) if v}
    if body:
        await svc.lk(ops, "POST", f"/permissions/warehouse/{wh}/table/{tid}/assignments", pid, json=body)


async def _granted(ops, pid: str, wh: str, tid: str) -> set[str]:
    """Who holds select on the table in Lakekeeper (by whatever means)."""
    a = await svc.lk(ops, "GET", f"/permissions/warehouse/{wh}/table/{tid}/assignments", pid)
    return {x["user"] for x in (a or {}).get("assignments", []) if x.get("type") == "select" and "user" in x}


async def _take_back(ops, pid: str, wh: str, tid: str, users):
    held = {r["user_id"] for r in db.q("select user_id from data_role_grants where kind='table' and object_id=?", tid)}   # (dataroles.py holds these too)
    try:
        if set(users) - held:
            await _assign(ops, pid, wh, tid, deletes=sorted(set(users) - held))
    except ApiError as e:
        if " 404 " not in str(e):
            raise                                                 # (404: the table, and its grants, are gone)
    for u in users:
        db.x("delete from table_grants where warehouse_id=? and table_id=? and user_id=?", wh, tid, u)


async def sync_table(catalog: str, schema: str, table: str, ops=None) -> int:
    """A table's grants as its shares want them now: every reader of every workspace it's shared with. Only grants Studio
    made (table_grants) are taken back; a share whose table is gone, or is another table now, is suspended. Changes made."""
    ops = ops or await svc._ops()
    shares = of_table(catalog, schema, table)
    wh, n = _warehouse(catalog), 0
    tid = await _table_id(ops, catalog, schema, table) if wh else None
    for s in shares:
        if s["table_id"] and (s["table_id"] != tid or s["warehouse_id"] != wh):   # dropped, made anew, or a new lakehouse of that name
            db.x("update table_shares set table_id=null where id=?", s["id"])
            s["table_id"] = None
    live = [s for s in shares if s["table_id"]]
    want, sure = await readers_of(ops, dict.fromkeys(s["to_pid"] for s in live))
    pid = shares[0]["project_id"] if shares else lakefiles.project_of(catalog) or ""
    for g in db.q("select distinct warehouse_id, table_id from table_grants where catalog=? and schema_name=? and table_name=?", catalog, schema.lower(), table.lower()):
        if (g["warehouse_id"], g["table_id"]) != (wh, tid):           # grants on what the table was
            ours = [r["user_id"] for r in db.q("select user_id from table_grants where warehouse_id=? and table_id=?", g["warehouse_id"], g["table_id"])]
            await _take_back(ops, pid, g["warehouse_id"], g["table_id"], ours)
            n += len(ours)
    if wh and tid:
        ours = {r["user_id"] for r in db.q("select user_id from table_grants where warehouse_id=? and table_id=?", wh, tid)}
        drop = ours - want if sure else set()
        add = want - await _granted(ops, pid, wh, tid) if want - ours else set()
        if drop:
            await _take_back(ops, pid, wh, tid, drop)
        if add:
            await _assign(ops, pid, wh, tid, writes=sorted(add))
            for u in add:
                db.x("insert or ignore into table_grants values (?,?,?,?,?,?)", catalog, schema.lower(), table.lower(), wh, tid, u)
        n += len(drop) + len(add)
    if db.q("select 1 from table_security where catalog=? and schema_name=? and table_name=?", catalog, schema.lower(), table.lower()):
        from . import tablesecurity                                   # (its rules, for the readers it has now)
        await tablesecurity.refresh([pid])
    return n


async def sync(share: dict, ops=None) -> int:
    return await sync_table(share["catalog"], share["schema_name"], share["table_name"], ops)


def exempt(by: str) -> bool:
    """Shares outside the policy: made for a data product subscription (productsubs.BY) or by a hand-over."""
    by = str(by or "")
    return by == "data product" or by.startswith("hand-over")


def domains_of(pid: str, catalog: str, schema: str, table: str, to_pid: str) -> tuple[dict | None, dict | None]:
    """(the table's domain: its own, else its workspace's; the receiving workspace's domain). None: no domain."""
    import sqlite3
    from . import datagov
    try:
        return datagov.table_domain(pid, datagov.table_ref(catalog, schema.lower(), table.lower())), datagov.domain_of(to_pid)
    except sqlite3.OperationalError:                      # (governance not set up: no domains)
        return None, None


def crosses(pid: str, catalog: str, schema: str, table: str, to_pid: str) -> bool:
    """A share across domains. Two workspaces both without a domain count as within one (a platform without domains shares as
    it always did); a domain and none are two."""
    a, b = domains_of(pid, catalog, schema, table, to_pid)
    return (a or {}).get("id") != (b or {}).get("id")


def _date(until) -> dt.date | None:
    if until in (None, ""):
        return None
    if isinstance(until, dt.date):
        return until
    try:
        return dt.date.fromisoformat(str(until).strip()[:10])
    except ValueError:
        raise ApiError(f"The end date {str(until)[:40]!r} isn't a date (YYYY-MM-DD).") from None


def terms(pid: str, catalog: str, schema: str, table: str, to_pid: str, reason: str = "", until=None, today: dt.date | None = None) -> dict:
    """The share policy for a new share (or a renewal): {"policy": "across"|"within", "reason", "until": "YYYY-MM-DD" or None}.
    Across domains: a reason is needed, the end date is POLICY_DAYS ahead unless given. Within: both optional. An end date is
    after today and at most MOST_DAYS ahead. Raises ApiError with what's missing."""
    today = today or dt.date.today()
    across = crosses(pid, catalog, schema, table, to_pid)
    reason = " ".join(str(reason or "").split())[:500]
    end = _date(until)
    if across:
        if not reason:
            raise ApiError("This workspace is in another domain: sharing across domains needs a reason (why they need it), and an end date "
                           f"({POLICY_DAYS} days unless you give one). For lasting use, make it a data product they subscribe to.")
        end = end or today + dt.timedelta(days=POLICY_DAYS)
    if end is not None:
        if end <= today:
            raise ApiError("The end date must be after today.")
        if end > today + dt.timedelta(days=MOST_DAYS):
            raise ApiError(f"The end date is at most a year ahead ({(today + dt.timedelta(days=MOST_DAYS)).isoformat()}); renew it when it comes.")
    return {"policy": "across" if across else "within", "reason": reason, "until": end.isoformat() if end else None}


async def share(user, pid: str, catalog: str, schema: str, table: str, to_pid: str, reason: str = "", until=None, policy: bool = True,
                by: str | None = None) -> dict:
    """As a workspace admin of the table's workspace: share it with another workspace the person can see. The share policy
    (terms()) holds unless policy=False or `by` is exempt() (subscriptions, hand-overs: they keep their own reach)."""
    from . import tenant
    tenant.require("sharing")
    schema, table = schema.strip().lower(), table.strip().lower()
    if lakefiles.project_of(catalog) != pid:
        raise ApiError("That lakehouse isn't in this workspace.")
    await svc.require(user, pid, "read_grants", "share tables with other workspaces")
    names = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    if to_pid == pid:
        raise ApiError("Everyone in this workspace can read it already.")
    if to_pid not in names or not await svc.in_workspace(user, to_pid):          # (a role there: not only a table shared from it)
        raise ApiError("Pick a workspace you're in.")
    by = by or user.username
    if policy and not exempt(by):
        t = terms(pid, catalog, schema, table, to_pid, reason, until)
    else:
        t = {"policy": "exempt", "reason": " ".join(str(reason or "").split())[:500], "until": None}
    from . import audit, dlp
    warning = dlp.check_share(pid, catalog, schema, table)    # (the private data policy: raises when it blocks)
    ops = await svc._ops()
    tid = await _table_id(ops, catalog, schema, table)
    if not tid:
        raise ApiError(f"There's no table {schema}.{table} in {catalog}.")
    if warning:
        audit.record(user.username, user.sub, "studio", "Shared unmasked private data", pid=pid, target=f"{catalog}.{schema}.{table}", detail={"why": warning[:500]})
    had = db.q("select * from table_shares where catalog=? and schema_name=? and table_name=? and to_pid=?", catalog, schema, table, to_pid)
    if had:
        db.x("update table_shares set table_id=?, warehouse_id=?, by=?, at=?, reason=?, until=?, policy=? where id=?", tid, _warehouse(catalog), by, time.time(),
             t["reason"], t["until"], t["policy"], had[0]["id"])
    else:
        db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, warehouse_id, table_id, reason, until, policy) "
             "values (?,?,?,?,?,?,?,?,?,?,?,?)", pid, catalog, schema, table, to_pid, by, time.time(), _warehouse(catalog), tid, t["reason"], t["until"], t["policy"])
    s = db.q("select * from table_shares where catalog=? and schema_name=? and table_name=? and to_pid=?", catalog, schema, table, to_pid)[0]
    try:
        await sync_table(catalog, schema, table, ops)
    except ApiError:
        if not had:                                                   # (not shared after all: nothing left to take effect later)
            db.x("delete from table_shares where id=?", s["id"])
            await sync_table(catalog, schema, table, ops)
        raise
    db.x("delete from table_shares_ended where catalog=? and schema_name=? and table_name=? and to_pid=?", catalog, schema, table, to_pid)
    if t["policy"] == "across":                                       # (readiness: warned, never blocking)
        from . import readiness
        if r := readiness.of_tables(pid, [(catalog, schema, table)]):
            s = {**s, "not_ready": r}
            warning = " ".join(x for x in (warning, readiness.said(r)) if x)
    return {**s, "with": names[to_pid], **({"warning": warning} if warning else {})}


async def renew(user, pid: str, share_id: int, until=None, reason: str | None = None, today: dt.date | None = None) -> dict:
    """As an admin of the sharing workspace: a new end date (POLICY_DAYS ahead unless given), the reason kept unless a new one is
    given. A share from before the policy gets one this way. Audited."""
    from . import audit
    today = today or dt.date.today()
    s = db.q("select * from table_shares where id=? and project_id=?", share_id, pid)
    if not s:
        raise ApiError("That isn't shared (any more): share it again.")
    await svc.require(user, pid, "read_grants", "renew shares")
    s = s[0]
    if s["policy"] == "exempt":
        raise ApiError("A data product subscription or a hand-over keeps this share: it has no end date to renew.")
    t = terms(pid, s["catalog"], s["schema_name"], s["table_name"], s["to_pid"], reason if str(reason or "").strip() else (s["reason"] or ""),
              until or today + dt.timedelta(days=POLICY_DAYS), today)
    db.x("update table_shares set reason=?, until=?, policy=? where id=?", t["reason"], t["until"], t["policy"], share_id)
    audit.record(user.username, user.sub, "studio", "Renewed a table share", pid=pid, target=f"{s['catalog']}.{s['schema_name']}.{s['table_name']}",
                 detail={"with": s["to_pid"], "until": t["until"], "was": s["until"], "reason": t["reason"], "policy": t["policy"]})
    return {**s, **t}


async def unshare(user, pid: str, share_id: int) -> dict:
    """A share ends: what only it needed is taken back (a shortcut to it in the other workspace then can't be read)."""
    s = db.q("select * from table_shares where id=? and project_id=?", share_id, pid)
    if not s:
        raise ApiError("That isn't shared (any more).")
    await svc.require(user, pid, "read_grants", "stop sharing tables")
    s = s[0]
    from . import productsubs
    if db.q("select 1 from product_shares where catalog=? and schema_name=? and table_name=? and to_pid=?",
            s["catalog"], s["schema_name"], s["table_name"], s["to_pid"]):
        # A product subscription of that workspace reads the table through this share (it found it there and made none of
        # its own): the share stays, as the subscription's, so its views keep working; it goes when the subscription ends.
        db.x("update table_shares set by=?, policy='exempt', reason=null, until=null where id=?", productsubs.BY, share_id)
        return {**s, "kept_for_subscription": True}
    db.x("delete from table_shares where id=?", share_id)
    await sync_table(s["catalog"], s["schema_name"], s["table_name"])      # (what other shares of the table still need stays)
    return s


async def members_changed(pid: str):
    """Somebody joined or left a workspace (or its identity changed): what's shared with it follows."""
    ops = await svc._ops()
    for t in db.q("select distinct catalog, schema_name, table_name from table_shares where to_pid=?", pid):
        try:
            await sync_table(t["catalog"], t["schema_name"], t["table_name"], ops)
        except ApiError as e:
            print(f"studio: shared {t['catalog']}.{t['schema_name']}.{t['table_name']}: {e}", flush=True)


def _end(s: dict, why: str):
    """A share ends: kept KEEP_ENDED_DAYS in table_shares_ended (both sides see it), gone from table_shares (sync_table then
    takes back what only it needed)."""
    db.x("insert into table_shares_ended (share_id, project_id, catalog, schema_name, table_name, to_pid, by, at, reason, until, policy, ended_at, why) "
         "values (?,?,?,?,?,?,?,?,?,?,?,?,?)", s["id"], s["project_id"], s["catalog"], s["schema_name"], s["table_name"], s["to_pid"], s["by"], s["at"],
         s.get("reason"), s.get("until"), s.get("policy"), time.time(), why)
    db.x("delete from table_shares where id=?", s["id"])


def end_due(today: dt.date | None = None) -> list[dict]:
    """Shares past their end date end (the end date is the last day they hold); ended ones older than KEEP_ENDED_DAYS go.
    The shares ended. (Their grants are taken back by the next sync of their tables: reconcile() does it at once.)"""
    from . import audit
    today = today or dt.date.today()
    import sqlite3
    out = []
    for s in db.q("select * from table_shares where until is not null and until != '' and until < ?", today.isoformat()):
        try:
            needed = db.q("select 1 from product_shares where catalog=? and schema_name=? and table_name=? and to_pid=? limit 1",
                          s["catalog"], s["schema_name"], s["table_name"], s["to_pid"])
        except sqlite3.OperationalError:
            needed = []
        if needed:                                        # (a subscription needs it now: the subscription keeps it, outside the policy)
            db.x("update table_shares set by='data product', policy='exempt', until=null where id=?", s["id"])
            continue
        out.append(s)
        _end(s, "end date")
        audit.record("studio", "", "studio", "A table share ended", pid=s["project_id"], target=f"{s['catalog']}.{s['schema_name']}.{s['table_name']}",
                     detail={"with": s["to_pid"], "until": s["until"], "reason": s.get("reason") or ""})
    db.x("delete from table_shares_ended where ended_at < ?", time.time() - KEEP_ENDED_DAYS * 86400)
    return out


def ended_of_table(catalog: str, schema: str, table: str) -> list[dict]:
    return db.q("select * from table_shares_ended where catalog=? and schema_name=? and table_name=? order by ended_at desc", catalog, schema.lower(), table.lower())


def ended_for(pid: str) -> list[dict]:
    """Shares that ended lately, of this workspace's tables or with it."""
    return db.q("select * from table_shares_ended where project_id=? or to_pid=? order by ended_at desc", pid, pid)


def days_left(s: dict, today: dt.date | None = None) -> int | None:
    """Days until a share's end date (0: its last day); None: no end date."""
    try:
        return (dt.date.fromisoformat(str(s["until"])[:10]) - (today or dt.date.today())).days if s.get("until") else None
    except ValueError:
        return None


def product_of(catalog: str, schema: str, table: str) -> dict | None:
    """The data product a table is in already (the first), or None."""
    import sqlite3
    try:
        rows = db.q("select id, name, status, tables from products where catalog=?", catalog)
    except sqlite3.OperationalError:
        return None
    for r in rows:
        if any(str(t.get("schema", "")).lower() == schema.lower() and str(t.get("table", "")).lower() == table.lower() for t in json.loads(r["tables"] or "[]")):
            return {"id": r["id"], "name": r["name"], "status": r["status"]}
    return None


def through_products(catalog: str, schema: str, table: str) -> list[dict]:
    """The published data products of this lakehouse that show the table (as it is, or through their views), with how many
    workspaces read it that way: [{id, name, workspaces: [project id]}] of those with active subscriptions."""
    import sqlite3
    from . import products as pr, productsubs, productviews
    try:
        found = db.q("select id from products where catalog=? and id in (select product_id from product_subs where status='active') order by name", catalog)
    except sqlite3.OperationalError:                      # (no products here)
        return []
    out, me = [], (schema.lower(), table.lower())
    for r in found:
        p, holds, pids = pr.get(r["id"]), {}, []
        for s in productsubs.of_product(p["id"], ("active",)):
            v = s["version"]
            if v not in holds:
                try:
                    reach = productviews.reach(p, productsubs.version_of(p, s["major"], s["minor"])["tables"])
                    holds[v] = me in [(a.lower(), b.lower()) for a, b in reach["tables"] + reach["views"]]
                except ApiError:                          # (a version or a view that can't be read says nothing)
                    holds[v] = False
            if holds[v] and s["to_pid"] not in pids:
                pids.append(s["to_pid"])
        if pids:
            out.append({"id": p["id"], "name": p["name"], "workspaces": pids})
    return out


def _across(s: dict) -> bool:
    """A share across domains: as it was made (policy), or, for shares from before the policy, as the domains are now."""
    p = s.get("policy") or "before"
    return p == "across" or (p == "before" and crosses(s["project_id"], s["catalog"], s["schema_name"], s["table_name"], s["to_pid"]))


def listed(s: dict, names: dict[str, str], today: dt.date | None = None) -> dict:
    """A share as lists show it: who with, the policy, reason and end date, days left, ending soon, across domains."""
    left = days_left(s, today)
    policy = s.get("policy") or "before"
    return {**s, "with": names.get(s["to_pid"], "a workspace you're not in"), "from": names.get(s["project_id"], "another workspace"),
            "policy": policy, "policy_label": POLICIES.get(policy, policy), "days_left": left,
            "ending_soon": left is not None and left <= SOON_DAYS, "across": _across(s)}


def flags(catalog: str, schema: str, table: str, shares: list[dict] | None = None) -> dict | None:
    """Make this a data product: {"readers": n, "across": n, "why": [...], "product": the product it's in already or None, "pid"},
    for a table shared (subscriptions and hand-overs aside) with SPREAD workspaces or more, or with any across domains; else None.
    Only ever a hint: nothing is changed."""
    rows = [s for s in (shares if shares is not None else of_table(catalog, schema, table)) if s.get("table_id") and not exempt(s.get("by", ""))]
    if not rows:
        return None
    across = sum(1 for s in rows if _across(s))
    why = ([f"shared with {len(rows)} workspaces"] if len(rows) >= SPREAD else []) + ([f"{across} share{'s' if across != 1 else ''} across domains"] if across else [])
    if not why:
        return None
    return {"readers": len(rows), "across": across, "why": why, "product": product_of(catalog, schema, table), "pid": rows[0]["project_id"]}


def product_hints() -> list[dict]:
    """Every table flagged (flags()): [{pid, catalog, schema, table, readers, across, why, product}]."""
    out = []
    for t in db.q("select distinct catalog, schema_name, table_name from table_shares where table_id is not null order by catalog, schema_name, table_name"):
        f = flags(t["catalog"], t["schema_name"], t["table_name"])
        if f:
            out.append({**f, "catalog": t["catalog"], "schema": t["schema_name"], "table": t["table_name"]})
    return out


def attention(today: dt.date | None = None) -> list[dict]:
    """Shares ending within SOON_DAYS, and those ended within SOON_DAYS: for both workspaces' to-do."""
    today = today or dt.date.today()
    soon = db.q("select * from table_shares where until is not null and until != '' and until <= ? order by until",
                (today + dt.timedelta(days=SOON_DAYS)).isoformat())
    gone = db.q("select * from table_shares_ended where ended_at >= ? order by ended_at desc", time.time() - SOON_DAYS * 86400)
    return [{**s, "state": "ending", "days_left": days_left(s, today)} for s in soon] + [{**s, "state": "ended", "days_left": None} for s in gone]


async def todo(user, names: dict[str, str], roles_of=None, today: dt.date | None = None) -> dict:
    """What of the share policy needs this person, as an admin of the sharing or of the receiving workspace:
    {"shares": shares ending soon or ended lately, each with its side ("owner": may renew, or "reader"),
     "products": tables of theirs to make a data product of (flags())}. roles_of: async pid -> {sub: role} (datagov._roles)."""
    import sqlite3
    names_for = None
    if roles_of is None:
        from . import datagov
        roles_of, names_for = datagov._roles, datagov.workspace_names
    try:
        rows, hints = attention(today), product_hints()
    except sqlite3.OperationalError:                      # (not set up: nothing shared)
        return {"shares": [], "products": []}
    admin: dict[str, bool] = {}

    async def is_admin(pid):
        nonlocal names
        if pid not in admin:
            if pid not in names and names_for:                # (made a moment ago: the names are kept for a minute)
                names = {**names, **await names_for(pid)}
            admin[pid] = pid in names and (await roles_of(pid)).get(user.sub) == "admin"
        return admin[pid]
    shares = []
    for s in rows:
        side = "owner" if await is_admin(s["project_id"]) else "reader" if await is_admin(s["to_pid"]) else ""
        if side:
            shares.append({**s, "side": side, "workspace": names.get(s["project_id"], "another workspace"), "with": names.get(s["to_pid"], "a workspace")})
    products = [{**h, "workspace": names.get(h["pid"], "")} for h in hints if await is_admin(h["pid"])]
    return {"shares": shares, "products": products}


async def end_due_now() -> int:
    """Shares past their end date end and their grants are taken back at once (every minute, tablesecurity.loop), not at the
    next 10-minute reconcile: a share's last day is its last day. The number of tables taken back."""
    ended = end_due()
    if not ended:
        return 0
    ops, n = await svc._ops(), 0
    for t in {(s["catalog"], s["schema_name"], s["table_name"]) for s in ended}:
        try:
            n += await sync_table(*t, ops)
        except ApiError as e:                             # (the 10-minute reconcile tries again)
            print(f"studio: taking back the ended share of {'.'.join(t)}: {e}", flush=True)
    return n


async def reconcile() -> int:
    """Every shared table as it should be (shares past their end date ended; membership changed outside Studio; tables dropped
    or made anew)."""
    try:
        end_due()
    except Exception as e:                                # noqa: BLE001 — the rest goes on
        print(f"studio: ending shares: {e!r}", flush=True)
    ops, n = await svc._ops(), 0
    for t in db.q("select catalog, schema_name, table_name from table_shares union select catalog, schema_name, table_name from table_grants"):
        try:                                              # (tables with grants and no share left: a share that ended, taken back)
            n += await sync_table(t["catalog"], t["schema_name"], t["table_name"], ops)
        except ApiError as e:
            print(f"studio: shared {t['catalog']}.{t['schema_name']}.{t['table_name']}: {e}", flush=True)
    return n


async def forget_workspace(pid: str):
    """A workspace is gone. Shared with it: its people's grants are taken back (they still exist). What it shared: its
    tables are gone, and their grants with them."""
    ops = await svc._ops()
    for s in db.q("select * from table_shares where to_pid=? and project_id!=?", pid, pid):
        db.x("delete from table_shares where id=?", s["id"])
        try:
            await sync_table(s["catalog"], s["schema_name"], s["table_name"], ops)
        except ApiError as e:
            print(f"studio: shared {s['catalog']}.{s['schema_name']}.{s['table_name']} (workspace {pid} gone): {e}", flush=True)
    for s in db.q("select distinct catalog from table_shares where project_id=?", pid):
        db.x("delete from table_grants where catalog=?", s["catalog"])
    db.x("delete from table_shares where project_id=?", pid)
    db.x("delete from table_shares_ended where project_id=? or to_pid=?", pid, pid)
    from . import productviews
    await productviews.forget_workspace(pid, ops)


def forget_lakehouse(catalog: str):
    """A lakehouse is gone (and its tables' grants with it): its shares end. (A new lakehouse of that name shares nothing.)"""
    db.x("delete from table_shares where catalog=?", catalog)
    db.x("delete from table_grants where catalog=?", catalog)
    db.x("delete from table_shares_ended where catalog=?", catalog)


def described(s: dict) -> str:
    return json.dumps({k: s[k] for k in ("catalog", "schema_name", "table_name", "to_pid")})

"""A data product version's life after publishing (docs/data-products.md): deprecated, retired, moved.

- Its owner (or the domain's owners) deprecates a version (major.minor) with a retirement date and a notice. It can't be
  subscribed to any more. Its subscribers' workspace admins are mailed then, two weeks before the date and two days
  before. The owner may move the date later, with a reason subscribers see, as often as they judge right: every extension
  is kept (and counted on the scorecard).
- On the date it's retired: each subscription on it moves to the newest version of the same major that isn't retired (by
  contract nothing a query reads is gone; the views get the new version's names), or, when there's none, ends as
  "retired" with a mail naming the latest version to move to. Then the version's own views go.
- A subscribing workspace can move to another version any time (Move): the new views are made first, then the old go.
"""
import datetime as dt
import json
import logging
import time
from zoneinfo import ZoneInfo

from . import background, db, products as pr
from .services import ApiError

log = logging.getLogger("studio.productlife")
SCHEMA = """
create table if not exists product_extensions (product_id integer, version text, was text, now text, reason text, by text, at real);
create table if not exists product_follow_held (sub_id integer, to_mm text, items text, at real, primary key (sub_id, to_mm));
"""
NOTICES = (("2w", 14), ("2d", 2))
EMPTY_WAIT, DROP_TRIES, DROP_PAUSE = 60, 4, 5                       # (a purge: waiting for the recycle bin to empty, then dropping the schema)


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        have = {r[1] for r in c.execute("pragma table_info(product_versions)")}
        for col in ("deprecated_at real", "retire_on text", "notice text", "deprecated_by text", "retired_at real", "notices text"):
            if col.split()[0] not in have:
                c.execute(f"alter table product_versions add column {col}")


def _tz():
    from . import schedules
    return ZoneInfo(schedules.TZ)


def today() -> dt.date:
    return dt.datetime.now(_tz()).date()


def _date(s) -> dt.date:
    try:
        return dt.date.fromisoformat(str(s).strip())
    except ValueError:
        raise ApiError("A date as YYYY-MM-DD.") from None


def _mm(version: str) -> tuple[int, int]:
    parts = str(version or "").strip().split(".")
    if len(parts) < 2 or not all(x.isdigit() for x in parts[:2]):
        raise ApiError('A version as "major.minor", like 1.2.')
    return int(parts[0]), int(parts[1])


def lines(product_id: int) -> list[dict]:
    """Each major.minor of a product (newest first): its newest patch's version row, with deprecated / retired, the date,
    the notice and its extensions."""
    out, seen = [], set()
    for v in pr.versions(product_id):
        key = (v["major"], v["minor"])
        if key in seen:
            continue
        seen.add(key)
        rows = db.q("select deprecated_at, retire_on, notice, deprecated_by, retired_at, notices from product_versions where product_id=? and major=? and minor=? "
                    "and deprecated_at is not null order by patch desc limit 1", product_id, *key)
        life = rows[0] if rows else {}
        out.append({**v, "mm": f"{key[0]}.{key[1]}", "deprecated_at": life.get("deprecated_at"), "retire_on": life.get("retire_on"),
                    "notice": life.get("notice") or "", "deprecated_by": life.get("deprecated_by"), "retired_at": life.get("retired_at"),
                    "notices": json.loads(life.get("notices") or "[]"),
                    "extensions": db.q("select * from product_extensions where product_id=? and version=? order by at", product_id, f"{key[0]}.{key[1]}"),
                    "state": "retired" if life.get("retired_at") else "deprecated" if life.get("deprecated_at") else "live"})
    return out


def line(product_id: int, version: str) -> dict:
    mm = _mm(version)
    for x in lines(product_id):
        if (x["major"], x["minor"]) == mm:
            return x
    raise ApiError(f"No version {mm[0]}.{mm[1]}.")


def live(product_id: int) -> list[dict]:
    """Versions not retired (their views exist): what the warranty's interface and new subscriptions look at."""
    return [x for x in lines(product_id) if x["state"] != "retired"]


def subscribable(p: dict, major: int, minor: int):
    x = line(p["id"], f"{major}.{minor}")
    if x["state"] == "retired":
        raise ApiError(f"{p['name']} {x['mm']} is retired: pick a newer version.")
    if x["state"] == "deprecated":
        raise ApiError(f"{p['name']} {x['mm']} is deprecated (retired on {x['retire_on']}): pick a newer version.")


def _set(product_id: int, major: int, minor: int, **kw):
    sets = ", ".join(f"{k}=?" for k in kw)
    db.x(f"update product_versions set {sets} where product_id=? and major=? and minor=?", *kw.values(), product_id, major, minor)


def ended(p: dict) -> bool:
    """Every published version retired or deprecated with none live after: the product ends (or has ended)."""
    ls = lines(p["id"])
    return bool(ls) and all(x["state"] != "live" for x in ls)


def suggest(p: dict, after: dict | None = None) -> dict | None:
    """The version to move to: the newest live one that isn't deprecated (newer than `after` if given)."""
    for x in lines(p["id"]):
        if x["state"] == "live" and (after is None or (x["major"], x["minor"]) > (after["major"], after["minor"])):
            return x
    return None


async def deprecate(user, p: dict, version: str, retire_on: str, notice: str = "", ends_product: bool = False) -> dict:
    """ends_product: the only live version may be deprecated too, when its owner says the product ends with it (no newer
    version: on the date its subscriptions end, and the product leaves the catalog)."""
    x = line(p["id"], version)
    if x["state"] != "live":
        raise ApiError(f"{x['mm']} is {x['state']} already.")
    d = _date(retire_on)
    if d <= today():
        raise ApiError("The retirement date is after today: subscribers need time to move.")
    if not [y for y in lines(p["id"]) if y["state"] == "live" and y["mm"] != x["mm"]] and not ends_product:
        raise ApiError("It's the only live version: publish the next one first, so subscribers have somewhere to move "
                       "(or say that the product ends with it).")
    who = getattr(user, "name", "") or user.username
    _set(p["id"], x["major"], x["minor"], deprecated_at=time.time(), retire_on=d.isoformat(), notice=" ".join(str(notice or "").split())[:2000],
         deprecated_by=who, notices=json.dumps([]))
    x = line(p["id"], version)
    _decline_open(p, x, f"{x['mm']} is deprecated")
    await _notify(p, x, "deprecated")
    return x


def _decline_open(p: dict, x: dict, why: str):
    """Requests on a version that takes no new subscriptions any more (deprecated or retired) are declined, waiting ones
    too (else they'd become active by themselves once their upstream does), pointing to the version to ask for instead."""
    from . import productsubs as ps
    nxt = suggest(p, x) or suggest(p)
    for s in ps.of_product(p["id"], ("requested", "waiting")):
        if (s["major"], s["minor"]) == (x["major"], x["minor"]):
            try:
                ps.decline(_Studio, s, why + (f": ask for {nxt['mm']}" if nxt else ""), statuses=("requested", "waiting"))
            except ApiError as e:                                    # (answered meanwhile: approve refuses it anyway)
                log.info("declining request %s on %s %s: %s", s["id"], p["name"], x["mm"], e)


async def extend(user, p: dict, version: str, retire_on: str, reason: str) -> dict:
    x = line(p["id"], version)
    if x["state"] != "deprecated":
        raise ApiError(f"{x['mm']} isn't deprecated.")
    d = _date(retire_on)
    if d <= _date(x["retire_on"]):
        raise ApiError(f"Later than {x['retire_on']}: an extension moves the date later.")
    reason = " ".join(str(reason or "").split())[:1000]
    if not reason:
        raise ApiError("Say why: subscribers see it, and the scorecard counts extensions.")
    db.x("insert into product_extensions values (?,?,?,?,?,?,?)", p["id"], x["mm"], x["retire_on"], d.isoformat(), reason,
         getattr(user, "name", "") or user.username, time.time())
    sent = [n for n in x["notices"] if n not in ("2w", "2d") or (d - today()).days <= dict(NOTICES)[n]]   # (reminders again, before the new date)
    _set(p["id"], x["major"], x["minor"], retire_on=d.isoformat(), notices=json.dumps(sent))
    x = line(p["id"], version)
    await _notify(p, x, "extended", reason)
    return x


async def _notify(p: dict, x: dict, kind: str, reason: str = ""):
    """Mail the admins of every workspace subscribing to this version (best effort)."""
    from . import config, productsubs as ps
    subs = [s for s in ps.of_product(p["id"], ("active",)) if (s["major"], s["minor"]) == (x["major"], x["minor"])]
    nxt = suggest(p, x) or suggest(p)
    move = f"Move to {nxt['mm']} on the product's page ({config.PUBLIC_URL}/products/{p['id']}#subscribe)." if nxt else \
        f"{p['name']} ends with this version: there's no newer one to move to."
    for s in subs:
        if kind == "deprecated":
            subject = f"{p['name']} {x['mm']} is deprecated: retired on {x['retire_on']}"
            text = f"The data product {p['name']} {x['mm']}, which your workspace uses, will be retired on {x['retire_on']}.\n\n{x['notice']}\n\n{move}\n"
        elif kind == "extended":
            subject = f"{p['name']} {x['mm']}: retirement moved to {x['retire_on']}"
            text = f"{p['name']} {x['mm']} is now retired on {x['retire_on']}. Why: {reason}\n\n{move}\n"
        else:
            days = (_date(x["retire_on"]) - today()).days
            subject = f"{p['name']} {x['mm']} is retired in {days} day{'' if days == 1 else 's'} ({x['retire_on']})"
            text = f"{p['name']} {x['mm']} is retired on {x['retire_on']}. {move}\nOn that day Studio moves your subscription to the newest {x['major']}.x, or ends it when there's none.\n"
        await ps._mail_admins(s["to_pid"], subject, text)


# ── following minors ─────────────────────────────────────────────────────────────────────────────────────────────────
def newest(p: dict, major: int) -> dict | None:
    """The newest live minor of a major: where its subscriptions belong (a new minor only adds; docs/data-products.md)."""
    return next((x for x in lines(p["id"]) if x["major"] == major and x["state"] == "live"), None)


def older_minor(p: dict, major: int, minor: int) -> dict | None:
    """The newer live minor of the same major when major.minor is behind it, else None."""
    x = newest(p, major)
    return x if x is not None and x["minor"] > minor else None


def added(p: dict, s: dict, to: dict) -> list[str]:
    """What the subscription gains moving to `to` within its major: new tables and columns."""
    from . import productsubs as ps
    had = {t["table"]: {c[0] for c in t["columns"]} for t in ps.version_of(p, s["major"], s["minor"])["tables"]}
    out = []
    for t in ps.version_of(p, to["major"], to["minor"])["tables"]:
        if t["table"] not in had:
            out.append(f"{t['table']} (a new table)")
        else:
            out += [f"{t['table']}.{c[0]}" for c in t["columns"] if c[0] not in had[t["table"]]]
    return out


async def follow(p: dict) -> dict:
    """Subscriptions follow their major: an active one on an older minor moves to the newest live minor of its major (its
    views gain the added columns and tables), the items Studio can rewrite are repointed to the new views' names
    (productmigrate.quietly), and the workspace's admins are told what was added and what to change by hand."""
    from . import productsubs as ps, productmigrate, tenant
    moved, failed, held = 0, 0, 0
    if not tenant.on("sharing"):                                     # (a new minor may add tables: new shares, which the
        return {"moved": moved, "failed": failed, "held": held}     #  switch stops; following waits until it's on again)
    for s in ps.of_product(p["id"], ("active",)):
        to = older_minor(p, s["major"], s["minor"])
        if to is None:
            continue
        try:                                                         # (only when nothing would be left naming the old views:
            left = await productmigrate.unquiet(s, p, to["mm"], _Studio)     # they're dropped by the move, and the old
        except Exception as e:                                       # noqa: BLE001 — minor is still live: the items would break)
            log.warning("following %s %s -> %s for subscription %s: %s", p["name"], s["version"], to["mm"], s["id"], e)
            failed += 1
            continue
        if left:
            held += 1
            if not db.q("select 1 from product_follow_held where sub_id=? and to_mm=?", s["id"], to["mm"]):
                db.x("insert or ignore into product_follow_held (sub_id, to_mm, items, at) values (?,?,?,?)", s["id"], to["mm"],
                     json.dumps(left), time.time())
                await ps._mail_admins(s["to_pid"], f"{p['name']} {to['mm']}: move your subscription",
                                      f"{p['name']} published {to['mm']}, which only adds to {s['version']}: {', '.join(added(p, s, to)) or 'a fix'}.\n"
                                      f"Studio moves subscriptions to the newest minor by itself, but these of your items name the {s['version']} "
                                      f"views and Studio can't change them on its own: {', '.join(left)}.\n"
                                      f"Move it yourself (the product's page, Your subscription: Move; or move_product_subscription): "
                                      f"you see each change before it's made.\n")
            continue
        got: dict = {}

        async def repoint(ctx, s=s, to=to, got=got):
            got.update(await productmigrate.quietly(s, p, to["mm"], _Studio))
        try:
            gains = added(p, s, to)
            s2 = await move(s, p, to["mm"], between=repoint)
        except Exception as e:                                       # noqa: BLE001 — tried again on the next round
            log.warning("following %s %s -> %s for subscription %s: %s", p["name"], s["version"], to["mm"], s["id"], e)
            failed += 1
            continue
        moved += 1
        did = (f"\nStudio repointed {', '.join(got['rewritten'])} to them." if got.get("rewritten") else "")
        todo = (f"\nChange these by hand (they still name the {s['version']} views): {', '.join(got['left'])}." if got.get("left") else "")
        new = ", ".join(gains) if gains else "nothing your queries see (a fix)"
        await ps._mail_admins(s["to_pid"], f"{p['name']}: your workspace now uses {to['mm']}",
                              f"{p['name']} published {to['mm']}, which only adds to {s['version']}: {new}.\n"
                              f"Studio moved your subscription to it. Its views are {', '.join(s2['views'])}.{did}{todo}\n")
    return {"moved": moved, "failed": failed, "held": held}


# ── moving and retiring ─────────────────────────────────────────────────────────────────────────────────────────────
async def move(s: dict, p: dict, version: str, user=None, between=None, back: bool = False) -> dict:
    """A subscription to another version: shares for its tables, its views made, then (`between`: the subscriber's items
    repointed, productmigrate.py) the old views go and the shares only the old version needed. Claimed for the while (an end
    arriving meanwhile is refused, not torn down under it)."""
    from . import productsubs as ps
    if s["status"] != "active":
        raise ApiError("Only an active subscription moves.")
    tok = ps._claim(s, ("active",))
    try:
        ctx = await make_views(s, p, version, user, back)
        if between is not None:
            try:
                await between(ctx)
            except Exception:
                await drop_new(ctx)
                raise
        return await finish(ctx)
    finally:
        ps._release(s["id"], tok)


async def make_views(s: dict, p: dict, version: str, user=None, back: bool = False) -> dict:
    """The new version's shares and views beside the old (nothing else changes yet)."""
    from . import productsubs as ps, services as svc
    if s["status"] != "active":
        raise ApiError("Only an active subscription moves.")
    major, minor = _mm(version)
    if (major, minor) == (s["major"], s["minor"]):
        raise ApiError(f"It's on {major}.{minor} already.")
    if back:                                                         # (undoing a move: a deprecated version is still there)
        if line(p["id"], f"{major}.{minor}")["state"] == "retired":
            raise ApiError(f"{major}.{minor} is retired.")
    else:
        subscribable(p, major, minor)
    if (x := older_minor(p, major, minor)) is not None:
        raise ApiError(f"Subscriptions follow the newest minor of their major: {major}.{minor} is behind {x['mm']}.")
    v = ps.version_of(p, major, minor)
    if why := ps.blocked(p, v):
        raise ApiError(why)
    from . import productdefiner                                     # (the new version's views run as the workspace: else no move)
    if not await productdefiner.ensure(p, v):
        why = "; ".join(f"{x['view']}: {x['problem']}" for x in productdefiner.problems(p) if x["version"] == f"{major}.{minor}") or "not made yet"
        raise ApiError(f"{p['name']} {major}.{minor}'s views don't run as its workspace yet: {why}")
    ops = await svc._ops()
    target = {**s, "major": major, "minor": minor}
    views = ps.consumer_views(p, target, v)
    await ps.grant(p, s, v, ops)                                     # (the new version's views granted)
    await ps._fresh_grants(lambda: ps._run_in(s["to_pid"], s["lakehouse"], [f"CREATE SCHEMA IF NOT EXISTS {ps._q(s['lakehouse'], pr.view_schema(p))}"]
                                                + [q for _, q in views], user))
    await ps.remember_views(p, s, [n for n, _ in views], ops)
    return {"s": s, "p": p, "v": v, "major": major, "minor": minor, "ops": ops,
            "new": [f"{s['lakehouse']}.{pr.view_schema(p)}.{n}" for n, _ in views]}


async def drop_new(ctx: dict):
    """Undo make_views (its views; shares the old version doesn't need are dropped when the move finishes, so a failed
    move leaves only harmless shares, which an end or the next move tidies)."""
    from . import productsubs as ps
    s = ctx["s"]
    await ps._drop_views({**s, "views": [x for x in ctx["new"] if x not in set(s["views"])]}, ctx["p"])


async def finish(ctx: dict) -> dict:
    from . import productsubs as ps
    s, p, v = ctx["s"], ctx["p"], ctx["v"]
    old = dict(s)
    from . import productdefiner, productviews
    db.x("update product_subs set major=?, minor=?, views=?, runs_as=? where id=?", ctx["major"], ctx["minor"], json.dumps(ctx["new"]),
         productdefiner.DEFINER if productdefiner.ready(p, v) else old.get("runs_as"), s["id"])
    ps.model_copy(ps.get(s["id"]), p, v)                             # (its model follows: same id, this version's definition)
    await ps._drop_views({**old, "views": [x for x in old["views"] if x not in set(ctx["new"])]}, p)
    await ps.drop_base_shares(s, ctx["ops"], keep=ps.tables_needed(p, v))   # (none, once its views run as the workspace)
    await productviews.unshare(s, ctx["ops"], keep=ps.views_needed(p, v))  # (the old version's views)
    from . import productscore
    productscore.forget(p["id"])
    return ps.get(s["id"])


async def retire(p: dict, x: dict) -> dict:
    """On the date: subscriptions move to the newest live version of the same major, or end; then its own views go."""
    from . import productsubs as ps
    moved, ended, failed = 0, 0, 0
    _decline_open(p, x, f"{x['mm']} is retired")
    for s in [s for s in ps.of_product(p["id"], ("active",)) if (s["major"], s["minor"]) == (x["major"], x["minor"])]:
        # (the newest live minor of the same major, else the newest deprecated one, as an undone move may go back to it)
        newer = [y for y in lines(p["id"]) if y["major"] == x["major"] and y["minor"] > x["minor"] and y["state"] != "retired"]
        same = next((y for y in newer if y["state"] == "live"), newer[0] if newer else None)
        if same is None:
            nxt = suggest(p, x) or suggest(p)
            await ps.end(_Studio, s, p, f"{x['mm']} was retired" + (f"; subscribe to {nxt['mm']}" if nxt else ""), by_consumer=True)
            db.x("update product_subs set status='retired' where id=?", s["id"])
            ended += 1
            await ps._mail_admins(s["to_pid"], f"{p['name']} {x['mm']} is retired: your workspace's subscription ended",
                                  f"{p['name']} {x['mm']} was retired today and its views in your lakehouse are gone."
                                  + (f" Subscribe to {nxt['mm']} on the product's page." if nxt else "") + "\n")
            continue
        try:
            from . import productmigrate
            got: dict = {}

            async def repoint(ctx, s=s, same=same, got=got):
                got.update(await productmigrate.quietly(s, p, same["mm"], _Studio))
            s2 = await move(s, p, same["mm"], between=repoint, back=same["state"] != "live")
        except Exception as e:                                       # noqa: BLE001 — a newer minor is there: never ended for a
            failed += 1                                              # passing error; the version stays until every one moved
            log.warning("moving subscription %s off %s %s to %s (tried again on the next round): %s", s["id"], p["name"], x["mm"], same["mm"], e)
            continue
        moved += 1
        did = (f" Studio repointed {', '.join(got['rewritten'])} to them." if got.get("rewritten") else "")
        todo = (f" Change these by hand (they still name the {x['mm']} views): {', '.join(got['left'])}." if got.get("left") else "")
        await ps._mail_admins(s["to_pid"], f"{p['name']} {x['mm']} is retired: your workspace now uses {same['mm']}",
                              f"{p['name']} {x['mm']} was retired today; Studio moved your subscription to {same['mm']}. Its views are "
                              f"{', '.join(s2['views'])}, and the {x['mm']} views are gone.{did}{todo}\n")
    if failed:
        return {"version": x["mm"], "moved": moved, "ended": ended, "failed": failed}
    await _drop_own_views(p, x)
    _set(p["id"], x["major"], x["minor"], retired_at=time.time())
    return {"version": x["mm"], "moved": moved, "ended": ended}


async def _empty_schema(ops, pid: str, lakehouse: str, schema: str):
    """A purged product's dropped views out of the lakehouse's recycle bin for good (only that product's schema), so the
    schema can go. Best effort: what's left expires with the bin."""
    from . import dropped
    try:
        ids = {t["id"] for t in await dropped.list_for(ops, pid, lakehouse, strict=True) if t["schema"] == schema}
        if ids:
            left = await dropped.purge_many(ops, pid, lakehouse, ids)
            if left:                                                 # (Lakekeeper deletes in the background: give it a minute)
                await dropped.settled(ops, pid, lakehouse, left, seconds=EMPTY_WAIT)
    except Exception as e:                                           # noqa: BLE001
        log.info("purging %s.%s's dropped views: %s", lakehouse, schema, e)


async def drop_schema(ops, pid: str, lakehouse: str, schema: str) -> bool:
    """A product's schema in a lakehouse, once its views are dropped: their copies out of the recycle bin (only this
    schema's), then the schema, through the catalog as the platform operator (a workspace identity may make a schema but
    not drop it), a few tries while Lakekeeper finishes deleting. The catalog refuses a schema that still holds something
    (someone's own table in it): that one stays. True when it's gone."""
    import asyncio
    import urllib.parse
    from . import services as svc, sharing
    await _empty_schema(ops, pid, lakehouse, schema)
    wh = sharing._warehouse(lakehouse)
    if not wh:
        return True                                                  # (the lakehouse is gone, and the schema with it)
    for attempt in range(DROP_TRIES):
        try:
            await svc._rest(ops, "DELETE", f"/{wh}/namespaces/{urllib.parse.quote(schema, safe='')}")
            return True
        except ApiError as e:
            if "not found" in str(e).lower() or "does not exist" in str(e).lower():
                return True
            if attempt == DROP_TRIES - 1:
                log.warning("schema %s.%s stays: %s", lakehouse, schema, e)
            else:
                await asyncio.sleep(DROP_PAUSE)
    return False


def drop_schema_later(pid: str, lakehouse: str, schema: str):
    """drop_schema in the background (emptying the recycle bin can take a minute): after a subscription ends."""
    from . import services as svc

    async def go():
        try:
            await drop_schema(await svc._ops(), pid, lakehouse, schema)
        except Exception as e:                                       # noqa: BLE001 — best effort; the bin expires anyway
            log.warning("dropping %s.%s after a subscription ended: %s", lakehouse, schema, e)
    background.start(go())


class _Studio:
    sub, username, name = "studio", "studio", "Studio"


async def _drop_own_views(p: dict, x: dict):
    from . import productdefiner, productsubs as ps
    views = [f"{p['catalog']}.{pr.view_schema(p)}.{t['view']}" for t in x["tables"]]
    await ps._drop_views({"id": f"{p['id']}:{x['mm']}", "lakehouse": p["catalog"], "views": views}, p)
    for t in x["tables"]:                                            # (their record and the rules on their names go too)
        productdefiner.forget(p["catalog"], pr.view_schema(p), t["view"])


async def tick(now: dt.date | None = None) -> dict:
    """Every round (10 minutes): subscriptions on an older minor moved to the newest of their major; once their day has
    come, reminders, and versions retired."""
    now = now or today()
    out = {"reminded": 0, "retired": 0, "followed": 0}
    for r in db.q("select distinct product_id from product_subs where status='active'"):
        try:
            out["followed"] += (await follow(pr.get(r["product_id"])))["moved"]
        except Exception as e:                                       # noqa: BLE001 — the others go on
            log.warning("following minors of product %s: %s", r["product_id"], e)
    for r in db.q("select distinct product_id from product_versions where deprecated_at is not null and retired_at is null"):
        try:
            p = pr.get(r["product_id"])
        except ApiError:
            continue
        for x in [y for y in lines(p["id"]) if y["state"] == "deprecated"]:
            try:
                days = (_date(x["retire_on"]) - now).days
                if days <= 0:
                    if not (await retire(p, x)).get("failed"):
                        out["retired"] += 1
                    continue
                for kind, before in NOTICES:
                    if days <= before and kind not in x["notices"] and not (kind == "2w" and days <= 2):
                        await _notify(p, x, "reminder")
                        _set(p["id"], x["major"], x["minor"], notices=json.dumps(x["notices"] + [kind]))
                        out["reminded"] += 1
                        break
            except Exception as e:                                       # noqa: BLE001 — the others go on
                log.warning("the life of %s %s: %s", p["name"], x["mm"], e)
    return out


# ── removing a product altogether (platform admins) ───────────────────────────────────────────────────────────────────
async def purge(user, p: dict, reason: str) -> dict:
    """A platform admin removes a product and everything about it: a demo reset, or one published by mistake. Active
    subscriptions end (their views, model copies and the shares only they needed go; the workspaces' admins are mailed
    with the reason), every version's views go, then its records. Its name is free again. Recorded in the audit log by
    the caller. The governed way to stop offering a product is still to end it version by version."""
    from . import productsubs as ps, services as svc
    reason = " ".join(str(reason or "").split())[:1000]
    if not reason:
        raise ApiError("Say why: subscribing workspaces' admins get it by mail, and the audit log keeps it.")
    ops = await svc._ops()
    subs = db.q("select id from product_subs where product_id=?", p["id"])
    ended, lakehouses = [], set()
    for r in subs:
        s = ps.get(r["id"])
        ps.drop_model_copy(s)
        if s.get("lakehouse") and s["status"] != "requested":         # (ended ones too: their schema may have stayed)
            lakehouses.add((s["to_pid"], s["lakehouse"]))
        if s["status"] == "active":
            await ps._drop_views(s, p)
            await ps._unshare(s, ops)
            lakehouses.add((s["to_pid"], s["lakehouse"]))
            ended.append(s["to_pid"])
            await ps._mail_admins(s["to_pid"], f"The data product {p['name']} was removed",
                                  f"A platform admin removed the data product {p['name']}, which your workspace used ({s['version']}).\n\n"
                                  f"Why: {reason}\n\nIts views in {s['lakehouse']}.{pr.view_schema(p)} are gone.\n")
    for x in lines(p["id"]):
        if x["state"] != "retired":
            try:
                await _drop_own_views(p, x)
            except Exception as e:                                   # noqa: BLE001 — the records go anyway
                log.warning("purging %s: views of %s: %s", p["name"], x["mm"], e)
    schema = pr.view_schema(p)
    lakehouses.add((p["project_id"], p["catalog"]))
    for pid, lh in sorted(lakehouses):                               # (the schemas the product made, emptied now)
        await drop_schema(ops, pid, lh, schema)
    sub_ids = [r["id"] for r in subs]
    marks = ",".join("?" * len(sub_ids)) or "null"
    for t in ("product_shares", "product_watchers"):
        db.x(f"delete from {t} where sub_id in ({marks})", *sub_ids)
    for t in ("product_migrations", "product_subs", "product_versions", "product_extensions", "product_status_log", "product_usage", "product_status"):
        db.x(f"delete from {t} where product_id=?", p["id"])
    db.x("delete from products where id=?", p["id"])
    from . import marks
    marks.forget(p["project_id"], f"product:{p['id']}")
    return {"removed": p["name"], "subscriptions_ended": len(ended)}

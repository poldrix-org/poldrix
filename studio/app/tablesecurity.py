"""Row and column security of lakehouse tables: which rows a workspace's viewers see, and which columns are masked.

A table's definition (workspace admins set it):
    rows     [{"people": [member id or "group:<id>", …] or ["*"], "filter": "region = 'north'"}]   a viewer sees the rows of every
             filter that's theirs ("*": every viewer); with rows defined, one without a filter sees none
    columns  [{"column": "salary", "mask": "null" | "redact" | "last4" | "year", "except": [member id or "group:<id>", …]}]
A filter is one Trino expression on the table's columns; {{ email }} and {{ username }} become the viewer's own.
A group (groups.py: a Keycloak group platform admins keep) stands for those of its members who are the workspace's viewers:
it's turned into them when the rules are worked out, so a change of members holds like a change of the rule.

It holds for everyone except the workspace's contributors and admins (who may read and change the files anyway) and its own
identity. Enforced by Trino through OPA (deploy/opa-security.rego), so in SQL, reports, data agents, semantic models and
downloads, whoever asks. Spark and PyIceberg read a table's files, so there it's all or nothing: for the people it limits,
the catalog's public address refuses to give out such a table (catalogguard.py).

What the members may see is worked out here, when something changes and every minute, and written for OPA and the guard
(services.write_opa_data). What isn't known there is refused: somebody it doesn't list sees no rows."""
import asyncio
import json
import logging
import re
import time

from . import config, db, lakefiles, semantic, services as svc
from .services import ApiError, _q

log = logging.getLogger("studio.tablesecurity")
MASKS = {"null": "empty", "redact": "*** (text)", "last4": "the last four characters (text)", "email": "the first letter and the domain (e-mail addresses)",
         "ipnet": "the network only (IP addresses)", "year": "the year only (dates)"}
WHOLE_MASKS = ("null", "redact")                             # (those that show nothing of the value)
TEXT_MASKS, DATE_MASKS = ("redact", "last4", "email", "ipnet"), ("year",)
# the mask that fits a kind of private data (privatedata.KINDS) best: what the Security tab suggests for a column it found
SUGGEST = {"email": "email", "ip": "ipnet", "phone": "last4", "card": "last4", "iban": "last4", "birth": "year"}


def fits(mask: str, typ: str) -> bool:
    """Can a column of this type take this mask?"""
    text, date = re.match(r"^(varchar|char)\b", typ or "", re.I), re.match(r"^(date|timestamp)\b", typ or "", re.I)
    return mask in MASKS and (mask not in TEXT_MASKS or bool(text)) and (mask not in DATE_MASKS or bool(date))


def suggested(kind: str, typ: str, inside: bool = False) -> str:
    """The mask the Security tab offers first for a column found to hold this kind of private data. inside: it's somewhere in
    the column's JSON, so only a mask that hides the whole value does (an e-mail mask would show all after the first @)."""
    m = "redact" if inside else SUGGEST.get(kind, "redact")
    return m if fits(m, typ) else ("redact" if fits("redact", typ) else "null")
WRITERS = ("admin", "member", "contributor")
GROUP = "group:"
WORKSPACE = "workspace:"                                  # (a data product's rules only: that workspace's own identity, productrules.py)


def member_of() -> dict[str, set[str]]:
    """{"oidc~<sub>": {"group:<id>", "workspace:<id>", …}}: the groups each person is in, and each workspace's identity in
    "workspace:<its id>" (its pipelines and lake views refreshed on change run as it; groups hold people only)."""
    from . import groups as grp
    out = {k: set(v) for k, v in grp.membership().items()}
    try:
        for r in db.q("select project_id, sa_user_id from identities where sa_user_id is not null and sa_user_id <> ''"):
            out.setdefault(f"oidc~{r['sa_user_id']}", set()).add(WORKSPACE + r["project_id"])
    except Exception:                                     # noqa: BLE001 — (pipelines not set up: no identities)
        pass
    return out
PLACE = re.compile(r"\{\{\s*(email|username)\s*\}\}")
# '{{ email }}' (or "{{ email }}"), as people naturally write it: the placeholder is a quoted value already
QUOTED_PLACE = re.compile(r"""(['"])\s*(\{\{\s*(?:email|username)\s*\}\})\s*\1""")

SCHEMA = """
create table if not exists table_security (id integer primary key autoincrement, project_id text, catalog text, schema_name text, table_name text,
  definition text, types text, resolved text default '', changed_by text, changed real, unique (catalog, schema_name, table_name));
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
    from . import groups
    groups.init()


def forget_lakehouse(catalog: str):
    db.x("delete from table_security where catalog=?", catalog)
    try:
        from . import productdefiner
        productdefiner.forget_lakehouse(catalog)
    except Exception:                                     # noqa: BLE001 — (not set up)
        pass


def _row(r: dict) -> dict:
    return {**r, "definition": json.loads(r["definition"]), "types": json.loads(r["types"])}


def get(pid: str, catalog: str, schema: str, table: str) -> dict | None:
    r = db.q("select * from table_security where project_id=? and catalog=? and schema_name=? and table_name=?", pid, catalog, schema, table)
    return _row(r[0]) if r else None


def list_for(pid: str) -> list[dict]:
    return [_row(r) for r in db.q("select * from table_security where project_id=? order by catalog, schema_name, table_name", pid)]


# ── the rules ─────────────────────────────────────────────────────────────
def _people(v, members: set[str], star=False, groups: dict[str, str] | None = None) -> list[str]:
    """members: the ids a rule may name (members, and the groups as "group:<id>"); groups {"group:<id>": name}, so a group may be
    named by its name too ("group:Sales managers")."""
    v = [x.strip() for x in v.split(",")] if isinstance(v, str) else list(v or [])
    by_name = {n.lower(): ref for ref, n in (groups or {}).items()}
    out = []
    for x in v:
        x = str(x).strip()
        if not x:
            continue
        if x == "*" and star:
            return ["*"]
        if x.startswith(GROUP):
            x = x if x in members else by_name.get(x[len(GROUP):].strip().lower(), x)
            if x not in members:
                raise ApiError(f"There's no group {x[len(GROUP):][:80]} (Configuration > People & Groups).")
        else:
            x = x if x.startswith("oidc~") else f"oidc~{x}"
        if x not in members:
            raise ApiError("Only members of this workspace, and groups, can be in a rule.")
        if x not in out:
            out.append(x)
    return out


def clean(d, types: dict[str, str], members: set[str], groups: dict[str, str] | None = None) -> dict:
    d = d if isinstance(d, dict) else {}
    rows, cols = [], []
    if not isinstance(d.get("rows") or [], list) or not isinstance(d.get("columns") or [], list) or len(d.get("rows") or []) > 50 or len(d.get("columns") or []) > 200:
        raise ApiError("At most 50 row rules and 200 columns.")
    for r in d.get("rows") or []:
        f = QUOTED_PLACE.sub(r"\2", str((r or {}).get("filter") or "").strip())
        who = _people((r or {}).get("people"), members, star=True, groups=groups)
        if not f and not who:
            continue
        if not who:
            raise ApiError("A row rule needs people (or everyone who views).")
        semantic.check_expression(PLACE.sub("''", f), "Row rule")
        rows.append({"people": who, "filter": f})
    for c in d.get("columns") or []:
        n = str((c or {}).get("column") or "").strip()
        mask = str((c or {}).get("mask") or "null")
        if not n:
            continue
        if n not in types:
            raise ApiError(f"The table has no column {n[:80]}.")
        if n in {x["column"] for x in cols}:
            raise ApiError(f"Column {n} is there twice.")
        cols.append({"column": n, "mask": mask, "except": _people((c or {}).get("except"), members, groups=groups)})
        expression(n, mask, types[n])
    return {"rows": rows, "columns": cols}


def expression(column: str, mask: str, typ: str) -> str:
    """What a masked column reads as (its type stays)."""
    col, text = '"' + column.replace('"', '""') + '"', re.match(r"^(varchar|char)\b", typ, re.I)
    if mask not in MASKS:
        raise ApiError(f"A mask is one of {', '.join(MASKS)}.")
    if mask in TEXT_MASKS and not text:
        raise ApiError(f"{column} is {typ}: {mask} is for text (use null).")
    if mask == "year" and not re.match(r"^(date|timestamp)\b", typ, re.I):
        raise ApiError(f"{column} is {typ}: year is for dates.")
    if mask == "null":
        return f"CAST(NULL AS {typ})"
    if mask == "redact":
        return f"CAST('***' AS {typ})"
    if mask == "year":
        return f"CAST(date_trunc('year', {col}) AS {typ})"
    if mask == "email":                                   # e***@example.com: whose it is gone, the company's domain stays
        return f"CAST(CASE WHEN {col} IS NULL THEN NULL WHEN strpos({col}, '@') > 1 THEN substr({col}, 1, 1) || '***' || substr({col}, strpos({col}, '@')) ELSE '***' END AS {typ})"
    if mask == "ipnet":                                   # 192.168.1.x; an IPv6 address: its first three groups (a /48)
        return (rf"CAST(CASE WHEN {col} IS NULL THEN NULL WHEN regexp_like({col}, '^\d{{1,3}}(\.\d{{1,3}}){{3}}$') THEN regexp_replace({col}, '\.\d{{1,3}}$', '.x') "
                rf"WHEN regexp_like({col}, '^([0-9A-Fa-f]{{1,4}}:){{3}}') THEN regexp_extract({col}, '^([0-9A-Fa-f]{{1,4}}:){{3}}') || ':' "
                rf"ELSE '***' END AS {typ})")
    return f"CAST(CASE WHEN length({col}) > 4 THEN '***' || substr({col}, -4) ELSE '***' END AS {typ})"


def _masking(column: str, mask: str, typ: str) -> str:
    """expression, for a rule that's there: a column that changed type since, which its mask isn't for, shows nothing."""
    return expression(column, mask if fits(mask, typ) else "null", typ)


def filled(f: str, person: dict) -> str:
    return PLACE.sub(lambda m: "'" + str(person.get(m[1]) or "").lower().replace("'", "''") + "'", f)


def resolve(d: dict, types: dict[str, str], roles: dict[str, str], people: dict[str, dict], services: list[str],
            groups: dict[str, set[str]] | None = None) -> dict:
    """What OPA and the guard read: who it doesn't hold for, and what each viewer sees. groups: {member id: {"group:<id>", …}},
    the groups each person is in (a rule for a group is a rule for each of them)."""
    sub = lambda m: m.removeprefix("oidc~")                                  # noqa: E731
    mo = d.get("model") or {}                                                # (a data product's rules: productrules.py)
    mrows, mcols = mo.get("rows") or [], [c for c in mo.get("columns") or [] if c["column"] in types]
    # (a data product's view that runs as its workspace: the rules of what it reads, restated on it: productdefiner.py)
    parts = [{"rows": x.get("rows") or [], "columns": [c for c in x.get("columns") or [] if c["column"] in types]} for x in d.get("restated") or []]
    own_cols = {c["column"] for c in d["columns"]}
    masks = {c["column"]: _masking(c["column"], c["mask"], types[c["column"]]) for x in reversed(parts) for c in x["columns"]}
    masks.update({c["column"]: _masking(c["column"], c["mask"], types[c["column"]]) for c in mcols if c["column"] not in own_cols})
    masks.update({c["column"]: _masking(c["column"], c["mask"], types[c["column"]]) for c in d["columns"]})
    users = {}
    for m, role in roles.items():
        if role in WRITERS:
            continue
        me = {m} | (groups or {}).get(m, set())
        mine = [f"({filled(r['filter'], people.get(m, {}))})" for r in d["rows"] if r["people"] == ["*"] or me & set(r["people"])]
        theirs = [f"({filled(r['filter'], people.get(m, {}))})" for r in mrows if r["people"] == ["*"] or me & set(r["people"])]
        rows = ([] if not d["rows"] else [" OR ".join(mine) if mine else "false"]) + ([] if not mrows else [" OR ".join(theirs) if theirs else "false"])
        for x in parts:                                                      # (each part: OR'ed within, AND'ed with the rest; any mask
            got = [f"({filled(r['filter'], people.get(m, {}))})" for r in x["rows"] if r["people"] == ["*"] or me & set(r["people"])]   # holds)
            rows += [" OR ".join(got) if got else "false"] if x["rows"] else []
        users[sub(m)] = {"rows": rows,
                         "masks": {**{c["column"]: masks[c["column"]] for x in parts for c in x["columns"] if not me & set(c.get("except") or [])},
                                   **{c["column"]: masks[c["column"]] for c in mcols if c["column"] not in own_cols and not me & set(c.get("except") or [])},
                                   **{c["column"]: masks[c["column"]] for c in d["columns"] if not me & set(c["except"])}}}
    return {"exempt": sorted({sub(m) for m, role in roles.items() if role in WRITERS} | set(services)), "users": users,
            "default": {"rows": ["false"] if d["rows"] or mrows or any(x["rows"] for x in parts) else [], "masks": masks}}


def for_person(sub: str, table: str) -> dict | None:
    """What a table's rules leave this person (catalog.schema.table), as worked out for the query engine: {"rows": True when
    they see only some rows, "masked": {column: how it shows}}, or None when they see all of it (or it isn't limited). A
    table shortcut or a data product's view answers for the table under it (underlying)."""
    parts = underlying(table)[-1].lower().split(".")
    if len(parts) != 3:
        return None
    r = db.q("select definition, resolved from table_security where catalog=? and schema_name=? and table_name=?", *parts)
    if not r:
        return None
    if not r[0]["resolved"]:
        return {"rows": True, "masked": {}}                                     # (not worked out yet: nothing shows)
    res, d = json.loads(r[0]["resolved"]), json.loads(r[0]["definition"])
    me = sub.removeprefix("oidc~")
    if me in res.get("exempt", []):
        return None
    mine = res.get("users", {}).get(me, res.get("default", {}))
    mo = d.get("model") or {}
    how = {**{c["column"]: MASKS.get(c["mask"], c["mask"]) for x in d.get("restated") or [] for c in x.get("columns") or []},
           **{c["column"]: MASKS.get(c["mask"], c["mask"]) for c in mo.get("columns", [])}, **{c["column"]: MASKS.get(c["mask"], c["mask"]) for c in d.get("columns", [])}}
    masked = {c: how.get(c, "masked") for c in mine.get("masks", {})}
    rows = bool(mine.get("rows"))
    if not (rows or masked):
        return None
    return {"rows": rows, "masked": masked, "why": why(d, set(masked), rows)}


def _owner_now(mo: dict) -> str:
    """The product's owner as it is now (handed over since its rules were saved: the new one)."""
    try:
        r = db.q("select owner_name from products where id=?", mo["product_id"]) if mo.get("product_id") else \
            db.q("select owner_name from products where name=?", mo.get("product") or "")
    except Exception:                                     # noqa: BLE001 — (no products table: what was stored)
        r = []
    return (r[0]["owner_name"] if r and r[0]["owner_name"] else None) or mo.get("owner") or ""


def underlying(table: str) -> list[str]:
    """The names a table is read by, down to the one its rules are on: a table shortcut reads its source, a data product's
    view (lh.product_<slug>.<table>__v<major>_<minor>) its product's table. [table, …, the table itself]."""
    from . import products as pr, productsubs
    chain = [table]
    for _ in range(8):
        parts = chain[-1].lower().split(".")
        if len(parts) != 3 or db.q("select 1 from table_security where catalog=? and schema_name=? and table_name=?", *parts):
            break
        r = db.q("select source from shortcuts where catalog=? and kind='table' and path=?", parts[0], f"{parts[1]}.{parts[2]}")
        nxt = (json.loads(r[0]["source"] or "{}").get("table") or "").lower() if r else ""
        m = re.match(r"^(.+)__v(\d+)_(\d+)$", parts[2]) if not nxt and parts[1].startswith("product_") else None
        if m:
            for p in pr.all_products():
                if pr.view_schema(p).lower() != parts[1]:
                    continue
                try:
                    v = productsubs.version_of(p, int(m[2]), int(m[3]))
                except Exception:                         # noqa: BLE001 — (no such version)
                    break
                t = next((t for t in v["tables"] if pr.view_name(t["table"], int(m[2]), int(m[3])).lower() == parts[2]), None)
                if t:                                     # (a subscription's view reads the producer's: its rules are there)
                    own = f"{p['catalog']}.{parts[1]}.{parts[2]}".lower()
                    nxt = own if parts[0] != p["catalog"].lower() and db.q(
                        "select 1 from table_security where catalog=? and schema_name=? and table_name=?", *own.split(".")) \
                        else f"{p['catalog']}.{t['schema']}.{t['table']}".lower()
                break
        if not nxt or nxt in chain:
            break
        chain.append(nxt)
    return chain


def why(d: dict, masked: set[str], rows: bool) -> list[str]:
    """Which rules limit a table, and whom to ask: its workspace's own, a data product's (by name, with its owner)."""
    out, mo = [], d.get("model") or {}
    who = _owner_now(mo) if mo else ""
    owner = f" (owner: {who})" if who else ""
    if rows and d.get("rows"):
        out.append("rows: the table's own row rules (its workspace's admins)")
    if rows and mo.get("rows"):
        out.append(f"rows: rule {', '.join(sorted({r['rule'] for r in mo['rows']}))} of the data product {mo.get('product', '')}{owner}")
    own = {c["column"] for c in d.get("columns", [])}
    for c in sorted(masked & own):
        out.append(f"{c}: masked by the table's own rules (its workspace's admins)")
    for c in mo.get("columns", []):
        if c["column"] in masked and c["column"] not in own:
            out.append(f"{c['column']}: masked by rule {c['rule']} of the data product {mo.get('product', '')}{owner}")
    said = own | {c["column"] for c in mo.get("columns", [])}
    for x in d.get("restated") or []:                     # (a data product's view: the rules of what it reads, held on it)
        if rows and x.get("rows"):
            out.append(f"rows: the rules of {x.get('from')} (its workspace's admins), held on this data product's view")
        for c in x.get("columns") or []:
            if c["column"] in masked and c["column"] not in said:
                said.add(c["column"])
                out.append(f"{c['column']}: masked by the rules of {x.get('from')} (its workspace's admins), held on this data product's view")
    return out


async def set_model_part(user, pid: str, table: str, part: dict | None):
    """A data product's rules on one of its tables (productrules.py); None: they're gone. The table's own rules stay as they are."""
    cat, sch, tbl = table.split(".")
    r = db.q("select * from table_security where catalog=? and schema_name=? and table_name=?", cat, sch, tbl)
    if r:
        d = json.loads(r[0]["definition"])
        if part:
            d["model"] = part
        else:
            d.pop("model", None)
        if not (d.get("rows") or d.get("columns") or d.get("model")):
            db.x("delete from table_security where id=?", r[0]["id"])
            return
        types = json.loads(r[0]["types"] or "{}")
        if part:
            types = {**{c["name"]: c["type"] for c in await svc.describe(user, cat, sch, tbl)}, **types}
        db.x("update table_security set definition=?, types=?, resolved='' where id=?", json.dumps(d), json.dumps(types), r[0]["id"])
    elif part:
        types = {c["name"]: c["type"] for c in await svc.describe(user, cat, sch, tbl)}
        db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types, changed_by, changed) values (?,?,?,?,?,?,?,?)",
             pid, cat, sch, tbl, json.dumps({"rows": [], "columns": [], "model": part}), json.dumps(types), user.username, time.time())


NOBODY = {"exempt": [], "users": {}, "default": {"rows": ["false"], "masks": {}}}


def opa_data() -> dict:
    """{catalog: {schema: {table: {exempt, users, default}}}}; a table that isn't worked out yet shows nothing."""
    out: dict = {}
    for r in db.q("select * from table_security"):
        out.setdefault(r["catalog"], {}).setdefault(r["schema_name"], {})[r["table_name"]] = json.loads(r["resolved"]) if r["resolved"] else NOBODY
    return out


def guard_data() -> dict:
    """{warehouse id: catalog} of the lakehouses with such tables (catalogguard.py), and Trino's own identity."""
    return {"warehouses": {r["warehouse_id"]: r["catalog"] for r in db.q("select distinct l.warehouse_id, l.catalog from lakehouses l join table_security s on s.catalog=l.catalog")},
            "services": [svc.TRINO_PRINCIPAL.removeprefix("oidc~"), config.OPS_SUB]}


# ── keeping it up to date ─────────────────────────────────────────────────
async def refresh(pids=None) -> bool:
    """Work out again who sees what; True when something changed."""
    changed = False
    try:                                                  # (data products' views that run as their workspace: the rules of
        from . import productdefiner                      #  what they read, as they are now: productdefiner.py)
        moved = productdefiner.sync_rules()
    except Exception as e:                                # noqa: BLE001 — what's there stays (fail closed: a view without its
        log.warning("rules of data products' views: %s", e)   # record isn't read by anyone but its workspace)
        moved = set()
    if pids is not None and moved:
        pids = set(pids) | moved
    todo: dict[str, list[dict]] = {}
    for r in db.q("select * from table_security"):
        if pids is None or r["project_id"] in pids:
            todo.setdefault(r["project_id"], []).append(r)
    if not todo:
        svc.write_opa_data(force=False)
        return False
    ops = await svc._ops()
    known = {u["id"]: {"email": u.get("email") or "", "username": u.get("email") or u.get("name") or ""} for u in await svc.known_users(ops)}
    names = {f"oidc~{r['sub']}": r["username"] for r in db.q("select sub, username from sessions where username <> '' group by sub")}
    members = member_of()
    from . import sharing
    failed = None
    for pid, rows in todo.items():
        try:
            roles = await svc.roles(ops, pid)
            services = [r["sa_user_id"] for r in db.q("select sa_user_id from identities where project_id=?", pid)] + [svc.TRINO_PRINCIPAL.removeprefix("oidc~"), config.OPS_SUB]
            people = {m: {"email": known.get(m, {}).get("email", ""), "username": names.get(m) or known.get(m, {}).get("username", "")} for m in roles}
            for r in rows:
                mine, ppl = dict(roles), people
                try:
                    for to in {**dict.fromkeys(x["to_pid"] for x in sharing.of_table(r["catalog"], r["schema_name"], r["table_name"]) if x["table_id"]),
                               **dict.fromkeys(_view_readers(r["catalog"], r["schema_name"], r["table_name"]))}:
                        try:                               # (people of workspaces it's shared with, or that subscribe to it: viewers here)
                            for m in await sharing.readers(ops, to):
                                mine.setdefault(m, "viewer")
                        except Exception as e:             # noqa: BLE001 — (a workspace that can't be read: its people get what anyone
                            log.warning("who reads %s.%s.%s in %s: %r", r["catalog"], r["schema_name"], r["table_name"], to, e)   # unknown gets)
                    ppl = {**people, **{m: {"email": known.get(m, {}).get("email", ""), "username": names.get(m) or known.get(m, {}).get("username", "")}
                                        for m in mine if m not in people}}
                    x = json.dumps(resolve(json.loads(r["definition"]), json.loads(r["types"]), mine, ppl, services, members), sort_keys=True)
                except Exception as e:                     # noqa: BLE001 — this table: no rows for its viewers; the others go on
                    log.warning("the rules of %s.%s.%s can't be worked out: %r", r["catalog"], r["schema_name"], r["table_name"], e)
                    x = json.dumps(resolve({"rows": [{"people": ["*"], "filter": "false"}], "columns": []}, {}, mine, ppl, services, members), sort_keys=True)
                if x != r["resolved"]:
                    db.x("update table_security set resolved=? where id=?", x, r["id"])
                    changed = True
        except Exception as e:                             # noqa: BLE001 — (its roles can't be read now: the others go on)
            log.warning("who sees what in %s: %r", pid, e)
            failed = failed or e
    svc.write_opa_data(force=changed)          # (unchanged: written only if an earlier write didn't get through)
    if failed:
        raise failed                                       # (whoever asked hears it; the loop tries again within a minute)
    return changed


def has_rules(catalog: str, schema: str, table: str) -> bool:
    import sqlite3
    try:
        return bool(db.q("select 1 from table_security where catalog=? and schema_name=? and table_name=?", catalog, schema, table))
    except sqlite3.OperationalError:                      # (not set up: none)
        return False


def _view_readers(catalog: str, schema: str, view: str) -> list[str]:
    """The workspaces a view is granted to (a data product's view, for its subscriptions: productviews.view_shares)."""
    import sqlite3
    try:
        return [r["to_pid"] for r in db.q("select distinct to_pid from view_shares where catalog=? and schema_name=? and view_name=?",
                                           catalog, schema, view)]
    except sqlite3.OperationalError:                      # (not set up: none)
        return []


async def members_changed(pid: str):
    """Somebody joined, left or got another role."""
    if db.q("select 1 from table_security where project_id=? limit 1", pid):
        try:
            await refresh([pid])
        except Exception as e:                            # noqa: BLE001 — the loop tries again within a minute
            log.warning("table security of %s: %s", pid, e)


async def groups_changed(ref: str | None = None):
    """A group's members changed (or any group's: None): the rules that name it are worked out again, and OPA gets them."""
    pids = None
    if ref:
        from . import groups as grp
        pids = {u["project_id"] for u in grp.used_in(ref.removeprefix(grp.PREFIX)).get(ref, [])}
        if not pids:
            return
    try:
        await refresh(pids)
    except Exception as e:                                # noqa: BLE001 — the loop tries again within a minute; the change
        log.warning("table security after a group change (%s): %s", ref or "any group", e)   # itself is made and recorded



async def save(user, pid: str, catalog: str, schema: str, table: str, definition) -> dict | None:
    """A table's rules, all of them (none: it isn't limited any more)."""
    await svc.require(user, pid, "read_grants", "set row and column security")
    if lakefiles.project_of(catalog) != pid:
        raise ApiError("Not a lakehouse of this workspace.")
    schema, table = schema.strip().lower(), table.strip().lower()
    if not isinstance(definition, dict):
        raise ApiError("Rules as {rows, columns}.")
    kept = (db.q("select definition from table_security where catalog=? and schema_name=? and table_name=?", catalog, schema, table) or [None])[0]
    model_part = json.loads(kept["definition"]).get("model") if kept else None      # (a data product's rules: not the admins' to change here)
    restated = json.loads(kept["definition"]).get("restated") if kept else None     # (on a product's view: what it reads, productdefiner.py)
    if not (definition.get("rows") or definition.get("columns")) and not model_part and not restated:
        db.x("delete from table_security where catalog=? and schema_name=? and table_name=?", catalog, schema, table)
        svc.write_opa_data()
        return None
    from . import rtlake
    if names := await rtlake.reads(pid, catalog, schema, table):
        raise ApiError(f"The eventhouse reads {schema}.{table} (as {', '.join(names)}), and everybody who reads the eventhouse would see all of it: "
                       "remove it there first (Eventhouse > Lakehouse tables).")
    now = {c["name"]: c["type"] for c in await svc.describe(user, catalog, schema, table)}
    old = get(pid, catalog, schema, table)
    # (a masked column that was dropped keeps its rule: it may come back)
    types = {**{c["column"]: old["types"][c["column"]] for c in (old["definition"]["columns"] if old else [])}, **now}
    roles = await svc.roles(await svc._ops(), pid)
    # (somebody in a rule who left the workspace since doesn't keep the others from being changed)
    was = {m for r in old["definition"]["rows"] for m in r["people"]} | {m for c in old["definition"]["columns"] for m in c["except"]} if old else set()
    from . import groups as grp
    known = grp.names()
    d = clean(definition, types, set(roles) | set(known) | (was - {"*"}), known)
    if model_part:
        d["model"] = model_part
    if restated:
        d["restated"] = restated
    # each filter is tried, as it would be: one that can't run would close the table for its people
    for r in d["rows"]:
        try:
            await svc.run_sql(user, f"EXPLAIN (TYPE VALIDATE) SELECT 1 FROM {_q(catalog, schema, table)} WHERE ({filled(r['filter'], {'email': 'a@b.c', 'username': 'a'})})", catalog=catalog, limit=1)
        except ApiError as e:
            raise ApiError(f"Row rule {r['filter'][:100]}: {e}") from None
    masks = [expression(c["column"], c["mask"], types[c["column"]]) for c in d["columns"] if c["column"] in now]
    if masks:
        await svc.run_sql(user, f"EXPLAIN (TYPE VALIDATE) SELECT {', '.join(masks)} FROM {_q(catalog, schema, table)}", catalog=catalog, limit=1)
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types, changed_by, changed) values (?,?,?,?,?,?,?,?) "
         "on conflict(catalog, schema_name, table_name) do update set project_id=excluded.project_id, definition=excluded.definition, types=excluded.types, resolved='', "
         "changed_by=excluded.changed_by, changed=excluded.changed", pid, catalog, schema, table, json.dumps(d), json.dumps(types), user.username, time.time())
    svc.write_opa_data()                                  # (closed for viewers until it's worked out, right below)
    await refresh([pid])
    await _wait_opa(catalog, schema, table)
    out = get(pid, catalog, schema, table)
    from . import productdefiner
    if closed := productdefiner.closed_by(catalog, schema, table):
        out["warning"] = (f"Data products' views read {schema}.{table} in a way these rules can't follow, so they're closed (no rows for "
                          f"anyone the rules limit) until their owners change them: {', '.join(closed)}. Their pages say why.")
    return out


async def _wait_opa(catalog, schema, table):
    import httpx
    want = json.loads(db.q("select resolved from table_security where catalog=? and schema_name=? and table_name=?", catalog, schema, table)[0]["resolved"] or "null")
    async with httpx.AsyncClient(timeout=5) as h:
        for _ in range(20):
            r = await h.get(f"{config.OPA_URL}/v1/data/poldrix/security/{catalog}/{schema}/{table}")
            if r.status_code == 200 and r.json().get("result") == want:
                return
            await asyncio.sleep(0.5)
    raise ApiError("Saved, but the permission service hasn't picked it up yet: look again in a minute.")


async def loop():
    from . import groups as grp
    while True:
        await asyncio.sleep(60)
        try:                                              # (groups' members as Keycloak has them now: a change made there, or by
            await grp.sync()                              #  company sign-in, holds within the minute)
        except Exception as e:                            # noqa: BLE001 — the last copy stays
            log.warning("groups: %s", e)
        try:
            await refresh()
        except Exception as e:                            # noqa: BLE001
            log.warning("table security: %s", e)
        try:                                              # (shares past their last day, taken back within the minute)
            from . import sharing
            await sharing.end_due_now()
        except Exception as e:                            # noqa: BLE001
            log.warning("ending shares: %s", e)


# ── renames: the rules go with the table ───────────────────────────────────────────────────────────────────────────
# Rules are kept by a table's name (the engine asks by name). A table renamed with its rules left behind would be open
# under the new name, so: Studio puts the rules on the new name first, waits until the engine has them, renames, then
# drops the old name's (rename_with_rules). The engine refuses any other rename of a table with rules (opa-security.rego:
# rename_loses_rules), and the catalog's guard refuses renames in a lakehouse with rules through the catalog itself
# (Spark, PyIceberg), which no rule could follow.
def renamed_by(sql: str, catalog: str | None, schema: str | None) -> tuple[tuple[str, str, str], tuple[str, str, str]] | None:
    """(old, new) when the statement renames a table that has rules; else None."""
    if not re.match(r"\s*alter\s+table\b", sql, re.I) or not re.search(r"\brename\b", sql, re.I):
        return None
    import sqlglot
    from sqlglot import exp
    try:
        tree = sqlglot.parse_one(sql, read="trino")
    except Exception:                                     # noqa: BLE001 — (Trino says what's wrong; the engine's rule still holds)
        return None
    acts = tree.args.get("actions") or [] if isinstance(tree, exp.Alter) else []
    if len(acts) != 1 or type(acts[0]).__name__ != "AlterRename" or not isinstance(acts[0].this, exp.Table):
        return None

    def name(t, cat, sch):
        return ((t.catalog or cat or "").lower(), (t.db or sch or "dbo").lower(), t.name.lower())
    old = name(tree.this, catalog, schema)
    new = name(acts[0].this, old[0], old[1] if not acts[0].this.catalog else None)
    if not db.q("select 1 from table_security where catalog=? and schema_name=? and table_name=?", *old):
        return None
    return old, new


async def hold_for(old: tuple[str, str, str], new: tuple[str, str, str]):
    """The rules of `old` on `new` too, with the engine having them (before a rename, a schema move or a hand-over makes
    `new`). Kept by name: the rules don't name the table itself."""
    r = db.q("select * from table_security where catalog=? and schema_name=? and table_name=?", *old)
    if not r or db.q("select 1 from table_security where catalog=? and schema_name=? and table_name=?", *new):
        return
    r = r[0]
    pid = lakefiles.project_of(new[0]) or r["project_id"]
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types, resolved, changed_by, changed) "
         "values (?,?,?,?,?,?,?,?,?)", pid, *new, r["definition"], r["types"], r["resolved"], r["changed_by"], time.time())
    svc.write_opa_data()
    await refresh([pid])
    await _wait_opa(*new)


def let_go(name: tuple[str, str, str]):
    db.x("delete from table_security where catalog=? and schema_name=? and table_name=?", *name)


async def rename_with_rules(run, old: tuple[str, str, str], new: tuple[str, str, str]):
    """Renames with `run()` (the statement), the rules on the new name before and only there after."""
    await hold_for(old, new)
    try:
        out = await run()
    except BaseException:
        if old != new:
            let_go(new)
            svc.write_opa_data()
        raise
    if old != new:
        let_go(old)
        if old[0] == new[0]:
            follow_rename(old, new)
        svc.write_opa_data()
        await refresh([lakefiles.project_of(new[0])] if lakefiles.project_of(new[0]) else None)
    return out


def follow_rename(old: tuple[str, str, str], new: tuple[str, str, str]):
    """A table renamed within its lakehouse keeps its id, its Lakekeeper grants and so its shares: the records Studio
    keeps of them by name move along (else the shared workspaces' readers drop out of the rules' "everyone", and see no
    rows, and the share's cleanup takes it for a dropped table)."""
    for t in ("table_shares", "table_grants"):
        db.x(f"update {t} set schema_name=?, table_name=? where catalog=? and schema_name=? and table_name=?",
             new[1], new[2], *old)

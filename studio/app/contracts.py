"""Data contracts and schema-change warnings.

- A table's columns are compared every time Studio records them (datagov.remember_columns: the nightly maintenance, the
  catalog refresh, someone opening the table): what was added, removed or retyped is kept as its schema history.
- A contract is what the table's owner promises its readers: these columns, of these types (a snapshot the owner makes,
  then trims). Columns added never break it; a contract column removed or retyped does.
- A broken contract mails the table's owner and steward and the owners and stewards of the tables built from it
  (lineage), once per change, and shows on the table's governance page, in the Catalog and over MCP.
- Warned first: a statement in Studio's SQL editors or MCP run_sql that would break a contract (dropping, renaming or
  retyping a contract column, replacing or dropping the table) is stopped with what it breaks and who reads the table,
  until it's run again with the line `-- break contract` in it.
"""
import json
import logging
import re
import time

from . import db
from .services import ApiError
from .sqlguard import TooComplex

log = logging.getLogger("studio.contracts")
SCHEMA = """
create table if not exists table_contracts (catalog text, schema_name text, table_name text, columns text, note text,
  by text, at real, primary key (catalog, schema_name, table_name));
create table if not exists schema_changes (id integer primary key autoincrement, catalog text, schema_name text,
  table_name text, at real, added text, removed text, retyped text, breaks text, mailed real);
create index if not exists ix_schema_changes on schema_changes (catalog, schema_name, table_name, at);
"""
CONFIRM = "-- break contract"
KEEP_DAYS = 400

# the catalog's (Iceberg's) type names, in the SQL endpoint's (Trino's) words: one spelling whichever recorded them
_ICEBERG = {"int": "integer", "long": "bigint", "float": "real", "string": "varchar", "binary": "varbinary", "time": "time(6)",
            "timestamp": "timestamp(6)", "timestamptz": "timestamp(6) with time zone", "timestamp_ns": "timestamp(9)",
            "timestamptz_ns": "timestamp(9) with time zone", "struct": "row", "list": "array"}


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def spelled(t: str) -> str:
    """A type as Trino spells it: int -> integer, string -> varchar, decimal(10, 2) -> decimal(10,2)."""
    t = re.sub(r"(?<!\s)\s*,\s*", ",", str(t or "").strip().lower())
    if t.startswith("fixed["):
        return "varbinary"
    return _ICEBERG.get(t, t)


def kind(t: str) -> str:
    """What two spellings of a type have to agree on: the whole type, but only the kind of a nested one (row, array, map)."""
    t = spelled(t)
    m = re.match(r"(row|array|map)\b", t)
    return m[1] if m else t


# ── what changed ────────────────────────────────────────────────────────────────────────────────────────────────────
def diff(before: list, after: list) -> tuple[list, list, list]:
    """(added [name], removed [name], retyped [[name, was, now]]) between two column lists [(name, type)]."""
    b, a = {str(n): str(t) for n, t in before}, {str(n): str(t) for n, t in after}
    return ([n for n in a if n not in b], [n for n in b if n not in a],
            [[n, spelled(b[n]), spelled(a[n])] for n in a if n in b and kind(a[n]) != kind(b[n])])


def contract(catalog: str, schema: str, table: str) -> dict | None:
    r = db.q("select * from table_contracts where catalog=? and schema_name=? and table_name=?", catalog, schema, table)
    return {**r[0], "columns": json.loads(r[0]["columns"])} if r else None


def off(c: dict | None, columns: list) -> dict[str, str]:
    """{contract column: what's wrong with it now ("gone", "varchar, not integer")}."""
    if not c:
        return {}
    now = {str(n): str(t) for n, t in columns}
    return {n: "gone" if n not in now else f"{spelled(now[n])}, not {spelled(t)}" for n, t in c["columns"] if n not in now or kind(now[n]) != kind(t)}


def breaks(c: dict | None, columns: list) -> list[str]:
    """How the columns [(name, type)] break a contract, in words ([] when they don't)."""
    return [f"{n} is {why}" for n, why in off(c, columns).items()]


def seen(catalog: str, schema: str, table: str, before: list, after: list):
    """datagov.remember_columns: the columns before and now; a change goes into the history (and the mail queue when it
    breaks the contract)."""
    if not before or not after:
        return
    added, removed, retyped = diff(before, after)
    if not (added or removed or retyped):
        return
    br = breaks(contract(catalog, schema, table), after)
    db.x("insert into schema_changes (catalog, schema_name, table_name, at, added, removed, retyped, breaks, mailed) values (?,?,?,?,?,?,?,?,?)",
         catalog, schema, table, time.time(), json.dumps(added), json.dumps(removed), json.dumps(retyped), json.dumps(br), None if br else 0)


def history(catalog: str, schema: str, table: str, n: int = 20) -> list[dict]:
    return [{**r, **{k: json.loads(r[k] or "[]") for k in ("added", "removed", "retyped", "breaks")}} for r in
            db.q("select * from schema_changes where catalog=? and schema_name=? and table_name=? order by at desc limit ?", catalog, schema, table, n)]


def state(catalog: str, schema: str, table: str) -> dict:
    """{"contract": ..., "broken": [why] (now), "since": when it broke}."""
    from . import datagov
    c = contract(catalog, schema, table)
    if not c:
        return {"contract": None, "broken": [], "since": None, "off": {}}
    cols = datagov.known_columns(catalog, schema, table)
    br = breaks(c, cols)
    since = None
    if br:
        last = db.q("select at from schema_changes where catalog=? and schema_name=? and table_name=? and breaks != '[]' order by at desc limit 1", catalog, schema, table)
        since = last[0]["at"] if last else None
    return {"contract": c, "broken": br, "since": since, "off": off(c, cols)}


def broken_in(catalogs: list[str]) -> set[tuple[str, str, str]]:
    """The tables of these lakehouses whose contract is broken now (for the Catalog)."""
    from . import datagov
    out = set()
    for r in db.q(f"select * from table_contracts where catalog in ({','.join('?' * len(catalogs))})", *catalogs) if catalogs else []:
        if breaks({"columns": json.loads(r["columns"])}, datagov.known_columns(r["catalog"], r["schema_name"], r["table_name"])):
            out.add((r["catalog"], r["schema_name"], r["table_name"]))
    return out


# ── the owner's promise ─────────────────────────────────────────────────────────────────────────────────────────────
def may_set(p: dict, info: dict, sub: str) -> bool:
    """The table's owner or steward, the domain's people; a workspace admin when nobody owns it."""
    return sub in (info.get("owner_sub"), info.get("steward_sub")) or bool(p.get("domain_roles")) or \
        (not info.get("owner_sub") and bool(p.get("admin")))


def save(catalog: str, schema: str, table: str, columns: list[str] | None, note: str, who: str) -> dict:
    """The contract: these columns (None: all of them) with their types as they are now."""
    from . import datagov
    now = [(str(n), spelled(t)) for n, t in datagov.known_columns(catalog, schema, table)]
    if not now:
        raise ApiError("Its columns aren't known yet: open the table once first.")
    names = {n for n, _ in now}
    if columns is not None:
        bad = [c for c in columns if c not in names]
        if bad:
            raise ApiError(f"No column {bad[0]!r} in {schema}.{table}.")
        now = [(n, t) for n, t in now if n in set(columns)]
    if not now:
        raise ApiError("A contract needs at least one column.")
    db.x("insert or replace into table_contracts values (?,?,?,?,?,?,?)", catalog, schema, table, json.dumps(now), " ".join(str(note or "").split())[:500], who, time.time())
    return contract(catalog, schema, table)


def remove(catalog: str, schema: str, table: str):
    db.x("delete from table_contracts where catalog=? and schema_name=? and table_name=?", catalog, schema, table)


def forget(catalog: str, schema: str | None = None, table: str | None = None):
    """A dropped table (or lakehouse): its contract and history go."""
    for t in ("table_contracts", "schema_changes"):
        if table:
            db.x(f"delete from {t} where catalog=? and schema_name=? and table_name=?", catalog, schema, table)
        else:
            db.x(f"delete from {t} where catalog=?", catalog)


def prune():
    db.x("delete from schema_changes where at < ?", time.time() - KEEP_DAYS * 86400)


# ── warned first ────────────────────────────────────────────────────────────────────────────────────────────────────
def readers(catalog: str, schema: str, table: str) -> list[str]:
    """Tables built from this one (lineage), as lakehouse.schema.table."""
    from . import openlineage
    return list(dict.fromkeys(f"{r['out_catalog']}.{r['out_schema']}.{r['out_table']}" for r in openlineage.out_of(catalog, schema, table)))[:20]


def check_sql(sql: str, catalog: str | None, schema: str | None) -> None:
    """Raise when a statement would break a table's contract, unless it says CONFIRM. What's checked: ALTER TABLE ... DROP
    / RENAME / SET DATA TYPE of a contract column, DROP TABLE and CREATE OR REPLACE TABLE of a table with a contract."""
    if CONFIRM in (sql or "").lower():
        return
    import sqlglot
    from sqlglot import exp
    try:
        trees = sqlglot.parse(sql, read="trino")
    except TooComplex:                                     # (not let through unread: it may drop a promised column)
        if re.search(r"(?i)\b(?:alter|drop|create(?:\s+or\s+replace)?)\s+table\b", sql):
            raise ApiError(f"This SQL is too long or complex to check against the tables' contracts. Shorten it, or add the line {CONFIRM} "
                           "if it may break one.") from None
        return
    except Exception:                                      # noqa: BLE001 — not ours to judge; Trino will say
        return
    for t in trees:
        if t is None:
            continue
        target, hit = None, []
        if isinstance(t, exp.Alter) and str(t.args.get("kind") or "").upper() == "TABLE":
            target = t.this
            c = None
            for a in t.args.get("actions") or []:
                c = c or _contract_of(target, catalog, schema)
                if not c:
                    break
                names = {n for n, _ in c["columns"]}
                col = None
                if isinstance(a, exp.Drop) and str(a.args.get("kind") or "").upper() == "COLUMN":
                    col, what = next((x.name for x in _objects(a)), None), "dropped"
                elif isinstance(a, exp.RenameColumn):
                    col, what = a.this.name if a.this else None, "renamed"
                elif isinstance(a, exp.AlterColumn) and a.args.get("dtype") is not None:
                    col, what = a.this.name if a.this else None, "retyped"
                if col and col in names:
                    hit.append(f"{col} {what}")
        elif isinstance(t, exp.Drop) and str(t.args.get("kind") or "").upper() == "TABLE":
            target = next((x for x in _objects(t) if _contract_of(x, catalog, schema)), None)
            hit = ["the table dropped"] if target is not None else []
        elif isinstance(t, exp.Create) and str(t.args.get("kind") or "").upper() == "TABLE" and t.args.get("replace"):
            target = t.this.this if isinstance(t.this, exp.Schema) else t.this
            hit = ["the table replaced (its columns may change)"] if _contract_of(target, catalog, schema) else []
        if hit:
            cat, sch, tb = _names(target, catalog, schema)
            r = readers(cat, sch, tb)
            raise ApiError(f"This breaks the contract of {sch}.{tb}: {', '.join(hit)}." + (f" Tables built from it: {', '.join(r)}." if r else "")
                           + f" Its owner promised these columns to its readers; to go ahead anyway, run it again with the line {CONFIRM}"
                           " (they're told).")


def _objects(d) -> list:
    """What a DROP is about: sqlglot keeps it in "tables" (a list) in newer versions, in "this" in older ones."""
    return [x for x in (d.args.get("tables") or [d.args.get("this")]) if x is not None]


def _names(t, catalog, schema) -> tuple[str, str, str]:
    from sqlglot import exp
    if not isinstance(t, exp.Table):
        t = t.find(exp.Table) if t is not None else None
    if t is None:
        return "", "", ""
    # (Trino folds names to lowercase: ALTER TABLE Crm.People is crm.people's contract)
    return (t.catalog or catalog or "").lower(), (t.db or schema or "dbo").lower(), t.name.lower()


def _contract_of(t, catalog, schema) -> dict | None:
    cat, sch, tb = _names(t, catalog, schema)
    return contract(cat, sch, tb) if tb else None


# ── telling people ──────────────────────────────────────────────────────────────────────────────────────────────────
async def mail_breaks() -> int:
    """Each change that broke a contract, once: to the table's owner and steward and the owners and stewards of the tables
    built from it (they may not be members: datagov's delivery, as for certification reminders)."""
    from . import config, datagov, lakefiles, mailer, people, services as svc
    todo = db.q("select * from schema_changes where mailed is null order by at limit 50")
    if not todo or not mailer.enabled():
        return 0
    ops = await svc._ops()
    sent = 0
    for ch in todo:
        cat, sch, tb = ch["catalog"], ch["schema_name"], ch["table_name"]
        subs = []
        for full in [f"{cat}.{sch}.{tb}"] + readers(cat, sch, tb):
            c2, s2, t2 = full.split(".", 2)
            pid = lakefiles.project_of(c2)
            if pid:
                i = datagov.info(pid, datagov.table_ref(c2, s2, t2))
                subs += [x for x in (i["owner_sub"], i["steward_sub"]) if x]
        to = [a for a in dict.fromkeys([await datagov._mail_of(ops, x) for x in dict.fromkeys(subs)]) if a and people.mailable(a)]
        br, r = json.loads(ch["breaks"] or "[]"), readers(cat, sch, tb)
        pid = lakefiles.project_of(cat)
        text = (f"The contract of {sch}.{tb} (lakehouse {cat}) is broken: {'; '.join(br)}.\n\n"
                + (f"Tables built from it: {', '.join(r)}. Check they still work.\n\n" if r else "")
                + "Either the change is undone, or the table's owner updates the contract (and tells its readers):\n"
                + (f"https://{config.DOMAIN}/governance/t/{pid}/{cat}/{sch}/{tb}#gov-contract\n" if pid else ""))
        delivered = 0
        if to:
            async with mailer.session() as h:
                for a in to:
                    try:
                        await mailer._deliver(h, a, f"Contract of {sch}.{tb} broken", text)
                        delivered += 1
                    except Exception as e:                 # noqa: BLE001 — the others still
                        log.warning("contract mail failed: %r", e)
        if delivered or not to:                           # (nobody to tell: marked, or it'd be retried forever)
            db.x("update schema_changes set mailed=? where id=?", time.time(), ch["id"])
            sent += delivered
    return sent


async def loop():
    """Every 10 minutes: the columns of tables with a contract read again (so a change made anywhere, a notebook too, is
    seen), then the mails of broken contracts."""
    import asyncio
    from . import datagov
    await asyncio.sleep(120)
    last_prune = 0.0
    while True:
        try:
            for r in db.q("select catalog, schema_name, table_name from table_contracts"):
                try:
                    await datagov.reload_columns(r["catalog"], r["schema_name"], r["table_name"])
                except Exception as e:                     # noqa: BLE001 — (dropped: the bin keeps it a while)
                    log.info("contract table %s.%s: %r", r["catalog"], r["table_name"], e)
            await mail_breaks()
            if time.time() - last_prune > 86400:
                prune()
                last_prune = time.time()
        except asyncio.CancelledError:
            raise
        except Exception as e:                             # noqa: BLE001 — next round
            log.warning("contracts: %r", e)
        await asyncio.sleep(600)

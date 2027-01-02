"""Columns that look like private data (Fabric: sensitive information types): email addresses, phone numbers, bank accounts,
Dutch citizen numbers, card numbers, IP addresses, postcodes, and columns called like names, addresses or birthdays.

Looked for in a sample of each table, once and again after it changed, nightly and by hand, as the workspace identity (or the
person). Only what kind it looks like is kept, never a value. It's a hint, not a guarantee: values are recognised by their
form, and somebody can say a column isn't."""
import asyncio
import datetime as dt
import json
import logging
import re
import time
from zoneinfo import ZoneInfo

from . import db, maintenance, nbstore, quality, schedules, services as svc
from .services import ApiError, Forbidden, _q

log = logging.getLogger("studio.privatedata")
KINDS = {"email": "email addresses", "phone": "phone numbers", "iban": "bank accounts (IBAN)", "card": "card numbers",
         "bsn": "citizen numbers (BSN)", "ssn": "social security numbers (SSN)", "ip": "IP addresses",
         "postcode": "postcodes", "name": "people's names", "address": "addresses", "birth": "birthdays"}
WORST_FIRST = ("bsn", "ssn", "card", "iban", "birth", "address", "phone", "email", "name", "postcode", "ip")    # (what hurts a person most when it leaks)
SAMPLE, SHARE, MIN_VALUES, HOUR, PER_NIGHT = 500, 0.7, 3, 5, 300

SCHEMA = """
create table if not exists private_scans (catalog text, schema_name text, table_name text, changed real, at real, error text, primary key (catalog, schema_name, table_name));
create table if not exists private_columns (catalog text, schema_name text, table_name text, column_name text, kind text, share real, dismissed_by text default '', at real,
  primary key (catalog, schema_name, table_name, column_name));
create table if not exists private_json_paths (catalog text, schema_name text, table_name text, column_name text, paths_json text default '[]',
  primary key (catalog, schema_name, table_name, column_name));
create table if not exists private_schema_seen (catalog text, schema_name text, table_name text, columns_json text, seen_at real,
  primary key (catalog, schema_name, table_name));
"""
_busy: set[str] = set()


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def forget_lakehouse(catalog: str):
    for t in ("private_scans", "private_columns", "private_json_paths", "private_schema_seen"):
        db.x(f"delete from {t} where catalog=?", catalog)


# ── what a value looks like ───────────────────────────────────────────────
def _digits(v: str) -> str:
    return re.sub(r"\D", "", v)


def luhn(v: str) -> bool:
    d = [int(x) for x in _digits(v)][::-1]
    return sum(x if i % 2 == 0 else sum(divmod(x * 2, 10)) for i, x in enumerate(d)) % 10 == 0


def iban(v: str) -> bool:
    s = re.sub(r"\s", "", v).upper()
    if not re.fullmatch(r"[A-Z]{2}\d{2}[A-Z0-9]{11,30}", s):
        return False
    return int("".join(str(int(c, 36)) for c in s[4:] + s[:4])) % 97 == 1


def bsn(v: str) -> bool:
    s = v.strip()
    if not re.fullmatch(r"\d{8,9}", s) or not int(s):
        return False
    s = s.zfill(9)
    return (sum(int(c) * w for c, w in zip(s, (9, 8, 7, 6, 5, 4, 3, 2, -1)))) % 11 == 0


def ssn(v: str) -> bool:
    """US SSN in AAA-GG-SSSS format, excluding invalid SSA area/group/serial blocks (000, 666, 9xx, 00, 0000)."""
    m = re.fullmatch(r"(\d{3})-(\d{2})-(\d{4})", v.strip())
    if not m:
        return False
    area, grp, ser = int(m[1]), int(m[2]), int(m[3])
    return area not in (0, 666) and area < 900 and grp > 0 and ser > 0


def ip(v: str) -> bool:
    import ipaddress
    try:
        ipaddress.ip_address(v.strip())
        return "." in v or ":" in v
    except ValueError:
        return False


# North American numbers as written nationally: (314) 555-0100, 314-555-0100, 314.555.0100, +1 314 555 0100. The separators are
# required, so 10-digit codes don't count, and 3-2-4 (SSN) or 5-4 (ZIP+4) shapes don't match.
NANP = re.compile(r"(\+?1[\s.-]?)?(\(\d{3}\)\s?|\d{3}[\s.-])\d{3}[\s.-]\d{4}")

VALUES = {
    "email": lambda v: bool(re.fullmatch(r"[^@\s,;<>\"]{1,64}@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,24}", v.strip())),
    "iban": iban,
    "card": lambda v: bool(re.fullmatch(r"(\d[ -]?){12,18}\d", v.strip())) and 13 <= len(_digits(v)) <= 19 and _digits(v)[0] in "3456" and luhn(v),
    "ip": ip,
    "ssn": ssn,
    "phone": lambda v: (bool(re.fullmatch(r"(\+|00?)[\d\s().-]{8,18}", v.strip())) and 9 <= len(_digits(v)) <= 15 and not re.fullmatch(r"\d+\.\d+", v.strip()))
    or bool(NANP.fullmatch(v.strip())),
    "postcode": lambda v: bool(re.fullmatch(r"[1-9]\d{3}\s?[A-Z]{2}", v.strip())),
    "bsn": bsn,
}
NAMES = {
    "email": r"e?_?mail", "phone": r"phone|mobile|telefoon|mobiel|gsm|\btel\b|\bfax", "iban": r"\biban\b|bank_?account|rekening", "card": r"card_?(number|no)|creditcard",
    "ssn": r"\bssn\b|social_?security", "bsn": r"\bbsn\b|burgerservice",
    "name": r"^(first|last|middle|full|sur|given|family|voor|achter|maiden)_?name?s?$|^(firstname|lastname|fullname|surname|voornaam|achternaam|naam|customer_name|contact_name|person_name|employee_name)$",
    "address": r"\baddress\b|street|straat|huisnummer|house_?number|woonplaats", "birth": r"birth|geboort|\bdob\b", "ip": r"\bip(_?addr(ess)?)?\b",
}


def _named(column: str) -> str:
    n = re.sub(r"([a-z])([A-Z])", r"\1_\2", column).lower()
    words = n.replace("_", " ")
    return next((k for k, p in NAMES.items() if re.search(p, n) or re.search(p, words)), "")


def looks_like(column: str, typ: str, values: list) -> tuple[str, float]:
    """(kind, share of the sample that has its form) of a column; ("", 0): nothing."""
    vals = [str(v) for v in values if v is not None and str(v).strip()]
    named, text = _named(column), bool(re.match(r"^(varchar|char)\b", typ, re.I))
    number = bool(re.match(r"^(integer|bigint|decimal)\b", typ, re.I))
    if named == "birth":
        return ("birth", 1.0) if re.match(r"^(date|timestamp)\b", typ, re.I) or (text and vals and sum(bool(re.match(r"^\d{1,4}[-/.]\d{1,2}[-/.]\d{1,4}", v)) for v in vals) / len(vals) >= SHARE) else ("", 0)
    if not (text or number):
        return "", 0
    best = ("", 0.0)
    for kind, f in VALUES.items():
        if number and kind not in ("bsn", "card", "phone"):
            continue
        if len(vals) < MIN_VALUES:
            break
        share = sum(f(v) for v in vals) / len(vals)
        # one in eleven numbers passes for a citizen number, and codes look like phone numbers: those need a name or near certainty
        need = SHARE if kind in ("email", "iban", "ip", "postcode", "ssn") or named == kind else 0.95 if kind != "phone" else 0.98
        if number and named != kind:
            need = 1.01 if kind == "phone" else 0.98
        if kind == "bsn" and named != "bsn" and len(vals) < 20:
            continue
        if share >= need and share > best[1]:
            best = (kind, share)
    if best[0]:
        return best
    if text and named in ("name", "address", "email", "phone", "iban", "bsn", "ssn") and vals:
        return named, 0.0                                # (by its name only)
    return "", 0


# ── Semi-structured JSON payload PII scanner & newly landed column discovery (CORE-09) ──
def _flatten_json(obj, prefix: str, out: dict[str, list], depth: int = 0):
    if depth > 5 or len(out) >= 50:
        return
    if isinstance(obj, dict):
        for k, v in obj.items():
            p = f"{prefix}.{k}" if prefix else str(k)
            if isinstance(v, (dict, list)):
                _flatten_json(v, p, out, depth + 1)
            elif v is not None and str(v).strip():
                out.setdefault(p, []).append(str(v))
    elif isinstance(obj, list):
        for item in obj[:10]:
            if isinstance(item, (dict, list)):
                _flatten_json(item, prefix, out, depth + 1)
            elif item is not None and str(item).strip() and prefix:
                out.setdefault(prefix, []).append(str(item))


def looks_like_json(values: list) -> tuple[str, float, list[dict]]:
    """Inspect semi-structured JSON strings inside a column for nested PII fields (email, SSN, IBAN, phone, card, etc.).
    Returns (top_kind, top_share, [{path, kind, share}])."""
    paths: dict[str, list] = {}
    parsed = 0
    for v in values[:200]:
        if not isinstance(v, str):
            continue
        s = v.strip()
        if not s or s[0] not in "{[":
            continue
        try:
            obj = json.loads(s)
        except (ValueError, RecursionError):                  # (RecursionError: nested thousands deep)
            continue
        parsed += 1
        _flatten_json(obj, "", paths)
    if parsed == 0:
        return "", 0.0, []
    hits: list[dict] = []
    for path, pvals in sorted(paths.items()):
        leaf = path.rsplit(".", 1)[-1]
        kind, share = looks_like(leaf, "varchar", pvals)
        if kind:
            hits.append({"path": path, "kind": kind, "share": round(share, 3)})
    if not hits:
        return "", 0.0, []
    # Prioritize high-risk identifiers (ssn, card, iban, bsn, email, phone) first
    priority = ("ssn", "card", "iban", "bsn", "email", "phone", "ip", "address", "birth", "name", "postcode")
    hits.sort(key=lambda h: (priority.index(h["kind"]) if h["kind"] in priority else 99, -h["share"], h["path"]))
    return hits[0]["kind"], hits[0]["share"], hits


# ── scanning ──────────────────────────────────────────────────────────────
async def scan(user, catalog: str, schema: str, table: str, changed=None) -> list[dict]:
    """Look at one table (scalar columns + semi-structured JSON payloads); what was dismissed stays so."""
    all_cols = await svc.describe(user, catalog, schema, table)
    cols = [c for c in all_cols if re.match(r"^(varchar|char|json|integer|bigint|decimal|date|timestamp)\b", c["type"], re.I)][:200]
    found = []
    if cols:
        _, rows = await svc.run_sql(user, f"SELECT {', '.join(chr(34) + c['name'].replace(chr(34), chr(34) * 2) + chr(34) for c in cols)} FROM {_q(catalog, schema, table)} LIMIT {SAMPLE}", catalog=catalog, limit=SAMPLE)
        for i, c in enumerate(cols):
            sample = [r[i] for r in rows]
            kind, share = looks_like(c["name"], c["type"], sample)
            json_hits: list[dict] = []
            if not share and re.match(r"^(varchar|char|json)\b", c["type"], re.I):       # (nothing, or by its name only)
                in_json = looks_like_json(sample)
                if in_json[0]:
                    kind, share, json_hits = in_json
            if kind:
                found.append({"column": c["name"], "kind": kind, "share": share, "json_paths": json_hits})
    with db.conn() as c:
        old = {r[0]: (r[1], r[2]) for r in c.execute("select column_name, kind, dismissed_by from private_columns where catalog=? and schema_name=? and table_name=?", (catalog, schema, table))}
        c.execute("delete from private_columns where catalog=? and schema_name=? and table_name=?", (catalog, schema, table))
        c.execute("delete from private_json_paths where catalog=? and schema_name=? and table_name=?", (catalog, schema, table))
        for f in found:
            was = old.get(f["column"])
            c.execute("insert into private_columns values (?,?,?,?,?,?,?,?)",
                      (catalog, schema, table, f["column"], f["kind"], f["share"], was[1] if was and was[0] == f["kind"] else "", time.time()))
            if f.get("json_paths"):
                c.execute("insert or replace into private_json_paths values (?,?,?,?,?)",
                          (catalog, schema, table, f["column"], json.dumps(f["json_paths"])))
        c.execute("insert or replace into private_scans values (?,?,?,?,?,'')", (catalog, schema, table, changed, time.time()))
        c.execute("insert or replace into private_schema_seen values (?,?,?,?,?)",
                  (catalog, schema, table, json.dumps(sorted(x["name"] for x in all_cols)), time.time()))
    return found


async def scan_new_columns(user, pid: str, catalog: str, schema: str, table: str, *, auto_mask: bool = False) -> dict:
    """Scan a table now (incl. JSON payloads) and say what it holds, what's in columns that came since the last scan, and what
    no mask hides yet. auto_mask (a workspace admin): give each of those the mask the Security tab suggests, next to the rules
    the table has; not the columns somebody said aren't private."""
    from . import tablesecurity
    schema, table = schema.strip().lower(), table.strip().lower()
    types = {c["name"]: c["type"] for c in await svc.describe(user, catalog, schema, table)}       # (who may not read it stops here)
    if auto_mask:
        await svc.require(user, pid, "read_grants", "set row and column security")
    prev_row = db.q("select columns_json from private_schema_seen where catalog=? and schema_name=? and table_name=?", catalog, schema, table)
    await scan(await _whole(user, pid, catalog, schema, table), catalog, schema, table)     # (not as a person who sees masks: nothing would be found, and what was known forgotten)
    new_cols = sorted(set(types) - set(json.loads(prev_row[0]["columns_json"]))) if prev_row else sorted(types)
    findings = [{"column": c["column_name"], "kind": c["kind"], "share": c["share"], "json_paths": c["json_paths"]} for c in columns_of(catalog, schema, table)]
    rules = (tablesecurity.get(pid, catalog, schema, table) or {}).get("definition") or {}
    has = {c["column"] for c in rules.get("columns") or []}
    todo = [f for f in findings if f["column"] not in has]
    masked: list[dict] = []
    if auto_mask and todo:
        from . import audit
        masked = [{"column": f["column"], "mask": tablesecurity.suggested(f["kind"], types.get(f["column"], ""), bool(f["json_paths"]))} for f in todo]
        await tablesecurity.save(user, pid, catalog, schema, table, {"rows": rules.get("rows") or [], "columns": [*(rules.get("columns") or []), *masked]})
        audit.record(user.username, getattr(user, "sub", ""), "studio", "Auto-masked newly discovered PII columns",
                     pid=pid, target=f"{catalog}.{schema}.{table}", detail={"columns": ",".join(m["column"] for m in masked)[:300]})
    return {
        "table": f"{catalog}.{schema}.{table}",
        "new_columns": new_cols,
        "findings": findings,
        "new_findings": [f for f in findings if f["column"] in new_cols],
        "masked": masked,
        "unmasked": [] if masked else [f["column"] for f in todo],
    }


def columns_of(catalog: str, schema: str, table: str, all_=False) -> list[dict]:
    jmap: dict[str, list] = {}
    try:
        for r in db.q("select column_name, paths_json from private_json_paths where catalog=? and schema_name=? and table_name=?", catalog, schema, table):
            jmap[r["column_name"]] = json.loads(r["paths_json"] or "[]")
    except Exception:                                     # noqa: BLE001
        pass
    return [{**r, "label": KINDS.get(r["kind"], r["kind"]), "json_paths": jmap.get(r["column_name"], [])}
            for r in db.q("select column_name, kind, share, dismissed_by from private_columns where catalog=? and schema_name=? and table_name=? order by column_name", catalog, schema, table)
            if all_ or not r["dismissed_by"]]


def looked_at(catalog: str, schema: str, table: str) -> bool:
    """Was the table looked at for private data, and did that work?"""
    return bool(db.q("select 1 from private_scans where catalog=? and schema_name=? and table_name=? and coalesce(error, '')=''", catalog, schema, table))


def last_look(catalog: str, schema: str, table: str) -> dict | None:
    """The last look at the table for private data: {at, error ("" when it worked)}; None before the first."""
    r = db.q("select at, coalesce(error, '') as error from private_scans where catalog=? and schema_name=? and table_name=?", catalog, schema, table)
    return r[0] if r else None


def tables_all() -> list[str]:
    """lakehouse.schema.table of every table with private columns (not dismissed), on the whole platform."""
    return sorted({f"{r['catalog']}.{r['schema_name']}.{r['table_name']}" for r in db.q("select catalog, schema_name, table_name from private_columns where dismissed_by=''")})


def tables_with(pid: str) -> dict[str, list[str]]:
    """{lakehouse.schema.table: [kinds]} of a workspace."""
    out: dict[str, list[str]] = {}
    for r in db.q("select p.* from private_columns p join lakehouses l on l.catalog=p.catalog where l.project_id=? and p.dismissed_by=''", pid):
        ks = out.setdefault(f"{r['catalog']}.{r['schema_name']}.{r['table_name']}", [])
        if r["kind"] not in ks:
            ks.append(r["kind"])
    return out


def worst(kinds) -> int:
    """How serious the worst of these kinds is: 0 the most."""
    return min((WORST_FIRST.index(k) for k in kinds if k in WORST_FIRST), default=len(WORST_FIRST))


def in_words(kinds) -> str:
    """"bank accounts (IBAN), phone numbers and email addresses", the worst first."""
    w = [KINDS.get(k, k) for k in sorted(kinds, key=lambda k: worst([k]))]
    return w[0] if len(w) == 1 else f"{', '.join(w[:-1])} and {w[-1]}" if w else ""


async def dismiss(user, pid: str, catalog: str, schema: str, table: str, column: str, yes: bool):
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("You're a viewer in this workspace; ask an admin or contributor.")
    db.x("update private_columns set dismissed_by=? where catalog=? and schema_name=? and table_name=? and column_name=?", user.username if yes else "", catalog, schema, table, column)


async def _whole(user, pid: str, catalog: str, schema: str, table: str):
    """Who a scan reads as: the workspace identity, which sees the values. Without one the person, unless rows or columns are
    hidden from people: a scan of masks would find nothing and forget what's known."""
    from . import pipelines as pl, quality, tablesecurity
    rules = (tablesecurity.get(pid, catalog, schema, table) or {}).get("definition") or {}
    if pl.identity(pid) is None and (rules.get("columns") or rules.get("rows")):
        raise ApiError("This table hides rows or columns, so a scan needs the workspace identity: a workspace admin turns it on in the workspace's settings.")
    return await quality._reader(pid, user)


async def now(user, pid: str, catalog: str, schema: str, table: str) -> list[dict]:
    """Look at a table now, by hand."""
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("You're a viewer in this workspace; ask an admin or contributor.")
    return await scan(await _whole(user, pid, catalog, schema, table), catalog, schema, table)


async def nightly(t: dt.datetime | None = None):
    """The tables that changed since they were looked at (as the last maintenance saw them), longest waiting first."""
    from . import pipelines as pl, recycle
    t = t or dt.datetime.now(ZoneInfo(schedules.TZ))
    if t.hour != HOUR:
        return
    gone = recycle.workspaces()
    seen = {(r["catalog"], r["schema_name"], r["table_name"]): r for r in db.q("select * from private_scans")}
    todo = []
    for lh in db.q("select catalog, project_id from lakehouses"):
        if lh["project_id"] in gone or pl.identity(lh["project_id"]) is None:
            continue
        for k, f in maintenance.facts([lh["catalog"]]).items():
            s = seen.get(k)
            if s is None or (f.get("changed") or 0) > (s["changed"] or 0):
                todo.append((s["at"] if s else 0, lh["project_id"], k, f.get("changed")))
    for _, pid, (cat, schema, table), changed in sorted(todo, key=lambda x: x[0])[:PER_NIGHT]:
        try:
            await asyncio.wait_for(scan(await quality._reader(pid, None), cat, schema, table, changed), 300)
        except Exception as e:                           # noqa: BLE001 — the others still get their look
            db.x("insert or replace into private_scans values (?,?,?,?,?,?)", cat, schema, table, changed, time.time(), str(e)[:300] or type(e).__name__)
    if todo:
        log.info("private data: looked at %s tables", min(len(todo), PER_NIGHT))


async def loop():
    from . import insights, services as svc
    svc.SOURCE.set(insights.UPKEEP)                      # (this task's queries: Poldrix's own, not people's)
    while True:
        await asyncio.sleep(900)
        try:
            await nightly()
        except Exception as e:                           # noqa: BLE001
            log.warning("private data: %s", e)

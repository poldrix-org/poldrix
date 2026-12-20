"""Data quality rule templates: a check written once, applied many times (docs/data-quality.md).

A template is a check without a table: its kind, its settings (text may say {column}, the column it's applied to), target,
dimension, weight, severity. It's applied three ways:
* to a glossary term: every column linked to the term gets the check ("EU VAT number" -> the pattern on each such column);
* to a domain: every table in the domain gets it, or every table there with a column of that name ("updated_at is fresh
  within 24 hours");
* to columns of a table, by hand.
The checks it makes are ordinary checks on those tables, marked as the template's (changed or removed only through it).
They follow the template: a change to it changes them (their history stays), a term linked to a new column or a new table
in the domain gets them within ten minutes. A column the check doesn't fit (a range on text) is skipped and listed.

Who: platform admins make templates for every domain; a domain's owners and stewards for theirs. Applying one to a term
is for who may edit the term, to a domain for its owners and stewards, to columns for the workspace's writers."""
import asyncio
import json
import logging
import time

from . import datagov, db, lakefiles, quality, qualityrules as qr
from .services import ApiError, Forbidden

log = logging.getLogger("studio.quality")
HOW = ("term", "domain", "columns")
TOKEN = "__column__"
SKIP_SCHEMAS = ("information_schema", "dataflow_staging")

SCHEMA = """
create table if not exists quality_templates (id integer primary key autoincrement, name text unique collate nocase, description text,
  definition text, domain_id integer, by text, at real);
create table if not exists quality_template_uses (id integer primary key autoincrement, template_id integer, how text, term_id integer,
  domain_id integer, column_name text, project_id text, catalog text, schema_name text, table_name text, columns text, by text, at real);
"""
_skipped: dict[int, list[str]] = {}


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        if "by_sub" not in {r[1] for r in c.execute("pragma table_info(quality_template_uses)")}:
            c.execute("alter table quality_template_uses add column by_sub text")     # (who applied it: by id, not by name)


# ── templates ─────────────────────────────────────────────────────────────
def _row(r: dict) -> dict:
    return {**r, "definition": json.loads(r["definition"])}


def get(ref) -> dict:
    r = db.q("select * from quality_templates where id=?", int(ref)) if str(ref).isdigit() else db.q("select * from quality_templates where name=?", str(ref))
    if not r:
        raise ApiError(f"No quality rule template {ref!r}.")
    return _row(r[0])


def all_templates() -> list[dict]:
    out = []
    for r in db.q("select * from quality_templates order by name"):
        t = _row(r)
        t["uses"] = uses(t["id"])
        t["checks"] = db.q("select count(*) as n from quality_checks where template_id=?", t["id"])[0]["n"]
        t["skipped"] = _skipped.get(t["id"], [])
        t["text"] = describe(t)
        out.append(t)
    return out


def describe(t: dict) -> str:
    d = t["definition"]
    c = {**d, "columns": ["{column}"] if _needs_column(d["kind"]) else [], "name": None}
    try:
        return qr.describe(c)
    except Exception:                                    # noqa: BLE001
        return qr.KINDS.get(d["kind"], d["kind"])


def _needs_column(kind: str) -> bool:
    return kind in ("not_null", "range", "pattern", "in_list", "unique")


def instantiate(t: dict, column: str | None) -> dict:
    """The template's check on one column (or the table): {column} in its text becomes the column, quoted."""
    d = json.loads(json.dumps(t["definition"]))
    quoted = qr.col(column) if column else ""

    def fill(v):
        if isinstance(v, str):
            return v.replace("{column}", quoted)
        if isinstance(v, list):
            return [fill(x) for x in v]
        if isinstance(v, dict):
            return {k: fill(x) for k, x in v.items()}
        return v
    params = fill(d.get("params") or {})
    cols = [column] if column and (_needs_column(d["kind"]) or d["kind"] == "fresh") else []
    return qr.clean({"kind": d["kind"], "columns": cols, "params": params, "severity": d.get("severity", "fail"), "dimension": d.get("dimension"),
                     "weight": d.get("weight", 2), "name": (t["name"] + (f": {column}" if column else ""))})


SQL_KINDS = ("rule", "group_rule", "query_rule", "sql", "ratio", "reference", "reconcile", "aggregate")


def _may_make(user, domain_id) -> bool:
    if getattr(user, "kind", "") == "admin":
        return True
    if domain_id in (None, ""):
        return False
    return bool({"owner", "steward"} & datagov.roles_of(user.sub).get(int(domain_id), set()))


def save(user, name: str, check: dict, description: str = "", domain=None, tid=None) -> dict:
    """Make or change a template. check: as a check (qualityrules), without its table: {column} stands for the column."""
    name = str(name or "").strip()
    if not name or len(name) > 120:
        raise ApiError("A template needs a name (120 characters at most).")
    did = datagov.domain(domain)["id"] if domain not in (None, "", 0, "0") else None
    if not _may_make(user, did):
        raise ApiError("Platform admins make templates; a domain's owners and stewards make their domain's.")
    raw = json.loads(json.dumps(dict(check or {})).replace("{column}", TOKEN))
    kind = str(raw.get("kind") or "")
    if getattr(user, "kind", "") != "admin":
        # (a template's checks run on other teams' tables, as their workspace identity: only literal kinds for a domain's
        #  people; a check with its own SQL — a condition, a query, a filter — is a platform admin's to make)
        p = {**raw, **(raw.get("params") or {})}                    # (a check's parameters, at its top or under params)
        if kind in SQL_KINDS or any(str(p.get(k) or "").strip() for k in ("expression", "where", "slice")):
            raise ApiError("A domain's templates are column checks with values (not null, unique, range, pattern, a list, "
                           "freshness, volume): checks with their own SQL, a condition or a filter run on other teams' tables, "
                           "so a platform admin makes those.")
    if _needs_column(kind):
        raw.pop("expression", None)
        raw["columns"] = [TOKEN]
    cleaned = qr.clean(raw)                              # (checked as it would be on a column; {column} kept as a token)
    params = json.loads(json.dumps(cleaned["params"]).replace(qr.col(TOKEN).replace('"', '\\"'), "{column}").replace(TOKEN, "{column}"))
    definition = {"kind": cleaned["kind"], "params": params, "severity": cleaned["severity"], "dimension": cleaned["dimension"],
                  "weight": cleaned["weight"]}
    if tid:
        old = get(tid)
        if not _may_make(user, old["domain_id"]):
            raise Forbidden("Only who may make it changes it.")
        db.x("update quality_templates set name=?, description=?, definition=?, domain_id=?, by=?, at=? where id=?",
             name, str(description or "")[:2000], json.dumps(definition), did, getattr(user, "name", "") or user.username, time.time(), int(tid))
        t = get(tid)
    else:
        if db.q("select 1 from quality_templates where name=?", name):
            raise ApiError(f"There's a template called {name} already.")
        db.x("insert into quality_templates (name, description, definition, domain_id, by, at) values (?,?,?,?,?,?)",
             name, str(description or "")[:2000], json.dumps(definition), did, getattr(user, "name", "") or user.username, time.time())
        t = get(name)
    apply_all(t["id"])
    return t


def delete(user, tid):
    t = get(tid)
    if not _may_make(user, t["domain_id"]):
        raise Forbidden("Only who may make it removes it.")
    for c in db.q("select id from quality_checks where template_id=?", t["id"]):
        db.x("delete from quality_results where check_id=?", c["id"])
        db.x("delete from quality_checks where id=?", c["id"])
    db.x("delete from quality_template_uses where template_id=?", t["id"])
    db.x("delete from quality_templates where id=?", t["id"])
    _tidy()


# ── where a template is applied ───────────────────────────────────────────
def uses(tid: int) -> list[dict]:
    out = []
    for r in db.q("select * from quality_template_uses where template_id=? order by id", tid):
        r = dict(r)
        r["columns"] = json.loads(r["columns"]) if r["columns"] else []
        if r["how"] == "term":
            try:
                r["label"] = f"term {datagov.term(r['term_id'])['name']}"
            except ApiError:
                r["label"] = "a term that's gone"
        elif r["how"] == "domain":
            try:
                r["label"] = f"domain {datagov.domain(r['domain_id'])['name']}" + (f", tables with a column {r['column_name']}" if r["column_name"] else ", every table")
            except ApiError:
                r["label"] = "a domain that's gone"
        else:
            r["label"] = f"{r['catalog']}.{r['schema_name']}.{r['table_name']}" + (f" ({', '.join(r['columns'])})" if r["columns"] else "")
        out.append(r)
    return out


async def use(user, tid, how: str, term=None, domain=None, column: str = "", table: str = "", columns=None) -> dict:
    """Apply a template: to a glossary term, to a domain (every table, or those with `column`), or to columns of a table
    (table: lakehouse.schema.table)."""
    from . import nbstore
    t = get(tid)
    if how not in HOW:
        raise ApiError("Apply it to a term, a domain or columns of a table.")
    row = {"how": how, "term_id": None, "domain_id": None, "column_name": None, "project_id": None, "catalog": None, "schema_name": None,
           "table_name": None, "columns": None}
    if how == "term":
        tm = datagov.term(term) if str(term).isdigit() else next((x for x in datagov.terms(q=str(term)) if x["name"].lower() == str(term).lower()), None)
        if not tm:
            raise ApiError(f"No glossary term {term!r}.")
        if not datagov.may_edit_term(user, tm.get("domain_id")):
            raise ApiError("Who may edit the term applies templates to it.")
        if t["domain_id"] and tm.get("domain_id") != t["domain_id"]:
            raise ApiError("A domain's template applies within that domain.")
        row["term_id"] = tm["id"]
    elif how == "domain":
        d = datagov.domain(domain) if str(domain).isdigit() else next((x for x in datagov.domains() if x["name"].lower() == str(domain).lower()), None)
        if not d:
            raise ApiError(f"No domain {domain!r}.")
        if getattr(user, "kind", "") != "admin" and not ({"owner", "steward"} & datagov.roles_of(user.sub).get(d["id"], set())):
            raise ApiError("A domain's owners and stewards apply templates to it.")
        if t["domain_id"] and t["domain_id"] != d["id"]:
            raise ApiError("A domain's template applies within that domain.")
        if _needs_column(t["definition"]["kind"]) and not column:
            raise ApiError(f"{qr.KINDS[t['definition']['kind']]} needs a column: name the column the domain's tables have.")
        row["domain_id"], row["column_name"] = d["id"], (column or "").strip() or None
    else:
        parts = [p.strip('"') for p in str(table).split(".")]
        if len(parts) != 3:
            raise ApiError("The table: lakehouse.schema.table.")
        pid = lakefiles.project_of(parts[0])
        if not pid or not (await nbstore.access(user, pid))[1]:
            raise ApiError("Writers of the table's workspace apply templates to it.")
        cols = [c.strip() for c in (columns if isinstance(columns, list) else str(columns or "").split(",")) if c.strip()]
        if _needs_column(t["definition"]["kind"]) and not cols:
            raise ApiError("Which columns?")
        row.update(project_id=pid, catalog=parts[0], schema_name=parts[1], table_name=parts[2], columns=json.dumps(cols))
    db.x("insert into quality_template_uses (template_id, how, term_id, domain_id, column_name, project_id, catalog, schema_name, table_name, columns, by, at, by_sub) "
         "values (?,?,?,?,?,?,?,?,?,?,?,?,?)", t["id"], row["how"], row["term_id"], row["domain_id"], row["column_name"], row["project_id"], row["catalog"],
         row["schema_name"], row["table_name"], row["columns"], getattr(user, "name", "") or user.username, time.time(), user.sub)
    got = apply_all(t["id"])
    return {"template": t["name"], "applied": got}


def unuse(user, use_id: int):
    r = db.q("select * from quality_template_uses where id=?", int(use_id))
    if not r:
        raise ApiError("That use isn't there any more.")
    t = get(r[0]["template_id"])
    # (who applied it: by their id; a use from before ids were kept, by name, as then)
    mine = r[0]["by_sub"] == user.sub if r[0].get("by_sub") else r[0]["by"] in (user.username, getattr(user, "name", None))
    if not (_may_make(user, t["domain_id"]) or mine):
        raise ApiError("Who made the template, or who applied it, takes it off.")
    db.x("delete from quality_template_uses where id=?", int(use_id))
    apply_all(t["id"])


# ── the checks they make ──────────────────────────────────────────────────
def _known_tables() -> list[tuple[str, str, str, str, dict]]:
    """(pid, catalog, schema, table, {column: type}) of every table Studio has seen."""
    out = []
    for r in db.q("select * from table_columns"):
        if r["schema_name"] in SKIP_SCHEMAS or r["schema_name"].startswith("product_"):
            continue
        pid = lakefiles.project_of(r["catalog"])
        if pid:
            out.append((pid, r["catalog"], r["schema_name"], r["table_name"], {c[0]: c[1] for c in json.loads(r["columns"] or "[]")}))
    return out


def targets(t: dict) -> list[tuple[str, str, str, str, str | None]]:
    """(pid, catalog, schema, table, column or None) where the template applies now."""
    out, known = [], None
    for u in uses(t["id"]):
        if u["how"] == "term":
            out += [(x["pid"], x["catalog"], x["schema"], x["table"], x["col"]) for x in datagov.term_uses(u["term_id"])]
        elif u["how"] == "domain":
            known = known if known is not None else _known_tables()
            for pid, cat, sch, tab, cols in known:
                d = datagov.table_domain(pid, datagov.table_ref(cat, sch, tab))
                if not d or d["id"] != u["domain_id"]:
                    continue
                if u["column_name"]:
                    hit = next((c for c in cols if c.lower() == u["column_name"].lower()), None)
                    if hit:
                        out.append((pid, cat, sch, tab, hit))
                else:
                    out.append((pid, cat, sch, tab, None))
        else:
            for c in u["columns"] or [None]:
                out.append((u["project_id"], u["catalog"], u["schema_name"], u["table_name"], c))
    return list(dict.fromkeys(out))


def apply_all(only: int | None = None) -> dict:
    """Make the templates' checks match where they apply now: add what's missing, change what changed, remove what no
    longer applies. {"added", "changed", "removed", "skipped"}."""
    stats = {"added": 0, "changed": 0, "removed": 0, "skipped": 0}
    temps = [get(only)] if only else [_row(r) for r in db.q("select * from quality_templates")]
    for t in temps:
        want: dict[tuple, dict] = {}
        skipped = []
        known = {(cat, sch, tab): cols for _, cat, sch, tab, cols in _known_tables()}
        for pid, cat, sch, tab, col in targets(t):
            try:
                c = instantiate(t, col)
            except ApiError as e:
                skipped.append(f"{cat}.{sch}.{tab}{'.' + col if col else ''}: {e}")
                continue
            types = known.get((cat, sch, tab))
            if types:
                why = qr.problem(c, types)
                if why:
                    skipped.append(f"{cat}.{sch}.{tab}: {why}")
                    continue
            want[(pid, cat, sch, tab, col)] = c
        _skipped[t["id"]] = skipped[:50]
        stats["skipped"] += len(skipped)
        have = {}
        for r in db.q("select c.*, t.project_id, t.catalog, t.schema_name, t.table_name from quality_checks c join quality_tables t on t.id=c.table_id where c.template_id=?", t["id"]):
            cols = json.loads(r["columns"])
            have[(r["project_id"], r["catalog"], r["schema_name"], r["table_name"], cols[0] if cols else _col_of(r))] = r
        for key, c in want.items():
            pid, cat, sch, tab, col = key
            r = have.pop(key, None)
            if r:
                if (r["kind"], json.loads(r["params"]), r["severity"], r["dimension"], r["weight"], r["name"]) != \
                        (c["kind"], c["params"], c["severity"], c["dimension"], c["weight"], c.get("name")):
                    db.x("update quality_checks set kind=?, columns=?, params=?, severity=?, dimension=?, weight=?, name=? where id=?",
                         c["kind"], json.dumps(c["columns"]), json.dumps(c["params"]), c["severity"], c["dimension"], c["weight"], c.get("name"), r["id"])
                    stats["changed"] += 1
                continue
            tid = _table_id(pid, cat, sch, tab)
            db.x("insert into quality_checks (table_id, kind, columns, params, severity, dimension, weight, name, template_id) values (?,?,?,?,?,?,?,?,?)",
                 tid, c["kind"], json.dumps(c["columns"]), json.dumps(c["params"]), c["severity"], c["dimension"], c["weight"], c.get("name"), t["id"])
            stats["added"] += 1
        for r in have.values():
            db.x("delete from quality_results where check_id=?", r["id"])
            db.x("delete from quality_checks where id=?", r["id"])
            stats["removed"] += 1
    _tidy()
    return stats


def _col_of(r: dict) -> str | None:
    """The column a template's check on the table (no columns) was made for: its name says ("Template: column")."""
    name = r.get("name") or ""
    return name.split(": ", 1)[1] if ": " in name else None


def _table_id(pid: str, cat: str, sch: str, tab: str) -> int:
    r = db.q("select id from quality_tables where catalog=? and schema_name=? and table_name=?", cat, sch, tab)
    if r:
        return r[0]["id"]
    db.x("insert into quality_tables (project_id, catalog, schema_name, table_name, schedule, emails, webhook, changed_by, changed) values (?,?,?,?,?,?,?,?,?)",
         pid, cat, sch, tab, "", "", "", "template", time.time())
    return db.q("select id from quality_tables where catalog=? and schema_name=? and table_name=?", cat, sch, tab)[0]["id"]


def _tidy():
    """Tables left with no checks at all (their template went) go too."""
    for r in db.q("select t.id from quality_tables t where not exists (select 1 from quality_checks c where c.table_id=t.id)"):
        quality._forget(r["id"])


def for_term(term_id: int, columns: list[dict]) -> list[dict]:
    """The templates applied to a glossary term, each with what it checks on the term's columns (columns: the
    datagov.term_uses rows the person may see) and each check's last result: passing, failing, not run yet, or skipped
    (why: the column's type doesn't suit it)."""
    out = []
    for r in db.q("select * from quality_template_uses where how='term' and term_id=? order by id", int(term_id)):
        try:
            t = get(r["template_id"])
        except ApiError:
            continue
        made = {}
        for c in db.q("select c.id, c.columns, c.name, t.catalog, t.schema_name, t.table_name from quality_checks c "
                      "join quality_tables t on t.id=c.table_id where c.template_id=?", t["id"]):
            cols = json.loads(c["columns"] or "[]")
            col = cols[0] if cols else _col_of(c)
            made[(c["catalog"], c["schema_name"], c["table_name"], (col or "").lower())] = c["id"]
        rows = []
        for u in columns:
            cid = made.get((u["catalog"], u["schema"], u["table"], (u["col"] or "").lower()))
            last = db.q("select ok, text, at from quality_results where check_id=? order by id desc limit 1", cid) if cid else []
            where = f"{u['catalog']}.{u['schema']}.{u['table']}"
            rows.append({**u, "check_id": cid, "last": dict(last[0]) if last else None,
                         "skipped": None if cid else next((x.split(": ", 1)[1] for x in _skipped.get(t["id"], []) if x.startswith(where)), None)})
        out.append({"use_id": r["id"], "id": t["id"], "name": t["name"], "text": describe(t), "severity": t["definition"].get("severity", "fail"),
                    "description": t.get("description") or "", "by": r["by"], "at": r["at"], "columns": rows})
    return out


def for_table(catalog: str, schema: str, table: str) -> list[dict]:
    """The templates a writer can apply to this table by hand (for its Quality tab)."""
    return [{"id": t["id"], "name": t["name"], "text": describe(t), "needs_column": _needs_column(t["definition"]["kind"])}
            for t in (_row(r) for r in db.q("select * from quality_templates order by name"))]


async def loop():
    """Every ten minutes: new columns linked to terms, new tables in domains get their templates' checks."""
    while True:
        await asyncio.sleep(600)
        try:
            await asyncio.to_thread(apply_all)
        except Exception as e:                           # noqa: BLE001
            log.warning("quality templates: %s", e)

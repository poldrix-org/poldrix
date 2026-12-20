"""AI-drafted documentation: a table's description, and its columns' descriptions and glossary terms, drafted by the AI
model and kept as suggestions until the table's owner (or steward) accepts, edits or rejects them. Nothing an AI wrote
becomes the documentation by itself.

- Who may ask for a draft: whoever may describe the table (datagov.may_describe).
- Who decides: the owner or steward, a domain owner or steward; when the table has neither owner nor steward, whoever
  may describe it (otherwise nobody could).
- What's drafted: only what's empty (a description someone wrote is never replaced).
- What the model sees: the table's names, its columns and types, a few sample values read as the person who asked
  (never of columns marked as private data, never more than 3 short values a column), the glossary of its domain.
- Accepting writes through datagov.save_info / save_column, like a person typing it, and into the table's comments.
"""
import json
import re
import time

from . import db
from .services import ApiError, Forbidden

SCHEMA = """
create table if not exists doc_drafts (id integer primary key autoincrement, project_id text, ref text, col text,
  description text, term_id integer, model text, by_sub text, by_name text, at real, status text default 'open',
  decided_by text, decided_at real);
create index if not exists ix_doc_drafts on doc_drafts (project_id, ref, status);
"""
SAMPLE_ROWS, SAMPLE_VALUES, VALUE_CHARS = 20, 3, 40
SYSTEM = (
    "You document tables of a data platform for the people who use them. You get a table's name, its columns with types "
    "and a few sample values, and the glossary of its business domain. Answer with one JSON object and nothing else:\n"
    '{"description": "...", "columns": {"<column>": {"description": "...", "term": "<glossary term name or empty>"}}}\n'
    "description: 2-4 plain sentences: what one row is, what the table is for, notable columns or caveats you can tell "
    "from the names and values. Don't invent where data comes from, how often it changes or who owns it.\n"
    "columns: only the columns you were asked about; each a short phrase (what it holds, its unit when clear). term: the "
    "glossary term that column IS (an exact name from the glossary), else empty; never a term that's merely related.\n"
    "Write in English unless the names are clearly in another language. Never repeat sample values that look personal.")


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def may_decide(p: dict, info: dict, sub: str) -> bool:
    from . import datagov
    if sub in (info.get("owner_sub"), info.get("steward_sub")) or p.get("domain_roles"):
        return True
    return not info.get("owner_sub") and not info.get("steward_sub") and datagov.may_describe(p, info, sub)


def open_drafts(pid: str, ref: str) -> list[dict]:
    return db.q("select * from doc_drafts where project_id=? and ref=? and status='open' order by col is not null, col", pid, ref)


def waiting(pid: str) -> dict[str, int]:
    """{ref: open drafts} of a workspace."""
    return {r["ref"]: r["n"] for r in db.q("select ref, count(*) n from doc_drafts where project_id=? and status='open' group by ref", pid)}


def _clean(s, n: int) -> str:
    return " ".join(str(s or "").split())[:n]


async def _samples(user, catalog: str, schema: str, table: str, cols: list[str]) -> dict[str, list[str]]:
    """A few distinct short values per column, read as the person (their row rules and masks apply); private columns never."""
    from . import privatedata, services as svc
    private = {r["column_name"].lower() for r in privatedata.columns_of(catalog, schema, table)}
    use = [c for c in cols if c.lower() not in private][:60]
    if not use:
        return {}
    q = '"' + '", "'.join(c.replace('"', '""') for c in use) + '"'
    try:
        names, rows = await svc.run_sql(user, f'SELECT {q} FROM "{schema}"."{table}" LIMIT {SAMPLE_ROWS}', catalog, schema, limit=SAMPLE_ROWS)
    except Exception:                                      # noqa: BLE001 — names alone, then
        return {}
    out: dict[str, list[str]] = {}
    for i, c in enumerate(names):
        vals = []
        for r in rows:
            v = r[i] if i < len(r) else None
            s = _clean(v, VALUE_CHARS) if v is not None else ""
            if s and s not in vals:
                vals.append(s)
            if len(vals) >= SAMPLE_VALUES:
                break
        out[str(c)] = vals
    return out


def _parse(text: str, asked: list[str], terms: dict[str, int]) -> tuple[str, dict[str, tuple[str, int | None]]]:
    m = re.search(r"\{.*\}", text or "", re.S)
    a = json.loads(m[0]) if m else {}
    if not isinstance(a, dict):
        raise ValueError("not an object")
    desc = _clean(a.get("description"), 2000)
    cols = {}
    lower = {k.lower(): v for k, v in terms.items()}
    for c, v in (a.get("columns") or {}).items() if isinstance(a.get("columns"), dict) else []:
        if c not in asked or not isinstance(v, dict):
            continue
        d, t = _clean(v.get("description"), 300), _clean(v.get("term"), 120).lower()
        if d or t in lower:
            cols[c] = (d, lower.get(t))
    return desc, cols


async def draft(user, pid: str, catalog: str, schema: str, table: str) -> dict:
    """Ask the AI model for what's missing; the drafts wait for the owner. {"drafted": n, "model": ...}."""
    from . import aiconfig, aifunctions as af, datagov
    ref = datagov.table_ref(catalog, schema, table)
    p = await datagov.powers(user, pid, ref)
    info = datagov.info(pid, ref)
    if not datagov.may_describe(p, info, user.sub):
        raise Forbidden("Only the workspace's contributors, the table's owner and steward, and the domain's owners and stewards describe it.")
    conn = aiconfig.model_for("docs", with_key=True)
    if conn is None or not aiconfig.allowed(user):
        raise ApiError("AI isn't available to you (a platform admin sets that up in Configuration › AI).")
    cols = [tuple(c) for c in datagov.known_columns(catalog, schema, table)]
    if not cols and p["member"]:
        from . import services as svc
        cols = [(c["name"], c["type"]) for c in await svc.describe(user, catalog, schema, table)]
    if not cols:
        raise ApiError("Its columns aren't known yet: open the table once first.")
    have = datagov.columns_info(pid, ref)
    asked = [c for c, _ in cols if not (have.get(c) or {}).get("description")][:150]
    want_desc = not info["description"]
    if not asked and not want_desc:
        raise ApiError("Everything is described already: nothing to draft.")
    d = p["domain"]
    terms = {t["name"]: t["id"] for t in datagov.terms() if t["domain_id"] is None or (d and t["domain_id"] == d["id"])}
    gloss = "\n".join(f"- {t['name']}: {_clean(t['definition'], 200)}" for t in datagov.terms() if t["name"] in terms)[:6000] or "(none)"
    samples = await _samples(user, catalog, schema, table, [c for c, _ in cols]) if p["member"] else {}
    lines = "\n".join(f"- {c} {typ}" + (f" e.g. {', '.join(samples[c])}" if samples.get(c) else "") + ("" if c in asked else " (described already)")
                      for c, typ in cols[:200])
    ask = (f"Table {schema}.{table} in lakehouse {catalog}" + (f", domain {d['name']}" if d else "") + ".\n"
           + (f"Its description now: {info['description'][:1000]}\n" if info["description"] else "")
           + f"Columns:\n{lines}\nGlossary:\n{gloss}\n"
           + ("Write the table's description, and " if want_desc else "Leave description empty; write ")
           + f"the columns: {', '.join(asked) or '(none)'}.")
    af._count(user.sub, 1)
    last = ""
    for _ in range(2):
        async with af._one:
            text, err = await af._one_text(aiconfig.quick(conn), SYSTEM, ask)
        if err:
            raise ApiError(f"The AI model didn't answer: {err[:200]}")
        try:
            desc, got = _parse(text, asked, terms)
            break
        except (ValueError, TypeError, AttributeError):
            last = text
            ask += f"\nYour answer {str(text).strip()[:300]} wasn't one JSON object as asked. Answer again."
    else:
        raise ApiError(f"No usable draft came of it ({_clean(last, 120)}).")
    model, now, who = aiconfig.describe(conn), time.time(), user.name or user.username
    with db.conn() as c:
        c.execute("update doc_drafts set status='replaced', decided_at=? where project_id=? and ref=? and status='open'", (now, pid, ref))
        if want_desc and desc:
            c.execute("insert into doc_drafts (project_id, ref, col, description, model, by_sub, by_name, at) values (?,?,?,?,?,?,?,?)",
                      (pid, ref, None, desc, model, user.sub, who, now))
        for col, (dsc, tid) in got.items():
            c.execute("insert into doc_drafts (project_id, ref, col, description, term_id, model, by_sub, by_name, at) values (?,?,?,?,?,?,?,?,?)",
                      (pid, ref, col, dsc, tid, model, user.sub, who, now))
    return {"drafted": len(got) + bool(want_desc and desc), "model": model}


async def decide(user, pid: str, catalog: str, schema: str, table: str, accept: dict[int, dict], reject: list[int]) -> dict:
    """accept: {draft id: {"description": text as edited, "term_id": id or None}}; reject: [draft id]. Accepted drafts become
    the documentation (as the person deciding), and the table's comments."""
    from . import datagov
    ref = datagov.table_ref(catalog, schema, table)
    p = await datagov.powers(user, pid, ref)
    info = datagov.info(pid, ref)
    if not may_decide(p, info, user.sub):
        raise ApiError("The table's owner or steward decides about AI drafts (or the domain's owners and stewards).")
    drafts = {r["id"]: r for r in open_drafts(pid, ref)}
    now, who, desc, cols = time.time(), user.username, None, {}
    for i, a in accept.items():
        r = drafts.get(int(i))
        if r is None:
            continue
        text = _clean(a.get("description", r["description"]), 20000 if r["col"] is None else 2000)
        if r["col"] is None:
            if text:
                desc = text
        else:
            tid = a.get("term_id", r["term_id"])
            datagov.save_column(pid, ref, r["col"], text, "" if tid in (None, "") else str(tid), who)
            cols[r["col"]] = text
        db.x("update doc_drafts set status=?, decided_by=?, decided_at=?, description=? where id=?",
             "accepted" if text == r["description"] else "edited", who, now, text, r["id"])
    for i in reject:
        if int(i) in drafts:
            db.x("update doc_drafts set status='rejected', decided_by=?, decided_at=? where id=?", who, now, int(i))
    if desc:
        datagov.save_info(pid, ref, who, description=desc)
    note = await datagov.write_comments(user, pid, catalog, schema, table, description=desc, columns=cols or None, may_write_data=p["write"]) \
        if desc or cols else ""
    return {"accepted": len([i for i in accept if int(i) in drafts]), "rejected": len([i for i in reject if int(i) in drafts]), "note": note}

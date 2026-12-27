"""Search by meaning (semantic search): "where's revenue per customer?" finds the orders table with customer_id and amount
even when no word matches. Used by Find (Ctrl+K), the Catalog and search_catalog (MCP), next to the search by words.

- What's searched is what a person can already see: the rows of their Find index (finder.index) and the Catalog's
  tables as they get them. Nobody's search reaches anything else.
- A table is described by its name, workspace and lakehouse, its description, its columns (as last seen) with their
  descriptions and glossary terms, its owner and domain; an item by its kind, name and workspace.
- Vectors come from an embedding model (Configuration › AI › "Search by meaning"; nomic-embed-text on the Ollama server when
  nothing is chosen and it's there) and are cached by text: a table's text is embedded once, for everyone.
- Never in the way: when the model is away or slow, searching by words carries on alone.
"""
import asyncio
import hashlib
import json
import logging
import struct
import time

from . import aiconfig, db

log = logging.getLogger("studio.meaning")
SCHEMA = "create table if not exists emb_cache (h text primary key, vec blob, at real);"
MAX_CACHE, BATCH, DOC_CHARS = 200_000, 64, 1500
DEFAULT_MODEL = "nomic-embed-text:latest"
# What's near enough. A similarity alone says little (it moves with the length and wording of the texts), so a match has
# to stand out: LIFT above the question's average similarity to REFERENCE, tables of every kind of business. Measured on
# 43 tables and 29 questions (scratch calib4/5): right first answers stood out by 0.05-0.23, questions without any answer
# (a recipe, a joke, a capital) by 0.03-0.11 - they overlap, and the expanded question varies from run to run. A missed
# answer costs more than a weak suggestion (shown after the word matches, marked "by meaning", with its similarity), so
# the bar is low and only the few nearest are shown.
MIN_SIM, LIFT, SPREAD = 0.45, 0.03, 0.08
REFERENCE = [
    "sales customers: customer id, name, email, city, country, signup date, segment", "sales returns: return id, order id, return date, reason, refund amount",
    "hr salaries: employee id, year, base salary, bonus", "finance gl entries: entry id, account code, posting date, debit, credit, cost center",
    "finance budget: cost center, fiscal year, month, budget amount", "ops inventory: warehouse id, product id, on hand, reorder level, snapshot date",
    "web page views: session id, user id, url, viewed at, referrer, device", "web signups: user id, signup at, campaign, channel",
    "marketing leads: lead id, campaign id, created at, email, converted", "support agents: agent id, name, team, hired",
    "iot sensor readings: sensor id, ts, temperature, humidity, battery", "weather daily: date, city, temp min, temp max, rain mm, wind kmh",
    "fleet vehicles: vehicle id, plate, make, model, year", "health admissions: admission id, patient id, admitted at, discharged at, ward, diagnosis",
    "edu enrollments: student id, course id, term, grade", "it incidents: incident id, service, opened at, resolved at, severity",
    "procurement suppliers: supplier id, name, country, rating", "crm opportunities: opp id, account id, stage, amount, close date, owner",
    "gaming matches: match id, player id, started at, score, map", "legal contracts: contract id, party, start date, end date, value, renewal"]
EXPAND = ("Rewrite the question as the words a database table and its columns about it would use: nouns, short, comma-separated, "
          "no explanation. Example: 'how much do we sell per shop' -> sales, orders, amount, store, shop id")
# nomic-embed-text was trained with these task prefixes; other models read them as plain words
QUERY, DOC = "search_query: ", "search_document: "


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def model() -> dict | None:
    """The embedding connection: the one picked for "Search by meaning", else nomic-embed-text on the default connection
    when that's Ollama. None: search by meaning is off."""
    from . import aiconfig
    if aiconfig.choice("search"):
        return aiconfig.model_for("search", with_key=True)
    d = aiconfig.default_model(with_key=True)
    if d and d["provider"] == "ollama":
        return {**d, "model": DEFAULT_MODEL}
    return None


def _key(m: dict, text: str) -> str:
    return hashlib.sha1(f"{m['provider']}|{m['base_url']}|{m['model']}|{text}".encode()).hexdigest()


def _pack(v) -> bytes:
    return struct.pack(f"{len(v)}f", *v)


def _unpack(b: bytes):
    """A vector, normalized (length 1): a similarity is then just a dot product."""
    import array
    import math
    v = array.array("f", b)
    n = math.sqrt(sum(x * x for x in v)) or 1.0
    return array.array("f", (x / n for x in v))


async def _call(m: dict, texts: list[str]) -> list[list[float]]:
    import httpx
    async with httpx.AsyncClient(timeout=httpx.Timeout(10, read=60)) as h:
        if m["provider"] == "ollama":
            r = await h.post(f"{m['base_url']}/api/embed", json={"model": m["model"], "input": texts, "truncate": True})
            r.raise_for_status()
            return r.json()["embeddings"]
        if m["provider"] == "openai":
            from . import tenant
            tenant.require("external_ai")
            headers = {"Authorization": f"Bearer {m['api_key']}"} if m.get("api_key") else {}
            r = await h.post(f"{m['base_url']}/embeddings", headers=headers, json={"model": m["model"], "input": texts})
            r.raise_for_status()
            return [d["embedding"] for d in sorted(r.json()["data"], key=lambda d: d["index"])]
    raise RuntimeError("This connection has no embeddings (Ollama or an OpenAI-compatible endpoint do).")


async def vectors(texts: list[str], budget: float = 20.0) -> list:
    """A vector per text (None for those not done within the time budget): cached ones at once, the rest in batches."""
    m = model()
    if m is None:
        raise RuntimeError("Search by meaning is off: no embedding model.")
    keys = [_key(m, t) for t in texts]
    have = {}
    for i in range(0, len(keys), 500):
        part = keys[i:i + 500]
        for r in db.q(f"select h, vec from emb_cache where h in ({','.join('?' * len(part))})", *part):
            have[r["h"]] = _unpack(r["vec"])
    todo = [(k, t) for k, t in zip(keys, texts) if k not in have]
    end = time.time() + budget
    for i in range(0, len(todo), BATCH):
        if time.time() > end:
            break
        part = list(dict(todo[i:i + BATCH]).items())
        got = await _call(m, [t for _, t in part])
        aiconfig.answered(m)
        now = time.time()
        with db.conn() as c:
            for (k, _), v in zip(part, got):
                c.execute("insert or replace into emb_cache (h, vec, at) values (?,?,?)", (k, _pack(v), now))
        for (k, _), v in zip(part, got):
            have[k] = _unpack(_pack(v))
    return [have.get(k) for k in keys]


def prune():
    n = db.q("select count(*) n from emb_cache")[0]["n"]
    if n > MAX_CACHE:
        db.x("delete from emb_cache where h in (select h from emb_cache order by at limit ?)", n - MAX_CACHE)


# ── what a thing is, in words ───────────────────────────────────────────────────────────────────────────────────────
def table_texts(tables: list[dict]) -> list[str]:
    """For Catalog rows (items.catalog): name, place, description, columns with their descriptions and terms, owner."""
    from . import datagov
    infos, cols, coldocs, terms = {}, {}, {}, {r["id"]: r["name"] for r in db.q("select id, name from glossary")}
    for pid in {t["pid"] for t in tables}:
        infos[pid] = datagov.all_info(pid)
        for r in db.q("select ref, col, description, term_id from column_info where project_id=?", pid):
            coldocs.setdefault((pid, r["ref"]), {})[r["col"]] = " ".join(x for x in (r["description"] or "", terms.get(r["term_id"], "")) if x)
    for r in db.q("select catalog, schema_name, table_name, columns from table_columns"):
        cols[(r["catalog"], r["schema_name"], r["table_name"])] = [c[0] for c in json.loads(r["columns"] or "[]")]
    out = []
    for t in tables:
        ref = f"table:{t['endpoint']}.{t['schema']}.{t['name']}"
        i = (infos.get(t["pid"]) or {}).get(ref) or {}
        docs = coldocs.get((t["pid"], ref), {})
        names = cols.get((t["endpoint"], t["schema"], t["name"])) or list(docs)
        colpart = ", ".join(f"{_words(c)} ({docs[c]})" if docs.get(c) else _words(c) for c in names[:120])
        text = (f"{'View' if t.get('kind') == 'view' else 'Table'} {_words(t['schema'])} {_words(t['name'])} ({t['schema']}.{t['name']}) in lakehouse "
                f"{t['lakehouse']}, workspace {t['workspace']}. {i.get('description') or ''} Columns: {colpart}. Owner: {i.get('owner_name') or ''}.")
        out.append(text[:DOC_CHARS])
    return out


def _words(s: str) -> str:
    """customer_id, sales.orders -> customer id, sales orders: what an embedding model reads as words."""
    import re
    return re.sub(r"[_.]+", " ", s)


async def described(tables: list[dict], budget: float = 3.0) -> list[str]:
    """table_texts, once the columns of tables without known ones were read from the catalog (datagov.refresh: names and
    types, as the operator; at most once a minute a workspace): a table described by its columns is found far better."""
    from . import datagov
    known = {(r["catalog"], r["schema_name"], r["table_name"]) for r in db.q("select catalog, schema_name, table_name from table_columns")}
    pids = {t["pid"] for t in tables if t.get("endpoint") and (t["endpoint"], t["schema"], t["name"]) not in known}
    if pids:
        await safely(asyncio.gather(*(datagov.refresh(p, force=True) for p in list(pids)[:20])), budget)
    return table_texts(tables)


def item_text(r: dict) -> str:
    from . import finder
    return f"{finder.label(r['type'])} {_words(r['name'])} in {r['where']}"[:DOC_CHARS]


_expanded: dict[str, str] = {}


async def expand(q: str, budget: float = 1.5) -> str:
    """The question in the words of tables and columns (the default chat model, no thinking; cached): it lifts how often
    the right table comes first from 15 to 18 of 20 in the measurement above. "" when it's not quick enough."""
    from . import aiconfig, aiproviders
    if q in _expanded:
        return _expanded[q]
    conn = aiconfig.default_model(with_key=True)
    if conn is None:
        return ""

    async def ask():
        out = ""
        async for e in aiproviders.chat(aiconfig.quick(conn), EXPAND, [{"role": "user", "content": q}], [], None):
            if e.get("t") == "text":
                out += e.get("v") or ""
        return " ".join(out.split())[:300]
    try:
        got = await asyncio.wait_for(ask(), budget)
    except Exception:                                      # noqa: BLE001 — words alone, then
        return ""
    if len(_expanded) > 2000:
        _expanded.clear()
    _expanded[q] = got
    return got


# ── searching ───────────────────────────────────────────────────────────────────────────────────────────────────────
async def rank(q: str, texts: list[str], n: int = 5, budget: float = 3.0) -> list[tuple[int, float]]:
    """[(index into texts, similarity)] of the best matches for q, best first; [] when there's nothing near."""
    q = " ".join((q or "").split())[:500]
    if not q or not texts:
        return []
    more = await expand(q)
    qv, = await vectors([QUERY + (f"{q} — {more}" if more else q)], budget)
    refs = await vectors([DOC + f"Table {r}." for r in REFERENCE], budget)
    vs = await vectors([DOC + t for t in texts], budget)
    if qv is None or any(r is None for r in refs):
        return []
    idx = [i for i, v in enumerate(vs) if v is not None]
    if not idx:
        return []

    def sims():                                            # (plain Python, off the event loop: a few thousand vectors)
        dot = lambda v: sum(a * b for a, b in zip(v, qv))  # noqa: E731
        return sum(dot(r) for r in refs) / len(refs), sorted(((i, dot(vs[i])) for i in idx), key=lambda x: -x[1])
    base, ranked = await asyncio.to_thread(sims)
    floor = max(MIN_SIM, base + LIFT, ranked[0][1] - SPREAD)
    log.info("by meaning %r (+%r): base %.3f, best %s", q, more, base, [round(x, 3) for _, x in ranked[:3]])
    return [(i, round(s, 3)) for i, s in ranked[:n] if s >= floor]


async def safely(coro, timeout: float):
    """Search by meaning or nothing: never an error where words already answered."""
    try:
        return await asyncio.wait_for(coro, timeout)
    except Exception as e:                                 # noqa: BLE001
        log.warning("search by meaning skipped: %s: %s", type(e).__name__, e)
        return []


async def warm(user):
    """After someone's Find index is built: their tables and items embedded ahead, so their first search is quick."""
    from . import finder, items
    try:
        rows = await finder.index(user)
        texts = [DOC + item_text(r) for r in rows if r["type"] not in ("table", "view")]
        tables = await items.catalog(user)
        texts += [DOC + t for t in await described([t for t in tables if t.get("endpoint")], 30)]
        await vectors(texts, budget=120)
    except Exception as e:                                 # noqa: BLE001
        log.debug("warming the search by meaning: %s", e)

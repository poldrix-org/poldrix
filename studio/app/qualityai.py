"""AI drafts data quality checks (docs/data-quality.md, "Failing rows").

From a sentence ("every invoice has a customer and the totals match the ledger per day") or, with no sentence, from the
table's columns, sample values, descriptions and glossary terms. The model answers with checks as JSON in the same form as
save_quality_checks; each draft is checked (qualityrules.clean, the columns exist, its SQL reads only what the person may
read) and measured on the live data (quality.preview), so the person sees every suggestion with its % correct and sample
failures before anything is saved. Nothing is saved here."""
import json
import re

from . import datagov, quality, qualityrules as qr, services as svc
from .services import ApiError

MAX = 8
SYSTEM = """You write data quality checks for one table of a lakehouse (Trino SQL). Answer with one JSON object only:
{"checks": [ {check}, ... ]} with at most 8 checks. A check is one of:
  {"kind": "not_null", "columns": ["c"]}
  {"kind": "unique", "columns": ["c1", "c2"]}
  {"kind": "range", "columns": ["c"], "min": 0, "max": 100}        (numbers or 'YYYY-MM-DD' dates; one side is fine)
  {"kind": "pattern", "columns": ["c"], "pattern": "^regex$"}
  {"kind": "in_list", "columns": ["c"], "values": ["a", "b"]}
  {"kind": "rule", "condition": "SQL condition on one row"}          (e.g. "ship_date >= order_date")
  {"kind": "group_rule", "columns": ["key"], "condition": "aggregate condition per group"}
  {"kind": "reference", "columns": ["c"], "table": "lakehouse.schema.table", "ref_columns": ["id"]}
  {"kind": "fresh", "columns": ["timestamp column"], "hours": 24}
  {"kind": "volume", "min": 1}
Every check may have "where" (a filter), "target" (% that must pass, default 100), "dimension" (completeness, validity,
uniqueness, consistency, accuracy, timeliness), "name" (a short business name in plain words, as a sentence a business
person would say, like "Every order has a customer": not an identifier) and "why" (one sentence: why this check).
Use only the columns given, quoted with double quotes when they aren't plain lowercase names. Don't repeat checks the
table has already.
When the person writes what must hold (their request), that is the whole task: write the checks that carry out exactly
what they wrote, usually one to three, one per thing they ask for, and nothing else: no other checks on other columns.
If a part of it can't be a check on this table, leave it out. Only when there is no request, suggest the checks that
matter most, preferring ones that say something about the business meaning, not only about types."""


async def suggest(user, pid: str, catalog: str, schema: str, table: str, ask: str = "") -> list[dict]:
    """[{check, text, why, preview: {pct, in_scope, passed, text, sample…} | None, error}] for the person to pick from."""
    from . import aiconfig, aidocs, aifunctions as af
    conn = aiconfig.model_for("quality", with_key=True)
    if conn is None or not aiconfig.allowed(user):
        raise ApiError("AI isn't available to you (a platform admin sets that up in Configuration › AI).")
    cols = await svc.describe(user, catalog, schema, table)
    types = {c["name"]: c["type"] for c in cols}
    samples = await aidocs._samples(user, catalog, schema, table, list(types))
    ref = datagov.table_ref(catalog, schema, table)
    about = datagov.info(pid, ref).get("description") or ""
    colinfo = datagov.columns_info(pid, ref)
    have = quality.find(pid, catalog, schema, table)
    lines = []
    for n, t in types.items():
        extra = []
        ci = colinfo.get(n) or {}
        if ci.get("description"):
            extra.append(f"means: {str(ci['description'])[:120]}")
        if ci.get("term"):
            extra.append(f"glossary term: {ci['term']['name']} ({str(ci['term']['definition'] or '')[:120]})")
        if samples.get(n):
            extra.append("e.g. " + ", ".join(samples[n][:5]))
        lines.append(f"- {n} ({t})" + (": " + "; ".join(extra) if extra else ""))
    ask = str(ask or "").strip()[:1000]
    # (the request first and last: after a long list of columns, with it once at the end, models drafted the usual checks
    #  for the table and left out what was asked)
    text = ((f"What must hold (write checks for exactly this, nothing else): {ask}\n\n" if ask else "")
            + f"Table {catalog}.{schema}.{table}" + (f": {about[:400]}" if about else "") + "\nColumns:\n" + "\n".join(lines)
            + ("\nChecks it has already: " + "; ".join(c["text"] for c in have["checks"]) if have and have["checks"] else "")
            + (f"\n\nRequest: {ask}\nWrite only the checks this request asks for." if ask
               else "\nRequest: suggest the checks that matter most for this table."))
    af._count(user.sub, 1)
    drafts, last = None, ""
    for _ in range(3):
        async with af._one:
            out, err = await af._one_text(aiconfig.quick(conn), SYSTEM, text)
        if err:
            raise ApiError(f"The AI model didn't answer: {err[:200]}")
        try:
            m = re.search(r"\{.*\}", out or "", re.S)
            drafts = json.loads(m.group(0))["checks"]
            if not isinstance(drafts, list) or not drafts:
                raise ValueError("no checks")
            break
        except (ValueError, TypeError, KeyError, AttributeError) as e:
            last = str(e)
            text += f"\nYour answer didn't work ({last[:200]}). Answer again: one JSON object as asked."
    if not drafts:
        raise ApiError(f"No usable checks came of it ({last[:200]}).")
    return [await _measured(user, pid, catalog, schema, table, d, types) for d in drafts[:MAX] if isinstance(d, dict)]


async def _measured(user, pid, catalog, schema, table, d: dict, types: dict) -> dict:
    why = str(d.pop("why", "") or "")[:300]
    try:
        c = qr.clean(d)
        bad = qr.problem(c, types)
        if bad:
            raise ApiError(bad)
        got = await quality.preview(user, pid, catalog, schema, table, d)
        return {"check": d, "text": qr.describe(c), "why": why, "preview": got, "error": ""}
    except ApiError as e:
        return {"check": d, "text": str(d.get("kind", "?")), "why": why, "preview": None, "error": quality.without_values(str(e))[:300]}

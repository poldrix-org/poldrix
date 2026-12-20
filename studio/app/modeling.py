"""Building a semantic model: what a person sees while they make one (semantic.py keeps, checks and asks the models).

suggest    how the tables relate, which is the date table, what to add up: from names and types, proved on the data. No AI, nothing is changed.
run        an answer of a model as it stands in the editor, saved or not; a measure's value and its years.
evidence   is a column without duplicates, and how many rows of the other find it.
peek       a column's values.
code       a definition as YAML and back.
words      a formula from a description (the platform's AI model), checked and with its value; nothing is taken over by itself.
drafts     what somebody is making, kept per person until they save it. Reports, agents and SQL only know what's saved.

Everything is read as the person, with their own rights."""
import asyncio
import json
import re
import time

import yaml

from . import db, semantic as sm, services as svc
from .services import ApiError

SCHEMA = """
create table if not exists semantic_drafts (project_id text, mid integer, sub text, name text, definition text, base real, updated_at real, primary key (project_id, mid, sub));
"""
MAX_JSON, MAX_YAML = 600_000, 300_000
MANY_ROWS, LOOKED_AT = 10_000_000, 100_000
KEYS = ("id", "key", "code", "sk", "guid", "uuid", "number", "no", "nr")
NUMBER = re.compile(r"^(tinyint|smallint|integer|bigint|real|double|decimal)")
WHOLE = re.compile(r"^(tinyint|smallint|integer|bigint)")
# numbers that don't add up, and parts of dates
NOT_A_SUM = re.compile(r"price|rate|ratio|percent|pct|perc$|average|avg|mean|median|margin$|share|score|rank|age$|latitude|longitude|lat$|lon$|lng$|factor|index|level|temperature|year|month|quarter|week|day$|dayof|hour|minute$|zip|postal|phone|version|status|flag|number$|sequence$|seq$|position$", re.I)
COUNTED = re.compile(r"quantity|qty|count|units|amount|total|sales|revenue|cost|minutes|hours|seconds|points|clicks|views|visits|bytes|sold|stock|items|passengers|trips", re.I)
CALENDAR = re.compile(r"date|calendar|^days?$|_days?$", re.I)


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


# ── what's looked up often while somebody types ───────────────────────────
_kept: dict[tuple, tuple[float, object]] = {}


async def _keep(key: tuple, seconds: float, make):
    hit = _kept.get(key)
    if hit and hit[0] > time.monotonic():
        return hit[1]
    v = await make()
    if len(_kept) > 2000:
        _kept.clear()
    _kept[key] = (time.monotonic() + seconds, v)
    return v


def mine(pid: str, refs) -> list[str]:
    """The tables (lakehouse.schema.table) of this workspace, or shared with it."""
    from . import sharing
    out = []
    for r in refs:
        r = str(r or "").strip().lower()
        if not sm.TABLE.match(r):
            raise ApiError(f"{r[:80] or 'A table'}: lakehouse.schema.table.")
        if not sharing.usable(pid, r):
            raise ApiError(f"{r} isn't in this workspace, nor shared with it.")
        out.append(r)
    if len(out) > sm.MAX["tables"]:
        raise ApiError(f"At most {sm.MAX['tables']} tables.")
    return out


def _size(d):
    if len(json.dumps(d, default=str)) > MAX_JSON:
        raise ApiError("This model is too big.")


async def columns(user, d: dict) -> dict[str, dict[str, str]]:
    key = ("columns", user.sub, json.dumps(sorted((t["name"], t["table"]) for t in d["tables"])))
    return await _keep(key, 30, lambda: sm.columns(user, d))


def aliases(refs: list[str], taken=()) -> dict[str, str]:
    """{what a table is called in the model: the table}."""
    out, taken = {}, set(taken)
    for r in refs:
        n = re.sub(r"[^a-z0-9_]", "_", r.split(".")[2])
        n = (n if n[0].isalpha() else "t" + n)[:60]
        x, k = n, 2
        while x in taken or x in out:
            x, k = f"{n}_{k}", k + 1
        out[x] = r
    return out


# ── suggestions ───────────────────────────────────────────────────────────
def _norm(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", s.lower())


def nouns(table: str) -> set[str]:
    """What a table is about, as its key may be called: dim_customers -> customer."""
    n = re.sub(r"^(dim|fact|fct|stg|tbl|bronze|silver|gold|d|f)_", "", table.lower())
    n = re.sub(r"^(dim|fact)(?=[a-z]{3})", "", n)
    n = re.sub(r"_(dim|fact)$", "", n)
    last, out = n.split("_")[-1], set()
    for x in (_norm(n), _norm(last)):
        out.add(x)
        if x.endswith("ies"):
            out.add(x[:-3] + "y")
        if re.search(r"(s|x|z|ch|sh)es$", x):
            out.add(x[:-2])
        if x.endswith("s") and not x.endswith("ss"):
            out.add(x[:-1])
    return {x for x in out if len(x) > 1}


def _kind(t: str) -> str:
    return "n" if NUMBER.match(t) else "d" if sm.DATED.match(t) else "t" if t.startswith(("varchar", "char", "uuid")) else t


def _stem(col: str) -> str | None:
    """customer_id -> customer; id -> ""; None: not called a key."""
    parts = col.lower().split("_")
    if parts[-1] in KEYS:
        return "".join(parts[:-1])
    n = _norm(col)
    for k in ("key", "code", "guid", "uuid", "id", "sk"):
        if n.endswith(k) and len(n) > len(k):
            return n[:-len(k)]
    return None


def likely(a: str, b: str, other: str, ta: str, tb: str) -> int:
    """How likely column a (of one table) means column b of the other, by their names (0: not)."""
    if _kind(ta) != _kind(tb):
        return 0
    A, B, about, sb = _norm(a), _norm(b), nouns(other), _stem(b)
    if _kind(tb) == "d":
        return 60 if A == B and CALENDAR.search(other) else 50 if CALENDAR.search(other) and (CALENDAR.search(b) or B in ("d", "dt")) else 0
    if sb is None:
        return 0
    if sb == "":                                          # id, key
        if any(A == n + B or A == n + k for n in about for k in KEYS):
            return 90
        if any(len(n) > 2 and A.endswith(n + B) for n in about):
            return 80
        return 60 if A in about else 0
    if A == B:
        return 100 + (20 if sb in about else 0)
    if len(B) >= 5 and A.endswith(B):
        return 80
    return 70 if sb in about and A in {n + k for n in about for k in KEYS} else 0


async def _profile(user, refs: dict[str, str], cols: dict, ones: dict[str, set[str]]) -> dict:
    """{table: {"rows", "unique": {column}, "days": {column: whole?}}} of the columns that could be the one side, or a date table's date."""
    gate, out = asyncio.Semaphore(4), {}

    async def one(t, ref):
        lh = ref.split(".")[0]
        src = svc._q(*ref.split("."))
        async with gate:
            try:
                _, r = await svc.run_sql(user, f"SELECT count(*) FROM {src}", catalog=lh)
                rows, uniq, days = int(r[0][0]), set(), {}
                if rows <= MANY_ROWS:
                    cs = sorted(ones.get(t, ()))[:40]
                    dates = [c for c, typ in cols[t].items() if sm.DATED.match(typ)][:5] if 28 <= rows <= 100_000 else []
                    sel = [f"count({sm.q(c)}), count(DISTINCT {sm.q(c)})" for c in cs]
                    sel += [f"count({x}), count(DISTINCT {x}), date_diff('day', min({x}), max({x})) + 1" for x in (f"CAST({sm.q(c)} AS date)" for c in dates)]
                    if sel:
                        _, r = await svc.run_sql(user, f"SELECT {', '.join(sel)} FROM {src}", catalog=lh)
                        v = list(r[0])
                        for i, c in enumerate(cs):
                            if int(v[2 * i]) == int(v[2 * i + 1]):
                                uniq.add(c)
                        for i, c in enumerate(dates):
                            n, d, span = v[2 * len(cs) + 3 * i:2 * len(cs) + 3 * i + 3]
                            if int(n) == int(d) == rows:
                                days[c] = int(span or 0) == rows
                out[t] = {"rows": rows, "unique": uniq, "days": days}
            except ApiError as e:
                out[t] = {"rows": None, "unique": set(), "days": {}, "error": str(e)[:200]}
    await asyncio.gather(*(one(t, r) for t, r in refs.items()))
    return out


async def match(user, a: tuple[str, str], b: tuple[str, str], rows: int | None = None) -> tuple[int, int]:
    """(rows of a's table looked at that have a value, how many of those are in b)."""
    (ra, ca), (rb, cb) = a, b
    some = f"SELECT {sm.q(ca)} AS a FROM {svc._q(*ra.split('.'))} WHERE {sm.q(ca)} IS NOT NULL" + (f" LIMIT {LOOKED_AT}" if rows is None or rows > LOOKED_AT else "")
    _, r = await svc.run_sql(user, f"SELECT count(*), count(y.b) FROM ({some}) AS x LEFT JOIN (SELECT DISTINCT {sm.q(cb)} AS b FROM {svc._q(*rb.split('.'))}) AS y ON x.a = y.b", catalog=ra.split(".")[0])
    return int(r[0][0]), int(r[0][1])


def percent(k: int, n: int) -> str:
    return "100%" if k == n else f"{min(99.9, int(k * 1000 / n) / 10):g}%"


def _measure_name(prefix: str, col: str, taken: set[str]) -> str:
    n = re.sub(r"_+", "_", re.sub(r"[^a-z0-9_]", "_", col.lower())).strip("_")
    n = re.sub(r"^(total|sum)_?(of_)?", "", n) or "value"
    n = re.sub(r"(?<=[a-z]{3})amount$", "", n).rstrip("_") or n                # salesamount -> sales
    base = x = f"{prefix}_{n}"[:60] if prefix else n[:60]
    k = 2
    while x in taken:
        x, k = f"{base}_{k}", k + 1
    taken.add(x)
    return x


async def suggest(user, pid: str, d: dict) -> dict:
    """What could be added to a model with these tables: [{"kind", "title", "why", "item"}], and their columns."""
    d = d if isinstance(d, dict) else {}
    _size(d)
    ts = [t for t in d.get("tables") or [] if isinstance(t, dict)]
    mine(pid, [t.get("table") for t in ts])
    refs = {str(t["name"]): str(t["table"]).lower() for t in ts if sm.NAME.match(str(t.get("name") or ""))}
    cols = await columns(user, {"tables": [{"name": n, "table": r} for n, r in refs.items()]})
    missing = [r for n, r in refs.items() if not cols.get(n)]
    if missing:
        raise ApiError(f"There's no table {missing[0]} (or you can't read it).")
    rels = [r for r in d.get("relationships") or [] if isinstance(r, dict)]
    have = {(str(r.get("from")), str(r.get("to"))) for r in rels}
    taken_from = {(str(r.get("from")), str(r.get("to")).split(".")[0]) for r in rels}
    # 1. by their names: which columns could lead to which other table's
    pairs = []
    for t in refs:
        for u in refs:
            if t == u or refs[t] == refs[u]:
                continue
            for a, ta in cols[t].items():
                best = max(((likely(a, b, u, ta, tb), b) for b, tb in cols[u].items()), default=(0, ""), key=lambda x: x[0])
                if best[0]:
                    pairs.append((best[0], t, a, u, best[1]))
    pairs = sorted(pairs, key=lambda p: -p[0])[:120]
    ones: dict[str, set[str]] = {}
    for _, _, _, u, b in pairs:
        ones.setdefault(u, set()).add(b)
    prof = await _profile(user, refs, cols, ones)
    # 2. on the data: is the one side without duplicates, and do the rows find it
    good, gate = [], asyncio.Semaphore(4)

    async def prove(score, t, a, u, b):
        p, q_ = prof[t], prof[u]
        if b not in q_["unique"] or p["rows"] is None or (p["rows"] < (q_["rows"] or 0) and a in p["unique"]):
            return
        if a in p["unique"] and p["rows"] == q_["rows"] and t > u and any(x[1] == u and x[2] == b and x[3] == t for x in pairs):
            return                                        # one row to one row, found both ways: once is enough
        async with gate:
            try:
                n, k = await match(user, (refs[t], a), (refs[u], b), p["rows"])
            except ApiError:
                return
        if n == 0 or q_["rows"] == 0:
            good.append((score, t, a, u, b, None, "The names match. There's no data to check it on yet."))
        elif k * 2 >= n:
            seen = "rows" if (p["rows"] or 0) <= LOOKED_AT else f"of the {LOOKED_AT:,} rows looked at"
            good.append((score, t, a, u, b, k / n, f"{u}.{b} has no duplicates, and {percent(k, n)} {'of the rows' if seen == 'rows' else seen} of {t} find one."))
    await asyncio.gather(*(prove(*p) for p in pairs))
    order = {(t, c): i for t in refs for i, c in enumerate(cols[t])}
    good.sort(key=lambda g: (-g[0], list(refs).index(g[1]), order[(g[1], g[2])]))
    out, done, active = [], set(), {(str(r.get("from")).split(".")[0], str(r.get("to")).split(".")[0]) for r in rels if not r.get("inactive")}
    trial = {"tables": ts, "relationships": list(rels)}
    for score, t, a, u, b, share, why in good:
        if (t, a, u) in done or (f"{t}.{a}", u) in taken_from or (f"{t}.{a}", f"{u}.{b}") in have or (u, b, t) in {(x, y, z) for x, y, z in done}:
            continue
        done.add((t, a, u))
        inactive = (t, u) in active
        if not inactive and u in sm.Model(trial).paths(t):                     # two ways there: the new one isn't followed by itself
            inactive, why = True, why + f" Inactive: {t} already leads to {u} by another table."
        elif inactive:
            why += f" Inactive: {t} already leads to {u}, and only one way can be followed by itself; measures can choose this one."
        else:
            active.add((t, u))
        if t in sm.Model(trial).paths(u):
            continue                                      # (a circle)
        item = {"from": f"{t}.{a}", "to": f"{u}.{b}", **({"inactive": True} if inactive else {})}
        trial["relationships"].append(item)
        out.append({"kind": "rel", "title": f"{t}.{a} → {u}.{b}", "why": why, "item": item, "sure": share is None or share >= 0.95})
    allrel = trial["relationships"]
    targets, sources = {r["to"].split(".")[0] for r in allrel}, {r["from"].split(".")[0] for r in allrel}
    # 3. the date table
    if not (d.get("time") or {}).get("date"):
        cal = [(CALENDAR.search(t) is not None, t in targets, whole, t, c) for t in refs for c, whole in prof[t]["days"].items() if CALENDAR.search(t) or t in targets or len(cols[t]) <= 12]
        if cal:
            _, _, whole, t, c = max(cal)
            out.append({"kind": "date", "title": f"{t} is the date table ({t}.{c})", "item": {"date": f"{t}.{c}", "offer": ["ytd", "py", "yoy"]}, "sure": True,
                        "why": f"One row per day, {prof[t]['rows']:,} days" + (", no gaps." if whole else ", some days missing.") + " Every measure can then be asked over time."})
        else:
            facts = [(t, [c for c, typ in cols[t].items() if typ == "date" or sm.DATED.match(typ)]) for t in refs if t in sources or len(refs) == 1]
            if len(facts) == 1 and len(facts[0][1]) == 1:
                t, c = facts[0][0], facts[0][1][0]
                out.append({"kind": "date", "title": f"{t}.{c} is the date", "item": {"date": f"{t}.{c}", "offer": ["ytd", "py", "yoy"]}, "sure": False,
                            "why": "There's no date table, and this is the only date. Measures can then be asked over time; group by fields made of it."})
    # 4. what to add up: of tables that lead to others, and that nothing leads to
    names = {str(x.get("name")) for k in ("measures", "dimensions") for x in d.get(k) or [] if isinstance(x, dict)}
    said = {(str(x.get("table")), _norm(str(x.get("expression")))) for x in d.get("measures") or [] if isinstance(x, dict)}
    joins = {f for r in allrel for f in (r["from"], r["to"])}
    facts = [t for t in refs if t not in targets and (t in sources or not allrel)] or [t for t in refs if t not in targets]
    for t in facts[:6]:
        skipped, n = [], 0
        for c, typ in cols[t].items():
            if not NUMBER.match(typ) or f"{t}.{c}" in joins or _stem(c) is not None:
                continue
            if NOT_A_SUM.search(c):
                skipped.append(c)
                continue
            if WHOLE.match(typ) and not COUNTED.search(c):
                continue
            e = f"sum({c})" if re.fullmatch(r"[a-z_][a-z0-9_]*", c) and c not in sm.KEYWORDS else f"sum({sm.q(c)})"
            if (t, _norm(e)) in said or n >= 12:
                continue
            n += 1
            m = {"name": _measure_name("total", c, names), "table": t, "expression": e, "format": ",.0f" if WHOLE.match(typ) else ",.2f", "description": ""}
            out.append({"kind": "measure", "title": f"{m['name']} = {e}", "why": f"{c} is a number per row of {t}: adding it up makes sense." +
                        (f" Not {', '.join(skipped[:3])}: {'that' if len(skipped) == 1 else 'those'} wouldn't add up." if skipped and n == 1 else ""), "item": m, "sure": True})
        if (t, "count") not in said and n <= 12:
            m = {"name": _measure_name("", (t[4:] if t.startswith("fact") and len(t) > 6 else t).strip("_") + "_rows", names), "table": t, "expression": "count(*)", "format": ",.0f", "description": ""}
            out.append({"kind": "measure", "title": f"{m['name']} = count(*)", "why": f"How many rows of {t} there are.", "item": m, "sure": True})
    # 5. columns that only join
    hide = sorted(f for f in {r["from"] for r in allrel} - set(d.get("hidden") or []) if _stem(f.split(".")[1]) is not None)
    if hide:
        out.append({"kind": "hide", "title": f"Hide {len(hide)} key column{'s' if len(hide) != 1 else ''}", "why": f"They only join tables: {', '.join(f.split('.')[1] for f in hide[:6])}. Hidden ones stay out of the field lists, also for data agents.", "item": hide, "sure": True})
    return {"suggestions": out, "columns": cols, "rows": {t: p["rows"] for t, p in prof.items()}, "problems": [f"{refs[t]}: {p['error']}" for t, p in prof.items() if p.get("error")]}


def accepted(d: dict, suggestions: list[dict]) -> dict:
    """The definition with everything that was suggested."""
    out = {"relationships": [], "measures": [], "hidden": [], **json.loads(json.dumps(d))}
    for s in suggestions:
        if s["kind"] == "date":
            out["time"] = s["item"]
        elif s["kind"] == "hide":
            out["hidden"] += s["item"]
        else:
            out["relationships" if s["kind"] == "rel" else "measures"].append(s["item"])
    return out


async def evidence(user, pid: str, a: str, b: str) -> dict:
    """Two columns (lakehouse.schema.table.column): which has no duplicates, and how many rows of the other find one."""
    out = []
    for x in (a, b):
        ref, _, c = str(x).strip().lower().rpartition(".")
        mine(pid, [ref])
        if not re.fullmatch(r"[a-z_][a-z0-9_$]{0,127}", c):
            raise ApiError(f"{x[:80]}: lakehouse.schema.table.column.")
        _, r = await svc.run_sql(user, f"SELECT count(*), count({sm.q(c)}), count(DISTINCT {sm.q(c)}) FROM {svc._q(*ref.split('.'))}", catalog=ref.split(".")[0])
        rows, n, u = (int(v) for v in r[0])
        out.append({"rows": rows, "unique": n == u, "ref": ref, "column": c})
    (A, B), res = out, {}
    if not A["unique"] and not B["unique"]:
        raise ApiError("Neither column is without duplicates, so there's no one side. A relationship leads from many rows to one.")
    # the one side: the only unique one; with two, the one that was dropped on
    many, one = (B, A) if not B["unique"] else (A, B)
    n, k = await match(user, (many["ref"], many["column"]), (one["ref"], one["column"]), many["rows"])
    res.update(swapped=many is B, rows=n, found=k, text="There's no data to check it on yet." if not n else
               f"{one['column']} has no duplicates, and {percent(k, n)} of the {'rows' if many['rows'] <= LOOKED_AT else f'{LOOKED_AT:,} rows looked at'} find one.")
    if n and not k:
        raise ApiError(f"No value of {many['column']} is in {one['column']}.")
    return res


async def peek(user, pid: str, ref: str, column: str, many: bool = False) -> dict:
    ref = mine(pid, [ref])[0]
    c = str(column).strip()
    src, lh = svc._q(*ref.split(".")), ref.split(".")[0]
    _, r = await svc.run_sql(user, f"SELECT approx_distinct({sm.q(c)}), count({sm.q(c)}), count(*) FROM {src}", catalog=lh)
    _, v = await svc.run_sql(user, f"SELECT x FROM (SELECT DISTINCT substr(CAST({sm.q(c)} AS varchar), 1, 60) AS x FROM (SELECT {sm.q(c)} FROM {src} WHERE {sm.q(c)} IS NOT NULL LIMIT 20000)) LIMIT {60 if many else 6}", catalog=lh)
    return {"distinct": int(r[0][0]), "filled": int(r[0][1]), "rows": int(r[0][2]), "values": sorted(str(x[0]) for x in v)}


# ── answers of a model as it stands in the editor ─────────────────────────
def pruned(d: dict, tokens, fields) -> dict:
    """Only what a question needs: a formula that isn't finished elsewhere doesn't get in its way."""
    d = d if isinstance(d, dict) else {}
    by = {str(m.get("name")): m for m in d.get("measures") or [] if isinstance(m, dict)}
    need, todo = [], [str(t).partition("@")[0].strip().lower() for t in tokens]
    while todo:
        n = todo.pop()
        if n in by and n not in need:
            need.append(n)
            todo += sm.refs(str(by[n].get("expression") or ""))
    date = str((d.get("time") or {}).get("date") or "") if isinstance(d.get("time"), dict) else ""
    used = {str(f).strip().lower() for f in fields} | {date}
    return {"tables": d.get("tables") or [], "relationships": d.get("relationships") or [], "time": d.get("time") if date else None, "measures": [by[n] for n in by if n in need],
            "dimensions": [x for x in d.get("dimensions") or [] if isinstance(x, dict) and str(x.get("name")) in used]}


async def prepared(user, pid: str, d: dict, tokens, fields) -> tuple[dict, dict]:
    """(the model as semantic.py asks it, its columns)."""
    _size(d)
    d = sm.clean(pruned(d, tokens, fields))
    mine(pid, [t["table"] for t in d["tables"]])
    cols = await columns(user, d)
    for t in d["tables"]:
        if not cols[t["name"]]:
            raise ApiError(f"There's no table {t['table']} (or you can't read it).")
    m, types, lh, of = sm.Model(d), {}, d["tables"][0]["table"].split(".")[0], {t["name"]: t["table"] for t in d["tables"]}
    for x in d["dimensions"]:
        sql, used = sm._qualified(x["expression"], x["table"], set(cols[x["table"]]))
        async def look(sql=sql, x=x, used=used):
            _, r = await svc.run_sql(user, f"SELECT typeof(max({sql})) {m._from(x['table'], used | {x['table']})} WHERE false", catalog=lh)
            return r[0][0]
        try:
            types[x["name"]] = await _keep(("type", user.sub, json.dumps([sorted(of.items()), d["relationships"], x["table"]]), sql), 300, look)
        except ApiError as e:
            raise ApiError(f"{x['name']}: {sm._why(e)}") from None
    x = {"definition": d, "types": types}
    if any("@" in str(t) for t in tokens) and d.get("time"):
        date = d["time"]["date"]
        full = await _keep(("calendar", user.sub, date, json.dumps(d["dimensions"]), json.dumps(sorted(of.items()))), 120, lambda: sm.calendar(user, x, cols))
        x = {**x, "types": {**types, "@calendar": full["types"]["@calendar"]}}
    return x, cols


def _plain(v):
    """A value as JSON can carry it exactly: whole numbers past 2^53 (ids) and whole decimals that big as text."""
    if isinstance(v, int) and not isinstance(v, bool) and abs(v) > 2**53:
        return str(v)
    if type(v).__name__ == "Decimal" and v == v.to_integral_value() and abs(v) > 2**53:
        return str(int(v))
    return v if v is None or isinstance(v, (bool, int, str)) else (v if v == v and abs(v) != float("inf") else None) if isinstance(v, float) else float(v) if type(v).__name__ == "Decimal" else str(v)


async def run(user, pid: str, d: dict, measures, by=(), filters=(), order: str = "", desc: bool = True, limit: int = 200) -> dict:
    ms, by = [str(m).strip().lower() for m in measures or []][:40], [str(b).strip().lower() for b in by or []][:6]
    flt = [f for f in filters or [] if isinstance(f, dict)][:10]
    x, cols = await prepared(user, pid, d, ms, [*by, *(f.get("field") for f in flt)])
    sql = sm.model(x).sql(ms, by, flt, cols, str(order or ""), bool(desc), max(1, min(int(limit or 200), 1000)))
    c, rows = await svc.run_sql(user, sql, catalog=x["definition"]["tables"][0]["table"].split(".")[0], limit=1000)
    return {"columns": list(c), "rows": [[_plain(v) for v in r] for r in rows], "shown": [[str(v) for v in r] for r in sm.shown(x, c, rows)], "by": len(by), "sql": sql}


async def value(user, pid: str, d: dict, name: str) -> dict:
    """A measure now, and per year when the model's date says how."""
    one = await run(user, pid, d, [name])
    out, date = {"value": one["shown"][0][0] if one["rows"] else "–", "years": []}, str((d.get("time") or {}).get("date") or "")
    m = sm.FIELD.match(date)
    dims = {str(x.get("name")): x for x in d.get("dimensions") or [] if isinstance(x, dict)}
    src = (m[1], sm.q(m[2])) if m else (str(dims[date].get("table")), str(dims[date].get("expression"))) if date in dims else None
    if src:
        dd = {**d, "dimensions": [*(d.get("dimensions") or []), {"name": "poldrix_year", "table": src[0], "expression": f"year({src[1]})"}]}
        try:
            r = await run(user, pid, dd, [name], ["poldrix_year"], [{"field": "poldrix_year", "op": "is not null"}], "poldrix_year", False, 60)
            out["years"] = [{"year": a[0], "value": a[1] if isinstance(a[1], (int, float)) else None, "shown": b[1]} for a, b in zip(r["rows"], r["shown"])][-6:]
        except (ApiError, ValueError, TypeError):
            pass
    return out


async def checked(user, pid: str, d: dict, name: str):
    """A dimension of the model as it stands: its type and some values."""
    x, cols = await prepared(user, pid, d, [], [name])
    dim = next((i for i in x["definition"]["dimensions"] if i["name"] == name), None)
    if not dim:
        raise ApiError(f"There's no field {name[:60]}.")
    sql, used = sm._qualified(dim["expression"], dim["table"], set(cols[dim["table"]]))
    _, r = await svc.run_sql(user, f"SELECT DISTINCT substr(CAST({sql} AS varchar), 1, 60) {sm.Model(x['definition'])._from(dim['table'], used | {dim['table']})} LIMIT 6", catalog=x["definition"]["tables"][0]["table"].split(".")[0])
    return {"type": x["types"][name], "values": sorted(str(v[0]) for v in r if v[0] is not None)}


# ── as text ───────────────────────────────────────────────────────────────
class _Loader(yaml.BaseLoader):
    """Everything is text (no dates, booleans or 1_000s to guess at), and nothing points at something else (nothing that unfolds)."""

    def compose_node(self, parent, index):
        if self.check_event(yaml.events.AliasEvent):
            raise ApiError("YAML: no anchors or aliases.")
        return super().compose_node(parent, index)

    def construct_mapping(self, node, deep=False):
        seen = set()
        for k, _ in node.value:
            if isinstance(k, yaml.ScalarNode):
                if k.value in seen:
                    raise ApiError(f"YAML, line {k.start_mark.line + 1}: {k.value[:60]} is there twice.")
                seen.add(k.value)
        return super().construct_mapping(node, deep)


class _Dumper(yaml.SafeDumper):
    def ignore_aliases(self, data):
        return True

    def increase_indent(self, flow=False, indentless=False):
        return super().increase_indent(flow, False)


class _Flow(list):
    pass


_Dumper.add_representer(_Flow, lambda d, v: d.represent_sequence("tag:yaml.org,2002:seq", v, flow_style=True))
_Dumper.add_representer(str, lambda d, v: d.represent_scalar("tag:yaml.org,2002:str", v, style="|" if "\n" in v else None))


def to_yaml(d: dict, name: str = "") -> str:
    """A definition as people read it."""
    out: dict = {"name": name} if name else {}
    ts = {}
    for t in d.get("tables") or []:
        more = {k: t[k] for k in ("description", "columns") if t.get(k)}
        ts[t["name"]] = {"table": t["table"], **more} if more else t["table"]
    out["tables"] = ts
    if d.get("relationships"):
        out["relationships"] = [{"many": r["from"], "one": r["to"], **({"inactive": True} if r.get("inactive") else {})} for r in d["relationships"]]
    if (d.get("time") or {}).get("date"):
        out["time"] = {"date": d["time"]["date"], **({"offer": _Flow(d["time"]["offer"])} if "offer" in d["time"] else {})}
    for key, kind in (("fields", "dimensions"), ("measures", "measures")):
        if d.get(kind):
            out[key] = {x["name"]: {**({"table": x["table"]} if x.get("table") else {}), "formula": x["expression"], **({"format": x["format"]} if x.get("format") else {}),
                                    **({"uses": _Flow(x["use"])} if x.get("use") else {}), **({"folder": x["folder"]} if x.get("folder") else {}),
                                    **({"description": x["description"]} if x.get("description") else {})} for x in d[kind]}
    if d.get("hierarchies"):
        out["hierarchies"] = {x["name"]: _Flow(x["levels"]) for x in d["hierarchies"]}
    if d.get("views"):
        out["views"] = {v["name"]: {"measures": _Flow(v["measures"]), "by": _Flow(v["by"])} for v in d["views"]}
    if d.get("hidden"):
        out["hidden"] = list(d["hidden"])
    if d.get("layout"):
        out["layout"] = {t: _Flow(p) for t, p in d["layout"].items()}
    return yaml.dump(out, Dumper=_Dumper, sort_keys=False, allow_unicode=True, width=10_000, default_flow_style=False)


def from_yaml(text: str) -> tuple[str, dict]:
    """(name, definition) of a text; what it means is checked when it's saved."""
    if not isinstance(text, str) or len(text) > MAX_YAML:
        raise ApiError("YAML: a text of 300,000 characters at most.")
    try:
        y = yaml.load(text, Loader=_Loader)           # noqa: S506 — a BaseLoader: text only
    except yaml.YAMLError as e:
        mark = getattr(e, "problem_mark", None)
        raise ApiError(f"YAML{f', line {mark.line + 1}' if mark else ''}: {getattr(e, 'problem', None) or 'this can not be read'}.") from None
    except RecursionError:
        raise ApiError("YAML: nested too deep.") from None
    if not isinstance(y, dict):
        raise ApiError("YAML: name, tables, relationships, time, fields, measures, views, hidden.")
    known = {"name", "tables", "relationships", "time", "fields", "measures", "views", "hidden", "layout", "hierarchies"}
    if set(y) - known:
        raise ApiError(f"YAML: {sorted(set(y) - known, key=str)[0]} isn't part of a model ({', '.join(sorted(known))}).")

    def part(k, kind):
        v = y.get(k)
        if v in (None, ""):
            return kind()
        if not isinstance(v, kind):
            raise ApiError(f"YAML: {k} is a {'list' if kind is list else 'list of names, each with a colon'}.")
        return v

    def entry(k, n, v, allowed):
        if not isinstance(v, dict):
            raise ApiError(f"YAML: {k} → {n}: {', '.join(allowed)}.")
        if set(v) - set(allowed):
            raise ApiError(f"YAML: {k} → {n}: there's no {sorted(set(v) - set(allowed), key=str)[0]} ({', '.join(allowed)}).")
        return v
    many = lambda v: [str(x) for x in v] if isinstance(v, list) else [x.strip() for x in str(v or "").split(",") if x.strip()]          # noqa: E731
    d: dict = {"tables": [], "relationships": [], "dimensions": [], "measures": [], "views": []}
    for n, v in part("tables", dict).items():
        v = {"table": v} if isinstance(v, str) else entry("tables", n, v, ("table", "description", "columns"))
        if v.get("columns") and not isinstance(v["columns"], dict):
            raise ApiError(f"YAML: tables → {n}: columns is a list of names, each with a colon and what it is.")
        d["tables"].append({"name": n, "table": v.get("table") or "", "description": v.get("description") or "", "columns": v.get("columns") or {}})
    for i, r in enumerate(part("relationships", list), 1):
        r = entry("relationships", str(i), r, ("many", "one", "inactive"))
        d["relationships"].append({"from": r.get("many") or "", "to": r.get("one") or "", **({"inactive": True} if str(r.get("inactive") or "").lower() in ("true", "yes", "on") else {})})
    for k, kind in (("fields", "dimensions"), ("measures", "measures")):
        for n, v in part(k, dict).items():
            v = {"formula": v} if isinstance(v, str) else entry(k, n, v, ("table", "formula", "description", "folder") + (("format", "uses") if k == "measures" else ()))
            d[kind].append({"name": n, "table": v.get("table") or "", "expression": v.get("formula") or "", "description": v.get("description") or "",
                            **({"folder": str(v["folder"])} if v.get("folder") else {}),
                            **({"format": v.get("format") or "", **({"use": many(v["uses"])} if v.get("uses") else {})} if k == "measures" else {})})
    for n, v in part("views", dict).items():
        v = entry("views", n, v, ("measures", "by"))
        d["views"].append({"name": n, "measures": many(v.get("measures")), "by": many(v.get("by"))})
    if y.get("time"):
        t = entry("time", "it", y["time"] if isinstance(y["time"], dict) else {"date": y["time"]}, ("date", "offer"))
        d["time"] = {"date": t.get("date") or "", **({"offer": many(t["offer"])} if "offer" in t else {})}
    d["hierarchies"] = [{"name": n, "levels": many(v)} for n, v in part("hierarchies", dict).items()]
    d["hidden"] = [str(x) for x in part("hidden", list)]
    d["layout"] = {str(t): p for t, p in part("layout", dict).items()}
    return str(y.get("name") or ""), d


# ── a formula from words ──────────────────────────────────────────────────
async def words(user, pid: str, d: dict, said: str, name: str = "", current: str = "") -> dict:
    """{"expression", "table", "format", "value"}: proposed, checked and tried; the person decides."""
    from . import aiconfig, aifunctions as af
    conn = aiconfig.model_for("modeling", with_key=True)
    if conn is None or not aiconfig.allowed(user):
        raise ApiError("AI isn't available to you (a platform admin sets that up in Configuration › AI).")
    said = " ".join(str(said or "").split())[:500]
    if not said:
        raise ApiError("Describe the measure in a few words.")
    _size(d)
    d = {**d, "measures": [m for m in d.get("measures") or [] if isinstance(m, dict) and m.get("name") != name]}
    base = sm.clean({**pruned(d, [], []), "time": None})
    mine(pid, [t["table"] for t in base["tables"]])
    cols = await columns(user, base)
    tables = "\n".join(f"- {t['name']}{': ' + t['description'] if t['description'] else ''} ({', '.join(f'{c} {typ}' for c, typ in list(cols[t['name']].items())[:60])})" for t in base["tables"])
    known = "\n".join(f"- [{m['name']}] = {str(m.get('expression'))[:200]}" for m in d["measures"][:100]) or "(none)"
    system = ("You write one measure for a semantic model, in Trino SQL. Answer with one JSON object and nothing else: "
              '{"expression": "...", "table": "...", "format": "..."}.\n'
              "expression: either aggregates of the columns of ONE table, such as sum(amount), count(DISTINCT customer_id), avg(price) (then table is that table's name), "
              "or made of other measures in square brackets, such as [profit] / nullif([sales], 0) (then table is an empty string). Never mix the two. Prefer existing measures. "
              "No SELECT, no sub-queries, no window functions, no comments. Divide with nullif(..., 0).\n"
              'format: ",.2f" for amounts, "$,.2f" or "$,.0f" for money in dollars, ",.0f" for counts, ".1%" for shares and percentages.\n'
              f"Tables:\n{tables}\nMeasures:\n{known}")
    ask, last = f"The measure: {said}" + (f"\n(Its formula now: {current[:300]})" if current else ""), ""
    af._count(user.sub, 1)
    for _ in range(2):
        async with af._one:
            text, err = await af._one_text(aiconfig.quick(conn), system, ask)
        if err:
            raise ApiError(f"The AI model didn't answer: {err[:200]}")
        m = re.search(r"\{.*\}", text, re.S)
        try:
            a = json.loads(m[0]) if m else {}
            e, t, f = str(a.get("expression") or "").strip(), str(a.get("table") or "").strip().lower(), str(a.get("format") or "")
            got = {"name": "poldrix_proposal", "table": "" if sm.refs(e) else t, "expression": sm.check_expression(e, "The formula"), "format": f if f in (",.2f", ",.0f", ".1%", "$,.2f", "$,.0f") else ",.2f"}
            v = await value(user, pid, {**d, "measures": [*d["measures"], got]}, "poldrix_proposal")
            return {"expression": got["expression"], "table": got["table"], "format": got["format"], **v}
        except (ApiError, ValueError, TypeError, AttributeError) as e:
            last = sm._why(e) if isinstance(e, ApiError) else "not a usable answer"
            ask += f"\nYour answer {text.strip()[:300]} was wrong: {last}. Answer again."
    raise ApiError(f"No formula came of that ({last[:200]}). Say it differently, naming columns or measures.")


# ── drafts ────────────────────────────────────────────────────────────────
def draft(pid: str, mid: int, sub: str) -> dict | None:
    r = db.q("select * from semantic_drafts where project_id=? and mid=? and sub=?", pid, mid, sub)
    if not r:
        return None
    d = json.loads(r[0]["definition"])
    if "poldrix_draft" in d:
        return {"name": r[0]["name"], "definition": d["poldrix_draft"], "suggestions": d.get("suggestions") or [], "yaml": d.get("yaml"), "base": r[0]["base"], "at": r[0]["updated_at"]}
    return {"name": r[0]["name"], "definition": d, "suggestions": [], "yaml": None, "base": r[0]["base"], "at": r[0]["updated_at"]}


def keep_draft(pid: str, mid: int, sub: str, name: str, d, base: float, suggestions=None, text: str | None = None) -> float:
    """(And what was suggested and isn't decided on yet, and YAML that isn't applied.)"""
    _size([d, suggestions, text])
    if not isinstance(d, dict):
        raise ApiError("A model's definition.")
    now = time.time()
    db.x("insert into semantic_drafts (project_id, mid, sub, name, definition, base, updated_at) values (?,?,?,?,?,?,?) on conflict(project_id, mid, sub) do update set "
         "name=excluded.name, definition=excluded.definition, base=excluded.base, updated_at=excluded.updated_at", pid, mid, sub, str(name)[:80], json.dumps({"poldrix_draft": d, "suggestions": suggestions if isinstance(suggestions, list) else [], "yaml": text if isinstance(text, str) else None}), float(base or 0), now)
    return now


def drop_draft(pid: str, mid: int, sub: str):
    db.x("delete from semantic_drafts where project_id=? and mid=? and sub=?", pid, mid, sub)

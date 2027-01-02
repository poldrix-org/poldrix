"""Why a data quality check fails (docs/data-quality.md, "Failing rows").

Three things, put in words:
- where: for checks on each row, the values of the table's low-cardinality columns where the failures concentrate ("84% of
  the failures are sales_territory = Southeast, which holds 22% of the rows; 61% correct there"), read as the person;
- when: since which run it fails, what it was before, how many runs in a row;
- around it: what writes the table (lineage: pipelines, notebooks, copies, with when they last wrote) and the quality of the
  tables it's written from; downstream, the tables written from it and the data products that hold it.
Kept per check for the run it explained, so opening the check again shows it without asking the lakehouse again."""
import re
import time

from . import db, lakefiles, nbstore, openlineage, quality, qualityrules as qr, services as svc
from .services import ApiError

CANDIDATES = 12            # columns looked at
MAX_DISTINCT = 40          # values a column may have to count as a segment
KEPT = 500                 # explanations kept
# (check, who asked) -> (the result it explains, the access rules it was read under, the explanation): it names values of the
# table, so it's only ever shown again to who asked, and not once the rules changed
_cache: dict[tuple[int, str], tuple[int, str, dict]] = {}
SEGMENT_TYPES = re.compile(r"^(varchar|char|boolean|tinyint|smallint|integer|date)\b", re.I)


def _rules() -> str:
    """The row and column rules and who they're for, as last given to OPA."""
    return svc.OPA_PUBLISHED["sha"]


def cached(user, cid: int) -> dict | None:
    hit = _cache.get((cid, user.sub))
    last = db.q("select id from quality_results where check_id=? order by id desc limit 1", cid)
    if hit and last and hit[:2] == (last[0]["id"], _rules()):
        return hit[2]
    return None


async def explain(user, pid: str, cid: int, leaving=None) -> dict:
    c = quality.check(cid)
    if not c or c["project_id"] != pid:
        raise ApiError("That check isn't there any more.")
    names, rules = (c["catalog"], c["schema_name"], c["table_name"]), _rules()       # (before reading: a change meanwhile counts)
    types = {x["name"]: x["type"] for x in await svc.describe(user, *names)}
    out = {"lines": [], "segments": [], "upstream": [], "downstream": []}
    out["lines"] += _when(cid)
    if c["kind"] in qr.ROW_KINDS:
        try:
            out["segments"] = await segments(user, c, types)
            if out["segments"] and leaving:                # (values leaving the platform: the private data policy, as quality.preview)
                held: dict = {}
                cols = ", ".join(quality._q(x) for x in dict.fromkeys(s["column"] for s in out["segments"]))
                if not await quality._may_leave(held, leaving, f"SELECT {cols} FROM {quality._q(c['catalog'], c['schema_name'], c['table_name'])}", c["catalog"]):
                    out["segments"] = []
                    out["lines"].append("Couldn't say where the failures are: " + held["rows_withheld"].replace(" The failing rows are left out; what the check found is above.", ""))
        except ApiError as e:
            out["lines"].append(f"Couldn't look for where the failures are: {str(e)[:200]}")
        if out["segments"]:
            s = out["segments"][0]
            out["lines"].append(f"{s['share_bad']:.0f}% of the failures are where {s['column']} = {s['value']}, which holds {s['share_all']:.0f}% of the rows "
                                f"({qr.fmt_pct(s['pct'])} correct there).")
        elif not any(x.startswith("Couldn't") for x in out["lines"]):
            out["lines"].append("The failures are spread evenly: no value of the table's grouping columns stands out.")
    wss = await svc.my_workspaces(user)
    mine = {w["project-id"] for w in wss}
    out["upstream"] = _upstream(names, mine, set(nbstore.folder_names(wss).values()))
    out["downstream"] = await _downstream(user, names, mine)
    last = db.q("select id from quality_results where check_id=? order by id desc limit 1", cid)
    if last:
        if len(_cache) >= KEPT:
            _cache.clear()
        _cache[(cid, user.sub)] = (last[0]["id"], rules, out)
    return out


def _when(cid: int) -> list[str]:
    rows = db.q("select at, ok, pct from quality_results where check_id=? order by id desc limit 200", cid)
    if not rows or rows[0]["ok"]:
        return []
    n = 0
    for r in rows:
        if r["ok"]:
            break
        n += 1
    first = rows[n - 1]
    when = time.strftime("%d %b %H:%M", time.localtime(first["at"]))
    if n == len(rows):
        return [f"It has failed in every run kept ({n}), since {when}."]
    before = rows[n]
    return [f"It fails since the run of {when} ({n} run{'s' if n != 1 else ''} in a row); the run before passed"
            + (f" with {qr.fmt_pct(before['pct'])}." if before["pct"] is not None else ".")]


async def segments(user, c: dict, types: dict[str, str]) -> list[dict]:
    """Values of grouping columns where the failures concentrate: [{column, value, share_bad, share_all, pct}] most telling first."""
    ref = svc._q(c["catalog"], c["schema_name"], c["table_name"])
    scope, test = qr.scope_and_test(c, types)
    skip = set(c["columns"])
    cands = [n for n, t in types.items() if SEGMENT_TYPES.match(t) and n not in skip][:CANDIDATES * 2]
    if not cands:
        return []
    cols, rows = await svc.run_sql(user, "SELECT " + ", ".join(f"approx_distinct({qr.col(n)})" for n in cands) + f" FROM {ref}", catalog=c["catalog"])
    picked = [n for n, d in zip(cands, rows[0]) if d is not None and 2 <= int(d) <= MAX_DISTINCT][:CANDIDATES]
    if not picked:
        return []
    sets = ", ".join(f"({qr.col(n)})" for n in picked)
    sel = ", ".join(f"CAST({qr.col(n)} AS varchar)" for n in picked)
    grp = ", ".join(f"grouping({qr.col(n)})" for n in picked)
    sql = (f"SELECT {sel}, {grp}, count_if({scope}), count_if(({scope}) AND NOT coalesce(({test}), false)) FROM {ref} "
           f"GROUP BY GROUPING SETS ({sets})")
    _, rows = await svc.run_sql(user, sql, catalog=c["catalog"], limit=len(picked) * (MAX_DISTINCT + 2))
    k = len(picked)
    per: dict[str, list[tuple]] = {}
    for r in rows:
        flags = r[k:2 * k]
        i = next((j for j, g in enumerate(flags) if int(g) == 0), None)
        if i is None:
            continue
        per.setdefault(picked[i], []).append((r[i], int(r[2 * k] or 0), int(r[2 * k + 1] or 0)))
    out = []
    for n, vals in per.items():
        total = sum(v[1] for v in vals)
        bad = sum(v[2] for v in vals)
        if not total or not bad:
            continue
        for value, scope_n, bad_n in vals:
            if not scope_n or not bad_n:
                continue
            share_bad, share_all = 100 * bad_n / bad, 100 * scope_n / total
            if share_bad >= 30 and share_bad - share_all >= 15:
                out.append({"column": n, "value": "(empty)" if value is None else value, "share_bad": share_bad, "share_all": share_all,
                            "pct": 100 * (scope_n - bad_n) / scope_n, "lift": share_bad - share_all})
    return sorted(out, key=lambda s: -s["lift"])[:5]


def _ago(at: float) -> str:
    h = (time.time() - at) / 3600
    return f"{h:.0f} h ago" if h < 48 else f"{h / 24:.0f} days ago"


def _seen(catalog: str, mine: set[str]) -> bool:
    return lakefiles.project_of(catalog) in mine


def _upstream(names: tuple[str, str, str], mine: set[str], folders: set[str]) -> list[str]:
    """What wrote the table. What's in a workspace the person isn't in has no name here (folders: their workspaces' in shared/)."""
    out = []
    for w in openlineage.into(*names)[:8]:
        if w["via_kind"] == "notebook" and w["via"].startswith("shared/") and w["via"].split("/")[1] not in folders:
            w = {**w, "via": "of a workspace you're not in"}
        elif w["via_kind"] == "pipeline":
            p = db.q("select project_id from pipelines where id=?", int(i)) if (i := w["via"].partition(":")[0]).isdigit() else []
            if p and p[0]["project_id"] not in mine:
                w = {**w, "via": "of a workspace you're not in"}
        if w["src_kind"] in ("table", "files") and not _seen(lh := re.split(r"[./]", w["src"])[0], mine):
            what = "a table" if w["src_kind"] == "table" else "files"
            where = "a workspace you're not in" if lakefiles.project_of(lh) else "a lakehouse that's gone"
            out.append(f"Written by {w['via_kind']} {w['via'][:60]} from {what} of {where}, last {_ago(w['last_seen'])}.")
            continue
        src = f" from {w['src']}" if w["src_kind"] == "table" else (f" from {w['src_kind']} {w['src'][:60]}" if w["src"] else "")
        line = f"Written by {w['via_kind']} {w['via'][:60]}{src}, last {_ago(w['last_seen'])}"
        if w["src_kind"] == "table" and w["src"].count(".") == 2:
            cat, sch, tab = w["src"].split(".")
            q = db.q("select id, failing, checked from quality_tables where catalog=? and schema_name=? and table_name=?", cat, sch, tab)
            if q:
                line += f"; {w['src']}'s checks {'fail' if q[0]['failing'] else 'pass'}"
        out.append(line + ".")
    return out


async def _downstream(user, names: tuple[str, str, str], mine: set[str]) -> list[str]:
    from . import products
    made = openlineage.out_of(*names)
    seen = [w for w in made if _seen(w["out_catalog"], mine)]
    out = list(dict.fromkeys(f"table {w['out_catalog']}.{w['out_schema']}.{w['out_table']}" for w in seen))[:10]
    if n := len({(w["out_catalog"], w["out_schema"], w["out_table"]) for w in made if w not in seen}):
        out.append(f"{n} table{'' if n == 1 else 's'} in workspaces you're not in")
    for p in products.all_products():
        if p["catalog"] == names[0] and any(t["schema"] == names[1] and t["table"] == names[2] for t in p["tables"]) \
                and (await products.powers(user, p))["see"]:
            out.append(f"data product {p['name']}")
    return out

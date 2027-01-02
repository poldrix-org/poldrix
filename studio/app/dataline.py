"""The line above a report, an app, a data agent and a scorecard: the day its data runs to, and the failing checks on the
tables it reads.

- The day comes from the freshness checks on a column (quality_results.upto): of several tables the one furthest behind, named.
  Without such a check it says nothing about dates.
- What fails is said for people who read the numbers: columns by their display name, how many rows, and who has it.
- Everybody can close a warning, for themselves and that report or app. It's back when it's about something else: another check,
  a new incident, one that passed and fails again, or a clearly worse one.
- A data product's view and a table shortcut are followed to the table behind them (behind): its checks count, whichever way it's read.
- Only of tables in a workspace the person is in, or shared with the workspace the item is in; and of a table behind a product one of
  their workspaces has, in the product's name, with nothing of the table the product doesn't publish. A table without checks is counted."""
import ast
import datetime as dt
import json
import re
import time

from . import datagov, db, lakefiles, overview, quality, qualityincidents, qualityrules as qr, semantic, sharing

NAME = re.compile(r'(?<![\w."])"?(\w+)"?\."?(\w+)"?\."?(\w+)"?(?![\w"]|\.\w)')
VERSIONED = re.compile(r"^(.+)__v(\d+)_(\d+)$")
MOST = 200
ITEM = re.compile(r"^(report|app|agent|scorecard):[\w-]{1,40}:\d+$")
SCHEMA = """
create table if not exists data_line_closed (sub text, item text, problems text, at real, primary key (sub, item));
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def _checked(ref: str) -> bool:
    return bool(db.q("select 1 from quality_tables where lower(catalog || '.' || schema_name || '.' || table_name)=?", ref))


def behind(ref: str) -> tuple[str, dict | None]:
    """(the table whose checks tell about this one, the product it's read through or None): itself when it has checks, else what a table
    shortcut or a data product's view shows. The product: {name, columns (what that version publishes), lakehouse (the view's)}."""
    from . import productsubs, products as pr
    via, seen = None, set()
    while ref not in seen and len(seen) < 8 and not _checked(ref):
        seen.add(ref)
        parts = ref.split(".")
        r = db.q("select source from shortcuts where kind='table' and lower(catalog)=? and lower(path)=?", parts[0], f"{parts[1]}.{parts[2]}")
        src = (json.loads(r[0]["source"] or "{}").get("table") or "").lower() if r else ""
        if src.count(".") == 2:
            ref = src
            continue
        m = VERSIONED.match(parts[2]) if parts[1].startswith("product_") else None
        p = next((p for p in pr.all_products() if pr.view_schema(p).lower() == parts[1]), None) if m else None
        if not p or (p["catalog"].lower() != parts[0] and not datagov._subscribes(p["id"], parts[0])):
            break
        try:
            v = productsubs.version_of(p, int(m[2]), int(m[3]))
        except Exception:                                 # noqa: BLE001 — (no such version)
            break
        t = next((t for t in v["tables"] if t["table"].lower() == m[1]), None)
        if not t:
            break
        cols = {str(c[0]).lower() for c in t.get("columns") or []}
        via = {"name": p["name"], "columns": cols if not via else cols & via["columns"], "lakehouse": via["lakehouse"] if via else parts[0]}
        ref = f"{p['catalog']}.{t['schema']}.{t['table']}".lower()
    return ref, via


def _published(c: dict, via: dict) -> dict:
    """A check as somebody who may not open the table hears of it: by the columns the product publishes, else only that a rule is broken."""
    ok = c["columns"] and all(str(x).lower() in via["columns"] for x in c["columns"])
    return {**c, "name": ""} if ok else {**c, "name": "", "columns": [], "kind": "rule", "params": {}}


def of(pid: str, tables, visible: set[str]) -> dict | None:
    """{"day", "behind" (the table that day is of, when others run further), "fail", "cant", "ran", "bad": [{name, url}], "more", "lines",
    "unchecked", "at", "plain" (what's wrong, for a reader), "with" (who has it), "short" (the day, for a badge), "problems" (what closing
    it closes)} of these tables (lakehouse.schema.table) for an item of workspace pid; None when there's nothing to say."""
    names = [n for n in dict.fromkeys(str(t).lower() for t in tables) if n.count(".") == 2][:MOST]
    if not names:
        return None
    shared = {r.lower() for r in sharing.refs_shared_with(pid)}
    read: dict[str, list[dict | None]] = {}                # {table with the checks: [the product it's read through, or None]}
    for n in names:
        t, via = behind(n)
        if via and lakefiles.project_of(via["lakehouse"]) not in visible and n not in shared:
            t, via = n, None                              # (a product none of their workspaces has: not told about)
        read.setdefault(t, []).append(via)
    names = list(read)
    rows = db.q(f"select * from quality_tables where lower(catalog || '.' || schema_name || '.' || table_name) in ({','.join('?' * len(names))})", *names)
    days, bad, found, ran, checked, at = {}, [], [], 0, 0, None
    plain, holders, problems, incidents = [], [], {}, {}
    for t in sorted(rows, key=lambda r: names.index(f"{r['catalog']}.{r['schema_name']}.{r['table_name']}".lower())):
        ref = f"{t['catalog']}.{t['schema_name']}.{t['table_name']}".lower()
        via, opens = next((x for x in read[ref] if x), None), t["project_id"] in visible or (ref in shared and None in read[ref])
        if not opens and not via:
            continue
        name = t["table_name"] if opens else via["name"]
        checks = [c for c in quality.with_results(t["id"], 1) if c["last"]]
        if not checks:
            continue
        checked, ran = checked + 1, ran + len(checks)
        at = min(at or t["checked"] or 0, t["checked"] or 0) or None
        upto = [c["last"]["upto"] for c in checks if c["last"].get("upto")]
        if upto:
            days[name] = min(min(upto), days.get(name, "9999"))
        wrong = [c for c in checks if not c["last"]["ok"]]
        if wrong:
            told = wrong if opens else [_published(c, via) for c in wrong]
            found += told
            i = incidents.setdefault(t["project_id"], qualityincidents.open_by_table(t["project_id"])).get(t["id"]) if t["project_id"] in visible or not opens else None
            labels = datagov.column_display(t["catalog"], t["schema_name"], t["table_name"])
            plain += [(via["name"] if via else name, in_words(c, c["last"], labels), bool(via)) for c in quality.worst_first(told)]
            problems |= {str(c["id"]): _problem(c, i) for c in wrong}
            if i:
                holders.append(_holder(i))
            bad.append({"name": name, "url": f"/w/{t['project_id']}/lh/{t['catalog']}?schema={t['schema_name']}&table={t['table_name']}#quality" if t["project_id"] in visible else ""})
    if not checked:
        return None
    first = min(days, key=days.get) if days else ""
    cant = sum(1 for c in found if c["broken"])
    return {"day": _said(days[first]) if first else "", "behind": first if len(set(days.values())) > 1 else "", "fail": len(found) - cant, "cant": cant, "ran": ran,
            "plain": _together(plain), "with": " ".join(dict.fromkeys(holders)), "short": _said(days[first], True) if first else "", "problems": problems,
            "bad": bad[:3], "more": max(0, len(bad) - 3), "lines": overview.findings(found, 2), "unchecked": len(names) - checked, "at": at}


def _said(day: str, short: bool = False) -> str:
    d = dt.date.fromisoformat(day)
    return f"{d.day} {d:%b}" + ("" if short and d.year == dt.date.today().year else f" {d.year}")


# ── what's wrong, for somebody who reads the numbers ──────────────────────
def in_words(c: dict, last: dict, labels: dict[str, dict]) -> str:
    """A failing check as a sentence without codes: "Gross margin looks wrong in 635 of 270,552 rows"."""
    kind = c["kind"]
    called = [(labels.get(x) or {}).get("label") or x.replace("_", " ") for x in c["columns"]]
    what = " and ".join([", ".join(called[:-1]), called[-1]] if len(called) > 1 else called)
    what = what[:1].upper() + what[1:]
    if last.get("broken"):
        return f"Whether {what[:1].lower() + what[1:] if what else 'it'} is right can't be told: a check on it can't run"
    n, m = last.get("in_scope"), last.get("passed")
    some = f"{int(n) - int(m):,} of {int(n):,}" if n is not None and m is not None and n > m else ""
    if c.get("name"):
        return f"“{c['name']}” doesn't hold" + (f" for {some}" if some else "")
    if kind == "fresh":
        if last.get("value") is None:
            return "There's no data in it yet"
        old, most = qr.age(max(0.0, (last["at"] - last["value"]) / 3600)), qr.span(c["params"]["hours"])
        return f"{'The newest data is ' + old + ' old' if c['columns'] else 'Nothing new came in for ' + old}; it should be at most {most if most[0].isdigit() else 'a ' + most}"
    if kind == "volume":
        return "The number of rows isn't what it should be"
    if kind == "drift":
        return f"{what} has values that are new, or much rarer than they were"
    if kind in ("reconcile", "aggregate"):
        return "The numbers don't match those they are compared with"
    rows = f" in {some} rows" if some else ""
    if what and kind in ("not_null", "unique", "reference", "range", "pattern", "in_list"):
        return what + {"not_null": " is missing", "unique": f" {'are' if len(called) > 1 else 'is'} there more than once", "reference": " refers to something unknown"}.get(kind, " looks wrong") + rows
    return "A rule the data should keep to is broken" + (f" for {some}" if some else "")


def _together(plain: list[tuple[str, str, bool]], most: int = 2) -> list[str]:
    """The first sentences, with the table's name when they are about several (a product's always), and how many more there are."""
    several = len({t for t, *_ in plain}) > 1
    out = list(dict.fromkeys((f"{x} of {t}" if x.endswith(" rows") else f"{x} ({t})") if product else f"{x} ({t})" if several else x for t, x, product in plain))
    return out[:most] + ([f"{len(out) - most} more check{'' if len(out) == most + 1 else 's'} found something"] if len(out) > most else [])


def _holder(i: dict) -> str:
    """Who has an incident."""
    if i["state"] == "accepted":
        return f"It's known, and accepted until {_said(i['accepted_until'], True)}."
    who = i["owner_name"] or ""
    return f"{who[:1].upper() + who[1:]} {'is on it' if i['owner_sub'] else 'have it'}." if who else "Nobody is on it yet."


# ── closing it ────────────────────────────────────────────────────────────
def _problem(c: dict, i: dict | None) -> dict:
    """What is remembered of a failing check when somebody closes the warning, to know when it's another problem."""
    last = c["last"]
    ok = db.q("select max(id) as id from quality_results where check_id=? and ok=1", c["id"])[0]["id"]
    late = c["kind"] == "fresh" and last.get("value") is not None
    return {"passed": ok or 0, "incident": f"{i['id']}.{i['reopened'] or 0}" if i else "", "broken": bool(last.get("broken")),
            "bad": round((last["at"] - last["value"]) / 3600, 1) if late else round(100 - last["pct"], 3) if last.get("pct") is not None and c["kind"] not in ("fresh", "volume") else None}


def _again(now: dict, then: dict | None) -> bool:
    """Is this another problem than the one that was closed (or a clearly worse one)?"""
    if not isinstance(then, dict) or now["passed"] > (then.get("passed") or 0) or now["broken"] != then.get("broken"):
        return True
    if now["incident"] and now["incident"] != then.get("incident"):
        return True
    was = then.get("bad")
    return now["bad"] is not None and isinstance(was, (int, float)) and now["bad"] > was * 1.5 and now["bad"] - was >= 0.1


def for_person(line: dict | None, sub: str, item: str) -> dict | None:
    """The line of an item ("report:<workspace>:<id>") as this person has it: "closed" when they closed what it says now."""
    if line and line["problems"]:
        r = db.q("select problems from data_line_closed where sub=? and item=?", sub, item)
        then = json.loads(r[0]["problems"]) if r else None
        line |= {"item": item, "closed": then is not None and not any(_again(p, then.get(k)) for k, p in line["problems"].items())}
    return line


def close(sub: str, item: str, problems: str):
    """Close exactly what was shown (its "problems"), so that one that turned up meanwhile stays."""
    try:
        got = json.loads(problems)
    except ValueError:
        got = None
    if isinstance(got, dict) and got and len(problems) < 50_000 and ITEM.match(item):
        db.x("insert or replace into data_line_closed (sub, item, problems, at) values (?,?,?,?)", sub, item, json.dumps(got), time.time())


def reopen(sub: str, item: str):
    db.x("delete from data_line_closed where sub=? and item=?", sub, item)


def of_models(pid: str, ids) -> list[str]:
    """The tables these semantic models of a workspace read."""
    return [t["table"] for m in semantic.list_for(pid, shared=True) if m["id"] in set(ids) for t in m["definition"].get("tables") or [] if t.get("table")]


def in_code(code: str) -> list[str]:
    """The tables an app's code names in its texts (its SQL): lakehouse.schema.table."""
    try:
        texts = [n.value for n in ast.walk(ast.parse(code or "")) if isinstance(n, ast.Constant) and isinstance(n.value, str)]
    except (SyntaxError, ValueError):
        return []
    return sorted({".".join(m.groups()) for s in texts for m in NAME.finditer(s)})

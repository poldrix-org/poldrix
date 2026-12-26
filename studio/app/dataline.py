"""The line above a report, an app, a data agent and a scorecard: the day its data runs to, and the failing checks on the
tables it reads.

- The day comes from the freshness checks on a column (quality_results.upto): of several tables the one furthest behind, named.
  Without such a check it says nothing about dates.
- Only of tables in a workspace the person is in, or shared with the workspace the item is in. A table without checks is counted."""
import ast
import datetime as dt
import re

from . import db, overview, quality, semantic, sharing

NAME = re.compile(r'(?<![\w."])"?(\w+)"?\."?(\w+)"?\."?(\w+)"?(?![\w"]|\.\w)')
MOST = 200


def of(pid: str, tables, visible: set[str]) -> dict | None:
    """{"day", "behind" (the table that day is of, when others run further), "fail", "cant", "ran", "bad": [{name, url}], "more", "lines",
    "unchecked", "at"} of these tables (lakehouse.schema.table) for an item of workspace pid; None when there's nothing to say."""
    names = [n for n in dict.fromkeys(str(t).lower() for t in tables) if n.count(".") == 2][:MOST]
    if not names:
        return None
    shared = {r.lower() for r in sharing.refs_shared_with(pid)}
    rows = db.q(f"select * from quality_tables where lower(catalog || '.' || schema_name || '.' || table_name) in ({','.join('?' * len(names))})", *names)
    days, bad, found, ran, checked, at = {}, [], [], 0, 0, None
    for t in sorted(rows, key=lambda r: names.index(f"{r['catalog']}.{r['schema_name']}.{r['table_name']}".lower())):
        if t["project_id"] not in visible and f"{t['catalog']}.{t['schema_name']}.{t['table_name']}".lower() not in shared:
            continue
        checks = [c for c in quality.with_results(t["id"], 1) if c["last"]]
        if not checks:
            continue
        checked, ran = checked + 1, ran + len(checks)
        at = min(at or t["checked"] or 0, t["checked"] or 0) or None
        upto = [c["last"]["upto"] for c in checks if c["last"].get("upto")]
        if upto:
            days[t["table_name"]] = min(upto)
        wrong = [c for c in checks if not c["last"]["ok"]]
        if wrong:
            found += wrong
            bad.append({"name": t["table_name"], "url": f"/w/{t['project_id']}/lh/{t['catalog']}?schema={t['schema_name']}&table={t['table_name']}#quality" if t["project_id"] in visible else ""})
    if not checked:
        return None
    first = min(days, key=days.get) if days else ""
    cant = sum(1 for c in found if c["broken"])
    return {"day": _said(days[first]) if first else "", "behind": first if len(set(days.values())) > 1 else "", "fail": len(found) - cant, "cant": cant, "ran": ran,
            "bad": bad[:3], "more": max(0, len(bad) - 3), "lines": overview.findings(found, 2), "unchecked": len(names) - checked, "at": at}


def _said(day: str) -> str:
    d = dt.date.fromisoformat(day)
    return f"{d.day} {d:%b %Y}"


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

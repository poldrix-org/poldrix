"""A landing carries the rules of what it copies (docs/sharing.md, "A landing carries its source's rules").

A Copy step that lands a database table in a lakehouse, where another lakehouse already holds a copy of the same source
(the same server and database, the same query) with row or column rules, gets those rules on its target too. They're stored
when the pipeline is saved and checked again each time it's launched, so they hold before its first row is written (a stored
rule needs no table: the permission service applies it by name, and a rule not worked out yet closes the table to viewers).

Only what can mean the same here is carried: masks and filters, and the groups and "everyone" they name; people named one by
one belong to the other workspace (a column's exception for them is left out, so they see the mask like everyone else). A row
rule left with nobody after that is dropped, and if every row rule of the source went that way the copy closes its rows to
viewers ("false") rather than opening them all. A target that has rules of its own keeps them: nothing is overwritten."""
import json
import logging
import re
import time

from . import background, db

log = logging.getLogger(__name__)
CLOSED = {"people": ["*"], "filter": "false"}


def _server(pid: str, name: str) -> tuple | None:
    from . import connections
    try:
        c = connections.get_usable(pid, name)
    except Exception:                                   # noqa: BLE001 — gone or not usable: nothing to match
        return None
    return (str(c.get("kind") or "").lower(), str(c.get("host") or "").lower(), str(c.get("port") or ""), str(c.get("database") or "").lower())


def _query(sql: str) -> str:
    """A source query as compared: case, quoting and spacing don't matter."""
    return " ".join(re.sub(r'[\[\]"`]', "", sql or "").lower().split()).rstrip(";")


def _target(s: dict) -> tuple | None:
    lh, t = str(s.get("lakehouse") or "").strip().lower(), str(s.get("target") or "").strip().lower()
    if not lh or not t or "/" in t:                     # (Files/...: not a table)
        return None
    parts = t.split(".")
    return (lh,) + (("dbo", parts[0]) if len(parts) == 1 else tuple(parts[-2:]))


def _copies(pid: str, steps: list[dict]) -> list[tuple]:
    """[(source key, target)] of the Copy steps that land a database query in a table."""
    from . import pipelines as pl
    out = []
    for s in pl.all_steps(steps):
        if s.get("kind") != "copy" or not s.get("connection") or not s.get("sql"):
            continue
        server, target = _server(pid, s["connection"]), _target(s)
        if server and target:
            out.append(((server, _query(s["sql"])), target))
    return out


def _governed() -> dict:
    """{source key: [(target, its table_security row)]} over every pipeline that has rules on what it lands."""
    rules = {(r["catalog"], r["schema_name"], r["table_name"]): r for r in db.q("select * from table_security")}
    if not rules:
        return {}
    out: dict = {}
    for p in db.q("select project_id, steps from pipelines"):
        try:
            steps = json.loads(p["steps"] or "[]")
        except ValueError:
            continue
        for key, target in _copies(p["project_id"], steps):
            if target in rules:
                out.setdefault(key, []).append((target, rules[target]))
    return out


def _portable(who) -> list:
    return [w for w in who or [] if w == "*" or str(w).startswith("group:")]


def carried(definition: dict) -> dict:
    """A source's rules as they can hold on another workspace's copy."""
    rows = [{"people": _portable(r.get("people")), "filter": r.get("filter") or ""} for r in definition.get("rows") or []]
    kept = [r for r in rows if r["people"]]
    if definition.get("rows") and not kept:
        kept = [dict(CLOSED)]
    cols = [{"column": c["column"], "mask": c.get("mask") or "null", "except": _portable(c.get("except"))} for c in definition.get("columns") or []]
    return {"rows": kept, "columns": cols}


def carry(pid: str, steps: list[dict], by: str = "") -> list[str]:
    """Put the rules of governed copies of the same sources on this pipeline's targets that have none; what was carried."""
    try:
        mine = [(k, t) for k, t in _copies(pid, steps)]
        if not mine:
            return []
        have = {(r["catalog"], r["schema_name"], r["table_name"]) for r in db.q("select catalog, schema_name, table_name from table_security")}
        mine = [(k, t) for k, t in mine if t not in have]
        if not mine:
            return []
        governed = _governed()
    except Exception as e:                              # noqa: BLE001 — never keeps a pipeline from being saved or run
        log.warning("landing rules for %s: %s", pid, e)
        return []
    from . import lakefiles
    done = []
    for key, target in mine:
        source = next(((t, r) for t, r in governed.get(key, []) if t != target), None)
        if not source or lakefiles.project_of(target[0]) != pid or target in have:
            continue
        (st, r) = source
        d = carried(json.loads(r["definition"]))
        if not (d["rows"] or d["columns"]):
            continue
        db.x("insert or ignore into table_security (project_id, catalog, schema_name, table_name, definition, types, resolved, changed_by, changed) "
             "values (?,?,?,?,?,?,'',?,?)", pid, *target, json.dumps(d), r["types"], by or "landing rules", time.time())
        have.add(target)
        src, dst = ".".join(st), ".".join(target)
        done.append(f"{dst}: the rules of {src} (a copy of the same source)")
        from . import audit
        audit.record(by or "studio", "", "studio", "Carried a copy's rules to a landing", pid=pid, target=dst,
                     detail={"from": src, "rows": len(d["rows"]), "columns": [c["column"] for c in d["columns"]]})
    if done:
        from . import services as svc
        svc.write_opa_data()                            # (closed to viewers until worked out, right below)
        _resolve_soon(pid)
    return done


def _resolve_soon(pid: str):
    from . import tablesecurity
    try:
        background.start(tablesecurity.refresh([pid]))
    except RuntimeError:                                # no loop (a script): the next refresh works them out
        pass

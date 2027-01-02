"""Variable libraries (Fabric: variable library): named values that pipelines ({{ library.<library>.<name> }})
and notebooks (notebookutils.variableLibrary) read, with a value set per stage (test, prod, …). A
workspace says which of a library's sets is active; a variable a set doesn't give has its default.
Definitions move with the workspace's items (deployment, Git); which set is active stays. Not for
secrets: whoever may read the workspace sees the values (a secret connection keeps keys)."""
import json
import re
import time

from . import db
from .services import ApiError

NAME = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
TYPES = ("string", "integer", "number", "boolean")
MAX_VARS, MAX_SETS, MAX_VALUE = 200, 10, 4000
SCHEMA = """
create table if not exists variable_libraries (id integer primary key autoincrement, project_id text, name text, definition text,
  active text default '', updated_by text, updated_at real);
create unique index if not exists ux_variable_libraries on variable_libraries(project_id, name);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def typed(kind: str, v, what: str):
    """A value as its type ("" / None for a set: not given)."""
    if kind == "string":
        v = "" if v is None else str(v)
        if len(v) > MAX_VALUE:
            raise ApiError(f"{what}: {MAX_VALUE:,} characters at most.")
        return v
    s = str(v).strip().lower()
    try:
        if kind == "integer":
            return int(s)
        if kind == "number":
            n = float(s)
            if n != n or n in (float("inf"), float("-inf")):
                raise ValueError
            return n
        if s in ("true", "false", "1", "0", "yes", "no"):
            return s in ("true", "1", "yes")
    except ValueError:
        pass
    raise ApiError(f"{what}: {str(v)[:40]!r} isn't {'an integer' if kind == 'integer' else 'a number' if kind == 'number' else 'true or false'}.")


def clean(definition) -> dict:
    """{"sets": ["test", …], "variables": [{"name", "type", "value", "note", "values": {set: value}}]}, checked."""
    d = definition if isinstance(definition, dict) else {}
    sets = []
    for s in d.get("sets") or []:
        s = str(s).strip().lower()
        if not NAME.match(s) or s == "default":
            raise ApiError(f"Value set {s[:40]!r}: lowercase letters, digits and _ (not 'default').")
        if s not in sets:
            sets.append(s)
        if len(sets) > MAX_SETS:                           # (at once: looking through a long list for each name takes its length squared)
            raise ApiError(f"At most {MAX_SETS} value sets.")
    out, seen = [], set()
    for v in d.get("variables") or []:
        n, kind = str(v.get("name") or "").strip().lower(), v.get("type") or "string"
        if not NAME.match(n):
            raise ApiError(f"Variable {n[:40]!r}: lowercase letters, digits and _, starting with a letter.")
        if hasattr(dict, n):                  # (templates would get the method instead)
            raise ApiError(f"{n} can't be a variable's name.")
        if n in seen:
            raise ApiError(f"There are two variables called {n}.")
        if kind not in TYPES:
            raise ApiError(f"{n}: a type of {', '.join(TYPES)}.")
        seen.add(n)
        given = {k: x for k, x in (v.get("values") or {}).items() if k in sets and x is not None and (str(x) != "" or kind == "string" and v.get("keep_empty"))}
        out.append({"name": n, "type": kind, "value": typed(kind, v.get("value"), n), "note": str(v.get("note") or "")[:300],
                    "values": {k: typed(kind, x, f"{n} ({k})") for k, x in given.items()}})
    if len(out) > MAX_VARS:
        raise ApiError(f"At most {MAX_VARS} variables in a library.")
    return {"sets": sets, "variables": out}


def _row(r: dict) -> dict:
    return {**r, **json.loads(r["definition"])}


def list_for(pid: str) -> list[dict]:
    return [_row(r) for r in db.q("select * from variable_libraries where project_id=? order by name", pid)]


def get(pid: str, lid: int) -> dict:
    r = db.q("select * from variable_libraries where project_id=? and id=?", pid, lid)
    if not r:
        raise ApiError("Variable library not found.")
    return _row(r[0])


def save(pid: str, lid: int | None, name: str, definition, active: str, user) -> int:
    name = (name or "").strip().lower()
    if not NAME.match(name):
        raise ApiError("Library name: lowercase letters, digits and _, starting with a letter (it's part of {{ library.<name>.… }}).")
    d, active = clean(definition), (active or "").strip()
    if active and active not in d["sets"]:
        raise ApiError(f"There's no value set called {active}.")
    if [x for x in list_for(pid) if x["name"] == name and x["id"] != lid]:
        raise ApiError(f"There's a library called {name} already.")
    vals = (name, json.dumps(d), active, user.username, time.time())
    if lid:
        from . import audit
        audit.renamed(get(pid, lid)["name"], name)
        db.x("update variable_libraries set name=?, definition=?, active=?, updated_by=?, updated_at=? where project_id=? and id=?", *vals, pid, lid)
        return lid
    return db.x("insert into variable_libraries (name, definition, active, updated_by, updated_at, project_id) values (?,?,?,?,?,?)", *vals, pid)


def resolved(pid: str) -> dict[str, dict]:
    """{library: {variable: its value in the active set}} of a workspace."""
    return {x["name"]: {v["name"]: v["values"].get(x["active"], v["value"]) for v in x["variables"]} for x in list_for(pid)}

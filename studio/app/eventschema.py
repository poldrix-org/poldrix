"""An eventstream's event schemas (Fabric: schema registry / multiple-schema inference): what the latest events look like,
inferred from their JSON, kept as versions per eventstream, and turned into the columns of an eventhouse table.

* Fields are the top-level keys of JSON objects; their RisingWave types: boolean, bigint, double precision (a number that
  once had a fraction), timestamptz / timestamp / date (ISO texts), varchar, jsonb (objects, lists, and a field whose
  kind differs between events). Keys that can't be a column name (after lowercasing: letters, digits, _) are listed
  apart; RisingWave matches JSON keys to columns without regard to case.
* Several shapes in one stream: by a discriminator field (given, or found: a text field in (nearly) every event with a few
  values that each go with one set of fields, e.g. "type": "click" | "order"), else by the set of fields (a set that is
  part of a bigger one counts with it: optional fields).
* A version is kept when the schema differs from the last (fields, types, shapes); with what changed. MAX_VERSIONS each.
"""
import json
import re
import time

from . import db

IDENT = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
TS_TZ = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d{1,9})?)?(Z|[+-]\d{2}(:?\d{2})?)$")
TS = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d{1,9})?)?$")
DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
DISCRIMINATORS = ("type", "event_type", "eventtype", "event", "kind", "action", "op", "operation", "event_name", "name", "category", "topic")
MAX_VERSIONS, MAX_EVENTS = 20, 500

SCHEMA = """
create table if not exists event_schemas (project_id text, stream text, version integer, schema text, changes text, at real, by text,
  primary key (project_id, stream, version));
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def kind_of(v) -> str:
    """A JSON value's RisingWave type ("" for null)."""
    if v is None:
        return ""
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, int):
        return "bigint"
    if isinstance(v, float):
        return "double precision"
    if isinstance(v, (dict, list)):
        return "jsonb"
    s = str(v)
    return "timestamptz" if TS_TZ.match(s) else "timestamp" if TS.match(s) else "date" if DATE.match(s) else "varchar"


def merge(a: str, b: str) -> str:
    """The type that holds both."""
    if not a or a == b:
        return b
    if not b:
        return a
    if {a, b} == {"bigint", "double precision"}:
        return "double precision"
    if {a, b} <= {"timestamptz", "timestamp", "date"}:
        return "timestamptz" if "timestamptz" in (a, b) else "timestamp"
    if {a, b} <= {"timestamptz", "timestamp", "date", "varchar"}:
        return "varchar"
    return "jsonb"


def _fields(events: list[dict]) -> list[dict]:
    """[{name, column, type, required, share, example}] of a group of events, in first-seen order."""
    seen: dict[str, dict] = {}
    for e in events:
        for k, v in e.items():
            f = seen.setdefault(k, {"name": k, "type": "", "n": 0, "example": None})
            f["n"] += 1
            f["type"] = merge(f["type"], kind_of(v))
            if f["example"] is None and v is not None:
                f["example"] = v if not isinstance(v, (dict, list)) else json.dumps(v)[:80]
    out = []
    for f in seen.values():
        col = f["name"].lower()
        out.append({"name": f["name"], "column": col if IDENT.match(col) else None, "type": f["type"] or "varchar",
                    "required": f["n"] == len(events), "share": round(f["n"] / len(events), 3),
                    "example": f["example"] if not isinstance(f["example"], str) else f["example"][:80]})
    return out


def columns_text(fields: list[dict]) -> str:
    """ingest_eventstream's columns: "id bigint, item varchar"."""
    return ", ".join(f"{f['column']} {f['type']}" for f in fields if f["column"])


def _by_keys(events: list[dict]) -> list[list[dict]]:
    """Groups by the set of fields; a set within a bigger one joins the biggest such."""
    sets: dict[frozenset, list[dict]] = {}
    for e in events:
        sets.setdefault(frozenset(e), []).append(e)
    big = sorted(sets, key=lambda k: (-len(k), -len(sets[k])))
    roots: list[frozenset] = []
    home: dict[frozenset, frozenset] = {}
    for k in big:
        r = next((x for x in roots if k <= x), None)
        if r is None:
            roots.append(k)
            r = k
        home[k] = r
    groups: dict[frozenset, list[dict]] = {r: [] for r in roots}
    for k, evs in sets.items():
        groups[home[k]].extend(evs)
    return sorted(groups.values(), key=len, reverse=True)


def _discriminator(events: list[dict], shapes: list[list[dict]]) -> str:
    """A text field in (nearly) every event, with few values, each of which goes with one shape; "" when none."""
    if len(shapes) < 2:
        return ""
    where = {id(e): i for i, g in enumerate(shapes) for e in g}
    best, best_score = "", 0.0
    keys = {k for e in events for k, v in e.items() if isinstance(v, str)}
    for k in sorted(keys, key=lambda k: (k.lower() not in DISCRIMINATORS, k)):
        have = [e for e in events if isinstance(e.get(k), str)]
        values = {e[k] for e in have}
        if len(have) < 0.95 * len(events) or not 2 <= len(values) <= 20 or len(values) > len(have) / 2:
            continue
        pure = 0
        for v in values:
            homes = [where[id(e)] for e in have if e[k] == v]
            pure += max(homes.count(h) for h in set(homes))
        score = pure / len(have) + (0.05 if k.lower() in DISCRIMINATORS else 0)
        if pure / len(have) >= 0.9 and score > best_score:
            best, best_score = k, score
    return best


def _slug(v) -> str:
    return re.sub(r"[^a-z0-9_]+", "_", str(v).lower()).strip("_")[:40] or "other"


def infer(messages: list[str], discriminator: str = "", stream: str = "") -> dict:
    """The schema of these messages: {"events", "not_json", "discriminator", "shapes": [{"name", "when", "count", "fields",
    "columns"}], "fields" (all shapes together), "columns", "unnamed" (keys that can't be columns), "suggest"}."""
    events, not_json = [], 0
    for m in messages[:MAX_EVENTS]:
        try:
            e = json.loads(m)
        except (ValueError, TypeError):
            not_json += 1
            continue
        if isinstance(e, dict):
            events.append(e)
        else:
            not_json += 1
    out = {"events": len(events), "not_json": not_json, "discriminator": None, "shapes": [], "fields": [], "columns": "", "unnamed": []}
    if not events:
        return out
    if discriminator and not any(discriminator in e for e in events):
        from .services import ApiError
        raise ApiError(f"No event has a field {discriminator!r}.")
    disc = discriminator or _discriminator(events, _by_keys(events))
    if disc:
        groups: dict[str, list[dict]] = {}
        for e in events:
            groups.setdefault(str(e.get(disc)) if e.get(disc) is not None else "", []).append(e)
        named = sorted(groups.items(), key=lambda kv: -len(kv[1]))
        shapes = [{"name": _slug(v) if v else "without_" + _slug(disc), "when": {disc: v} if v else None, "events": g} for v, g in named]
    else:
        shapes = [{"name": f"shape_{i}", "when": None, "events": g} for i, g in enumerate(_by_keys(events), start=1)]
    for s in shapes:
        evs = s.pop("events")
        s["count"], s["fields"] = len(evs), _fields(evs)
    if not disc and len(shapes) > 1:                      # (what tells them apart: the fields only some have)
        common = set.intersection(*({f["name"] for f in s["fields"]} for s in shapes))
        for s in shapes:
            s["has"] = [f["name"] for f in s["fields"] if f["name"] not in common][:8]
    allf = _fields(events)
    for s in shapes:
        s["columns"] = columns_text(s["fields"])
    out.update(discriminator=disc or None, shapes=shapes, fields=allf, columns=columns_text(allf),
               unnamed=[f["name"] for f in allf if not f["column"]])
    out["suggest"] = suggest(out, stream)
    return out


def suggest(schema: dict, stream: str = "") -> list[str]:
    """What to do with it: the ingest_eventstream call, and a view per shape (by the discriminator)."""
    table = re.sub(r"[^a-z0-9_]+", "_", (stream or "events").lower()).strip("_") or "events"
    if not table[0].isalpha():
        table = "e_" + table
    out = [f"ingest_eventstream(eventstream={stream or '<eventstream>'!r}, table={table!r}, columns={schema['columns']!r})"] if schema["columns"] else []
    d = schema.get("discriminator")
    if d and IDENT.match(d.lower()) and len(schema["shapes"]) > 1:
        for s in schema["shapes"]:
            if not s["when"]:
                continue
            cols = ", ".join(f'"{f["column"]}"' for f in s["fields"] if f["column"])
            v = str(s["when"][d]).replace("'", "''")
            out.append(f"CREATE MATERIALIZED VIEW {table}_{s['name']} AS SELECT {cols} FROM {table} WHERE \"{d.lower()}\" = '{v}'")
    return out


# ── versions ──────────────────────────────────────────────────────────────
def _shape_key(schema: dict) -> dict:
    return {"columns": schema["columns"], "discriminator": schema.get("discriminator"),
            "shapes": sorted((s["name"], s["columns"]) for s in schema["shapes"])}


def changes(old: dict | None, new: dict) -> list[str]:
    """What changed between two versions, in words."""
    if not old:
        return ["first version"]
    of = {f["name"]: f for f in old["fields"]}
    nf = {f["name"]: f for f in new["fields"]}
    out = [f"new field {k} ({nf[k]['type']})" for k in nf if k not in of]
    out += [f"field {k} no longer seen" for k in of if k not in nf]
    out += [f"{k}: {of[k]['type']} → {nf[k]['type']}" for k in nf if k in of and of[k]["type"] != nf[k]["type"]]
    os_, ns = {s["name"] for s in old["shapes"]}, {s["name"] for s in new["shapes"]}
    out += [f"new shape {s}" for s in sorted(ns - os_)] + [f"shape {s} no longer seen" for s in sorted(os_ - ns)]
    if old.get("discriminator") != new.get("discriminator"):
        out.append(f"told apart by {new.get('discriminator') or 'their fields'} (was {old.get('discriminator') or 'their fields'})")
    return out or ["optional fields or examples only"]


def without_examples(x):
    """A schema (or its versions) without the example values: each one is a field of a real event, for those who may read
    the stream's events themselves (contributors and up), not viewers and readers."""
    if isinstance(x, dict):
        return {k: without_examples(v) for k, v in x.items() if k != "example"}
    if isinstance(x, list):
        return [without_examples(v) for v in x]
    return x


def versions(pid: str, stream: str) -> list[dict]:
    """Newest first: [{"version", "at", "by", "changes", "schema"}]."""
    return [{"version": r["version"], "at": r["at"], "by": r["by"], "changes": json.loads(r["changes"] or "[]"), "schema": json.loads(r["schema"])}
            for r in db.q("select * from event_schemas where project_id=? and stream=? order by version desc", pid, stream)]


def latest(pid: str, stream: str) -> dict | None:
    v = versions(pid, stream)
    return v[0] if v else None


def keep(pid: str, stream: str, schema: dict, by: str) -> dict:
    """Keep it as a new version when it differs from the last one; {"version", "new": bool, "changes"}."""
    last = latest(pid, stream)
    if last and _shape_key(last["schema"]) == _shape_key(schema):
        return {"version": last["version"], "new": False, "changes": []}
    ch = changes(last and last["schema"], schema)
    v = (last["version"] if last else 0) + 1
    db.x("insert into event_schemas values (?,?,?,?,?,?,?)", pid, stream, v, json.dumps(schema, default=str), json.dumps(ch), time.time(), by)
    db.x("delete from event_schemas where project_id=? and stream=? and version<=?", pid, stream, v - MAX_VERSIONS)
    return {"version": v, "new": True, "changes": ch}


def forget(pid: str, stream: str | None = None):
    if stream:
        db.x("delete from event_schemas where project_id=? and stream=?", pid, stream)
    else:
        db.x("delete from event_schemas where project_id=?", pid)

"""Endorsement and tags (Fabric: promoted / certified, tags) on items and tables.

Contributors promote and tag; only workspace admins (and the domain's owners and stewards, datagov.py) certify, or
change something certified. A certification can say why, and until when (after that it shows as run out). A mark
belongs to a ref: an item's ("notebook:x.ipynb", "pipeline:12", "lakehouse:sales", …) or a table's
("table:sales.dbo.orders"); it follows renames and goes with deletes (folders.renamed / forget)."""
import json
import re
import time

from . import db, lakefiles
from .services import ApiError, Forbidden

STATES = {"": "", "promoted": "Promoted", "certified": "Certified"}
KINDS = ("notebook", "query", "pipeline", "report", "lakehouse", "eventstream", "experiment", "model", "connection", "environment", "shortcut", "table", "agent", "library", "semantic", "function", "scorecard", "streamrule", "product")
TAG = re.compile(r"^[a-z0-9][a-z0-9 _.-]{0,29}$")

SCHEMA = """
create table if not exists item_marks (project_id text, ref text, state text, tags text, who text, at real, reason text, until text, primary key (project_id, ref));
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        have = {r[1] for r in c.execute("pragma table_info(item_marks)")}
        for col in ("reason", "until"):                  # (added with certification's reason and end)
            if col not in have:
                c.execute(f"alter table item_marks add column {col} text")
    from . import datagov                       # (governance information goes with marks: renamed, deleted, binned together)
    datagov.init()


def tags(text) -> list[str]:
    parts = text if isinstance(text, list) else str(text or "").split(",")
    out = list(dict.fromkeys(" ".join(str(x).lower().split()) for x in parts if str(x).strip()))
    bad = [x for x in out if not TAG.match(x)]
    if bad:
        raise ApiError(f"Tag {bad[0][:40]!r}: letters, digits, spaces, _ . - (30 at most).")
    if len(out) > 10:
        raise ApiError("At most 10 tags.")
    return out


def _row(r) -> dict:
    out = {"state": r["state"] or "", "tags": json.loads(r["tags"] or "[]"), "who": r["who"], "at": r["at"],
           "reason": r.get("reason") or "", "until": r.get("until") or ""}
    out["expired"] = bool(out["state"] == "certified" and out["until"] and out["until"] < time.strftime("%Y-%m-%d"))
    return out


def get(pid: str, ref: str) -> dict:
    r = db.q("select * from item_marks where project_id=? and ref=?", pid, ref)
    return _row(r[0]) if r else {"state": "", "tags": [], "who": "", "at": None, "reason": "", "until": "", "expired": False}


def all_for(pid: str) -> dict[str, dict]:
    return {r["ref"]: _row(r) for r in db.q("select * from item_marks where project_id=?", pid)}


def check_ref(pid: str, ref: str):
    kind, _, rest = ref.partition(":")
    if kind not in KINDS or not rest or len(ref) > 400:
        raise ApiError("That can't be marked.")
    if kind == "product":
        if not rest.isdigit() or not db.q("select 1 from products where id=? and project_id=?", int(rest), pid):
            raise ApiError("No such data product in this workspace.")
    if kind == "table":
        parts = rest.split(".")
        if len(parts) != 3 or lakefiles.project_of(parts[0]) != pid:
            raise ApiError("No such table in this workspace.")


DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def save(pid: str, ref: str, state: str, tag_text, who: str, admin: bool, reason: str | None = None, until: str | None = None,
         product_ok: bool = False) -> dict:
    """reason and until (YYYY-MM-DD) of a certification; None keeps what's there. A data product's endorsement changes only
    through products.certify (product_ok): its domain's owners and stewards certify, its owner promotes, and a product that
    loses its certification stops being public; here (an item's marks) only its tags."""
    check_ref(pid, ref)
    if state not in STATES:
        raise ApiError("Promoted, certified or neither.")
    t, old = tags(tag_text), get(pid, ref)
    reason = old["reason"] if reason is None else " ".join(str(reason).split())[:300]
    until = old["until"] if until is None else str(until).strip()
    if until and not DATE.match(until):
        raise ApiError("Certified until: a date (YYYY-MM-DD), or nothing.")
    if state != "certified":
        reason, until = "", ""
    elif until and until < time.strftime("%Y-%m-%d") and until != old["until"]:
        raise ApiError("Certified until a date that has passed already.")
    changed = state != old["state"] or t != old["tags"] or (state == "certified" and (reason, until) != (old["reason"], old["until"]))
    if ref.startswith("product:") and not product_ok and (state != old["state"] or (state == "certified" and (reason, until) != (old["reason"], old["until"]))):
        raise Forbidden("A data product's endorsement is its domain's: certify_product (or the product page's Certification).")
    if "certified" in (state, old["state"]) and not admin and changed:
        raise Forbidden("Only workspace admins certify (and the domain's owners and stewards), or change something certified.")
    if not state and not t:
        db.x("delete from item_marks where project_id=? and ref=?", pid, ref)
    else:
        db.x("insert or replace into item_marks (project_id, ref, state, tags, who, at, reason, until) values (?,?,?,?,?,?,?,?)",
             pid, ref, state, json.dumps(t), who, time.time(), reason, until)
    return get(pid, ref)


def endorsed(m: dict | None) -> bool:
    """Certified (and not run out) or promoted: anything else that others rely on shows as Uncertified."""
    return bool(m and (m.get("state") == "promoted" or (m.get("state") == "certified" and not m.get("expired"))))


def relied_on(pid: str) -> set[str]:
    """The workspace's tables others rely on: shared with another workspace, or in a published data product (table refs)."""
    out = {f"table:{r['catalog']}.{r['schema_name']}.{r['table_name']}"
           for r in db.q("select catalog, schema_name, table_name from table_shares where project_id=?", pid)}
    for r in db.q("select p.catalog, v.tables from products p join product_versions v on v.product_id=p.id where p.project_id=?", pid):
        out |= {f"table:{r['catalog']}.{t['schema']}.{t['table']}" for t in json.loads(r["tables"] or "[]")}
    return out


def renamed(pid: str, old: str, new: str):
    db.x("update or replace item_marks set ref=? where project_id=? and ref=?", new, pid, old)


def forget(pid: str, ref: str):
    db.x("delete from item_marks where project_id=? and ref=?", pid, ref)
    if ref.startswith("lakehouse:"):
        db.x("delete from item_marks where project_id=? and substr(ref, 1, ?) = ?", pid, len(ref) - 10 + 7, f"table:{ref[10:]}.")


def forget_workspace(pid: str):
    db.x("delete from item_marks where project_id=?", pid)

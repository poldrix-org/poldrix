"""Copies of another team's data, flagged (docs/governance.md, "Copies flagged").

A table written (by a pipeline, notebook, dataflow, copy or SQL: openlineage.py's lineage_writes, src_kind "table") from
another domain's data is a copy: the source's row and column rules, its quality checks and its freshness don't follow
it. Another domain's data is a source whose domain (datagov.table_domain: the table's own, else its workspace's)
differs from the written table's:

- a table of another workspace (shared with the writer's, or read through a product's views: the engines report the
  tables underneath a view),
- a table shortcut to one (followed to its source),
- a data product's subscription view (product_<slug>: the product's domain).

Within one domain (or when the source's domain isn't known) a copy is flagged only when it lost rules its source has
(docs/best-practices.md): the source has row rules and the copy none, or a column the source masks is in the copy
without a mask. That one counts in a workspace too (silver to gold), and for the people exempt from rules (contributors,
admins, the workspace identity: builders see full data, so what they write must carry the masks). Each flag is a governance to-do item
("copied") for the written table's domain people, its owner and steward, and its workspace's admins, until it's
dismissed with a reason (copy_flags: who, why, when), e.g. an aggregate above every rule's grain.
"""
import time

from . import db
from .services import ApiError

SCHEMA = """
create table if not exists copy_flags (catalog text, schema_name text, table_name text, source text, dismissed_by text, reason text,
  at real, primary key (catalog, schema_name, table_name, source));
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def source_of(ref: str) -> dict | None:
    """Whose data a source ("lakehouse.schema.table") is: {"pid", "domain" (or None), "what"}; None: not a lakehouse's."""
    from . import datagov, lakefiles, products as pr
    parts = str(ref or "").split(".")
    if len(parts) != 3:
        return None
    c, s, t = parts
    pid = lakefiles.project_of(c)
    if not pid:
        return None
    if s.lower().startswith("product_"):                              # (a subscription view: the product's data)
        try:
            p = pr.get(s[len("product_"):])
        except ApiError:
            p = None
        if p and pr.view_schema(p) == s:
            return {"pid": p["project_id"], "domain": datagov.domain_of(p["project_id"]), "what": f"the data product {p['name']} ({ref})", "short": p["name"]}
    if src := datagov.shortcut_source(c, s, t):
        return {"pid": src[0], "domain": datagov.table_domain(src[0], datagov.table_ref(*src[1])),
                "what": f"{ref}, a shortcut to {'.'.join(src[1])}", "short": ".".join(src[1]), "table": tuple(src[1])}
    return {"pid": pid, "domain": datagov.table_domain(pid, datagov.table_ref(c, s, t)), "what": ref, "short": ref, "table": (c, s, t)}


def _rules(pid: str, table: tuple) -> tuple[bool, set[str]]:
    """(has row rules, masked columns) of a table (tablesecurity)."""
    from . import tablesecurity
    x = tablesecurity.get(pid, *table)
    d = (x or {}).get("definition") or {}
    return bool(d.get("rows")), {str(c.get("column") or "").lower() for c in d.get("columns") or [] if c.get("mask")}


def lost(src_pid: str, src_table: tuple, pid: str, table: tuple, cache: dict | None = None) -> dict:
    """What a copy lost of its source's rules: {"rows": bool, "masks": [columns]} ({} when nothing): the source's row rules
    when the copy has none; the source's masked columns the copy has (by name) unmasked."""
    from . import datagov
    cache = cache if cache is not None else {}
    for k, (p_, t) in (("s", (src_pid, src_table)), ("o", (pid, table))):
        if (p_, t) not in cache:
            cache[(p_, t)] = _rules(p_, t)
    (s_rows, s_masks), (o_rows, o_masks) = cache[(src_pid, src_table)], cache[(pid, table)]
    out: dict = {}
    if s_rows and not o_rows:
        out["rows"] = True
    if s_masks:
        cols = {c[0].lower() for c in datagov.known_columns(*table)}
        if gone := sorted(c for c in s_masks if c in cols and c not in o_masks):
            out["masks"] = gone
    return out


def found(pids=None) -> list[dict]:
    """Every table written from another domain's data (of these workspaces' lakehouses; None: all), one per table and
    source: [{"pid", "catalog", "schema", "table", "source", "what", "domain", "source_domain", "via", "dismissed"}]."""
    import sqlite3
    from . import datagov, lakefiles
    want = set(pids) if pids is not None else None
    sql = "select out_catalog, out_schema, out_table, src, via_kind, via from lineage_writes where src_kind='table' and out_schema != ''"
    args: list = []
    if want is not None:                                              # (only these workspaces' lakehouses' writes)
        args = [r["catalog"] for p_ in want for r in db.q("select catalog from lakehouses where project_id=?", p_)]
        if not args:
            return []
        sql += f" and out_catalog in ({','.join('?' * len(args))})"
    try:
        dismissed = {(r["catalog"], r["schema_name"], r["table_name"], r["source"]): r for r in db.q("select * from copy_flags")}
        writes = db.q(sql, *args)
    except sqlite3.OperationalError:                                  # (lineage not set up: nothing was written)
        return []
    seen: dict[tuple, dict] = {}
    src_cache: dict[str, dict | None] = {}
    rules_cache: dict = {}
    for r in writes:
        pid = lakefiles.project_of(r["out_catalog"])
        if not pid or (want is not None and pid not in want):
            continue
        key = (r["out_catalog"], r["out_schema"], r["out_table"], r["src"])
        if key in seen:
            seen[key]["via"].append(f"{r['via_kind']} {r['via']}")
            continue
        if r["src"] not in src_cache:
            src_cache[r["src"]] = source_of(r["src"])
        src = src_cache[r["src"]]
        out_t = (r["out_catalog"], r["out_schema"], r["out_table"])
        if not src or src.get("table") == out_t:
            continue                                                  # (not a lakehouse's; or a table writing itself)
        mine = datagov.table_domain(pid, datagov.table_ref(*out_t))
        across = bool(src["domain"]) and not (mine and mine["id"] == src["domain"]["id"])
        gone = lost(src["pid"], src["table"], pid, out_t, rules_cache) if src.get("table") else {}
        if not across and not gone:
            continue                                                  # (within one domain, rules kept: free)
        d = dismissed.get(key)
        seen[key] = {"pid": pid, "catalog": r["out_catalog"], "schema": r["out_schema"], "table": r["out_table"], "source": r["src"],
                     "what": src["what"], "short": src.get("short") or src["what"], "domain": mine["name"] if mine else None,
                     "source_domain": src["domain"]["name"] if src["domain"] else None, "across": across, "lost": gone,
                     "via": [f"{r['via_kind']} {r['via']}"],
                     "dismissed": {"by": d["dismissed_by"], "reason": d["reason"], "at": d["at"]} if d else None}
    return list(seen.values())


def open_for(pid: str) -> dict[str, list[dict]]:
    """{"lakehouse.schema.table": [flags not dismissed]} of a workspace."""
    out: dict[str, list[dict]] = {}
    for f in found([pid]):
        if not f["dismissed"]:
            out.setdefault(f"{f['catalog']}.{f['schema']}.{f['table']}", []).append(f)
    return out


def pids_with_open() -> set[str]:
    return {f["pid"] for f in found() if not f["dismissed"]}


def of_table(catalog: str, schema: str, table: str) -> list[dict]:
    """A table's copy flags, dismissed ones too (its governance page)."""
    from . import lakefiles
    pid = lakefiles.project_of(catalog)
    return [f for f in found([pid] if pid else []) if (f["catalog"], f["schema"], f["table"]) == (catalog, schema, table)]


def _lost_text(gone: dict) -> str:
    parts = (["its row rules"] if gone.get("rows") else []) + ([f"the mask on {', '.join(gone['masks'])}"] if gone.get("masks") else [])
    return " and ".join(parts)


def brief(f: dict) -> str:
    """The same for a list's line: of what, and the rules it lost."""
    gone = _lost_text(f.get("lost") or {})
    return f"copy of {f.get('short') or f['what']}" + (f" without {gone}" if gone else "")


def text(f: dict) -> str:
    gone = _lost_text(f.get("lost") or {})
    if f.get("across", True):
        return (f"copied from {f['what']}, {f['source_domain']}'s data: its rules and freshness don't follow a copy; use a view"
                + (f" (lost: {gone})" if gone else ""))
    return (f"written from {f['what']} without {gone}: its viewers see what the source's can't; add the same rules "
            "(save_table_security), or use a view")


def may_dismiss(p: dict, info: dict, sub: str) -> bool:
    """The written table's workspace admins, its owner or steward, its domain's owners and stewards (datagov.powers' p)."""
    return p["admin"] or bool(p["domain_roles"]) or p.get("platform_admin", False) or sub in (info.get("owner_sub"), info.get("steward_sub"))


def dismiss(user, catalog: str, schema: str, table: str, source: str, reason: str) -> dict:
    reason = " ".join(str(reason or "").split())[:1000]
    if not reason:
        raise ApiError("Say why the copy is fine (e.g. an aggregate above every rule's grain): it's kept with the dismissal.")
    if not any(f["source"] == source for f in of_table(catalog, schema, table)):
        raise ApiError(f"{catalog}.{schema}.{table} isn't flagged as copied from {source}.")
    who = getattr(user, "name", "") or user.username
    db.x("insert or replace into copy_flags values (?,?,?,?,?,?,?)", catalog, schema, table, source, who, reason, time.time())
    return {"source": source, "dismissed_by": who, "reason": reason}


def undismiss(catalog: str, schema: str, table: str, source: str):
    db.x("delete from copy_flags where catalog=? and schema_name=? and table_name=? and source=?", catalog, schema, table, source)

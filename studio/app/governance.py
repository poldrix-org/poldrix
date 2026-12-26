"""A table's Lineage on Studio's table page, and the governance catalog (OpenMetadata) as an optional copy: Studio keeps
descriptions, owners and terms itself (datagov.py, written into tables as comments, which the catalog's sync reads).

OpenMetadata doesn't accept people's tokens (their audience is Lakekeeper/Trino), so Studio reads
and writes it with the metadata sync's service client, *after* its own check that the person may
see (or change) the table. Lineage merges what Studio knows itself (lake view dependencies,
shortcuts) with OpenMetadata's edges.
"""
import json
import re
import urllib.parse
import os
import time

import httpx

from . import config, db, shortcuts
from .services import ApiError

OM = os.environ.get("OPENMETADATA_URL", "http://openmetadata-server:8585/api/v1")
_token = {"value": "", "exp": 0.0}


async def _om_token() -> str | None:
    secret = os.environ.get("OPENMETADATA_SYNC_SECRET")
    if not secret:
        return None
    if _token["exp"] - time.time() > 60:
        return _token["value"]
    async with httpx.AsyncClient(timeout=15) as h:
        r = await h.post(f"{config.REALM}/token", data={"grant_type": "client_credentials",
                                                         "client_id": "openmetadata-sync", "client_secret": secret,
                                                         "scope": "openid"})
    if r.status_code != 200:
        return None
    j = r.json()
    _token.update(value=j["access_token"], exp=time.time() + j.get("expires_in", 300))
    return _token["value"]


_IDENT = re.compile(r"^[A-Za-z0-9_$-]{1,128}$")


def fqn(catalog, schema, table) -> str:
    """The catalog's name for a table. Each part must be a plain identifier: the name goes into a
    URL path, and "x/../lakehouses.<other>.s.t" would otherwise reach another workspace's table."""
    for part in (catalog, schema, table):
        if not _IDENT.match(str(part or "")):
            raise ApiError("Not a table name.")
    return f"lakehouses.{catalog}.{schema}.{table}"


def _path_name(name: str) -> str:
    return urllib.parse.quote(name, safe=".")


async def _om(method, path, **kw):
    tok = await _om_token()
    if not tok:
        return None
    async with httpx.AsyncClient(timeout=20) as h:
        r = await h.request(method, f"{OM}{path}", headers={"Authorization": f"Bearer {tok}", **kw.pop("headers", {})}, **kw)
    if r.status_code == 404:
        return None
    if r.status_code >= 400:
        raise ApiError(f"Governance catalog: {r.status_code} {r.text[:160]}")
    return r.json() if r.content else {}


def _ago(t) -> str:
    d = time.time() - (t or 0)
    return "just now" if d < 90 else f"{int(d // 60)} min ago" if d < 3600 else \
        f"{int(d // 3600)} h ago" if d < 86400 else f"{int(d // 86400)} days ago"


async def lineage(catalog, schema, table) -> dict:
    """{"upstream": [...], "downstream": [...]}, each {"name": "lh.schema.table", "via"}; a write
    Studio heard of (openlineage.py) also has "kind" (table / files / external), "via_kind" and
    "via_ref" (the notebook path or pipeline id), for links."""
    me = (catalog, schema, table)
    up, down = {}, {}
    for v in db.q("select catalog, schema_name, name, deps from lake_views"):
        deps = [tuple(d) for d in json.loads(v["deps"] or "[]")]
        key = (v["catalog"], v["schema_name"], v["name"])
        if key == me:
            for d in deps:
                up[".".join(d)] = {"via": "lake view query"}
        elif me in deps:
            down[".".join(key)] = {"via": "lake view"}
    from . import openlineage
    for w in openlineage.into(catalog, schema, table):
        name = w["src"] if w["src_kind"] != "files" else w["src"].replace("/Files", " · Files", 1)
        up.setdefault(name, {"via": f"{via_label(w['via_kind'], w['via'])}, {_ago(w['last_seen'])}",
                             "kind": w["src_kind"], "via_kind": w["via_kind"], "via_ref": w["via"]})
    for w in openlineage.out_of(catalog, schema, table):
        if w["out_schema"]:
            down.setdefault(f"{w['out_catalog']}.{w['out_schema']}.{w['out_table']}",
                            {"via": f"{via_label(w['via_kind'], w['via'])}, {_ago(w['last_seen'])}",
                             "kind": "table", "via_kind": w["via_kind"], "via_ref": w["via"]})
    sc = shortcuts.get(catalog, "table", f"{schema}.{table}")
    if sc:
        up[sc["source"]["table"]] = {"via": "shortcut to"}
    for r in db.q("select catalog, path, source from shortcuts where kind='table'"):
        if json.loads(r["source"]).get("table") == ".".join(me):
            down[f"{r['catalog']}.{r['path']}"] = {"via": "shortcut"}
    try:
        g = await _om("GET", f"/lineage/table/name/{_path_name(fqn(*me))}", params={"upstreamDepth": 1, "downstreamDepth": 1})
    except (ApiError, httpx.HTTPError):
        g = None
    reports = {}
    if g:
        nodes = {n["id"]: n for n in g.get("nodes") or []}
        name = lambda i: (nodes.get(i) or {}).get("fullyQualifiedName", "")
        for e in g.get("upstreamEdges") or []:
            n = name(e.get("fromEntity"))
            if n.startswith("lakehouses."):
                up.setdefault(n.removeprefix("lakehouses."), {"via": "lineage"})
        for e in g.get("downstreamEdges") or []:
            node = nodes.get(e.get("toEntity")) or {}
            n = node.get("fullyQualifiedName", "")
            if n.startswith("lakehouses."):
                down.setdefault(n.removeprefix("lakehouses."), {"via": "lineage"})
            elif n.startswith("reports.") and node.get("type") == "dashboard" and n.split(".")[1].isdigit():
                reports[int(n.split(".")[1])] = node.get("displayName") or n
    return {"upstream": [{"name": k, **v} for k, v in sorted(up.items())],
            "downstream": [{"name": k, **v} for k, v in sorted(down.items())]
                          + [{"name": t, "via": "report", "dash_id": d} for d, t in sorted(reports.items(), key=lambda x: x[1].lower())]}


async def products_of(user, catalog: str, schema: str, table: str) -> list[dict]:
    """The published data products that serve a table (as it is, or through a view of theirs), by name: [{id, name, workspaces}].
    workspaces: how many subscribe to a version that has it; None for who doesn't see a product's subscribers on its page."""
    from . import productlife, products, productsubs, productviews
    out, me = [], (schema.lower(), table.lower())
    for p in products.all_products():
        if p["catalog"] != catalog:
            continue
        has = set()
        for v in productlife.lines(p["id"]):
            if v["state"] == "retired":
                continue
            named = {(t["schema"].lower(), t["table"].lower()) for t in v["tables"]}
            if me not in named:
                try:
                    r = productviews.reach(p, v["tables"])
                    named |= {(a.lower(), b.lower()) for a, b in r["tables"] + r["views"] + r["shortcuts"] + r["products"]}
                except ApiError:                             # (a view that doesn't read as SQL: its named tables count)
                    pass
            if me in named:
                has.add((v["major"], v["minor"]))
        if not has:
            continue
        sees = (await products.powers(user, p))["see_draft"] or await productsubs.decides(user, p)
        n = len({s["to_pid"] for s in productsubs.of_product(p["id"], ("active",)) if (s["major"], s["minor"]) in has})
        out.append({"id": p["id"], "name": p["name"], "workspaces": n if sees else None})
    return out


def reaches(downstream: list[dict], products: list[dict]) -> str:
    """How far a change to a table reaches, from its Used by: "3 tables, 1 report and 1 data product that 8 workspaces read"."""
    n = lambda k, one: f"{k:,} {one}{'' if k == 1 else 's'}"                          # noqa: E731
    reports = sum(bool(d.get("dash_id")) for d in downstream)
    parts = [n(k, w) for k, w in ((len(downstream) - reports, "table"), (reports, "report"), (len(products), "data product")) if k]
    if not parts:
        return ""
    subs = sum(p["workspaces"] or 0 for p in products)
    return (", ".join(parts[:-1]) + " and " if len(parts) > 1 else "") + parts[-1] + (
        f" that {n(subs, 'workspace')} read{'s' if subs == 1 else ''}" if subs and len(products) == 1 else f" with {n(subs, 'subscription')}" if subs else "")


# ── Studio's own lineage into the catalog: lake views and shortcuts (the catalog can't see them) ──
LV_MARK = "poldrix: lake view reads this table"
SC_MARK = "poldrix: shortcut to this table"
OL_MARK = "poldrix: written from this table"     # + " by <notebook / pipeline / SQL>" (openlineage.py)
_pushed: set[str] = set()                         # tables we wrote edges into (to clean up later)
_poke = None


def poke():
    """Push soon (a lake view or shortcut changed)."""
    if _poke is not None:
        _poke.set()


def _fqn_or_none(*parts) -> str | None:
    """fqn of "lh", "s", "t" (or one "lh.s.t"), None for anything that isn't a plain table name."""
    if len(parts) == 1:
        parts = tuple(str(parts[0]).split("."))
    try:
        return fqn(*parts) if len(parts) == 3 else None
    except ApiError:
        return None


def wanted_edges() -> dict[str, dict[str, str]]:
    """target table fqn -> {source fqn: mark}. Names that aren't plain identifiers are skipped."""
    want: dict[str, dict[str, str]] = {}
    for v in db.q("select catalog, schema_name, name, deps from lake_views"):
        to = _fqn_or_none(v["catalog"], v["schema_name"], v["name"])
        for d in json.loads(v["deps"] or "[]"):
            src = _fqn_or_none(*d) if len(d) == 3 else None
            if to and src and src != to:
                want.setdefault(to, {})[src] = LV_MARK
    for r in db.q("select catalog, path, source from shortcuts where kind='table'"):
        src = _fqn_or_none((json.loads(r["source"]) or {}).get("table", ""))
        to = _fqn_or_none(f"{r['catalog']}.{r['path']}")
        if src and to:
            want.setdefault(to, {})[src] = SC_MARK
    vias: dict[tuple, set] = {}
    for r in db.q("select out_catalog, out_schema, out_table, src, via_kind, via from lineage_writes "
                  "where src_kind='table' and out_schema != ''"):
        to, src = _fqn_or_none(r["out_catalog"], r["out_schema"], r["out_table"]), _fqn_or_none(r["src"])
        if not (to and src):
            continue
        key = (to, src)
        vias.setdefault(key, set()).add(via_label(r["via_kind"], r["via"]))
    for (to, src), labels in vias.items():
        if to != src and src not in want.get(to, {}):
            want.setdefault(to, {})[src] = f"{OL_MARK} by " + ", ".join(sorted(labels))[:400]
    return want


def via_label(kind: str, via: str) -> str:
    """"notebook Load sales", "pipeline Nightly (notebook Load sales)", "SQL (Studio)"."""
    if kind == "notebook":
        return "notebook " + via.rsplit("/", 1)[-1].removesuffix(".ipynb")
    if kind == "pipeline":
        pid, _, nb = via.partition(":")
        p = db.q("select name from pipelines where id=?", int(pid)) if pid.isdigit() else []
        name = p[0]["name"] if p else f"#{pid}"
        return f"pipeline {name}" + (f" (notebook {nb.removesuffix('.ipynb')})" if nb else "")
    if kind == "studio":
        return via
    return f"SQL ({via})"


async def push_lineage() -> dict:
    """Write the wanted edges (tables the catalog knows; new ones follow once it has synced them)
    and remove our edges that no longer hold. Edges anyone else drew are left alone."""
    want = wanted_edges()
    ids: dict[str, str | None] = {}

    async def tid(f):
        if f not in ids:
            t = await _om("GET", f"/tables/name/{_path_name(f)}")
            ids[f] = t["id"] if t else None
        return ids[f]
    added = removed = 0
    for to, srcs in want.items():
        to_id = await tid(to)
        if not to_id:
            continue
        for src, mark in srcs.items():
            src_id = await tid(src)
            if src_id:
                await _om("PUT", "/lineage", json={"edge": {
                    "fromEntity": {"id": src_id, "type": "table"}, "toEntity": {"id": to_id, "type": "table"},
                    "lineageDetails": {"description": mark, "source": "ViewLineage"}}})
                added += 1
    for to in set(want) | _pushed:
        to_id = await tid(to)
        if not to_id:
            continue
        g = await _om("GET", f"/lineage/table/{to_id}", params={"upstreamDepth": 1, "downstreamDepth": 0}) or {}
        nodes = {n["id"]: n.get("fullyQualifiedName", "") for n in g.get("nodes") or []}
        for e in g.get("upstreamEdges") or []:
            desc = (e.get("lineageDetails") or {}).get("description") or ""
            if not desc.startswith((LV_MARK, SC_MARK, OL_MARK)):
                continue
            if want.get(to, {}).get(nodes.get(e["fromEntity"])) == desc:
                continue
            await _om("DELETE", f"/lineage/table/{e['fromEntity']}/table/{to_id}")
            removed += 1
    _pushed.clear()
    _pushed.update(want)
    return {"edges": added, "removed": removed}


async def lineage_loop(every: int = 600):
    """In the background: push on start, every `every` seconds, and soon after poke()."""
    import asyncio
    global _poke
    _poke = asyncio.Event()
    while True:
        try:
            r = await push_lineage()
            if r["edges"] or r["removed"]:
                print(f"studio: lineage → governance catalog: {r}", flush=True)
        except Exception as e:                       # the catalog down: next round
            print(f"studio: lineage push failed: {e!r}", flush=True)
        try:
            await asyncio.wait_for(_poke.wait(), every)
            await asyncio.sleep(5)                   # (a burst of changes: one push)
        except asyncio.TimeoutError:
            pass
        _poke.clear()

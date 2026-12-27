"""Which pipeline fills a table, how its last run went and when it runs next: for the table's page, its lineage and alerts.

What is known, in this order: a Copy or Mirror step that names the table; a Refresh step, for a lake view; a notebook or SQL
step that wrote it (openlineage). A pipeline that only runs inside another one (Run pipeline) shows as the one that starts
it. Only pipelines of the lakehouse's own workspace: who sees the table there may see them."""

from . import db, lakefiles


def _starter(p: dict, by_id: dict, up: dict) -> dict:
    """The pipeline that starts this one, when it has no start of its own."""
    from . import pipelines as pl
    seen = {p["id"]}
    while not pl.schedules_of(p) and not (p.get("settings") or {}).get("triggers"):
        nxt = next((i for i in up.get(p["id"], []) if i not in seen), None)
        if nxt is None:
            break
        seen.add(nxt)
        p = by_id[nxt]
    return p


def of_lakehouse(catalog: str) -> dict[tuple[str, str], dict]:
    """{(schema, table): pipeline} for every table of a lakehouse whose pipeline is known. One pass, for lists."""
    from . import pipelines as pl
    pid = lakefiles.project_of(catalog)
    if not pid:
        return {}
    ps = pl.list_for(pid)
    by_id, up = {p["id"]: p for p in ps}, {}
    for p in ps:
        for i in pl.calls(p["steps"]):
            up.setdefault(i, []).append(p["id"])
    views = [(r["schema_name"], r["name"]) for r in db.q("select schema_name, name from lake_views where catalog=?", catalog)]
    out, refresh, books = {}, {}, {}
    for p in ps:
        for s in pl.all_steps(p["steps"]):
            for cat, sch, tab in pl.loaded_tables(s):
                if cat == catalog:
                    out.setdefault((sch, tab), p)
            if s.get("kind") == "refresh" and s.get("lakehouse") == catalog:
                t = tuple((s.get("target") or "").split(".", 1))
                for v in [t] if len(t) == 2 else views:
                    refresh.setdefault(v, p)
            if s.get("kind") == "notebook" and s.get("notebook"):
                books.setdefault(s["notebook"].rsplit("/", 1)[-1], p)
    for k, p in refresh.items():
        out.setdefault(k, p)
    for w in db.q("select out_schema, out_table, via_kind, via from lineage_writes where out_catalog=? and out_schema<>'' "
                  "order by last_seen desc", catalog):
        k, via = (w["out_schema"], w["out_table"]), w["via"] or ""
        i = via.split(":", 1)[0]
        p = by_id.get(int(i)) if w["via_kind"] == "pipeline" and i.isdigit() else \
            books.get(via.rsplit("/", 1)[-1]) if w["via_kind"] == "notebook" else None
        if p:
            out.setdefault(k, p)
    return {k: _starter(p, by_id, up) for k, p in out.items()}


def state(p: dict) -> dict:
    """{id, name, run, status, at, next}: its last run (None when it never ran) and when it starts next (None: no schedule on)."""
    from . import pipelines as pl
    from . import schedules
    r = db.q("select id, status, coalesce(ended, started, created) as at from runs where pipeline_id=? order by created desc limit 1", p["id"])
    nxt = [t for e in pl.schedules_of(p) for t in schedules.next_of(e)]
    return {"id": p["id"], "name": p["name"], "pid": p["project_id"], "run": r[0]["id"] if r else None,
            "status": r[0]["status"] if r else None, "at": r[0]["at"] if r else None, "next": min(nxt) if nxt else None}


def of(catalog: str, schema: str, table: str) -> dict | None:
    """The pipeline that fills one table, with its state; None when it isn't known."""
    m = of_lakehouse(catalog)
    p = m.get((schema, table)) or m.get((schema, "*"))
    return state(p) if p else None

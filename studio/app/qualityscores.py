"""Data quality scores beyond one table: a workspace's, a domain's, a data product's (docs/data-quality.md).

A table's score is its checks' last % correct, weighted (quality.score). Above tables, each table counts once: the score is
the average of its tables' scores, and so is each dimension's (the tables that have checks of that dimension). Next to it:
how many tables have every check passing, and how many checks pass of all. Rows of different checks are never pooled.

The trend is the same score at the end of each of the last days, from the checks' history."""
import time

from . import datagov, db, quality, qualityrules as qr

DAYS = 30


def _tables(where: str = "", *args) -> list[dict]:
    rows = db.q("select * from quality_tables" + (f" where {where}" if where else ""), *args)
    out = []
    for r in rows:
        cs = quality.with_results(r["id"], 1)
        out.append({**r, "name": f"{r['catalog']}.{r['schema_name']}.{r['table_name']}", "score": quality.score(cs), "state": quality.state(cs),
                    "checks_list": cs})
    return out


def rollup(tables: list[dict]) -> dict:
    scored = [t for t in tables if t["score"]["score"] is not None]
    dims: dict[str, list[float]] = {}
    for t in scored:
        for d, v in t["score"]["dimensions"].items():
            dims.setdefault(d, []).append(v)
    return {"tables": len(tables), "scored": len(scored),
            "tables_passing": sum(1 for t in tables if t["score"]["ran"] and t["score"]["passing"] == t["score"]["ran"]),
            "checks": sum(t["score"]["checks"] for t in tables), "passing": sum(t["score"]["passing"] for t in tables),
            "broken": sum(t["score"]["broken"] for t in tables),
            "score": round(sum(t["score"]["score"] for t in scored) / len(scored), 2) if scored else None,
            "dimensions": {d: round(sum(v) / len(v), 2) for d, v in sorted(dims.items(), key=lambda x: list(qr.DIMENSIONS).index(x[0]))},
            "worst": [{"name": t["name"], "project_id": t["project_id"], "catalog": t["catalog"], "schema": t["schema_name"], "table": t["table_name"],
                       "score": t["score"]["score"], "passing": t["score"]["passing"], "checks": t["score"]["checks"], "broken": t["score"]["broken"], "state": t["state"]}
                      for t in sorted(scored, key=lambda t: t["score"]["score"])[:10]],
            "trend": trend([t["id"] for t in tables])}


def trend(tids: list[int], days: int = DAYS, now: float | None = None) -> list[dict]:
    """[{day, score}]: the score at the end of each of the last days (days without any result yet are left out)."""
    if not tids:
        return []
    now = now or time.time()
    start = now - days * 86400
    marks = ",".join("?" * len(tids))
    checks = {r["id"]: r for r in db.q(f"select id, table_id, weight from quality_checks where table_id in ({marks})", *tids)}
    if not checks:
        return []
    rows = db.q(f"select check_id, at, pct from quality_results where table_id in ({marks}) and pct is not null and at >= ? order by at",
                *tids, start - 90 * 86400)
    last: dict[int, float] = {}
    out, i = [], 0
    for d in range(days, -1, -1):
        end = now - d * 86400
        while i < len(rows) and rows[i]["at"] <= end:
            if rows[i]["check_id"] in checks:
                last[rows[i]["check_id"]] = rows[i]["pct"]
            i += 1
        per_table: dict[int, list] = {}
        for cid, pct in last.items():
            per_table.setdefault(checks[cid]["table_id"], []).append((pct, checks[cid]["weight"] or 2))
        if per_table:
            scores = [sum(p * w for p, w in v) / sum(w for _, w in v) for v in per_table.values()]
            out.append({"day": time.strftime("%Y-%m-%d", time.localtime(end)), "score": round(sum(scores) / len(scores), 2)})
    return out


def workspace(pid: str) -> dict:
    return rollup(_tables("project_id=?", pid))


def domain(did) -> dict:
    """The tables in a domain: those of its workspaces, unless given to another domain, and those given to it."""
    did = int(did)
    out = []
    for pid in datagov.domain_pids(did):
        for t in _tables("project_id=?", pid):
            d = datagov.table_domain(pid, datagov.table_ref(t["catalog"], t["schema_name"], t["table_name"]))
            if d and d["id"] == did:
                out.append(t)
    return rollup(out)


def product(p: dict) -> dict:
    """A data product's tables (a shortcut: its source's checks)."""
    out = []
    for t in p["tables"]:
        cat, sch, tab = p["catalog"], t["schema"], t["table"]
        if src := datagov.shortcut_source(cat, sch, tab):
            cat, sch, tab = src[1]
        out += _tables("catalog=? and schema_name=? and table_name=?", cat, sch, tab)
    return rollup(out)


def domains() -> list[dict]:
    """Every domain with its score, for the governance overview."""
    return [{"id": d["id"], "name": d["name"], **{k: v for k, v in domain(d["id"]).items() if k != "worst"}} for d in datagov.domains()]


def confidence_summary(pids: str | list[str], tables: list[str] | None = None) -> dict:
    """Pre-meeting Freshness, Reconciliation & Picklist Drift confidence badge (CORE-04) for Superset reports, Excel OData feeds
    and Morning Confidence Digests: of the tables with checks in these workspaces, or of `tables` (lakehouse.schema.table,
    whichever workspace they're in). It says "ready" only when each of `tables` has been checked."""
    from . import qualityincidents
    if tables is None:
        pids = [pids] if isinstance(pids, str) else list(pids)
        scoped = [t for pid in pids for t in _tables("project_id=?", pid)]
    else:
        scoped = [t for name in dict.fromkeys(tables) if name.count(".") == 2
                  for t in _tables("catalog=? and schema_name=? and table_name=?", *name.split("."))]
    scoped = [t for t in scoped if t["checks_list"]]
    of = len(set(tables)) if tables is not None else len(scoped)
    checked = sum(1 for t in scoped if t["score"]["ran"])
    if not scoped:
        return {"status": "unmonitored", "label": "No quality checks configured", "score": None,
                "tables": 0, "tables_passing": 0, "tables_checked": 0, "tables_total": of, "freshness_ok": None, "reconciliation_ok": None,
                "drift_alerts": [], "open_incidents": 0, "checked_at": None}
    roll = rollup(scoped)
    fresh_res, recon_res, drift_alerts = [], [], []
    checked_at = None
    for t in scoped:
        if t.get("checked") and (checked_at is None or t["checked"] > checked_at):
            checked_at = t["checked"]
        for c in t["checks_list"]:
            last = c.get("last")
            if not last:
                continue
            if c["kind"] == "fresh" and last.get("ok") is not None:
                fresh_res.append(bool(last["ok"]))
            elif c["kind"] in ("reconcile", "aggregate") and last.get("ok") is not None:
                recon_res.append(bool(last["ok"]))
            elif c["kind"] == "drift" and last.get("ok") is not None and not last.get("ok"):
                drift_alerts.append({"table": t["name"], "column": (c["columns"] or [""])[0], "text": last.get("text") or ""})
    open_tables = {x for pid in {t["project_id"] for t in scoped} for x in qualityincidents.failing_tables_open(pid)}
    open_here = sum(1 for t in scoped if t["name"] in open_tables)
    freshness_ok = all(fresh_res) if fresh_res else None
    reconciliation_ok = all(recon_res) if recon_res else None
    has_fail = open_here > 0 or any(t["state"] in ("failing", "broken") for t in scoped) or freshness_ok is False or reconciliation_ok is False or bool(drift_alerts)
    has_warn = any(t["state"] == "warning" for t in scoped)
    if has_fail:
        status, label = "broken", "Data issue — check before presenting"
    elif has_warn:
        status, label = "caution", "Review warnings"
    elif checked < of:
        status, label = "caution", f"{checked} of {of} tables checked"
    else:
        status, label = "ready", "Ready for meeting"
    return {
        "status": status, "label": label, "score": roll["score"],
        "tables": roll["tables"], "tables_passing": roll["tables_passing"], "tables_checked": checked, "tables_total": of,
        "freshness_ok": freshness_ok, "reconciliation_ok": reconciliation_ok,
        "drift_alerts": drift_alerts, "open_incidents": open_here, "checked_at": checked_at,
    }

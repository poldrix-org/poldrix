"""The Spark advisor and run series (Fabric: Spark advisor, monitoring run series), Studio's side.

A pipeline run's notebook cells and Spark job definitions measure their Spark work (images/notebook/poldrix_advisor.py:
rows and bytes read and written, shuffle, spill, and rule-based hints); the run process hands each step's lines to
Studio (save), which keeps them with the run: the run page and MCP get_run show them (for_run). series() lines up a
pipeline's runs over time: how long each took, what it read and wrote, and the ones far from the usual (twice the
median time or reading, or writing less than half the usual rows).
"""
import json
import statistics
import time

from . import db

SCHEMA = """
create table if not exists spark_advice (
  id integer primary key autoincrement, run_id text, step text, label text, pipeline_id integer, project_id text, at real,
  measure text, hints text);
create index if not exists spark_advice_run on spark_advice (run_id);
create index if not exists spark_advice_pipeline on spark_advice (pipeline_id, at);
"""
KEEP_DAYS = 180
MAX_LINES = 300
NUMS = ("jobs", "stages", "tasks", "failed_jobs", "read_bytes", "read_rows", "written_bytes", "written_rows", "shuffle_bytes",
        "spill_bytes", "task_ms", "collected_bytes", "shuffle_partitions", "memory_peak_bytes", "memory_limit_bytes")
HIGHEST = ("shuffle_partitions", "memory_peak_bytes", "memory_limit_bytes")      # (not added up: the highest)
RULES = ("skew", "spill", "small_files", "collect", "partitions", "broadcast")
OUTLIER = 2.0


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
    db.x("delete from spark_advice where at < ?", time.time() - KEEP_DAYS * 86400)


def _clean(line) -> dict | None:
    """One cell's or job's line, as kept: known numbers and hints only, capped."""
    if not isinstance(line, dict):
        return None
    m = line.get("measure") if isinstance(line.get("measure"), dict) else {}
    measure = {}
    for k in NUMS:
        v = m.get(k)
        if isinstance(v, (int, float)) and not isinstance(v, bool) and 0 <= v < 1e18:
            measure[k] = int(v)
    hints = []
    for h in (line.get("hints") or [])[:10]:
        if isinstance(h, dict) and h.get("rule") in RULES and isinstance(h.get("text"), str):
            hints.append({"rule": h["rule"], "text": h["text"][:600]})
    return {"label": str(line.get("label") or "")[:200], "measure": measure, "hints": hints}


def save(run_id: str, owner: dict, step: str, lines: list) -> int:
    """A step's lines from the run process (owner: pipelines.run_owner). How many were kept."""
    kept = [x for x in (_clean(l) for l in (lines or [])[:MAX_LINES]) if x and (x["measure"] or x["hints"])]
    now = time.time()
    for x in kept:
        db.x("insert into spark_advice (run_id, step, label, pipeline_id, project_id, at, measure, hints) values (?,?,?,?,?,?,?,?)",
             run_id, str(step or "")[:200], x["label"], owner["pipeline_id"], owner["project_id"], now, json.dumps(x["measure"]), json.dumps(x["hints"]))
    return len(kept)


def _rows(run_ids: list[str]) -> list[dict]:
    out = []
    for i in range(0, len(run_ids), 500):
        part = run_ids[i:i + 500]
        out += db.q(f"select * from spark_advice where run_id in ({','.join('?' * len(part))}) order by id", *part)
    return out


def totals(lines: list[dict]) -> dict:
    t = {}
    for x in lines:
        for k, v in x["measure"].items():
            if k in HIGHEST:
                t[k] = max(t.get(k, 0), v)
            else:
                t[k] = t.get(k, 0) + v
    return t


def memory_peak(lines: list[dict]) -> dict | None:
    """The run container's memory peak and the cell that reached it: {"bytes", "limit", "where"}, or None. (A cell's line has the
    peak so far, written when it grew by 64 MB or more in that cell: poldrix_advisor.MEMORY_STEP.)"""
    best = None
    for x in lines:
        b = x["measure"].get("memory_peak_bytes")
        if b and (best is None or b > best["bytes"]):
            best = {"bytes": b, "limit": x["measure"].get("memory_limit_bytes"), "where": f"{x.get('step', '')} · {x['label']}".strip(" ·")}
    return best


def peak(run_ids: list[str]) -> int:
    """The highest memory peak these runs measured (bytes), 0 when none did."""
    return max((json.loads(r["measure"] or "{}").get("memory_peak_bytes") or 0 for r in _rows(run_ids)), default=0)


def for_run(run_id: str) -> dict | None:
    """What the run's Spark work did: per step and cell, its numbers and hints; the run's totals; None if nothing was measured."""
    rows = _rows([run_id])
    if not rows:
        return None
    lines = [{"step": r["step"], "label": r["label"], "measure": json.loads(r["measure"] or "{}"), "hints": json.loads(r["hints"] or "[]")} for r in rows]
    return {"lines": lines, "totals": totals(lines), "memory": memory_peak(lines), "hints": [{**h, "where": f"{x['step']} · {x['label']}".strip(" ·")} for x in lines for h in x["hints"]]}


def _median(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def series(runs: list[dict]) -> dict:
    """A pipeline's runs (pipelines.runs: id, status, start, end, trigger), oldest first, each with its duration and what it read and
    wrote, and the outliers: twice the median time or reading of the finished runs, or under half the usual rows written."""
    by_run = {}
    for r in _rows([x["id"] for x in runs]):
        by_run.setdefault(r["run_id"], []).append({"measure": json.loads(r["measure"] or "{}"), "hints": json.loads(r["hints"] or "[]")})
    out = []
    for r in sorted(runs, key=lambda r: r.get("start") or 0):
        secs = (r["end"] - r["start"]) if r.get("end") and r.get("start") else None
        t = totals(by_run.get(r["id"], []))
        out.append({"id": r["id"], "status": r["status"], "start": r.get("start"), "trigger": r.get("trigger"), "seconds": secs,
                    "read_rows": t.get("read_rows"), "read_bytes": t.get("read_bytes"), "written_rows": t.get("written_rows"),
                    "written_bytes": t.get("written_bytes"), "spill_bytes": t.get("spill_bytes"),
                    "hints": sum(len(x["hints"]) for x in by_run.get(r["id"], [])), "measured": r["id"] in by_run, "outliers": []})
    done = [x for x in out if x["status"] == "SUCCESS"]
    med = {k: _median([x[k] for x in done]) for k in ("seconds", "read_bytes", "written_rows")}
    if len(done) >= 3:
        for x in out:
            if x["seconds"] is not None and med["seconds"] and x["seconds"] > OUTLIER * med["seconds"]:
                x["outliers"].append(f"took {x['seconds'] / med['seconds']:.1f}× the usual time")
            if x["read_bytes"] is not None and med["read_bytes"] and x["read_bytes"] > OUTLIER * med["read_bytes"]:
                x["outliers"].append(f"read {x['read_bytes'] / med['read_bytes']:.1f}× the usual")
            if x["status"] == "SUCCESS" and x["written_rows"] is not None and med["written_rows"] and x["written_rows"] < med["written_rows"] / OUTLIER:
                x["outliers"].append("wrote under half the usual rows")
    return {"runs": out, "median": med, "finished": len(done)}

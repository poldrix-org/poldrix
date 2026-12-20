"""The Spark advisor (Fabric: Spark advisor, run series): what a cell's or a job's Spark work read, wrote, shuffled and
spilled, and plain hints from simple rules on those numbers.

measure(sc, job_ids) reads Spark's own status API (the driver's UI on this machine: in notebooks the UI they have
anyway; in pipeline runs it is on, on the container's loopback only, for this), for the jobs given (a cell's) or all
of them (a Spark job definition's run):
- per stage: tasks, read / written bytes and rows, shuffle, spill, what tasks sent back to Python (collect, toPandas),
  and for the bigger stages the middle and the slowest task (time and shuffle read);
- per SQL query: files written and their size (file formats and Iceberg), and each sort-merge join's smaller side.
hints(m) turns those into a few lines (rules below, with their thresholds); nothing is guessed: a rule fires only
on numbers Spark reported. write(path, m, label) adds one measure to a run's advice file (JSON lines) for the run
process to hand to Studio, which shows the hints on the run page and over MCP.
"""
import json
import os
import re
import urllib.request

MB = 2**20
SKEW_RATIO, SKEW_MIN_MS, SKEW_MIN_TASKS = 5, 10_000, 4          # the slowest task 5× the middle one and ≥ 10 s
SMALL_FILE, SMALL_FILES_MIN = 8 * MB, 20                         # ≥ 20 files written of < 8 MB on average
SPILL_MIN = 64 * MB                                              # spilled to disk
COLLECT_MIN = 100 * MB                                           # brought into Python
PART_MIN_TASKS, PART_TINY, PART_HUGE = 50, 1 * MB, 512 * MB      # shuffle partitions far from the data's size
BROADCAST_MAX = 64 * MB                                          # a sort-merge join's side this small could be broadcast
DETAIL_STAGES = 20
_SIZE = re.compile(r"([\d][\d,]*(?:\.\d+)?)\s*(B|KiB|MiB|GiB|TiB)\b")
_UNITS = {"B": 1, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30, "TiB": 2**40}


def size_of(text) -> int | None:
    """Bytes from a Spark UI metric ("2.1 MiB", "total (min, med, max …)\\n9.2 MiB (…)"; a plain number is bytes)."""
    t = str(text or "")
    if "\n" in t:                                              # (the total is after the heading line)
        t = t.split("\n", 1)[1]
    m = _SIZE.search(t)
    if m:
        return int(float(m[1].replace(",", "")) * _UNITS[m[2]])
    m = re.match(r"\s*([\d,]+)\s*$", t)
    return int(m[1].replace(",", "")) if m else None


def count_of(text) -> int | None:
    m = re.match(r"\s*([\d,]+)\s*$", str(text or ""))
    return int(m[1].replace(",", "")) if m else None


# ── reading Spark's status API ──────────────────────────────────────────────────
def base_url(sc) -> str | None:
    """The status API of this driver's UI, on this machine."""
    url = sc.uiWebUrl if sc is not None else None
    if not url:
        return None
    port = url.rsplit(":", 1)[-1].strip("/")
    return f"http://127.0.0.1:{port}/api/v1/applications/{sc.applicationId}"


def _get(base, path, timeout=10):
    with urllib.request.urlopen(base + path, timeout=timeout) as r:          # (loopback only: the driver's own UI)
        return json.load(r)


def measure(sc, job_ids=None, get=None, shuffle_partitions=None) -> dict:
    """What the jobs did (all of the application's when job_ids is None). `get(path)`: the status API (tests)."""
    if get is None:
        base = base_url(sc)
        if base is None:
            return {}
        get = lambda p: _get(base, p)                                          # noqa: E731
        if shuffle_partitions is None:
            shuffle_partitions = _shuffle_partitions()
    jobs = [j for j in get("/jobs") if job_ids is None or j["jobId"] in set(job_ids)]
    if not jobs:
        return {}
    ids = {j["jobId"] for j in jobs}
    stage_ids = {s for j in jobs for s in j.get("stageIds") or []}
    latest = {}
    for s in get("/stages"):
        if s["stageId"] in stage_ids and s.get("status") in ("COMPLETE", "FAILED", "ACTIVE"):
            if s["stageId"] not in latest or s["attemptId"] > latest[s["stageId"]]["attemptId"]:
                latest[s["stageId"]] = s
    stages = []
    for s in sorted(latest.values(), key=lambda s: s["stageId"]):
        stages.append({"id": s["stageId"], "name": str(s.get("name") or "")[:80], "tasks": s.get("numTasks") or 0,
                       "run_ms": s.get("executorRunTime") or 0, "read_bytes": s.get("inputBytes") or 0, "read_rows": s.get("inputRecords") or 0,
                       "written_bytes": s.get("outputBytes") or 0, "written_rows": s.get("outputRecords") or 0,
                       "shuffle_read": s.get("shuffleReadBytes") or 0, "shuffle_write": s.get("shuffleWriteBytes") or 0,
                       "spill_disk": s.get("diskBytesSpilled") or 0, "spill_memory": s.get("memoryBytesSpilled") or 0,
                       "result_bytes": s.get("resultSize") or 0, "attempt": s.get("attemptId") or 0})
    for st in sorted((s for s in stages if s["tasks"] >= SKEW_MIN_TASKS), key=lambda s: -s["run_ms"])[:DETAIL_STAGES]:
        try:
            q = get(f"/stages/{st['id']}/{st['attempt']}/taskSummary?quantiles=0.5,1.0")
        except Exception:                                     # noqa: BLE001 — (a stage Spark forgot already)
            continue
        rt, sr = q.get("executorRunTime") or [], (q.get("shuffleReadMetrics") or {}).get("readBytes") or []
        if len(rt) == 2:
            st["median_task_ms"], st["max_task_ms"] = int(rt[0]), int(rt[1])
        if len(sr) == 2:
            st["median_task_shuffle"], st["max_task_shuffle"] = int(sr[0]), int(sr[1])
    writes, joins = [], []
    try:
        sql = get("/sql?details=true&planDescription=false&length=1000")
    except Exception:                                         # noqa: BLE001
        sql = []
    for e in sql:
        if not ids & set((e.get("successJobIds") or []) + (e.get("failedJobIds") or []) + (e.get("runningJobIds") or [])):
            continue
        nodes = {n["nodeId"]: n for n in e.get("nodes") or []}
        children = {}
        for ed in e.get("edges") or []:
            children.setdefault(ed["toId"], []).append(ed["fromId"])
        for n in nodes.values():
            m = {x["name"]: x["value"] for x in n.get("metrics") or []}
            files = count_of(m.get("number of written files") or m.get("number of added data files"))
            if files:
                writes.append({"files": files, "bytes": size_of(m.get("written output") or m.get("total size of added files (bytes)")) or 0,
                               "rows": count_of(m.get("number of output rows") or m.get("number of added records")) or 0, "node": n["nodeName"][:60]})
            if n["nodeName"] == "SortMergeJoin":
                sides = [_exchange_size(nodes, children, c) for c in children.get(n["nodeId"], [])]
                sides = [x for x in sides if x is not None]
                if len(sides) == 2:
                    joins.append({"small_side": min(sides), "big_side": max(sides)})
    total = lambda k: sum(s[k] for s in stages)                                # noqa: E731
    started = [j.get("submissionTime") for j in jobs if j.get("submissionTime")]
    return {"jobs": len(jobs), "stages": len(stages), "tasks": total("tasks"), "failed_jobs": sum(1 for j in jobs if j.get("status") == "FAILED"),
            "read_bytes": total("read_bytes"), "read_rows": total("read_rows"), "written_bytes": total("written_bytes"),
            "written_rows": total("written_rows"), "shuffle_bytes": total("shuffle_write"), "spill_bytes": total("spill_disk"),
            "task_ms": total("run_ms"), "first_job": min(started) if started else None,
            "collected_bytes": sum(s["result_bytes"] for s in stages if _collects(s["name"])),
            "shuffle_partitions": shuffle_partitions, "stage_list": stages, "writes": writes, "joins": joins}


def _exchange_size(nodes, children, nid, depth=0):
    """The shuffled size feeding a join input (its Exchange's "data size"), looking down through sorts and projections."""
    n = nodes.get(nid)
    if n is None or depth > 6:
        return None
    if n["nodeName"].startswith("Exchange"):
        m = {x["name"]: x["value"] for x in n.get("metrics") or []}
        return size_of(m.get("data size"))
    if n["nodeName"].startswith(("Sort", "Project", "Filter", "WholeStageCodegen", "InputAdapter", "AQEShuffleRead", "ColumnarToRow")):
        for c in children.get(nid, []):
            got = _exchange_size(nodes, children, c, depth + 1)
            if got is not None:
                return got
    return None


def _collects(name: str) -> bool:
    return bool(re.match(r"(collect|toPandas|toArrow|toLocalIterator|take|head|first|_collectAsArrow)\b", name or ""))


def _shuffle_partitions():
    try:
        from pyspark.sql import SparkSession
        s = SparkSession.getActiveSession()
        return int(s.conf.get("spark.sql.shuffle.partitions")) if s is not None else None
    except Exception:                                         # noqa: BLE001
        return None


# ── the rules ───────────────────────────────────────────────────────────────────
def human(n: float) -> str:
    n = float(n or 0)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:,.0f} {unit}" if unit == "B" else f"{n:,.1f} {unit}"
        n /= 1024
    return f"{n:,.1f} TB"


def _secs(ms) -> str:
    return f"{ms / 1000:,.1f} s" if ms < 60_000 else f"{ms / 60_000:,.1f} min"


def hints(m: dict) -> list[dict]:
    """[{"rule", "text"}]: what the numbers say, most useful first; [] when nothing stands out."""
    if not m:
        return []
    out = []
    for s in m.get("stage_list") or []:
        mx, md = s.get("max_task_ms"), s.get("median_task_ms")
        if mx is not None and md is not None and s["tasks"] >= SKEW_MIN_TASKS and mx >= SKEW_MIN_MS and mx >= SKEW_RATIO * max(md, 1):
            out.append({"rule": "skew", "text": f"Stage {s['id']} ({s['name'][:40]}): its slowest task took {_secs(mx)}, the middle one {_secs(md)}. "
                        "The data is skewed (a few keys with many rows): Spark's skew join (spark.sql.adaptive.skewJoin.enabled), or salting the key, spreads it."})
            break
    if (sp := m.get("spill_bytes") or 0) >= SPILL_MIN:
        out.append({"rule": "spill", "text": f"Spilled {human(sp)} to disk: tasks ran out of memory. More shuffle partitions (smaller tasks), "
                    "fewer columns before the sort or join, or more memory (spark.driver.memory) keeps it in memory."})
    for w in m.get("writes") or []:
        if w["files"] >= SMALL_FILES_MIN and w["bytes"] and w["bytes"] / w["files"] < SMALL_FILE:
            out.append({"rule": "small_files", "text": f"Wrote {w['files']:,} files of {human(w['bytes'] / w['files'])} on average: many small files make "
                        "reads slow. Write fewer (df.coalesce(n) or repartition(n) first), or compact the table afterwards (table maintenance)."})
            break
    if (c := m.get("collected_bytes") or 0) >= COLLECT_MIN:
        out.append({"rule": "collect", "text": f"collect() / toPandas() brought {human(c)} into Python: it all sits in the driver's memory. "
                    "Aggregate or filter in Spark first, take a sample (limit), or write it to a table."})
    parts = m.get("shuffle_partitions")
    for s in m.get("stage_list") or []:
        if s["shuffle_read"] and s["tasks"] >= PART_MIN_TASKS and s["shuffle_read"] / s["tasks"] < PART_TINY and parts in (None, s["tasks"]):
            out.append({"rule": "partitions", "text": f"Stage {s['id']} read {human(s['shuffle_read'])} of shuffle in {s['tasks']:,} tasks "
                        f"({human(s['shuffle_read'] / s['tasks'])} each): far more partitions than the data needs. "
                        f"Fewer shuffle partitions (spark.sql.shuffle.partitions{f', now {parts:,}' if parts else ''}) or adaptive coalescing (spark.sql.adaptive.enabled) is faster."})
            break
        if s["shuffle_read"] and s["tasks"] and s["shuffle_read"] / s["tasks"] > PART_HUGE:
            out.append({"rule": "partitions", "text": f"Stage {s['id']} read {human(s['shuffle_read'])} of shuffle in only {s['tasks']:,} tasks "
                        f"({human(s['shuffle_read'] / s['tasks'])} each): more shuffle partitions (spark.sql.shuffle.partitions{f', now {parts:,}' if parts else ''}) "
                        "make smaller tasks that fit in memory."})
            break
    for j in m.get("joins") or []:
        if j["small_side"] <= BROADCAST_MAX and j["big_side"] >= 4 * max(j["small_side"], 1):
            out.append({"rule": "broadcast", "text": f"A sort-merge join shuffled a {human(j['small_side'])} side next to a {human(j['big_side'])} one: "
                        "broadcasting the small side (F.broadcast(df), or a higher spark.sql.autoBroadcastJoinThreshold) skips both shuffles."})
            break
    return out


def summary(m: dict) -> str:
    """One line: what the work read and wrote."""
    if not m:
        return ""
    parts = []
    for verb, rows, size in (("read", m.get("read_rows"), m.get("read_bytes")), ("wrote", m.get("written_rows"), m.get("written_bytes"))):
        if rows or size:
            parts.append(f"{verb} {rows or 0:,} rows" + (f" ({human(size)})" if size else ""))
    if m.get("shuffle_bytes"):
        parts.append(f"shuffled {human(m['shuffle_bytes'])}")
    return ", ".join(parts)


def light(m: dict) -> dict:
    """The measure without its per-stage detail (what Studio keeps)."""
    return {k: v for k, v in (m or {}).items() if k not in ("stage_list", "writes", "joins")}


def write(path: str, m: dict, label: str, memory: dict | None = None):
    """One measure and its hints, a line of a run's advice file (`memory`: the run's, after the cell)."""
    if not m and not memory:
        return
    with open(path, "a") as f:
        f.write(json.dumps({"label": str(label)[:200], "measure": {**light(m), **(memory or {})}, "hints": hints(m) if m else []}) + "\n")


MEMORY_STEP = 64 * 2**20     # a cell's memory is noted when the run's peak grew by this much in it


def memory() -> dict:
    """The run container's memory so far (cgroup v2): its peak and its limit, in bytes; {} where that can't be read. The
    Spark driver counts in it."""
    out = {}
    for k, name in (("memory_peak_bytes", "memory.peak"), ("memory_limit_bytes", "memory.max")):
        try:
            with open(f"/sys/fs/cgroup/{name}") as f:
                v = f.read().strip()
        except OSError:
            continue
        if v.isdigit():
            out[k] = int(v)
    return out


# ── in notebooks ────────────────────────────────────────────────────────────────
def for_cell(sc, job_ids) -> tuple[dict, list[dict]]:
    """A cell's measure and hints (best effort: {} and [] when Spark's UI isn't there)."""
    try:
        m = measure(sc, job_ids)
    except Exception:                                         # noqa: BLE001
        return {}, []
    return m, hints(m)


def register(ip) -> None:
    """In pipeline runs (papermill): after each cell with Spark work, its hints in the cell's output and its measure in the
    run's advice file (POLDRIX_ADVICE_FILE). (Interactive kernels get them with the progress line: poldrix_progress.)"""
    path = os.environ.get("POLDRIX_ADVICE_FILE")
    if not path or getattr(ip, "_poldrix_advisor", False):
        return
    state = {"before": set(), "peak": memory().get("memory_peak_bytes", 0)}

    def ctx():
        import sys
        mod = sys.modules.get("pyspark.context")
        cls = getattr(mod, "SparkContext", None) if mod is not None else None
        return getattr(cls, "_active_spark_context", None) if cls is not None else None

    def jobs(sc):
        tr = sc.statusTracker()
        ids = set(tr.getActiveJobsIds())
        try:
            ids |= set(tr.getJobIdsForGroup(None))
        except Exception:                                     # noqa: BLE001
            pass
        return ids

    def pre(*_):
        sc = ctx()
        try:
            state["before"] = jobs(sc) if sc is not None else set()
        except Exception:                                     # noqa: BLE001
            state["before"] = set()

    def post(result=None, *_):
        cell = getattr(ip, "execution_count", 0)
        mem = memory()                                        # (every cell: the one where the peak grows is noted)
        grew = mem.get("memory_peak_bytes", 0) - state["peak"] >= MEMORY_STEP
        if grew:
            state["peak"] = mem["memory_peak_bytes"]
        sc = ctx()
        m, h = {}, []
        try:
            new = jobs(sc) - state["before"] if sc is not None else set()
        except Exception:                                     # noqa: BLE001
            new = set()
        if new:
            m, h = for_cell(sc, new)
        if m or grew:
            try:
                write(path, m, f"cell {cell}", mem if grew or m else None)
            except OSError:
                pass
        if h:
            print("Spark advisor:\n" + "\n".join(f"- {x['text']}" for x in h))
    ip.events.register("pre_run_cell", pre)
    ip.events.register("post_run_cell", post)
    ip._poldrix_advisor = True

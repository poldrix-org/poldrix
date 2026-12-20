"""Spark job progress under the running cell (as Fabric shows it), and the Spark UI link.

While a cell runs, a background thread watches Spark's status tracker; as soon as a job runs it
shows a progress display in that cell (jobs, the active stages' tasks) and updates it twice a
second; when the cell ends the display keeps a one-line summary (jobs, tasks, time) with a link
to the Spark UI. Cells that run no Spark job get no output. The messages go out on iopub with
the cell's own parent header, so the display lands in the right cell whatever thread sends it.
"""
import html
import os
import sys
import threading
import time
import uuid

INTERVAL = 0.5
_state = {"thread": None, "stop": None}


def ui_url() -> str | None:
    """The Spark UI of this kernel's session, through this notebook server (poldrix_session)."""
    try:
        sc = _context()
        if sc is None or sc.getConf().get("spark.ui.enabled", "true") == "false":
            return None
        port = sc.getConf().get("spark.ui.port", "")
        prefix = os.environ.get("JUPYTERHUB_SERVICE_PREFIX", "/")
        return f"{prefix.rstrip('/')}/poldrix/sparkui/{port}/jobs/" if port else None
    except Exception:
        return None


def _context():
    """The running SparkContext, without importing anything: this runs in a background thread, and
    importing pyspark here while the cell imports it breaks the cell's import (a partly initialised
    module). Until the cell has imported pyspark there's no Spark to watch anyway."""
    mod = sys.modules.get("pyspark.context")
    cls = getattr(mod, "SparkContext", None) if mod is not None else None
    return getattr(cls, "_active_spark_context", None) if cls is not None else None


def _tracker():
    sc = _context()
    return sc.statusTracker() if sc is not None else None


def _job_ids(tr) -> set:
    """Every job Spark still remembers (finished ones too): jobs without a group, and active ones."""
    ids = set(tr.getActiveJobsIds())
    try:
        ids |= set(tr.getJobIdsForGroup(None))
    except Exception:
        pass
    return ids


def _snapshot(tr, seen: set, before: set) -> dict:
    """This cell's jobs: those Spark knows now that it didn't when the cell started (a short
    job can start and end between two looks, so not only the active ones)."""
    jobs = []
    for jid in sorted((_job_ids(tr) - before) | seen):
        j = tr.getJobInfo(jid)
        if j is None:
            continue
        seen.add(jid)
        done = total = active = 0
        for sid in j.stageIds:
            st = tr.getStageInfo(sid)
            if st is None:
                continue
            done += st.numCompletedTasks
            total += st.numTasks
            active += st.numActiveTasks
        jobs.append({"id": jid, "status": str(j.status), "done": done, "total": total, "active": active})
    return {"jobs": jobs}


def _advice(job_ids) -> tuple[str, list[dict]]:
    """The Spark advisor on this cell's jobs (poldrix_advisor): what they read and wrote, and its hints."""
    try:
        import poldrix_advisor
        m, h = poldrix_advisor.for_cell(_context(), set(job_ids))
        return poldrix_advisor.summary(m), h
    except Exception:
        return "", []


def _render(snap: dict, started: float, finished: bool, url: str | None, advice: tuple[str, list] = ("", [])) -> dict:
    jobs = snap["jobs"]
    secs = time.time() - started
    done = sum(j["done"] for j in jobs)
    total = sum(j["total"] for j in jobs) or 1
    failed = [j for j in jobs if j["status"] == "FAILED"]
    link = f' · <a href="{html.escape(url)}" target="_blank" rel="noopener">Spark UI ↗</a>' if url else ""
    if finished:
        word = f"{len(failed)} failed · " if failed else ""
        what, tips = advice
        text = f"Spark: {len(jobs)} job{'s' if len(jobs) != 1 else ''} · {word}{done:,} tasks · {secs:.1f} s" + (f" · {what}" if what else "")
        body = (f'<div style="font:12px/1.4 var(--jp-ui-font-family);color:var(--jp-ui-font-color2);padding:2px 0">'
                f'{html.escape(text)}{link}</div>')
        if tips:
            text += "\n" + "\n".join(f"Spark advisor: {t['text']}" for t in tips)
            body += "".join(f'<div class="poldrix-advice" style="font:12px/1.4 var(--jp-ui-font-family);color:var(--jp-warn-color0,#b26b00);padding:2px 0">'
                            f'Spark advisor: {html.escape(t["text"])}</div>' for t in tips)
        return {"text/plain": text, "text/html": body}
    rows = []
    for j in jobs[-4:]:
        pct = 100 * j["done"] / (j["total"] or 1)
        state = "running" if j["status"] == "RUNNING" else j["status"].lower()
        rows.append(
            f'<div style="display:flex;gap:8px;align-items:center;margin:2px 0">'
            f'<span style="width:62px">Job {j["id"]}</span>'
            f'<span style="flex:1;max-width:320px;height:6px;border-radius:3px;background:var(--jp-layout-color3);overflow:hidden">'
            f'<span style="display:block;height:100%;width:{pct:.0f}%;background:var(--jp-brand-color1)"></span></span>'
            f'<span>{j["done"]}/{j["total"]} tasks{f" ({j["active"]} running)" if j["active"] else ""} · {state}</span></div>')
    head = f"Spark · {len(jobs)} job{'s' if len(jobs) != 1 else ''} · {secs:.0f} s"
    body = (f'<div style="font:12px/1.4 var(--jp-ui-font-family);color:var(--jp-ui-font-color1);padding:2px 0">'
            f'<div style="color:var(--jp-ui-font-color2)">{html.escape(head)}{link}</div>{"".join(rows)}</div>')
    return {"text/plain": f"{head}: {done}/{total} tasks", "text/html": body}


def _watch(kernel, parent, stop: threading.Event):
    started = time.time()
    seen: set = set()
    display_id = None
    snap = {"jobs": []}
    url = None

    def send(kind, data):
        content = {"data": data, "metadata": {}, "transient": {"display_id": display_id}}
        kernel.session.send(kernel.iopub_socket, kind, content, parent=parent, ident=b"display_data")

    try:                       # the jobs before this cell (no Spark yet: none)
        tr = _tracker()
        before = _job_ids(tr) if tr is not None else set()
    except Exception:
        before = set()
    while True:
        finished = stop.wait(INTERVAL)
        try:
            tr = _tracker()
            if tr is not None:
                snap = _snapshot(tr, seen, before)
        except Exception:
            pass
        if snap["jobs"]:
            if url is None:
                url = ui_url()
            data = _render(snap, started, finished, url, _advice(seen) if finished else ("", []))
            try:
                if display_id is None:
                    display_id = uuid.uuid4().hex
                    send("display_data", data)
                else:
                    send("update_display_data", data)
            except Exception:
                return
        if finished:
            return


def _pre(*_):
    try:
        from IPython import get_ipython
        ip = get_ipython()
        kernel = getattr(ip, "kernel", None)
        if kernel is None:
            return
        try:
            parent = kernel.get_parent("shell")
        except TypeError:
            parent = kernel.get_parent()
        if not parent:
            return
        stop = threading.Event()
        t = threading.Thread(target=_watch, args=(kernel, parent, stop), name="poldrix-spark-progress", daemon=True)
        _state.update(thread=t, stop=stop)
        t.start()
    except Exception:
        pass


def _post(*_):
    stop, t = _state.get("stop"), _state.get("thread")
    _state.update(thread=None, stop=None)
    if stop is not None:
        stop.set()
        if t is not None:
            t.join(timeout=3)


def register(ip) -> None:
    """At kernel start (poldrix.kernel_defaults). POLDRIX_SPARK_PROGRESS=0 turns it off."""
    if os.environ.get("POLDRIX_SPARK_PROGRESS", "1") == "0" or os.environ.get("POLDRIX_RUN_ID") \
            or getattr(ip, "_poldrix_progress", False):          # not in pipeline runs (their notebooks keep outputs)
        return
    ip.events.register("pre_run_cell", _pre)
    ip.events.register("post_run_cell", _post)
    ip._poldrix_progress = True

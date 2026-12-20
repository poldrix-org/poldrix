"""Run a Spark job definition's main file (pipelines: a script step with a lakehouse).

    python -m poldrix_sparkjob spark-job.json

The file runs as __main__ with `spark` (a SparkSession on the job's lakehouse, as in a notebook: every
lakehouse you can see is a catalog, Files/ and Tables/ paths work), `lh` (the lakehouse) and `poldrix` defined, and
sys.argv[1:] = its arguments. The job's Spark settings are added to the session's. The session is stopped at the
end, also when the file fails: the run then fails with its traceback, and a last line that says what went wrong
where (a Java error's frames come after Python's and would bury it).

A streaming job ("mode": "streaming", Studio's streamjobs.py) runs the file, which starts Spark structured streaming
queries, and then keeps them running (stream_main):
- the queries' checkpoints default to Files/_checkpoints/<job>/<query name> (spark.sql.streaming.checkpointLocation),
  so a new session resumes where the last one was;
- a query that fails (or the file) -> a new session after a pause (10 s, doubling, at most 5 min); after
  `max_failures` failures within `failure_window` minutes it gives up: exit 1, the run fails;
- every REFRESH seconds the session is made anew (the catalog's sign-in doesn't last; the run process keeps a fresh
  one in POLDRIX_TOKEN_FILE);
- a status line ("POLDRIX-STREAM {json}") every 15 s and on every change: the run process hands it to Studio;
- a file named "stop" in the working directory (the run process, when Studio says so): the queries stop, exit 0.
"""
import json
import os
import runpy
import sys
import threading
import time
import traceback

REFRESH = 45 * 60
STATUS_EVERY = 15
POLL = 5
Thread = threading.Thread                        # (the file's thread; tests run it inline)


def main(config_path: str) -> None:
    cfg = json.load(open(config_path))
    if cfg.get("mode") == "streaming":
        raise SystemExit(stream_main(cfg))
    import poldrix
    lh = poldrix.lakehouse(cfg["lakehouse"])
    spark = lh.spark(app_name=cfg.get("app") or cfg["main"], conf=cfg.get("conf") or {})
    sys.argv = [cfg["main"], *cfg.get("args", [])]
    try:
        runpy.run_path(cfg["path"], init_globals={"spark": spark, "lh": lh, "poldrix": poldrix}, run_name="__main__")
    except SystemExit:
        raise
    except BaseException as e:                   # noqa: BLE001 — told in one line, then failed as usual
        traceback.print_exc()
        print(f"The Spark job failed{_where(cfg, e)}: {type(e).__name__}: {_first(e)}", file=sys.stderr, flush=True)
        raise SystemExit(1) from None
    finally:
        _advise(spark, cfg)
        try:
            spark.stop()
        except Exception:                        # noqa: BLE001 — stopping is best effort
            pass


def _where(cfg, e) -> str:
    mine = [f for f in traceback.extract_tb(e.__traceback__) if os.path.abspath(f.filename) == os.path.abspath(cfg["path"])]
    return f" (at {cfg['main']} line {mine[-1].lineno})" if mine else ""


def _first(e) -> str:
    return (str(e).strip().splitlines() or [""])[0][:500]


def _advise(spark, cfg):
    """The Spark advisor's measure and hints of the whole job (poldrix_advisor), for the run process to hand to Studio."""
    out = cfg.get("advice_file")
    if not out:
        return
    try:
        import poldrix_advisor
        poldrix_advisor.write(out, poldrix_advisor.measure(spark.sparkContext), cfg.get("main") or "job")
    except Exception as e:                       # noqa: BLE001 — advice is best effort
        print(f"(no Spark advice: {type(e).__name__}: {e})", file=sys.stderr, flush=True)


# ── streaming ───────────────────────────────────────────────────────────────────
def say(**status):
    print("POLDRIX-STREAM " + json.dumps(status, default=str), flush=True)


def _progress(q) -> dict:
    try:
        p = q.lastProgress
    except Exception:                            # noqa: BLE001
        p = None
    p = dict(p or {})
    sink = p.get("sink") or {}
    rows = p.get("numInputRows")
    return {"name": q.name or "", "id": str(q.id), "batch": p.get("batchId"), "rows": rows if rows is not None else sink.get("numOutputRows"),
            "rows_per_second": p.get("processedRowsPerSecond"), "duration_ms": (p.get("durationMs") or {}).get("triggerExecution"),
            "at": p.get("timestamp")}


class Session:
    """One Spark session of a streaming job: the file runs (in a thread: it may wait on its queries itself), then the
    queries are watched until one fails, all end, it's time for a new session, or the job is to stop."""

    def __init__(self, spark, cfg, clock=time.time, sleep=time.sleep):
        self.spark, self.cfg, self.clock, self.sleep = spark, cfg, clock, sleep
        self.error = None
        self.queries = {}
        self.started = clock()

    def _file(self, glb):
        try:            # (this thread's own Spark session too: else Spark resolves `bronze.orders` outside the lakehouse's catalog)
            self.spark._jvm.org.apache.spark.sql.SparkSession.setActiveSession(self.spark._jsparkSession)
        except Exception:                        # noqa: BLE001 — (not a JVM session: tests)
            pass
        try:
            runpy.run_path(self.cfg["path"], init_globals=glb, run_name="__main__")
        except SystemExit as e:
            if e.code not in (None, 0):
                self.error = f"the file exited with {e.code}"
        except BaseException as e:               # noqa: BLE001 — the job restarts
            traceback.print_exc()
            self.error = f"{type(e).__name__}{_where(self.cfg, e)}: {_first(e)}"

    def run(self, glb, beat) -> tuple[str, str]:
        """("failed", why) | ("ended", "") | ("refresh", "") | ("stop", "")."""
        t = Thread(target=self._file, args=(glb,), name="poldrix-stream-file", daemon=True)
        t.start()
        last = None
        while True:
            alive = t.is_alive()                 # (first: once the file is done, every query it started is known below)
            for q in list(self.spark.streams.active):
                self.queries[str(q.id)] = q
            for q in self.queries.values():
                if not q.isActive and not self.error:
                    try:
                        ex = q.exception()
                    except Exception as e:       # noqa: BLE001
                        ex = e
                    if ex is not None:
                        self.error = f"query {q.name or q.id}: {_first(ex)}"
            if not self.error:
                try:            # (a query that failed before it was seen active: Spark keeps its failure for this)
                    if self.spark.streams.awaitAnyTermination(1):
                        self.spark.streams.resetTerminated()
                except Exception as e:           # noqa: BLE001
                    self.error = f"a query: {_first(e)}"
            if self.error:
                return "failed", self.error
            active = [q for q in self.queries.values() if q.isActive]
            if not active and not alive:
                return "ended", ""
            if last is None or self.clock() - last >= STATUS_EVERY:
                beat([_progress(q) for q in active])
                last = self.clock()
            if stopping(self.cfg):
                return "stop", ""
            if active and self.clock() - self.started >= self.cfg.get("refresh", REFRESH):
                return "refresh", ""
            self.sleep(POLL)

    def close(self):
        for q in list(self.queries.values()):
            try:
                if q.isActive:
                    q.stop()
            except Exception:                    # noqa: BLE001
                pass
        try:
            self.spark.stop()
        except Exception:                        # noqa: BLE001
            pass


def stopping(cfg) -> bool:
    return bool(cfg.get("workdir")) and os.path.exists(os.path.join(cfg["workdir"], "stop"))


def stream_conf(lh, cfg) -> dict:
    """The session's settings: small (it runs all the time), its queries' checkpoints in the lakehouse's Files; the job's own on top."""
    conf = {"spark.master": "local[2]", "spark.driver.memory": "1g", "spark.sql.shuffle.partitions": "4",
            "spark.sql.streaming.checkpointLocation": lh.files(f"_checkpoints/{cfg.get('job') or 'job'}")}
    return {**conf, **(cfg.get("conf") or {})}


def stream_main(cfg, clock=time.time, sleep=time.sleep, new_session=None) -> int:
    """Keep the file's queries running (see the module's notes). The exit code."""
    import poldrix
    max_failures, window = int(cfg.get("max_failures") or 5), int(cfg.get("failure_window") or 30) * 60
    failures, restarts, since, error = [], 0, None, ""
    sys.argv = [cfg["main"], *cfg.get("args", [])]

    def session():
        lh = poldrix.lakehouse(cfg["lakehouse"])
        return lh, lh.spark(app_name=cfg.get("app") or cfg["main"], conf=stream_conf(lh, cfg), new=True)
    new_session = new_session or session
    while True:
        if stopping(cfg):
            say(state="stopped", restarts=restarts, queries=[])
            return 0
        try:
            lh, spark = new_session()
        except Exception as e:                   # noqa: BLE001 — (the catalog away, a sign-in refused): a failure like any
            traceback.print_exc()
            why = f"Spark didn't start: {type(e).__name__}: {_first(e)}"
        else:
            s = Session(spark, cfg, clock, sleep)
            if since is None:
                since = clock()

            def beat(queries):
                say(state="running", since=since, restarts=restarts, queries=queries, **({"error": error} if error else {}))
            outcome, why = s.run({"spark": spark, "lh": lh, "poldrix": poldrix}, beat)
            s.close()
            if outcome == "refresh":
                print("(a new Spark session: the sign-in is renewed; the queries resume from their checkpoints)", flush=True)
                continue
            if outcome == "stop":
                say(state="stopped", restarts=restarts, queries=[])
                return 0
            if outcome == "ended":
                print("The streaming job's queries all ended (or the file started none).", flush=True)
                say(state="ended", restarts=restarts, queries=[])
                return 0
        now = clock()
        failures = [t for t in failures if now - t < window] + [now]
        error, since = why, None
        if len(failures) >= max_failures:
            say(state="failed", restarts=restarts, error=why, queries=[])
            print(f"The streaming job gave up after {len(failures)} failures within {window // 60} minutes: {why}", file=sys.stderr, flush=True)
            return 1
        wait = min(10 * 2 ** (len(failures) - 1), 300)
        restarts += 1
        say(state="restarting", restarts=restarts, error=why, queries=[])
        print(f"The streaming job failed ({why}); a new start in {wait} s ({len(failures)} of {max_failures} failures allowed within "
              f"{window // 60} minutes).", file=sys.stderr, flush=True)
        end = clock() + wait
        while clock() < end and not stopping(cfg):
            sleep(min(POLL, max(0.0, end - clock())))


if __name__ == "__main__":
    main(sys.argv[1])

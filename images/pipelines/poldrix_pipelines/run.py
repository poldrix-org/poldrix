"""A pipeline run's process: `python -m poldrix_pipelines.run`, in the container Studio started for the run
(studio/app/launcher.py). Its environment has the run's id (POLDRIX_RUN_ID) and one-time code (POLDRIX_RUN_NONCE);
both are taken out of the environment first, so nothing started from here inherits them.

The run (poldrix_pipelines.run_pipeline) redeems the code for the workspace identity's token, the steps and a connection
key. Every log line is printed (the container's output: Studio reads its last lines when a run stops without a word) and,
once the run has its connection key, sent to Studio in batches (POST /pipelines/runs/{id}/log). At the end the run says
how it ended (POST /pipelines/runs/{id}/end): SUCCESS, or FAILURE with why (an Approval step that paused the run too:
Studio knows it waits). Exit code: 0 succeeded, 1 failed, 2 paused."""
import os
import signal
import sys
import threading
import time
import traceback
import types

import poldrix_pipelines as cp

FLUSH_EVERY = 1.0             # seconds between batches
BATCH = 1000                  # lines per request (Studio takes up to 2000)
PENDING_MAX = 20_000          # lines kept while Studio doesn't answer; older ones are dropped (they're in the output)
LEVELS = ("debug", "info", "warning", "error")


class Log:
    """The run's log (context.log): debug / info / warning / error."""

    def __init__(self, run_id: str, post=None):
        self.run_id, self.key = run_id, ""
        self.pending: list[dict] = []
        self.dropped = 0
        self.lock, self.sending = threading.Lock(), threading.Lock()
        self.wake, self.stopping = threading.Event(), threading.Event()
        self.post = post or self._post
        self.thread = threading.Thread(target=self._loop, name="run-log", daemon=True)
        for level in LEVELS:
            setattr(self, level, lambda text, level=level: self.write(level, text))

    def write(self, level: str, text):
        text = str(text)
        print(f"{level.upper()} {text}", flush=True)
        with self.lock:
            self.pending.append({"ts": time.time(), "level": level.upper(), "message": text})
            if len(self.pending) > PENDING_MAX:
                self.dropped += len(self.pending) - PENDING_MAX
                del self.pending[:len(self.pending) - PENDING_MAX]
            full = len(self.pending) >= BATCH
        if full:
            self.wake.set()

    def connected(self, key: str):
        """The run has its connection key: from now on lines go to Studio too."""
        self.key = key
        if key and not self.thread.is_alive():
            self.thread.start()

    def _loop(self):
        while not self.stopping.is_set():
            self.wake.wait(FLUSH_EVERY)
            self.wake.clear()
            self.flush()

    def flush(self, timeout: float | None = None) -> bool:
        """Send what's pending; False when Studio didn't take it (it stays pending)."""
        if not self.key:
            return False
        if not self.sending.acquire(timeout=-1 if timeout is None else timeout):
            return False
        try:
            while True:
                with self.lock:
                    batch = self.pending[:BATCH]
                    if self.dropped:
                        batch = [{"ts": time.time(), "level": "WARNING",
                                  "message": f"({self.dropped} log lines weren't kept: Studio didn't answer for a while)"}] + batch[:BATCH - 1]
                if not batch:
                    return True
                try:
                    ok = self.post(batch)
                except Exception as e:                       # noqa: BLE001 — kept for the next try
                    print(f"WARNING the log didn't reach Studio: {type(e).__name__}", flush=True)
                    ok = False
                if not ok:
                    return False
                with self.lock:
                    sent = len(batch) - (1 if self.dropped else 0)
                    self.dropped = 0
                    del self.pending[:sent]
        finally:
            self.sending.release()

    def _post(self, batch: list[dict]) -> bool:
        r = cp._to_studio("POST", f"{cp.STUDIO}/pipelines/runs/{self.run_id}/log", json={"lines": batch}, timeout=30,
                          headers={"X-Poldrix-Connection-Key": self.key})
        return r.status_code < 300

    def close(self, timeout: float | None = None):
        self.stopping.set()
        self.wake.set()
        self.flush(timeout)


def report_end(run_id: str, key: str, status: str, error: str) -> bool:
    r = cp._to_studio("POST", f"{cp.STUDIO}/pipelines/runs/{run_id}/end", json={"status": status, "error": error[:4000]},
                      timeout=60, headers={"X-Poldrix-Connection-Key": key})
    return r.status_code < 300


def last_line(text: str) -> str:
    lines = [ln for ln in str(text or "").splitlines() if ln.strip()]
    return lines[-1] if lines else ""


def run(run_id: str, nonce: str, log: Log, body=None) -> tuple[str, str, int]:
    """The run's body (run_pipeline); (status, why, exit code)."""
    context = types.SimpleNamespace(run_id=run_id, log=log, run=types.SimpleNamespace(tags={}))
    try:
        (body or cp.run_pipeline)(context, nonce)
    except cp._Paused as e:                          # (an Approval step without an answer yet: Studio continues it)
        why = cp._redact(cp._short(e))
        log.info(why)
        return "FAILURE", why, 2
    except Exception as e:                           # noqa: BLE001 — the run failed: why goes to Studio
        traceback.print_exc()
        why = cp._redact(getattr(e, "description", None) or str(e) or type(e).__name__)
        log.error("error: " + last_line(why)[:2000])
        return "FAILURE", why, 1
    return "SUCCESS", "", 0


def main():
    run_id = os.environ.pop("POLDRIX_RUN_ID", "")
    nonce = os.environ.pop("POLDRIX_RUN_NONCE", "")
    if not run_id or not nonce:
        sys.exit("poldrix-run: POLDRIX_RUN_ID and POLDRIX_RUN_NONCE are needed (Studio starts runs)")
    log = Log(run_id)

    def stopped(signum, frame):                      # (canceled: Studio stops the container; what's logged goes first)
        last = threading.Thread(target=log.close, kwargs={"timeout": 5}, daemon=True)
        last.start()                                 # (in a thread: the run may hold the log's lock right now)
        last.join(6)
        os._exit(143)
    signal.signal(signal.SIGTERM, stopped)
    status, why, code = run(run_id, nonce, log)
    log.close()
    if not log.key:                                  # (no connection key: Studio reads this output when the container stops)
        print(f"poldrix-run: {status}: {why}", flush=True)
        sys.exit(code or 1)
    try:
        if not report_end(run_id, log.key, status, why):
            print("poldrix-run: Studio didn't take the run's end (it reads the exit code instead)", flush=True)
    except Exception as e:                           # noqa: BLE001
        print(f"poldrix-run: the run's end didn't reach Studio ({type(e).__name__}); it reads the exit code instead", flush=True)
    sys.exit(code)


if __name__ == "__main__":
    main()

"""When Spark stops under a notebook: say so, and make the next use of `spark` start a new session.

Spark's driver is a JVM beside the kernel. When the server is out of memory the system stops the biggest program, usually
that JVM; every later Spark call then only says "Connection refused". Here, before and after each cell, the kernel looks
whether its JVM (or the shared session's) is still there; if not, it says why, lets go of the dead session and puts the
`spark` placeholder back, so the next cell that uses Spark starts a new one. What was in it (DataFrames, temp views,
cache) is gone: that is said too.
"""
import logging
import os
import subprocess
import sys

import poldrix_shared_spark as css

_oom = [0]                     # the out-of-memory stops seen so far in this container
BROKEN = ("Py4JNetworkError", "Py4JError", "ConnectionRefusedError", "ConnectionResetError", "BrokenPipeError", "SparkConnectGrpcException",
          "_InactiveRpcError", "_MultiThreadedRendezvous")


HEAP_FULL = 52                 # Spark's own exit code when its heap is full (SparkExitCode.OOM)


def oom_kills() -> int:
    """How often the system stopped a program here because the container was out of memory (cgroup v2)."""
    for line in css._read("memory.events").splitlines():
        k, _, v = line.partition(" ")
        if k == "oom_kill" and v.strip().isdigit():
            return int(v)
    return 0


def message(oom: bool, limit: int | None, shared: bool, in_run: bool = False) -> str:
    what = "The Spark session your notebooks share" if shared else "Spark"
    if not oom:
        why = f"{what} has stopped."
    else:
        why = f"{what} ran out of memory" + (f" (this server has {limit / 2**30:.1f} GB)" if limit else "") + " and was stopped."
    if in_run:
        return why
    return (why + " The next cell that uses `spark` starts a new session. DataFrames, temporary views and cached data from before are gone: "
            "run the cells that made them again." + (" To need less memory: work on fewer rows, stop notebooks you don't use, or use Run as a job." if oom else ""))


def _proc():
    """The Popen of this kernel's own Spark JVM, or None (without importing pyspark)."""
    cls = getattr(sys.modules.get("pyspark.context"), "SparkContext", None)
    return getattr(getattr(cls, "_gateway", None), "proc", None)


def gone(wait: float = 0) -> str:
    """"own" or "shared" when that Spark session's JVM isn't there any more, else "". wait: seconds to give an ending one."""
    p = _proc()
    if p is not None:
        try:
            p.wait(timeout=wait) if wait else p.poll()
        except subprocess.TimeoutExpired:
            pass
        if p.returncode is not None:
            return "own"
    poldrix = sys.modules.get("poldrix")
    st = getattr(poldrix, "_shared_state", [None])[0]
    if st:
        now = css.state()
        if not now or now.get("pid") != st.get("pid"):
            return "shared"
    return ""


def stop_asking_when_gone(client, st: dict) -> None:
    """Spark Connect's client asks a server that doesn't answer again for minutes: not when its process is gone."""
    def there() -> bool:
        now = css.state()
        return bool(now) and now.get("pid") == st.get("pid")
    for p in getattr(client, "_retry_policies", None) or []:
        was = p.can_retry
        p.can_retry = lambda e, was=was: there() and was(e)


def forget_client() -> None:
    """Spark Connect gives back the client it has, also when its server was stopped or started over: the next one is made anew."""
    cls = getattr(sys.modules.get("pyspark.sql.connect.session"), "SparkSession", None)
    if cls is not None:
        cls._default_session = None
        if hasattr(cls, "_active_session"):
            cls._active_session.session = None


def let_go(which: str, ns: dict | None = None) -> str:
    """Forget the dead session, so the next use starts a new one; what to tell the person."""
    import poldrix
    code = getattr(_proc(), "returncode", None) if which == "own" else None
    noisy = logging.getLogger("py4j")
    was, noisy.disabled = noisy.disabled, True          # (stopping a session whose JVM is gone logs a page of errors)
    try:
        if which == "own":
            poldrix._stop_local_spark()
        else:
            poldrix._shared_state[0] = None
            forget_client()
    finally:
        noisy.disabled = was
    for k, v in list((ns or {}).items()):
        if type(v).__name__ == "SparkSession" and not k.startswith("_"):
            ns[k] = poldrix._Placeholder("spark")
    n = oom_kills()
    oom, _oom[0] = n > _oom[0] or code == HEAP_FULL, n
    return message(oom, css.memory()[1], which == "shared", bool(os.environ.get("POLDRIX_RUN_ID")))


def look(ip, wait: float = 0) -> None:
    which = gone(wait)
    if which:
        print("⚠ " + let_go(which, ip.user_ns), file=sys.stderr)


def tight(heap: str, used: int | None, limit: int | None, others: list[dict]) -> str:
    """A warning when a new Spark session is likely not to fit ("" when it does)."""
    if not limit or used is None or limit - used >= css.bytes_of(heap) + css.OVERHEAD:
        return ""
    gb = lambda n: f"{n / 2**30:.1f} GB"           # noqa: E731
    return (f"⚠ Little memory for Spark: {gb(max(limit - used, 0))} of {gb(limit)} is free and it may need {gb(css.bytes_of(heap) + css.OVERHEAD)}. "
            + (f"{len(others)} other Spark session{'s' if len(others) != 1 else ''} in this server use{'s' if len(others) == 1 else ''} "
               f"{gb(sum(o['rss'] for o in others))}: stop notebooks you don't use (Monitor), or use Run as a job."
               if others else "For large data, use Run as a job."))


def register(ip) -> None:
    if getattr(ip, "_poldrix_sparkwatch", False):
        return
    _oom[0] = oom_kills()

    def before(info=None):
        look(ip)

    def after(result=None):
        e = getattr(result, "error_in_exec", None)
        look(ip, 3 if type(e).__name__ in BROKEN else 0)
    ip.events.register("pre_run_cell", before)
    ip.events.register("post_run_cell", after)
    ip._poldrix_sparkwatch = True

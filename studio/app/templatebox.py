"""People's templates ({{ … }}) filled in by Studio itself (the check when a pipeline or an alert is saved, an alert's parameters when
it fires), in a small process of their own. A template can make gigabytes or work for ever in a single call
('a'|center(9000000000), '{:>9000000000}'.format(1), a text doubled in a loop), which nothing inside the same process can stop: here
it has MEMORY and a few seconds, and only that process ends. It's kept between calls, knows nothing of Studio's (no
environment, no files of Studio's open), and its answers are read as JSON, never as Python objects.

Run as a program this file is that process; pipeline_templates.py beside it does the work."""
import asyncio
import json
import os
import pickle
import select
import struct
import subprocess
import sys
import threading
import time
import weakref

MEMORY = 512 * 1024 * 1024            # bytes of address space (Python with Jinja takes some 60 MB)
SECONDS, GRACE = 2.0, 1.5             # for one template or step; and then it's ended
IN_ALL, WINDOW = 3.0, 60              # seconds one workspace's templates may keep Studio waiting in a minute (ordinary ones: a thousandth each)
MOST = 32_000_000                     # bytes of an answer


# ── in Studio ─────────────────────────────────────────────────────────────
def _ready(f, what: int, seconds: float) -> bool:
    """(poll: select can't wait for a file whose number is over 1,023)"""
    p = select.poll()
    p.register(f, what)
    return bool(p.poll(max(0, seconds) * 1000))


class _Box:
    program = os.path.abspath(__file__)

    def __init__(self):
        self.lock, self.p = threading.Lock(), None

    def _start(self):
        self.p = subprocess.Popen([sys.executable, "-I", self.program], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.DEVNULL, env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "HOME": "/nonexistent"}, cwd="/", bufsize=0)
        os.set_blocking(self.p.stdin.fileno(), False)
        if self._read(4, time.monotonic() + 20) != b"here":
            raise OSError("the template process didn't start")

    def stop(self):
        p, self.p = self.p, None
        if p is not None:
            p.kill()
            p.wait()
            p.stdin.close()
            p.stdout.close()

    def _read(self, n: int, end: float) -> bytes:
        out = bytearray()
        while len(out) < n:
            left = end - time.monotonic()
            if left <= 0 or not _ready(self.p.stdout, select.POLLIN, left):
                raise TimeoutError
            got = os.read(self.p.stdout.fileno(), min(1 << 20, n - len(out)))
            if not got:
                raise EOFError
            out += got
        return bytes(out)

    def _write(self, data: bytes, end: float):
        view = memoryview(data)
        while view:
            left = end - time.monotonic()
            if left <= 0 or not _ready(self.p.stdin, select.POLLOUT, left):
                raise TimeoutError
            view = view[os.write(self.p.stdin.fileno(), view[:65536]):]

    def ask(self, job: bytes, seconds: float) -> tuple[dict, float]:
        """(its answer, the seconds that took)"""
        with self.lock:
            if self.p is None or self.p.poll() is not None:
                self.stop()
                try:
                    self._start()
                except (TimeoutError, EOFError, OSError):
                    self.stop()
                    return {"problem": "it can't be filled in now: try again"}, 0.0
            t = time.monotonic()
            try:
                return self._ask(job, seconds), time.monotonic() - t
            except BaseException:                          # (whatever it was: an answer left behind would be the next one's)
                self.stop()
                raise

    def _ask(self, job: bytes, seconds: float) -> dict:
        try:
            end = time.monotonic() + seconds + GRACE
            self._write(struct.pack(">Q", len(job)) + job, end)
            n = struct.unpack(">Q", self._read(8, end))[0]
            if n > MOST:
                raise EOFError
            return json.loads(self._read(n, end))
        except TimeoutError:
            self.stop()
            return {"problem": f"filling it in took longer than {seconds:g} s"}
        except (EOFError, OSError, ValueError):       # (out of memory: it's gone)
            self.stop()
            return {"problem": "filling it in takes too much memory"}


_box = _Box()
_waited: "weakref.WeakKeyDictionary[asyncio.Task, list]" = weakref.WeakKeyDictionary()
_of: dict[str, list] = {}                                 # {workspace: [since, seconds]}: one's slow templates are nobody else's wait


def _account(whose: str) -> list | None:
    """Whose time it is: the workspace's (also over requests, and in the scheduler's one loop over all of them), else the request's."""
    now = time.monotonic()
    if whose:
        if len(_of) > 1000:
            for k in [k for k, v in list(_of.items()) if now - v[0] > WINDOW]:
                _of.pop(k, None)
        key, kept = whose, _of
    else:
        try:
            key, kept = asyncio.current_task(), _waited
        except RuntimeError:
            key = None
        if key is None:
            return None
    acc = kept.get(key)
    if acc is None or now - acc[0] > WINDOW:
        acc = kept[key] = [now, 0.0]
    return acc


def _ask(job: dict, where: str, whose: str = ""):
    from . import pipeline_templates as T
    acc = _account(whose)
    if acc is not None and acc[1] >= IN_ALL:
        raise T.TemplateProblem(f"{where + ': ' if where else ''}this workspace's templates take too long to fill in (try again in a minute)")
    job = {**job, "where": where, "seconds": SECONDS}
    try:
        data = pickle.dumps(job)
    except Exception:                                     # noqa: BLE001 — (a value that can't be handed over: as text)
        data = pickle.dumps(json.loads(json.dumps(job, default=str)))
    got, took = _box.ask(data, SECONDS)
    if acc is not None:
        acc[1] += took
    if "problem" in got:
        p = str(got["problem"])
        raise T.TemplateProblem(p if not where or p.startswith(where) else f"{where}: {p}")
    return got["answer"]


def names(text: str, where: str = "", pid: str = "") -> set[str]:
    """The top-level names a template uses (finding them works out its constant parts too)."""
    return set(_ask({"do": "names", "text": text}, where, pid))


def check_step(step: dict, params: dict, library: dict, label: str, pid: str = "") -> dict:
    """A step with its templates filled in with stand-ins (pipeline_templates.check_context)."""
    from . import pipeline_templates as T
    if not any(T.has_template(step.get(k)) for k in T.TEMPLATED) and "{" not in str(step.get("parameters") or ""):
        return T.render_step(step, {}, label)
    return _ask({"do": "step", "step": step, "params": params, "library": library}, label, pid)


def render(text, ctx: dict | None, where: str = "", pid: str = "") -> str:
    """A text filled in with ctx; None: with stand-ins for an alert's names."""
    from . import pipeline_templates as T
    if not T.has_template(text):
        return text
    return _ask({"do": "text", "text": text, "ctx": ctx}, where, pid)


# ── the process itself ────────────────────────────────────────────────────
def _serve():
    import importlib.util
    import resource
    resource.setrlimit(resource.RLIMIT_AS, (MEMORY, MEMORY))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    spec = importlib.util.spec_from_file_location("pipeline_templates", os.path.join(os.path.dirname(os.path.abspath(__file__)), "pipeline_templates.py"))
    T = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(T)
    came, out = sys.stdin.buffer, sys.stdout.buffer
    out.write(b"here")
    out.flush()
    while True:
        head = came.read(8)
        if len(head) < 8:
            return
        data = came.read(struct.unpack(">Q", head)[0])
        try:
            job = pickle.loads(data)                                       # noqa: S301 — (from Studio)
        except (ImportError, AttributeError):                              # (a value of a kind only Studio has)
            answer = json.dumps({"problem": "it has a value a template can't use"}).encode()
            out.write(struct.pack(">Q", len(answer)) + answer)
            out.flush()
            continue
        where, seconds = job["where"], job["seconds"]
        try:
            if job["do"] == "names":
                got = T._within(seconds, lambda: sorted(T.names(job["text"])))
            elif job["do"] == "step":
                got = T.render_step(job["step"], {**T.check_context(job["params"]), "library": job["library"]}, where, seconds=seconds)
            else:
                ctx = job["ctx"]
                if ctx is None:
                    ctx = {"alert": "x", "count": 1, "row": T.Anything(), "rows": [T.Anything()]}
                got = T.render(job["text"], ctx, where, seconds)
            answer = json.dumps({"answer": got}).encode()
            if len(answer) > MOST:
                raise MemoryError
        except T.TemplateProblem as e:
            answer = json.dumps({"problem": str(e)[:2000]}).encode()
        except MemoryError:                                                # (what it holds goes with it)
            return
        except Exception as e:                                             # noqa: BLE001 — a template's own fault (1/0, a recursion)
            answer = json.dumps({"problem": f"{where + ': ' if where else ''}{type(e).__name__}: {str(e)[:500]}"}).encode()
        out.write(struct.pack(">Q", len(answer)) + answer)
        out.flush()


if __name__ == "__main__":
    _serve()

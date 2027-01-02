"""People's SQL on the eventhouse and on SQL databases, in processes of their own (dbwork.py): a database sends a whole result, or one
value of a gigabyte, before the first row can be looked at. There it has MEMORY, and only that process ends. Processes are started as
they're needed, up to AT_ONCE (a person or workspace has EACH), and KEPT of them wait for the next query, for a few minutes."""
import asyncio
import os
import pickle
import struct
import time
import weakref

from . import templatebox

AT_ONCE, EACH, KEPT, IDLE = 12, 4, 2, 300
MOST = 250_000_000                    # bytes of an answer


class _Box(templatebox._Box):
    program = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dbwork.py")
    used = 0.0

    def _ask(self, job: bytes, seconds: float) -> dict:
        try:
            end = time.monotonic() + seconds + templatebox.GRACE
            self._write(struct.pack(">Q", len(job)) + job, end)
            n = struct.unpack(">Q", self._read(8, end))[0]
            if n > MOST:
                raise EOFError
            return pickle.loads(self._read(n, end))        # noqa: S301 — (from Studio's own program, which runs nothing of people's)
        except TimeoutError:
            self.stop()
            return {"problem": f"It took longer than {seconds:g} seconds."}
        except (EOFError, OSError):
            self.stop()
            return {"large": True}
        finally:
            self.used = time.monotonic()


_idle: list[_Box] = []
_loops: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, tuple]" = weakref.WeakKeyDictionary()


def _rest(box: _Box):
    if box in _idle and time.monotonic() - box.used >= IDLE - 1:
        _idle.remove(box)
        box.stop()


async def run(who: str, job: dict, seconds: float) -> tuple[list[str], list[tuple], str]:
    """(columns, rows, what was done) of job (dbwork.answer). Failed: the database's message; BadLogin; ApiError."""
    from .services import TOO_LARGE, ApiError
    loop = asyncio.get_running_loop()
    if loop not in _loops:
        _loops[loop] = (asyncio.Semaphore(AT_ONCE), weakref.WeakValueDictionary())
    turns, lines = _loops[loop]
    line = lines.get(who)
    if line is None:
        line = lines[who] = asyncio.Semaphore(EACH)
    async with line, turns:
        box = _idle.pop() if _idle else _Box()

        def go():
            try:
                return box.ask(pickle.dumps(job), seconds)[0]
            finally:                                       # (here: also when nobody waits for the answer any more)
                if len(_idle) < KEPT and box.p is not None:
                    _idle.append(box)
                else:
                    box.stop()
        got = await asyncio.to_thread(go)
        loop.call_later(IDLE, _rest, box)
    if got.get("large"):
        raise ApiError(TOO_LARGE)
    if "problem" in got:
        raise Failed(got["problem"])
    if got.get("login"):
        raise BadLogin(got["login"])
    return got["cols"], got["rows"], got.get("done") or ""


class BadLogin(Exception):
    """The database didn't let the login in."""


class Failed(Exception):
    """The query failed: the database's message."""

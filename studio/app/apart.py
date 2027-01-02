"""Notebooks as pages, made in processes of their own (apartwork.py): a cell of brackets or a large output can keep the libraries that
do it busy for minutes inside one call, in which a thread would stop Studio for everybody. Here a page has SECONDS and MEMORY, and only
its process ends. There are AT_ONCE of them, a person has one at a time, and one that isn't used for IDLE seconds stops."""
import asyncio
import os
import pickle
import struct
import time
import weakref

from . import templatebox

AT_ONCE, SECONDS, IDLE = 2, 20.0, 300
MOST = 250_000_000                    # bytes of a page


class _Box(templatebox._Box):
    program = os.path.join(os.path.dirname(os.path.abspath(__file__)), "apartwork.py")
    used = 0.0

    def _ask(self, job: bytes, seconds: float) -> dict:
        self.used = time.monotonic()
        try:
            end = self.used + seconds + templatebox.GRACE
            self._write(struct.pack(">Q", len(job)) + job, end)
            ok, n = struct.unpack(">BQ", self._read(9, end))
            if n > MOST:
                raise EOFError
            said = self._read(n, end)
            return {"page": said} if ok else {"problem": said.decode("utf-8", "replace")}
        except TimeoutError:
            self.stop()
            return {"problem": f"it takes longer than {seconds:g} s to make"}
        except (EOFError, OSError):
            self.stop()
            return {"problem": "it takes too much memory to make"}
        finally:
            self.used = time.monotonic()

    def rest(self):
        """Stop when nobody used it lately."""
        if self.p is not None and time.monotonic() - self.used >= IDLE - 1 and self.lock.acquire(blocking=False):
            try:
                self.stop()
            finally:
                self.lock.release()


_boxes = [_Box() for _ in range(AT_ONCE)]
_loops: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, tuple]" = weakref.WeakKeyDictionary()


async def page(who: str, what: str, raw: bytes, **k) -> str:
    """runoutput.<what>(raw, **k) for a person; ApiError when it can't be made."""
    from .services import ApiError
    loop = asyncio.get_running_loop()
    if loop not in _loops:
        _loops[loop] = (asyncio.Semaphore(AT_ONCE), list(_boxes), weakref.WeakValueDictionary())
    turns, free, lines = _loops[loop]
    line = lines.get(who)
    if line is None:
        line = lines[who] = asyncio.Lock()
    async with line, turns:
        box = free.pop()                                   # (the one used last: the other may rest)
        try:
            got, _ = await asyncio.to_thread(lambda: box.ask(pickle.dumps((what, raw, k)), SECONDS))
        finally:
            free.append(box)
            loop.call_later(IDLE, box.rest)
    if "problem" in got:
        raise ApiError(f"This notebook can't be shown as a page: {got['problem']}. Open the notebook itself to see it.")
    return got["page"].decode("utf-8", "replace")

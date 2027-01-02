"""One safeguard for everybody's Studio. Studio answers all requests in one event loop, and a single piece of work that doesn't give way
keeps everybody waiting. Work isn't limited beforehand; when it has kept everybody waiting for STUDIO_MAX_BLOCK seconds (60; 0: never)
it's interrupted, and the person who asked is told. The admin changes it in .env (docs/operate.md)."""
import asyncio
import logging
import os
import signal
import threading
import traceback

from .errors import ApiError

log = logging.getLogger("uvicorn.error")


def seconds() -> float:
    try:
        return max(0.0, float(os.environ.get("STUDIO_MAX_BLOCK") or 60))
    except ValueError:
        return 60.0


class Blocked(ApiError):
    def __init__(self, after: float):
        super().__init__(f"This was stopped: it kept everybody on this server waiting for {after:g} seconds. Try it with less at once, or ask the "
                         "platform admin to allow more time (STUDIO_MAX_BLOCK).")


class Watchdog:
    """The loop winds the timer again and again; it only goes off when the loop doesn't get to it. (The system's timer, not a thread:
    a slow text search or sort holds Python's lock, and no thread would run.)"""

    def __init__(self, after: float):
        self.after = after

    async def _beats(self):
        while True:
            signal.setitimer(signal.ITIMER_REAL, self.after)
            await asyncio.sleep(min(1.0, self.after / 4))

    def _stop(self, _sig, frame):
        """In the loop's thread, between two steps of whatever runs there: only a task's work is interrupted, never the loop itself."""
        try:
            task = asyncio.current_task()
        except RuntimeError:
            task = None
        signal.setitimer(signal.ITIMER_REAL, self.after if task else min(1.0, self.after))       # (again, when the work goes on regardless)
        if task is None:
            return
        log.warning("studio: interrupted after %g s of keeping everybody waiting:\n%s", self.after, "".join(traceback.format_stack(frame, 12)))
        raise Blocked(self.after)

    def start(self):
        self.was = signal.signal(signal.SIGALRM, self._stop)
        self.task = asyncio.get_running_loop().create_task(self._beats())

    def stop(self):
        self.task.cancel()
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, self.was)


def start() -> Watchdog | None:
    """Started with Studio. None when it's off, or outside the main thread (tests)."""
    if not (after := seconds()) or threading.current_thread() is not threading.main_thread():
        return None
    w = Watchdog(after)
    w.start()
    return w

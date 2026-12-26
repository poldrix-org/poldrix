"""A run's turn on a connection with limits: Studio hands out the slots (studio/app/sourceguard.py), because other runs and
people use the same database. Kept alive while the run reads, given back after, lapsing by itself if the run dies."""
import threading
import time
from contextlib import contextmanager

WAIT = 3600                                                # (a step's own time limit usually comes first)
KEEP = 30


class Turn:
    """ask(op, body): the call to Studio; fail: the exception a step fails with."""

    def __init__(self, name, limits, ask, log, fail, wait=WAIT, keep=KEEP, sleep=time.sleep):
        self.name, self.limits, self.ask, self.log, self.fail = name, limits or {}, ask, log, fail
        self.wait, self.every, self.sleep = wait, keep, sleep
        self.mine = threading.local()                      # (a query within a query of the same step shares its turn)

    @contextmanager
    def take(self):
        if not (self.limits.get("at_once") or self.limits.get("closed")) or getattr(self.mine, "has", False):
            yield
            return
        slot = self._get()
        done = threading.Event()
        if slot:
            threading.Thread(target=self._keep, args=(slot, done), daemon=True, name="poldrix-source-turn").start()
        self.mine.has = True
        try:
            yield
        finally:
            self.mine.has = False
            done.set()
            if slot:
                try:
                    self.ask("free", {"slot": slot})
                except Exception as e:                     # noqa: BLE001 — (it lapses by itself; what was read stands)
                    self.log(f"{self.name}: couldn't give its turn back: {type(e).__name__}")

    def _get(self) -> str:
        end, pause, said = time.monotonic() + self.wait, 1, False
        while True:
            r = self.ask("take", {})
            if r.get("closed"):
                raise self.fail(f"{self.name} is closed to queries until {r['closed']}: its workspace's admins keep these hours free for the system "
                                "itself. Schedule the pipeline outside them.")
            if not r.get("wait"):
                return r.get("slot") or ""
            if not said:
                self.log(f"{self.name} takes {self.limits.get('at_once')} at once and they're busy: waiting for a turn")
                said = True
            if time.monotonic() + pause > end:
                raise self.fail(f"{self.name}: no turn came free in {int(self.wait // 60)} minutes ({self.limits.get('at_once')} at once is its limit)")
            self.sleep(pause)
            pause = min(pause * 1.5, 15)

    def _keep(self, slot, done):
        while not done.wait(self.every):
            try:
                self.ask("keep", {"slot": slot})
            except Exception:                              # noqa: BLE001 — (tried again; Studio may be restarting)
                pass

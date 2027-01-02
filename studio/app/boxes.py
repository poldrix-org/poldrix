"""Programs Studio keeps beside itself for work that may take a great deal of memory (apart.py: notebooks as pages; dbapart.py: people's
SQL on databases). Such work isn't refused beforehand: it's tried, and when it runs out of memory only that program ends. How much a
program may take is a share of what Studio's container has (STUDIO_MEM_LIMIT), so a larger server does more."""
import os
import select
import struct
import subprocess
import sys
import threading
import time

GRACE = 1.5                           # seconds on top of a job's own time; and then it's ended


def memory(share: float, least: int = 400 * 2**20) -> int:
    """Bytes a program may take: a share of the container's limit, or of the machine's memory when it has none."""
    have = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    try:
        with open("/sys/fs/cgroup/memory.max") as f:
            have = min(have, int(f.read()))
    except (OSError, ValueError):                          # ("max": no limit)
        pass
    return max(least, int(have * share))


def _ready(f, what: int, seconds: float) -> bool:
    """(poll: select can't wait for a file whose number is over 1,023)"""
    p = select.poll()
    p.register(f, what)
    return bool(p.poll(max(0, seconds) * 1000))


class Box:
    program, share = "", 0.5

    def __init__(self):
        self.lock, self.p = threading.Lock(), None

    def _start(self):
        self.p = subprocess.Popen([sys.executable, "-I", self.program, str(memory(self.share))], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.DEVNULL, env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "HOME": "/nonexistent"}, cwd="/", bufsize=0)
        os.set_blocking(self.p.stdin.fileno(), False)
        if self._read(4, time.monotonic() + 20) != b"here":
            raise OSError("the program didn't start")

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

    def send(self, job: bytes, end: float):
        self._write(struct.pack(">Q", len(job)) + job, end)

    def ask(self, job: bytes, seconds: float) -> dict:
        with self.lock:
            if self.p is None or self.p.poll() is not None:
                self.stop()
                try:
                    self._start()
                except (TimeoutError, EOFError, OSError):
                    self.stop()
                    return {"problem": "it can't be done now: try again"}
            try:
                return self._ask(job, seconds)
            except BaseException:                          # (whatever it was: an answer left behind would be the next one's)
                self.stop()
                raise

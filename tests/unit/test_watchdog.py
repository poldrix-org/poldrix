"""The one safeguard (watchdog.py): work that keeps everybody waiting is interrupted, and nothing else is."""
import asyncio
import re
import time

import pytest

from app import watchdog


@pytest.fixture(params=["asyncio", "uvloop"])
def run(request):
    if request.param == "uvloop":
        return __import__("uvloop").run
    return asyncio.run


def _busy(seconds):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        sum(range(1000))


def test_it_stops_what_blocks_everybody_and_the_rest_goes_on(run):
    async def main():
        w = watchdog.Watchdog(0.4)
        w.start()
        try:
            await asyncio.sleep(0.1)
            other = asyncio.create_task(asyncio.sleep(0.2, "fine"))
            for block in (lambda: _busy(20), lambda: time.sleep(20), lambda: re.match(r"(a|a)*$", "a" * 60 + "b")):
                async def one(block=block):
                    block()
                t = time.monotonic()
                with pytest.raises(watchdog.Blocked, match="STUDIO_MAX_BLOCK"):
                    await asyncio.create_task(one())
                assert time.monotonic() - t < 5
            assert await other == "fine"
            await asyncio.sleep(1)                         # (nothing blocks: nothing is stopped, however long it takes)
            await asyncio.to_thread(time.sleep, 1)
        finally:
            w.stop()
    run(main())


def test_work_that_swallows_it_is_stopped_again(run):
    async def main():
        w = watchdog.Watchdog(0.3)
        w.start()
        seen = 0
        try:
            await asyncio.sleep(0.1)
            for _ in range(2):
                try:
                    _busy(20)
                except Exception:                          # noqa: BLE001
                    seen += 1
        finally:
            w.stop()
        assert seen == 2
    run(main())


def test_its_setting(monkeypatch):
    for v, n in (("", 60), ("5", 5), ("0", 0), ("x", 60), ("-1", 0)):
        monkeypatch.setenv("STUDIO_MAX_BLOCK", v)
        assert watchdog.seconds() == n
    monkeypatch.setenv("STUDIO_MAX_BLOCK", "0")
    assert watchdog.start() is None

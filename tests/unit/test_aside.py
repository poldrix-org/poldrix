"""Slow work beside the event loop, and the sizes of what's shown."""
import asyncio
import json
import time

import pytest

from app import apart, aside, products
from app.services import ApiError


def test_others_go_on_while_something_slow_runs():
    async def main():
        ticks = 0
        slow = asyncio.gather(*(aside.aside(time.sleep, 0.3) for _ in range(4)))
        while not slow.done():
            ticks += 1
            await asyncio.sleep(0.01)
        return ticks
    t = time.monotonic()
    assert asyncio.run(main()) > 20 and time.monotonic() - t > 0.55                     # (two at a time)
    assert asyncio.run(aside.aside(lambda: 3)) == 3                                     # (and in another loop)


def _nb(*cells) -> bytes:
    return json.dumps({"nbformat": 4, "nbformat_minor": 4, "metadata": {}, "cells": [
        {"cell_type": k, "metadata": {}, "source": s, **({"outputs": [], "execution_count": None} if k == "code" else {})} for k, s in cells]}).encode()


def test_a_notebooks_page_is_made_apart(monkeypatch):
    """A cell that keeps the library busy inside one call: others go on, and it ends."""
    monkeypatch.setattr(apart, "SECONDS", 4.0)

    async def main():
        good = await apart.page("ann", "plain", _nb(("markdown", "# Hello"), ("code", "x = 1")))
        worst, bad = 0.0, asyncio.ensure_future(apart.page("bob", "plain", _nb(("markdown", "[" * 150_000))))
        other = asyncio.ensure_future(apart.page("ann", "plain", _nb(("code", "y = 2"))))
        while not bad.done():
            t = time.monotonic()
            await asyncio.sleep(0.01)
            worst = max(worst, time.monotonic() - t)
        with pytest.raises(ApiError, match="takes longer"):
            await bad
        with pytest.raises(ApiError, match="can't be shown"):
            await apart.page("bob", "plain", b"not a notebook")
        run = await apart.page("bob", "render", _nb(("code", "z = 3")), name="n", run_id="r" * 12, started="", back="/b", here="/h", with_code=True)
        return good, await other, run, worst
    good, other, run, worst = asyncio.run(main())
    assert "Hello" in good and "y" in other and "px-head" in run and worst < 1.5
    for b in apart._boxes:
        b.stop()


def test_names_like_the_gone_ones_only_so_far(monkeypatch):
    old = [[f"customer_total_{i}", "bigint"] for i in range(600)]
    monkeypatch.setattr(products, "latest", lambda pid: {"tables": [{"table": "t", "columns": old}]})
    monkeypatch.setattr(products, "interface", lambda p: {"t": [[f"customer_sum_{i}", "bigint"] for i in range(600)]})
    t = time.process_time()
    got = products.gaps({"id": 1})
    assert len(got) == 600 and got[0]["suggest"] and not got[-1]["suggest"] and time.process_time() - t < 4

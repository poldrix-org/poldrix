"""Slow work beside the event loop, and the sizes of what's shown."""
import asyncio
import json
import time

from app import aside, products, productmigrate, runoutput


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


def test_a_long_notebook_is_cut(monkeypatch):
    monkeypatch.setattr(runoutput, "MOST_CODE", 100)
    code = lambda s: {"cell_type": "code", "metadata": {}, "source": s, "outputs": [], "execution_count": None}      # noqa: E731
    nb = {"nbformat": 4, "nbformat_minor": 4, "metadata": {}, "cells": [code("first = 1"), code("b = 2\n" * 50), code("last_one = 3")]}
    html = runoutput.plain(json.dumps(nb).encode())
    assert "first" in html and "isn't shown here" in html.replace("&#39;", "'") and "last_one" not in html


def test_a_long_difference_isnt_worked_out():
    assert productmigrate.diff("a\n" * 5000, "b\n" * 5000).startswith("Too long") and "+b" in productmigrate.diff("a", "b")


def test_names_like_the_gone_ones_only_so_far(monkeypatch):
    old = [[f"customer_total_{i}", "bigint"] for i in range(600)]
    monkeypatch.setattr(products, "latest", lambda pid: {"tables": [{"table": "t", "columns": old}]})
    monkeypatch.setattr(products, "interface", lambda p: {"t": [[f"customer_sum_{i}", "bigint"] for i in range(600)]})
    t = time.process_time()
    got = products.gaps({"id": 1})
    assert len(got) == 600 and got[0]["suggest"] and not got[-1]["suggest"] and time.process_time() - t < 4

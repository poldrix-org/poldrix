"""Slow work beside the event loop, and the sizes of what's shown."""
import asyncio
import json
import time

import pytest

from app import apart, aside, definitions, linediff, products, productmigrate, runoutput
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


def test_a_long_notebook_is_cut(monkeypatch):
    monkeypatch.setattr(runoutput, "MOST_CODE", 100)
    code = lambda s: {"cell_type": "code", "metadata": {}, "source": s, "outputs": [], "execution_count": None}      # noqa: E731
    nb = {"nbformat": 4, "nbformat_minor": 4, "metadata": {}, "cells": [code("first = 1"), code("b = 2\n" * 50), code("last_one = 3")]}
    html = runoutput.plain(json.dumps(nb).encode())
    assert "first" in html and "isn't shown here" in html.replace("&#39;", "'") and "last_one" not in html


def _unlike(n: int) -> tuple[list[str], list[str]]:
    """Two texts that take longest to compare: every second line one of a few, the others each text's own."""
    return tuple([x for i in range(n // 2) for x in (f"s{i * m % (n // 90)}", f"{w}{i}")] for m, w in ((1, "a"), (7, "b")))


def test_differences_are_difflibs_and_end_in_time():
    import difflib
    import random
    rnd = random.Random(1)
    for _ in range(300):
        a = [rnd.choice("abcdef") for _ in range(rnd.randint(0, 30))]
        b = [x for x in a if rnd.random() > 0.2] + [rnd.choice("xyz") for _ in range(rnd.randint(0, 3))]
        for n in (0, 1, 3):
            assert linediff.unified(a, b, "x", "y", n) == list(difflib.unified_diff(a, b, "x", "y", n=n, lineterm=""))
    a, b = _unlike(16_000)
    t = time.monotonic()
    with pytest.raises(linediff.TooLong):
        linediff.unified(a, b)
    assert time.monotonic() - t < 6
    with pytest.raises(linediff.TooLong):
        linediff.unified(["a"] * 30_000, ["b"])
    a, b = "\n".join(a), "\n".join(b)
    assert productmigrate.diff(a, b).startswith("Too long") and "+b" in productmigrate.diff("a", "b")
    assert definitions.diff(b"a\nb", b"a\nc") == [(" ", "a"), ("-", "c"), ("+", "b")] or definitions.diff(b"a\nb", b"a\nc")[0][0] == "@"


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

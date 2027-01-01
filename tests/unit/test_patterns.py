"""Regular expressions on text other people write: Python can't stop one halfway, so a pattern that runs away on forty spaces
stops every page of Studio. Every pattern in the code, on short texts made to make it try again and again."""
import ast
import re
import signal
import time
import warnings

import pytest
from support import repo_path

from app import dlp, insights, services, usedby

SEEDS = (" ", "\n", "/**/", "-- \n", "--", "a", "a ", "a.", "a,", "0", "'", '"', "(", ")", "[", "{", "{{", "\\", "`", "= ", "'a'", '"a"', " \n", "/* */ ")


def patterns():
    for top in ("studio/app", "images/pipelines"):
        for path in sorted(repo_path(top).rglob("*.py")):
            for n in ast.walk(ast.parse(path.read_text())):
                if not (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and isinstance(n.func.value, ast.Name) and n.func.value.id == "re" and n.args):
                    continue
                parts = [n.args[0]]
                while any(isinstance(p, ast.BinOp) for p in parts):                      # (a + b + c, in order)
                    parts = [x for p in parts for x in ((p.left, p.right) if isinstance(p, ast.BinOp) else (p,))]
                text = ""
                for p in parts:
                    if isinstance(p, ast.JoinedStr):
                        text += "".join(v.value if isinstance(v, ast.Constant) else "x" for v in p.values)        # (a part made at run time)
                    else:
                        text += p.value if isinstance(p, ast.Constant) and isinstance(p.value, str) else "x"
                flags = 0
                for x in ast.walk(ast.Module(body=[ast.Expr(a) for a in [*n.args[1:], *(k.value for k in n.keywords)]], type_ignores=[])):
                    if isinstance(x, ast.Attribute) and x.attr in ("I", "S", "M", "X", "IGNORECASE", "DOTALL", "MULTILINE", "VERBOSE"):
                        flags |= getattr(re, x.attr)
                try:
                    with warnings.catch_warnings():
                        warnings.simplefilter("ignore")
                        yield f"{path.name}:{n.lineno}", re.compile(text, flags)
                except re.error:                                                     # (put together at run time)
                    continue


class TooLong(Exception):
    pass


def _stop(*_):
    raise TooLong


def test_no_pattern_runs_away_on_a_short_text():
    bad, seen = [], 0
    was = signal.signal(signal.SIGALRM, _stop)
    try:
        for where, rx in patterns():
            seen += 1
            for seed in SEEDS:
                for text in (seed * 60, "a" + seed * 60 + "\x00!"):
                    signal.setitimer(signal.ITIMER_REAL, 1)
                    try:
                        rx.search(text)
                        rx.fullmatch(text)
                    except TooLong:
                        bad.append(f"{where} on {seed!r}")
                    finally:
                        signal.setitimer(signal.ITIMER_REAL, 0)
                if bad and bad[-1].startswith(where + " "):
                    break
    finally:
        signal.signal(signal.SIGALRM, was)
    assert seen > 500 and not bad, "(?>…)*+ doesn't try again: " + "; ".join(bad)


@pytest.mark.parametrize("lead", [" " * 9000, "/**/" * 2000, "-- x\n" * 1500])
def test_what_comes_before_a_statement_costs_nothing(lead):
    t = time.perf_counter()
    assert insights.writes(lead + "select 1") is None
    assert insights.writes(lead + "insert into sales.gold.orders select 1") == ("Adds to", "sales.gold.orders")
    assert not dlp._METADATA.match(lead + "select 1") and dlp._METADATA.match(lead + "describe x")
    import asyncio
    assert asyncio.run(services.about_drop(None, lead + "select 1", "", None)) is None
    insights.shape(lead + "select 1")
    usedby.refs("poldrix.environment(" * 20000)
    assert time.perf_counter() - t < 3

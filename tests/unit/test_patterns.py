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

USES = {"match", "fullmatch", "search", "findall", "finditer", "sub", "subn", "split"}
LONG = ("/* ", "-- ", " ", "\n", "a", "a.", "0", "'", '"', "(", "[", "{", "{{", "<", "https://", "a=", "a b ", "a,")
# slow on a long text, which never comes: what it reads is short, or Studio's own
SHORT = ("bestpractice.py",                              # its own docs
         "ossie.py", "modeling.py", "aifunctions.py", "dataflows.py", "observatory.py",       # a model's answer, as long as its limit
         "needs.py")                                     # cut at 500


def patterns():
    """(where, the pattern, how it's used: the method of re.x(…), or those called on the name a compiled one has)"""
    for top in ("studio/app", "images/pipelines", "images/functions"):
        for path in sorted(repo_path(top).rglob("*.py")):
            code = path.read_text()
            tree = ast.parse(code)
            named = {id(c): n.targets[0].id for n in ast.walk(tree) if isinstance(n, ast.Assign) and isinstance(n.targets[0], ast.Name) for c in ast.walk(n.value)}
            for n in ast.walk(tree):
                if not (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and isinstance(n.func.value, ast.Name)
                        and n.func.value.id in ("re", "_re") and n.args):
                    continue
                how = {n.func.attr}
                if "compile" in how:
                    how = set(re.findall(rf"\b{named[id(n)]}\.(\w+)\(", code)) & USES if id(n) in named else set()
                    how = how or {"search"}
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
                        rx = re.compile(text, flags)
                except re.error:                                                     # (put together at run time)
                    continue
                yield f"{path.name}:{n.lineno}", rx, {h if h in ("match", "fullmatch") else "search" for h in how}


class TooLong(Exception):
    pass


def _stop(*_):
    raise TooLong


def test_no_pattern_runs_away_on_a_short_text():
    bad, seen = [], 0
    was = signal.signal(signal.SIGALRM, _stop)
    try:
        for where, rx, _ in patterns():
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


def test_no_pattern_is_slow_on_a_long_text():
    """20 KB in half a second of computing: one that starts over at every character takes an hour for 2 MB."""
    bad = []
    was = signal.signal(signal.SIGVTALRM, _stop)
    try:
        for where, rx, how in patterns():
            if where.split(":")[0] in SHORT or rx.pattern.startswith('["`]?(.+?)["`]?(?:\\s+(asc|desc))'):      # (an ORDER BY, cut at 500)
                continue
            for seed in LONG:
                text = seed * (20_000 // len(seed))
                signal.setitimer(signal.ITIMER_VIRTUAL, 0.5)
                try:
                    for h in how:
                        getattr(rx, h)(text)
                except TooLong:
                    bad.append(f"{where} on {seed!r}")
                    break
                finally:
                    signal.setitimer(signal.ITIMER_VIRTUAL, 0)
    finally:
        signal.signal(signal.SIGVTALRM, was)
    assert not bad, "starts over at every character: " + "; ".join(bad)


OWN = (r"\{.*\}", "<think>",                          # a model's answer, as long as its limit
       r"(.+\.product_",                              # a table's name
       r"/(complete|data-line",                       # a route of Studio's
       r"\(\s*\n(.*?)\n\)",                          # a table's definition as Trino writes it
       r"^([A-Za-z_][\w.]*)(?:: (.*?))? \(cell", r"\btry (\d+) of")      # cut at 20,000 (pipelines._brief)


def _least(items) -> str:
    """A short text that these parts of a pattern match (looking around aside)."""
    from re import _constants as c
    out = ""
    for op, v in items:
        if op is c.LITERAL:
            out += chr(v)
        elif op is c.NOT_LITERAL:
            out += "a" if v != ord("a") else "b"
        elif op is c.ANY:
            out += "a"
        elif op is c.IN:
            out += _one(v)
        elif op is c.BRANCH:
            out += _least(v[1][0])
        elif op is c.SUBPATTERN:
            out += _least(v[-1])
        elif op is c.ATOMIC_GROUP:
            out += _least(v)
        elif op in (c.MAX_REPEAT, c.MIN_REPEAT, c.POSSESSIVE_REPEAT):
            out += _least(v[2]) * min(max(v[0], 1), 40)
    return out


def _one(chars) -> str:
    import string
    from re import _compiler
    from re import _constants as c
    from re import _parser
    state = _parser.State()
    state.str = ""
    sub = _parser.SubPattern(state, [(c.IN, chars)])
    rx = _compiler.compile(sub, 0)
    return next((x for x in "-a0 " + string.printable if rx.match(x)), "a")


def beginnings(rx) -> set[str]:
    """What a pattern starts with, a part longer each time: repeated, each is a place to start from that leads nowhere."""
    from re import _parser
    from re import _constants as c
    out, todo = set(), [list(_parser.parse(rx.pattern, rx.flags & ~re.UNICODE))]
    while todo:
        items = todo.pop()
        for k in range(1, len(items) + 1):
            out.add(_least(items[:k]))
        for op, v in items[:3]:                                    # (each of its choices)
            if op is c.BRANCH:
                todo += [list(x) for x in v[1]]
            elif op is c.SUBPATTERN:
                todo.append(list(v[-1]))
    return {x for x in out if x and len(x) <= 200}


def test_no_pattern_is_slow_on_its_own_beginnings():
    """100 KB of what it starts with, again and again, in half a second: '<script' for one that looks for the end of a script."""
    bad = []
    was = signal.signal(signal.SIGVTALRM, _stop)
    try:
        for where, rx, how in patterns():
            if where.split(":")[0] in SHORT or where.startswith("__init__.py:") or rx.pattern.startswith(OWN):
                continue
            for seed in sorted({b + x for b in beginnings(rx) for x in ("", " ", "-", "\n")}):
                text = seed * (100_000 // len(seed))
                signal.setitimer(signal.ITIMER_VIRTUAL, 0.5)
                try:
                    for h in how:
                        getattr(rx, h)(text)
                except TooLong:
                    bad.append(f"{where} on {seed!r}")
                    break
                finally:
                    signal.setitimer(signal.ITIMER_VIRTUAL, 0)
    finally:
        signal.signal(signal.SIGVTALRM, was)
    assert not bad, "starts over again and again: " + "; ".join(bad)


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

"""SQL that would keep Studio busy for ever. sqlglot tries some constructs twice per level (array[array[…]], decimal(decimal(…)),
or functions whose translation repeats their argument): thirty levels, two hundred characters, take hours. So reading or
writing one SQL text gets MAX_CPU seconds of computing at most, and more for a long one (PER_KB, up to CEILING); all texts of
one request share BUDGET, after which each gets only what ordinary SQL of its length needs. What's written is at most MAX_OUT
long. Past that it's refused like SQL that can't be read. Imported by services.py, it holds for every use of sqlglot in Studio.
 (Ordinary SQL takes about 7 ms per KB.)"""
import asyncio
import threading
import time
import weakref

from sqlglot import generator, parser
from sqlglot.errors import ParseError
from sqlglot.expressions import Expression

from .errors import ApiError

MAX_CPU, PER_KB, CEILING = 2.0, 0.04, 6.0
WRITING = 2.5                                             # times MAX_CPU, as a tree's size isn't known beforehand
BUDGET, WINDOW = 5.0, 60                                  # per task (a request; one that goes on and on: a minute of it)
MAX_OUT = 10_000_000


class TooComplex(ApiError, ParseError):
    """Both: shown as it is where nobody catches it, and "can't be read" to those who expect sqlglot's own error."""

    def __init__(self):
        ParseError.__init__(self, "This SQL is nested too deeply or is too complex for Studio to read.")


class _Stop(Exception):                                   # (not a ParseError: sqlglot takes those as "try it another way")
    pass


_now = threading.local()


def _check():
    until = getattr(_now, "until", None)
    if until is not None and time.thread_time() > until:
        raise _Stop


_spent: "weakref.WeakKeyDictionary[asyncio.Task, list]" = weakref.WeakKeyDictionary()


def _account() -> list | None:
    """[since, seconds spent] of the task this runs in; None outside the event loop (a thread of its own stops nobody)."""
    try:
        task = asyncio.current_task()
    except RuntimeError:
        return None
    if task is None:
        return None
    acc = _spent.get(task)
    if acc is None or time.monotonic() - acc[0] > WINDOW:
        acc = _spent[task] = [time.monotonic(), 0.0]
    return acc


def _limited(cls, name):
    """The outermost call gets the time; those within share it."""
    inner = getattr(cls, name)

    def call(self, *a, **k):
        if getattr(_now, "until", None) is not None:
            return inner(self, *a, **k)
        if name == "_parse":                              # (its tokens: about five characters each)
            kb = len(k["raw_tokens"] if "raw_tokens" in k else a[1]) * 5 / 1000
            limit, least = MAX_CPU + PER_KB * kb, 0.02 + PER_KB * kb
        else:
            limit, least = MAX_CPU * WRITING, 0.1
        acc, start = _account(), time.thread_time()
        if acc:
            limit = min(limit, max(BUDGET - acc[1], least))
        _now.until = start + min(limit, CEILING)
        try:
            return inner(self, *a, **k)
        except _Stop:
            raise TooComplex from None
        finally:
            _now.until = None
            if acc:
                acc[1] += time.thread_time() - start
    setattr(cls, name, call)


def _checked(cls, name):
    inner = getattr(cls, name)

    def call(self, *a, **k):
        _check()
        out = inner(self, *a, **k)
        if name == "sql" and len(out) > MAX_OUT:          # (joining long texts takes memory, and hardly any steps)
            raise _Stop
        return out
    setattr(cls, name, call)


if not getattr(parser.Parser, "_poldrix_guard", False):    # (once, also when a test loads this module again)
    parser.Parser._poldrix_guard = True
    _limited(parser.Parser, "_parse")                     # (parse and parse_into)
    _checked(parser.Parser, "_advance")
    _limited(generator.Generator, "generate")
    _checked(generator.Generator, "sql")
    _checked(Expression, "__deepcopy__")                  # (an argument repeated at every level)

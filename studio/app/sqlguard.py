"""SQL that would keep Studio busy for ever. sqlglot tries some constructs twice per level (array[array[…]], decimal(decimal(…)),
or functions whose translation repeats their argument): thirty levels, two hundred characters, take hours. So reading or
writing one SQL text gets MAX_CPU seconds of computing at most, and more for a long one (PER_KB, up to CEILING); all texts of
one request share BUDGET, after which each gets only what ordinary SQL of its length needs, and none after REFUSALS refused
ones. All pieces of what's written for one request are at most MAX_OUT long together, and a text that's read at most LONGEST
(cutting it into words is where the time of a long one starts; LONG_TOTAL: all those over LONG of one request). Past that it's refused like SQL that can't be read. Imported by services.py, it holds for every use of sqlglot in Studio.
 (Ordinary SQL takes about 7 ms per KB.)"""
import asyncio
import contextlib
import contextvars
import gc
import threading
import time
import weakref

from sqlglot import generator, parser, tokens
from sqlglot.errors import ParseError
from sqlglot.expressions import Expression

from .errors import ApiError

MAX_CPU, PER_KB, CEILING = 2.0, 0.07, 6.0
WRITING = 2.5                                             # times MAX_CPU, as a tree's size isn't known beforehand
BUDGET, WINDOW = 5.0, 60                                  # per task (a request; one that goes on and on: a minute of it)
REFUSALS = 20
SHARE = 1.5                                               # seconds of one workspace in a loop over all of them
LONGEST, LONG, LONG_TOTAL = 500_000, 50_000, 3_000_000
MAX_CLIMB = 3_000_000                                    # steps up in trees over 100 levels deep, within one climbing() (some 0.4 µs each)
MAX_OUT = 50_000_000                                     # (ordinary SQL of 500 KB: 3 million)


class TooComplex(ApiError, ParseError):
    """Both: shown as it is where nobody catches it, and "can't be read" to those who expect sqlglot's own error."""

    def __init__(self):
        ParseError.__init__(self, "This SQL is too long, nested too deeply or too complex for Studio to read.")


class _Stop(Exception):                                   # (not a ParseError: sqlglot takes those as "try it another way")
    pass


_now = threading.local()


def _check():
    until = getattr(_now, "until", None)
    if until is not None and time.thread_time() > until:
        raise _Stop


def _collecting(phase: str, _info: dict):
    """Python clearing up memory isn't the text's doing (all of Studio's: a second or two at once), so it doesn't count."""
    if getattr(_now, "until", None) is None:
        return
    if phase == "start":
        _now.paused = time.thread_time()
    elif (since := getattr(_now, "paused", None)) is not None:
        took, _now.paused = time.thread_time() - since, None
        _now.until += took
        _now.start += took


_spent: "weakref.WeakKeyDictionary[asyncio.Task, list]" = weakref.WeakKeyDictionary()


_own: contextvars.ContextVar = contextvars.ContextVar("sqlguard_account", default=None)


@contextlib.contextmanager
def account(accounts: dict, whose: str):
    """For a loop over many workspaces: each gets a share of its own (kept in `accounts` while the loop runs), so SQL of one
    can't make another's unreadable."""
    token = _own.set(accounts.setdefault(whose, [time.monotonic(), max(0.0, BUDGET - SHARE), 0, 0, 0]))
    try:
        yield
    finally:
        _own.reset(token)


def tired() -> bool:
    """Is this request's share used up? Then that a text couldn't be read says nothing about the text: don't keep it."""
    acc = _account()
    return bool(acc) and (acc[1] >= BUDGET or acc[2] >= REFUSALS or acc[4] > LONG_TOTAL)


def _account() -> list | None:
    """[since, seconds spent, texts refused, written, read in long texts] of the task this runs in; None outside the event loop (a thread of its own stops nobody)."""
    if (acc := _own.get()) is not None:
        if time.monotonic() - acc[0] > WINDOW:
            acc[:] = [time.monotonic(), 0.0, 0, 0, 0]
        return acc
    try:
        task = asyncio.current_task()
    except RuntimeError:
        return None
    if task is None:
        return None
    acc = _spent.get(task)
    if acc is None or time.monotonic() - acc[0] > WINDOW:
        acc = _spent[task] = [time.monotonic(), 0.0, 0, 0, 0]
    return acc


def _limited(cls, name):
    """The outermost call gets the time; those within share it."""
    inner = getattr(cls, name)

    def call(self, *a, **k):
        if getattr(_now, "until", None) is not None:
            return inner(self, *a, **k)
        if name == "_parse":                              # (its tokens: about five characters each)
            kb = len(k["raw_tokens"] if "raw_tokens" in k else a[1]) * 5 / 1000
            limit, least = MAX_CPU + PER_KB * kb, 0.05 + PER_KB * kb
        else:
            limit, least = MAX_CPU * WRITING, None
        acc = _account()
        if acc:
            if acc[2] >= REFUSALS:
                raise TooComplex
            if least is None and BUDGET - acc[1] < limit:     # (by its size: some 30 µs per node, ten times that on a slow or busy server)
                least = 0.2 + 300e-6 * sum(1 for _ in a[0].walk())
            limit = min(limit, max(BUDGET - acc[1], least or 0))
        _now.start, _now.paused = time.thread_time(), None
        _now.until, _now.made = _now.start + min(limit, CEILING), acc[3] if acc else 0
        try:
            return inner(self, *a, **k)
        except _Stop:
            if acc:
                acc[2] += 1
            raise TooComplex from None
        finally:
            _now.until = None
            if acc:
                acc[1] += time.thread_time() - _now.start
                acc[3] = _now.made
    setattr(cls, name, call)


def _shorter(cls, name):
    inner = getattr(cls, name)

    def call(self, sql, *a, **k):
        if len(sql) > LONG:
            acc = _account()
            if acc:
                acc[4] += len(sql)
            if len(sql) > LONGEST or (acc and acc[4] > LONG_TOTAL):
                raise TooComplex
        return inner(self, sql, *a, **k)
    setattr(cls, name, call)


def _checked(cls, name):
    inner = getattr(cls, name)

    def call(self, *a, **k):
        _check()
        out = inner(self, *a, **k)
        if name == "sql" and getattr(_now, "until", None) is not None:       # (joining long texts takes memory, and hardly any steps)
            _now.made += len(out)
            if _now.made > MAX_OUT:
                raise _Stop
        return out
    setattr(cls, name, call)


_climbed: contextvars.ContextVar = contextvars.ContextVar("sqlguard_climbed", default=None)


@contextlib.contextmanager
def climbing():
    """a + a + a … is a tree as deep as it's long, and the library climbs it from every column: in here that ends with TooComplex
    after MAX_CLIMB steps. Only for who asks for it, and handles it: where rules are worked out, an unexpected error would be worse."""
    token = None if _climbed.get() is not None else _climbed.set([0])
    try:
        yield
    finally:
        if token is not None:
            _climbed.reset(token)


def _find_ancestor(self, *types):
    """sqlglot's own, counted within climbing()."""
    up, n = self.parent, 0
    while up and not isinstance(up, types):
        up, n = up.parent, n + 1
    if n > 100 and (steps := _climbed.get()) is not None:
        steps[0] += n
        if steps[0] > MAX_CLIMB:
            raise TooComplex
    return up


if not getattr(parser.Parser, "_poldrix_guard", False):    # (once, also when a test loads this module again)
    parser.Parser._poldrix_guard = True
    gc.callbacks.append(_collecting)
    _shorter(tokens.Tokenizer, "tokenize")
    _limited(parser.Parser, "_parse")                     # (parse and parse_into)
    _checked(parser.Parser, "_advance")
    _limited(generator.Generator, "generate")
    _checked(generator.Generator, "sql")
    Expression.find_ancestor = _find_ancestor
    _checked(Expression, "__deepcopy__")                  # (an argument repeated at every level)

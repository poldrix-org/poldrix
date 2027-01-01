"""SQL that would keep Studio busy for ever. sqlglot tries some constructs twice per level (array[array[…]], decimal(decimal(…)),
or functions whose translation repeats their argument): thirty levels, two hundred characters, take hours. So reading or
writing one SQL text gets MAX_CPU seconds of computing at most, and more for a long one (PER_KB); then it's refused like SQL that can't be read. Imported by services.py,
it holds for every use of sqlglot in Studio. (Ordinary SQL takes about 7 ms per KB.)"""
import threading
import time

from sqlglot import generator, parser
from sqlglot.errors import ParseError
from sqlglot.expressions import Expression

from .errors import ApiError

MAX_CPU, PER_KB, WRITING = 2.0, 0.04, 2.5           # (WRITING: times MAX_CPU, as a tree's size isn't known beforehand)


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


def _limited(cls, name):
    """The outermost call gets the time; those within share it."""
    inner = getattr(cls, name)

    def call(self, *a, **k):
        if getattr(_now, "until", None) is not None:
            return inner(self, *a, **k)
        if name == "_parse":                              # (its tokens: about five characters each)
            tokens = k["raw_tokens"] if "raw_tokens" in k else a[1]
            limit = MAX_CPU + PER_KB * len(tokens) * 5 / 1000
        else:
            limit = MAX_CPU * WRITING
        _now.until = time.thread_time() + limit
        try:
            return inner(self, *a, **k)
        except _Stop:
            raise TooComplex from None
        finally:
            _now.until = None
    setattr(cls, name, call)


def _checked(cls, name):
    inner = getattr(cls, name)

    def call(self, *a, **k):
        _check()
        return inner(self, *a, **k)
    setattr(cls, name, call)


if not getattr(parser.Parser, "_poldrix_guard", False):    # (once, also when a test loads this module again)
    parser.Parser._poldrix_guard = True
    _limited(parser.Parser, "_parse")                     # (parse and parse_into)
    _checked(parser.Parser, "_advance")
    _limited(generator.Generator, "generate")
    _checked(generator.Generator, "sql")
    _checked(Expression, "__deepcopy__")                  # (an argument repeated at every level)

"""Lists that pages show, kept for a moment: a lakehouse's tables, the catalog, a model's columns (LISTS seconds) and what's in a
workspace (COUNTS seconds). Each person has their own, as they may see it. Whatever Studio changes empties them all at once (forget);
a change made elsewhere (a notebook, a pipeline's container) shows when the time is up. Only for showing: what a change is decided
on asks again."""
import copy
import re
import time

LISTS, COUNTS = 30, 60
MOST = 2000
_kept: dict = {}
_turn = 0                        # (goes up with every change: an answer that was on its way during one isn't kept)
CHANGES = re.compile(r"\b(create|drop|alter|call|execute)\b", re.I)


def forget() -> None:
    global _turn
    _turn += 1
    _kept.clear()


class Partial(list):
    """A list that misses something for now (a service was away): shown, not kept."""


async def kept(key: tuple, seconds: float, ask):
    """What `ask()` (a coroutine function) answers, or answered under this key in the last `seconds`. The caller may change what it gets."""
    hit = _kept.get(key)
    if hit and hit[0] > time.monotonic():
        return copy.deepcopy(hit[1])
    turn = _turn
    got = await ask()
    if turn == _turn and not isinstance(got, Partial):
        if len(_kept) >= MOST:
            _kept.clear()
        _kept[key] = (time.monotonic() + seconds, copy.deepcopy(got))
    return got

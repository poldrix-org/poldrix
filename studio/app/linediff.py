"""What changed between two texts, line by line, in a limited time: comparing lines takes up to their number to the third power, and a
text of a few kilobytes can be written so that it does."""
import difflib
import time

MOST, SECONDS = 20_000, 2.0           # lines of a text; for one comparison


class TooLong(Exception):
    pass


class _Timed(difflib.SequenceMatcher):
    def __init__(self, a, b, until: float):
        self.until = until
        super().__init__(None, a, b)

    def find_longest_match(self, *a, **k):                 # (each of these is short: there are many)
        if time.monotonic() > self.until:
            raise TooLong
        return super().find_longest_match(*a, **k)


def unified(a: list[str], b: list[str], old: str = "", new: str = "", n: int = 3, until: float | None = None) -> list[str]:
    """difflib.unified_diff's lines (without line ends); TooLong when it can't be done by `until` (time.monotonic(); SECONDS from now)."""
    if max(len(a), len(b)) > MOST:
        raise TooLong
    until = time.monotonic() + SECONDS if until is None else until
    if time.monotonic() > until:
        raise TooLong
    if a == b:
        return []

    def span(start, stop):
        length = stop - start
        return f"{start + 1}" if length == 1 else f"{start + 1 if length else start},{length}"
    out = []
    for group in _Timed(a, b, until).get_grouped_opcodes(n):
        if not out:
            out += [f"--- {old}", f"+++ {new}"]
        out.append(f"@@ -{span(group[0][1], group[-1][2])} +{span(group[0][3], group[-1][4])} @@")
        for tag, i1, i2, j1, j2 in group:
            if tag == "equal":
                out += [" " + x for x in a[i1:i2]]
            else:
                out += ["-" + x for x in a[i1:i2]] + ["+" + x for x in b[j1:j2]]
    return out

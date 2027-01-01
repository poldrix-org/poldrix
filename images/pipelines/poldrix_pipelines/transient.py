"""Statements tried again after a passing hiccup of the engine (no step settings needed).

An eventhouse statement (RisingWave, through Studio) or a lakehouse statement (Trino) that fails with an error known to be
transient is tried again, up to twice (after 3 s, then 10 s), but only when running it again is safe: it reads
(SELECT, WITH … SELECT, SHOW, EXPLAIN, DESCRIBE, VALUES), refreshes (FLUSH, REFRESH) or deletes (a DELETE run twice leaves
the same rows). An INSERT, UPDATE, MERGE or anything else is tried again only when its step says "idempotent": true
("Safe to run again" in the editor). A step's own retries come on top of this (they run the whole step again).

The list of transient errors is here and only here: small on purpose. An error not on it fails the statement at once.
(This module has no dependencies, so Studio's tests load it from its file.)
"""
import re
import time

WAITS = (3, 10)                    # seconds before the 2nd and the 3rd try

# error texts (case-insensitive) that mean "the engine had a hiccup, the statement itself is fine"
TRANSIENT = {
    "eventhouse": (
        r"table reader closed",             # RisingWave closed a batch query's reader (storage reads failing, e.g. too many open files)
        r"\(temporary\)",                    # RisingWave/OpenDAL: "read failed Unexpected (temporary)"
        r"connection reset",
        r"connection closed",
        r"under recovery",                  # RisingWave: "cluster is under recovery"
        r"bad gateway",
        r"\b(?:http|error|status)\W{0,3}50[23]\b",   # Studio's proxy: 502 / 503 (after the wait for a Studio restart)
        r"service unavailable",
    ),
    "trino": (
        r"communications link",             # Trino ↔ the metastore's database
        r"query_queue_full",
        r"worker\b.*\bunreachable|unreachable\b.*\bworker",   # "worker … is unreachable", REMOTE_HOST_GONE
        r"remote_host_gone|too_many_requests_failed",
        r"internal_error.*\bretry|retry.*internal_error",
        r"\b(?:http|error|status)\W{0,3}50[23]\b",
        r"bad gateway|service unavailable",
        r"connection reset|connection aborted|remotedisconnected",
    ),
}
_RE = {k: re.compile("|".join(v), re.I | re.S) for k, v in TRANSIENT.items()}


def is_transient(engine: str, error) -> bool:
    """Is this error (an exception or its text) on the engine's list?"""
    text = error if isinstance(error, str) else _text(error)
    return bool(_RE[engine].search(text or ""))


def _text(e) -> str:
    """An exception as matched and logged: its `transient_text` when it has one (a runner's error naming what failed
    first, whose label may hold any text), else its type and message."""
    return getattr(e, "transient_text", None) or f"{type(e).__name__}: {e}"


def _code(sql: str) -> str:
    """The statement without comments and string literals (their words don't count)."""
    sql = re.sub(r"--[^\n]*|/\*.*?(?:\*/|\Z)", " ", sql or "", flags=re.S)
    return re.sub(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"", "''", sql)


READING = ("select", "show", "explain", "describe", "desc", "values", "table", "flush", "refresh", "delete")
WRITING = re.compile(r"\b(insert|update|merge|upsert|create|drop|alter|truncate|grant|revoke|call|execute|exec|copy|set)\b", re.I)


def safe_to_repeat(sql: str, idempotent=False) -> bool:
    """May the statement run again after it failed? Reads, refreshes and deletes may; anything else only when its step
    is marked idempotent ("Safe to run again")."""
    if idempotent:
        return True
    code = _code(sql).strip().lstrip("(").strip()
    first = (re.match(r"\w+", code) or [""])[0].lower()
    if first == "explain":
        rest = re.sub(r"^explain\s+(\([^)]*\)\s*)?", "", code, flags=re.I)
        if re.match(r"analy[sz]e\b", rest, re.I):          # EXPLAIN ANALYZE runs the statement
            return safe_to_repeat(re.sub(r"^analy[sz]e\s+(verbose\s+)?", "", rest, flags=re.I))
        return True
    if first == "with":
        return not WRITING.search(code) and not re.search(r"\bdelete\b", code, re.I)
    if first in ("select", "values", "table"):
        return not re.search(r"\binto\b", code, re.I)          # (SELECT … INTO makes a table)
    return first in READING


def truthy(v) -> bool:
    return str(v or "").strip().lower() in ("true", "1", "yes", "on")


def run(fn, *, engine: str, sql: str, idempotent=False, log=None, label: str = "", redact=lambda s: s, sleep=time.sleep):
    """fn() with up to len(WAITS) more tries when it fails with a transient error and the statement may run again.
    Each retry is logged: "retried after: <error> (attempt 2 of 3)"."""
    tries = len(WAITS) + 1
    for attempt in range(1, tries + 1):
        try:
            return fn()
        except Exception as e:                       # noqa: BLE001 — re-raised unless it's on the list
            if attempt >= tries or not is_transient(engine, e) or not safe_to_repeat(sql, truthy(idempotent)):
                raise
            if log:
                log(f"{label + ': ' if label else ''}retried after: {redact(' '.join(_text(e).split()))[:300]} (attempt {attempt + 1} of {tries})")
            sleep(WAITS[attempt - 1])


# ── fetching over the network ───────────────────────────────────────────────────────────────────────────────────────
FETCH_WAITS = (2, 5, 10, 20, 30)          # seconds before the 2nd to the 6th try: a connection that's away for a minute


def definite(e) -> bool:
    """An error that another try won't change: the server said no (404, 403, …), the address isn't one, no permission."""
    status = getattr(getattr(e, "response", None), "status_code", None)
    if isinstance(status, int):
        return 400 <= status < 500 and status not in (408, 425, 429)
    return isinstance(e, (ValueError, PermissionError))          # (requests' InvalidURL, MissingSchema: ValueErrors)


def fetch(fn, *, log=None, label: str = "", again=lambda e: not definite(e), say=lambda e: f"{type(e).__name__}: {e}",
          check=lambda: None, sleep=time.sleep):
    """fn() (a read over the network, safe to repeat), tried again for about a minute while `again(error)` says it may help.
    `check` raises when the step's time is up."""
    for attempt, wait in enumerate((*FETCH_WAITS, None), start=1):
        try:
            return fn()
        except Exception as e:                       # noqa: BLE001 — re-raised unless another try may help
            check()
            if wait is None or not again(e):
                raise
            if log:
                log(f"{label + ': ' if label else ''}{' '.join(say(e).split())[:300]}; trying again in {wait} s "
                    f"(attempt {attempt + 1} of {len(FETCH_WAITS) + 1})")
            sleep(wait)

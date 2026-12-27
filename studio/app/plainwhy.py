"""Why something failed, in plain words, for the failures Studio knows; and messages cut between words, never inside one.

Monitor, Status, a workspace's Details and a lakehouse's Maintenance say it with these words; the engine's own text stays
beside them (Monitor's "Full message")."""
import re

KEEP = 1000                     # characters of an engine's message that are kept
CLASH = re.compile(r"CommitConflict|CommitFailed|commit conflict", re.I)          # (two writers at once is what a table's failed commit means)
STEPS = "rewrite|compact|expire|clean|analyze"                                    # (of maintenance.maintain)
_TABLES = re.compile(r"; (?=[\w\-]+\.[\w\-]+: )")
_STEPS = re.compile(rf"; (?=(?:{STEPS}): )")
_PART = re.compile(rf"^([\w\-]+\.[\w\-]+: )?(?:(?:{STEPS}): )?", re.S)


def cut(text: str, most: int = KEEP) -> str:
    """The text, or its first `most` characters up to a whole word, with "…"."""
    text = str(text or "")
    if len(text) <= most:
        return text
    head = text[:most]
    if not text[most].isspace() and (m := re.search(r"\s\S*$", head)) and m.start() > most // 2:       # (one endless word: cut in it)
        head = head[:m.start()]
    return head.rstrip() + "…"


def whole(text: str) -> str:
    """A maintenance message as it was kept, with "…" where one of before was cut (those kept 200 characters of a step, 250 of a table)."""
    def end(t, n):
        return t + "…" if len(t) == n and not t.endswith((".", "}", ")", "…")) else t
    out = []
    for part in _TABLES.split(str(text or "")):
        name = _PART.match(part)[1] or ""
        body = end(part[len(name):], 250)
        out.append(name + "; ".join(m[0] + end(s[m.end():], 200) if (m := re.match(rf"(?:{STEPS}): ", s)) else s for s in _STEPS.split(body)))
    return "; ".join(out)


def plain(text: str) -> str:
    """The message with what Studio knows in plain words: "events.readings: two jobs wrote to this table at the same time"."""
    text = str(text or "")
    if not CLASH.search(text):
        return text
    out = []
    for part in _TABLES.split(text):
        name = _PART.match(part)[1] or ""
        steps = _STEPS.split(part[len(name):])
        said = [s if not CLASH.search(s) else "two jobs wrote to this table at the same time" if name or re.match(rf"(?:{STEPS}): ", s)
                else "Two jobs wrote to the same table at the same time" for s in steps]
        out.append(name + "; ".join(dict.fromkeys(said)))
    return "; ".join(out)


_WHERE = re.compile(r"^line \d+:\d+: ")                                       # (Trino's place in the statement: it's in the whole message)
_NO_TABLE = re.compile(r"^(Table|Schema|Catalog|View) '([^']+)' does not exist\.?$")
_RAISED = re.compile(r"^[A-Za-z_][\w.]*(?:Error|Exception|Interrupt|Exit|Timeout|error)\b(?:: .*)?$")


def step(text: str) -> str:
    """A pipeline run's error in one line. A run keeps "failed: load" and then "load: <what went wrong>", which may be a notebook's
    whole trace: this is what went wrong, with the step's name when somebody gave it one."""
    lines = [ln.strip() for ln in str(text or "").splitlines() if ln.strip()]
    if len(lines) < 2 or not lines[0].startswith("failed: "):
        return lines[0] if lines else ""
    name, _, said = lines[1].partition(": ")
    if name not in [n.strip() for n in lines[0][len("failed: "):].split(",")] or not said:
        return lines[1]
    if re.search(r"\.ipynb failed:?$", said):                                # (its trace follows, up to the next step's: the error is its last line)
        others = tuple(f"{n.strip()}: " for n in lines[0][len("failed: "):].split(",") if n.strip() != name)
        trace = []
        for ln in lines[2:]:
            if others and ln.startswith(others):
                break
            trace.append(ln)
        said = next((ln for ln in reversed(trace) if _RAISED.match(ln)), said.rstrip(":"))
    said = _WHERE.sub("", said)
    if m := _NO_TABLE.match(said):
        said = f"{m[1]} {m[2]} doesn't exist"
    return said if re.fullmatch(r"step\d+", name) else f"{name}: {said}"

"""What older changes in a workspace's history did, in words, and which of them undo each other (the History page).

New commits say what changed in their message (localgit.message_of). Older ones say "Change lakehouse sales": their words are worked
out here from the two texts in the history, the first time they're shown, and kept (git_words: names of what changed and
hashes, never a value). A page view reads at most BYTES of texts; what's left gets its words on a later view.

Changes that undo each other are folded into one line: commits right after one another that each touch the same one item, in the
same section of it, where everything they touch goes back and forth between the same two states, and none is touched only once."""
import hashlib
import json
import re

from . import db, definitions as df, gitcmd as gc, localgit

BYTES, BLOBS = 24_000_000, 200
PLAIN = re.compile(r"^Change (?:lakehouse|pipeline|table) .+?(?P<more> and \d+ more)?$")
OURS = re.compile(r"^(?:Add|Change|Delete) \w+ ")                       # (localgit.message_of's own words: not a restore's, a version's)
SECTIONS = {"security": "Rules", "quality": "Quality checks", "descriptions": "Descriptions"}


# ── one commit ────────────────────────────────────────────────────────────
async def _touched(repo: str, shas: list[str]) -> dict[str, list[tuple[str, str, str]]]:
    """{commit: [(path, blob before, blob after)]} of commits, in one question ("" for a blob that isn't there)."""
    out = (await gc.git(repo, "diff-tree", "--stdin", "-r", "-z", "--root", "--raw", "--no-renames", "--no-abbrev", data="".join(f"{s}\n" for s in shas).encode())).decode(errors="replace")
    got, cur, parts = {s: [] for s in shas}, "", iter(out.split("\0"))
    for x in parts:
        while (m := re.match(r"^([0-9a-f]{40})\n?", x)) and m[1] in got:
            cur, x = m[1], x[m.end():]
        if x.startswith(":") and cur:
            f = x[1:].split(" ")
            got[cur].append((next(parts, ""), *("" if not b.strip("0") else b for b in (f[2], f[3]))))
    return got


async def _blobs(repo: str, shas: list[str]) -> dict[str, bytes]:
    """The texts of blobs, as far as BYTES go (in the order asked)."""
    if not shas:
        return {}
    sizes = [x.split() for x in (await gc.git(repo, "cat-file", "--batch-check", data="".join(f"{s}\n" for s in shas).encode())).decode().splitlines()]
    take, total = [], 0
    for x in sizes:
        if len(x) == 3 and x[1] == "blob" and total + int(x[2]) <= BYTES:
            take.append(x[0])
            total += int(x[2])
    out, data, at = {}, await gc.git(repo, "cat-file", "--batch", data="".join(f"{s}\n" for s in take).encode()) if take else b"", 0
    while at < len(data):
        end = data.index(b"\n", at)
        sha, _, size = data[at:end].decode().split()
        out[sha] = data[end + 1:end + 1 + int(size)]
        at = end + 2 + int(size)
    return out


def _hash(v) -> str:
    return hashlib.sha256(json.dumps(v, sort_keys=True).encode()).hexdigest()[:16]


def _parts(old: bytes | None, new: bytes | None) -> tuple[str, dict[str, list]] | None:
    """(the section, {name: [state before, state after]}) of a change to a lakehouse's text in one section only."""
    try:
        a, b = json.loads(old or b""), json.loads(new or b"")
        differ = [k for k in {*a, *b} if a.get(k) != b.get(k)]
        if len(differ) != 1 or differ[0] not in SECTIONS:
            return None
        x, y = (v if isinstance(v, dict) else dict.fromkeys(v or [], True) for v in (a.get(differ[0]), b.get(differ[0])))
        return differ[0], {k: [_hash(x[k]) if k in x else "", _hash(y[k]) if k in y else ""] for k in sorted({*x, *y}) if x.get(k) != y.get(k)}
    except (ValueError, TypeError, AttributeError):
        return None


async def words(pid: str, rows: list[dict]) -> None:
    """Give commits (localgit.commits) their words ("title", "about") and what folding needs ("did": {path, section, parts})."""
    if not rows:
        return
    marks = ",".join("?" * len(rows))
    kept = {r["sha"]: json.loads(r["words"]) for r in db.q(f"select sha, words from git_words where project_id=? and sha in ({marks})", pid, *(r["sha"] for r in rows))}
    todo = [r for r in rows if r["sha"] not in kept and (OURS.match(r["subject"]) or r["about"])]
    if todo:
        repo = gc.path(pid)
        touched = await _touched(repo, [r["sha"] for r in todo])
        want = {}
        for r in todo:
            files = touched[r["sha"]]
            plain = PLAIN.match(r["subject"]) and next((f for f in sorted(files) if f[1] and f[2] and _names(f[0], r["subject"])), None)
            read = plain or (files[0] if len(files) == 1 and df.split(files[0][0])[0] == "lakehouses" else None)
            want[r["sha"]] = (files, plain, read if read and read[1] and read[2] else None)
        blobs = await _blobs(repo, list(dict.fromkeys(b for _, _, read in want.values() if read for b in read[1:]))[:BLOBS])
        for r in todo:
            files, plain, read = want[r["sha"]]
            if read and not (read[1] in blobs and read[2] in blobs):       # (too much for one view: a later one)
                continue
            w = {}
            if plain and (text := localgit.what_changed(plain[0], blobs[plain[1]], blobs[plain[2]])):
                top, name = df.split(plain[0])
                w = {"title": " ".join(text.split())[:200] + (PLAIN.match(r["subject"])["more"] or ""), "about": f"{df.KINDS[top][1]} {name}"}
            if len(files) == 1 and df.split(files[0][0])[0]:
                path, a, b = files[0]
                section, parts = (read and df.split(path)[0] == "lakehouses" and _parts(blobs[a], blobs[b])) or ("", {"": [a, b]})
                w["did"] = {"path": path, "section": section, "parts": parts}
            db.x("insert or replace into git_words (project_id, sha, words) values (?,?,?)", pid, r["sha"], json.dumps(w))
            kept[r["sha"]] = w
    for r in rows:
        r |= kept.get(r["sha"]) or {}


def _names(path: str, subject: str) -> bool:
    top, name = df.split(path)
    return top in ("lakehouses", "pipelines", "tables") and re.match(re.escape(f"Change {df.KINDS[top][1].lower()} {name}") + r"(?: and \d+ more)?$", subject) is not None


# ── changes that undo each other ──────────────────────────────────────────
def _undone(run: list[dict]) -> bool:
    """Does everything these changes touch go back and forth between two states (each touched more than once)?"""
    seen: dict[str, list] = {}
    for r in reversed(run):                                      # (oldest first)
        for k, (a, b) in r["did"]["parts"].items():
            s = seen.setdefault(k, [a])
            if s[-1] != a:                                       # (not where the one before left it)
                return False
            s.append(b)
    return all(len(s) > 2 and len(set(s)) == 2 for s in seen.values())


def fold(rows: list[dict]) -> list[dict]:
    """The rows with each run of changes that undo each other as one: {"fold": its rows, "title", "about", "path", "section", "state"}."""
    out, i = [], 0
    while i < len(rows):
        n = 1
        if rows[i].get("did") and not rows[i]["version"]:
            same = i + 1
            while same < len(rows) and rows[same].get("did") and not rows[same]["version"] and all(rows[same]["did"][k] == rows[i]["did"][k] for k in ("path", "section")):
                same += 1
            n = next((k for k in range(same - i, 1, -1) if _undone(rows[i:i + k])), 1)
        out.append(_folded(rows[i:i + n]) if n > 1 else rows[i])
        i += n
    return out


def _folded(run: list[dict]) -> dict:
    did = run[0]["did"]
    top, item = df.split(did["path"])
    last: dict[str, str] = {}
    states: dict[str, set] = {}
    for r in run:
        for k, (a, b) in r["did"]["parts"].items():
            last.setdefault(k, b)
            states.setdefault(k, set()).update((a, b))
    onoff = all("" in s for s in states.values())
    how = "taken off and put back" if onoff and did["section"] == "security" else "removed and put back" if onoff else "changed and changed back"
    names = sorted(k.partition(".")[2] or k for k in last if k)
    if did["section"]:
        bases = {re.sub(r"__v\d+_\d+$", "", n) for n in names}
        views = len(bases) == 1 and len(names) > 1 and all(k.startswith("product_") for k in last)
        what = f"the {next(iter(bases))} product views" if views else localgit._named(names)
        title = f"{SECTIONS[did['section']]} of {what} {how}, {len(run)} changes"
        about = _listed(names) if views else f"{df.KINDS[top][1]} {item}"
    else:
        title, about = f"{df.KINDS[top][1]} {item} {how}, {len(run)} changes", ""
    return {"fold": run, "title": title, "about": about, "last": last if onoff else {}, "path": did["path"], "section": did["section"],
            "at": run[0]["at"], "first": run[-1]["at"], "names": list(dict.fromkeys(n for r in run for n in r.get("names") or [r["who"], *r["people"]]))}


def _listed(names: list[str]) -> str:
    return localgit._named(names) if len(names) > 3 else " and ".join([", ".join(names[:-1]), names[-1]] if len(names) > 1 else names)


async def now(pid: str, rows: list[dict]) -> None:
    """What folded changes left on or off, said when it is so now: "The rules are on now." (rows as fold() gives them)."""
    folds = [r for r in rows if r.get("fold") and r["last"] and r["section"]]
    if not folds:
        return
    repo = gc.path(pid)
    tree = await gc.tree(repo, await localgit.head(repo))
    blobs = await _blobs(repo, list({tree[r["path"]][0] for r in folds if r["path"] in tree}))
    for r in folds:
        try:
            v = json.loads(blobs[tree[r["path"]][0]]).get(r["section"]) or {}
        except (KeyError, ValueError, AttributeError):
            continue
        there = {k in v for k in r["last"]}
        if len(there) == 1:
            thing = {"security": "rules are", "quality": "checks are", "descriptions": "descriptions are"}[r["section"]]
            r["now"] = f"The {thing} {('on' if True in there else 'off') if r['section'] == 'security' else ('there' if True in there else 'gone')} now."


async def search(pid: str, q: str, workspaces: dict[str, str]) -> list[dict]:
    """The changes (localgit.every) about an item, a kind of item or a person, newest first: every word of q is in the names and kinds of
    what a change touched, in its own words, its version's name or the names of who made it."""
    asked = q.lower().split()
    rows = await localgit.every(pid) if asked else []
    if not rows:
        return []
    await people(pid, rows, workspaces)
    kept = {r["sha"]: json.loads(r["words"]) for r in db.q("select sha, words from git_words where project_id=?", pid)}

    def text(r):
        w, touched = kept.get(r["sha"]) or {}, []
        for f in r["files"]:
            top, name = df.split(f)
            touched.append(f"{df.KINDS[top][1]} {name}" if top else f)
        return "\n".join([r["subject"], r["version"], w.get("title") or "", w.get("about") or "", *r["names"], *touched]).lower()
    return [r for r in rows if (t := text(r)) and all(x in t for x in asked)]


async def people(pid: str, rows: list[dict], workspaces: dict[str, str]) -> None:
    """Who made each commit, by their own name: "names" (rows from localgit.commits(…, ids=True))."""
    from . import shownames
    said = await shownames.of({s for r in rows for s in r["subs"] if s}, workspaces)
    for r in rows:
        r["names"] = list(dict.fromkeys(said.get(s) if s and said.get(s) != s else n for s, n in zip(r["subs"], [r["who"], *r["people"]])))

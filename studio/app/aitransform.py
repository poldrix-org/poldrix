"""AI transforms on files (Fabric: shortcut transformations, AI): the files that land in a folder of Files (also a
shortcut's) get an AI function applied, and what it says goes into a table, a row per file or per row of a file.

* Whole files (.txt, .md, .eml, .log, .html, .xml, .json): the file's text is one text; or, with a `column`, the rows of
  tabular files (.csv, .tsv, .json lines, .parquet, .xlsx): that column's value per row, the `keep` columns carried along.
* The functions are the notebooks' AI functions (aifunctions.py: summarize, classify, sentiment, extract, translate,
  fix_grammar, generate) on the platform's model for "AI functions on text", as the one who runs it (a pipeline: the
  workspace identity), within that person's daily texts (aifunctions.MAX_TOTAL_PER_DAY).
* Each file once: a file seen before is skipped unless it changed (its earlier rows are replaced then).
* Bounded: a file's text is cut at aifunctions.MAX_TEXT characters, at most MAX_ROWS rows of a file, files over MAX_BYTES
  are skipped (a row says so), a call does about PER_CALL texts and a run (the pipeline step) at most PER_RUN; what's
  left waits for the next run. Same texts in a file are asked once.
* Private data (dlp.py): what the policy for the target table (and the source lakehouse) says. "block": e-mail addresses,
  phone numbers, IBANs, card numbers and IP addresses in a text are replaced by [email], [phone]… before it goes to the
  model; "warn": sent as they are, counted and audited; off: sent. Names and addresses in running text aren't
  recognised (as everywhere: a hint, not a guarantee); a model outside the platform needs the tenant setting anyway.
"""
import asyncio
import datetime as dt
import json
import re
import time

from . import aifunctions as af, db, lakefiles
from .services import ApiError

TEXT_FILES = (".txt", ".md", ".markdown", ".eml", ".log", ".html", ".htm", ".xml", ".json")
ROW_FILES = (".csv", ".tsv", ".json", ".jsonl", ".ndjson", ".parquet", ".xlsx")
MAX_BYTES, MAX_ROWS, PER_CALL, PER_RUN, MAX_FILES = 5 * 1024 * 1024, 300, 100, 1000, 5000
# the column each function's answer goes in (extract: one column per field)
RESULT = {"summarize": "summary", "classify": "label", "sentiment": "sentiment", "translate": "translation",
          "fix_grammar": "fixed", "generate": "response"}
OPTION_KEYS = {"labels", "fields", "to", "prompt", "instructions", "length", "column", "keep"}

SCHEMA = """
create table if not exists ai_transform_seen (catalog text, target text, source text, path text, stamp text, rows integer, at real,
  primary key (catalog, target, source, path));
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def options(raw, function: str) -> dict:
    """A step's options (JSON or a dict), checked: the function's own (labels, fields, to, prompt, instructions, length),
    column (rows of tabular files) and keep (their columns carried along)."""
    try:
        o = json.loads(raw) if isinstance(raw, str) and raw.strip() else (raw or {})
    except ValueError:
        raise ApiError("AI transform: the options are JSON.") from None
    if not isinstance(o, dict):
        raise ApiError("AI transform: the options are a JSON object.")
    if set(o) - OPTION_KEYS:
        raise ApiError(f"AI transform: unknown options {', '.join(sorted(set(o) - OPTION_KEYS))}.")
    if function not in (*RESULT, "extract"):
        raise ApiError("AI transform: the function is summarize, classify, sentiment, extract, translate, fix_grammar or generate.")
    af.prompt(function, o)                                # (raises on what the function can't take)
    if o.get("column") is not None and not isinstance(o["column"], str):
        raise ApiError("AI transform: column is a column's name.")
    keep = o.get("keep") or []
    if not isinstance(keep, list) or len(keep) > 20 or not all(isinstance(k, str) and k.strip() for k in keep):
        raise ApiError("AI transform: keep is a list of up to 20 column names.")
    if keep and not (o.get("column") or "").strip():
        raise ApiError("AI transform: keep needs a column (it's for rows of tabular files).")
    return {k: v for k, v in o.items() if v not in (None, "", [])}


def form_options(function: str, what: str, column: str = "") -> dict:
    """Options from a form's one field: labels or fields (comma-separated), a language, a prompt or instructions."""
    what, o = (what or "").strip(), {}
    if what:
        key = {"classify": "labels", "extract": "fields", "translate": "to", "generate": "prompt", "summarize": "instructions"}.get(function)
        if key:
            o[key] = [x.strip() for x in what.split(",") if x.strip()] if key in ("labels", "fields") else what
    if (column or "").strip():
        o["column"] = column.strip()
    return o


def columns(function: str, o: dict) -> list[str]:
    """The table's columns, in order."""
    out = ["file", "row"] + [f"src_{lakefiles._col(k)}" for k in o.get("keep") or []]
    out += [lakefiles._col(f) for f in af._fields(o.get("fields"))] if function == "extract" else [RESULT[function]]
    return out + ["ai_error", "processed_at"]


# ── private data in a text ─────────────────────────────────────────────────
def _candidates():
    from . import privatedata as p
    return (("email", re.compile(r"[^@\s,;<>\"'()\[\]]{1,64}@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,24}"), p.VALUES["email"]),
            ("iban", re.compile(r"\b[A-Z]{2}\d{2}(?: ?[A-Z0-9]{4}){2,7}(?: ?[A-Z0-9]{1,3})?\b"), p.iban),
            ("card", re.compile(r"\b(?:\d[ -]?){12,18}\d\b"), p.VALUES["card"]),
            ("phone", re.compile(r"(?:\+|\b00)[\d\s().-]{8,18}\d|(?:\+?1[\s.-]?)?(?:\(\d{3}\)\s?|\b\d{3}[\s.-])\d{3}[\s.-]\d{4}\b"), p.VALUES["phone"]),
            ("ip", re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b"), p.ip))


def private_values(text: str) -> tuple[str, dict[str, int]]:
    """(the text with private values replaced by [kind], {kind: how many})."""
    found: dict[str, int] = {}
    for kind, rx, ok in _candidates():
        def swap(m, kind=kind, ok=ok):
            if not ok(m.group(0)):
                return m.group(0)
            found[kind] = found.get(kind, 0) + 1
            return f"[{kind}]"
        text = rx.sub(swap, text)
    return text, found


def _policy(pid: str, catalog: str, schema: str, table: str, spid: str, scat: str) -> str:
    from . import dlp
    levels = [dlp.for_table(pid, catalog, schema, table)] + ([dlp.for_table(spid, scat, "dbo", "files")] if (spid, scat) != (pid, catalog) else [])
    return max(levels, key=dlp.LEVELS.index)


# ── the files ──────────────────────────────────────────────────────────────
def _without_code(t: str) -> str:
    """A page without its scripts and styles (one that isn't closed stays), read through once."""
    out, at, no_end = [], 0, set()
    for m in re.finditer(r"(?i)<(script|style)\b", t):
        tag = m[1].lower()
        if m.start() < at or tag in no_end:
            continue
        end = re.compile(f"(?i)</{tag}>").search(t, m.end())
        if not end:
            no_end.add(tag)
            continue
        out += [t[at:m.start()], " "]
        at = end.end()
    return "".join([*out, t[at:]])


def _text_of(data: bytes, name: str) -> str:
    t = data.decode("utf-8", errors="replace")
    if name.lower().endswith((".html", ".htm", ".xml")):
        t = _without_code(t)
        t = re.sub(r"<[^<>]+>", " ", t)
        import html
        t = html.unescape(t)
    return " ".join(t.split()) if name.lower().endswith((".html", ".htm", ".xml")) else t.strip()


def _rows_of(data: bytes, name: str, column: str, keep: list[str]) -> tuple[list[tuple[str, list]], int]:
    """([(text, kept values)], rows left out) of a tabular file."""
    t = lakefiles._to_arrow(data, name)
    names = {f: f for f in t.column_names}
    col = lakefiles._col(column)
    if col not in names:
        raise ApiError(f"no column {column!r} (it has {', '.join(t.column_names[:20])})")
    missing = [k for k in keep if lakefiles._col(k) not in names]
    if missing:
        raise ApiError(f"no column {missing[0]!r} to keep")
    n = t.num_rows
    t = t.slice(0, MAX_ROWS)
    texts = t.column(col).to_pylist()
    kept = [t.column(lakefiles._col(k)).to_pylist() for k in keep]
    return [(None if v is None else str(v), [None if k[i] is None else str(k[i]) for k in kept]) for i, v in enumerate(texts)], max(0, n - MAX_ROWS)


async def _found(user, pid: str, catalog: str, source: str, column: str) -> tuple[tuple[str, str, str], dict[str, str]]:
    """((workspace, lakehouse, path) where the source really is, {path as given under Files/: stamp})."""
    from . import objstore, shortcuts
    path = source.removeprefix("Files/")
    folder = path.endswith("/") or not path
    spid, scat, spath = await shortcuts.resolve(user, pid, catalog, path.strip("/"))
    exts = ROW_FILES if column else TEXT_FILES
    if not folder:
        size = await lakefiles.size_of(spid, scat, spath)
        return (spid, scat, spath), {path.strip("/"): f"file:{size}"} if path.lower().endswith(exts) else {}
    base = path.strip("/")
    got = await objstore.walk(lakefiles._files_key(spid, scat, spath + "/" if spath else ""), deep=True, limit=MAX_FILES)
    out = {}
    for f in got:
        if f["name"].lower().endswith(exts) and not any(x.startswith((".", "_")) for x in f["name"].split("/")):
            out[f"{base}/{f['name']}".strip("/")] = f"{f['modified'].timestamp():.0f}:{f['size']}"
    return (spid, scat, spath), out


def _seen(catalog: str, target: str, source: str) -> dict[str, str]:
    return {r["path"]: r["stamp"] for r in db.q("select path, stamp from ai_transform_seen where catalog=? and target=? and source=?", catalog, target, source)}


def _write(token: str, catalog: str, schema: str, table: str, cols: list[str], rows: list[dict], replace_file: str | None):
    import pyarrow as pa
    from pyiceberg.exceptions import NoSuchTableError
    fields = [pa.field(c, pa.int64() if c == "row" else pa.timestamp("us", tz="UTC") if c == "processed_at" else pa.string()) for c in cols]
    arrow = pa.Table.from_pylist(rows, schema=pa.schema(fields))
    cat = lakefiles._catalog(token, catalog)
    if (schema,) not in cat.list_namespaces():
        cat.create_namespace(schema)
    try:
        t = cat.load_table((schema, table))
    except NoSuchTableError:
        cat.create_table((schema, table), schema=arrow.schema).append(arrow)
        return
    have = [f.name for f in t.schema().fields]
    if have != cols:
        raise ApiError(f"{schema}.{table} has other columns ({', '.join(have[:12])}) than this transform writes ({', '.join(cols)}): "
                       "pick a new table (or drop it).")
    if replace_file:                                      # (a changed file: its earlier rows go)
        from pyiceberg.expressions import EqualTo
        t.delete(EqualTo("file", replace_file))
        t = cat.load_table((schema, table))
    t.append(arrow)


async def run(user, pid: str, catalog: str, source: str, target: str, function: str, raw_options, budget: int = PER_CALL) -> dict:
    """One call: the new or changed files of `source` (Files/<folder>/ or Files/<file>), about `budget` texts' worth,
    each file written (one commit) and remembered before the next. {"files", "rows", "errors", "left", "texts", "private"}."""
    from . import audit
    o = options(raw_options, function)
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}\.[a-z][a-z0-9_]{0,62}", target or ""):
        raise ApiError("AI transform: the table as <schema>.<table>.")
    if not source.startswith("Files/") or ".." in source.split("/") or len(source) > 1000:
        raise ApiError("AI transform: the source is Files/<folder>/ or Files/<file>.")
    schema, table = target.split(".")
    column, keep = (o.get("column") or "").strip(), o.get("keep") or []
    where, files = await _found(user, pid, catalog, source, column)
    seen = _seen(catalog, target, source)
    todo = sorted(f for f, st in files.items() if seen.get(f) != st)
    level = _policy(pid, catalog, schema, table, where[0], where[1])
    cols = columns(function, o)
    out = {"files": 0, "rows": 0, "errors": 0, "texts": 0, "private": {}, "policy": level, "skipped_rows": 0}
    base = source.removeprefix("Files/").strip("/")
    for f in todo:
        if out["texts"] >= budget:
            break
        rel = f[len(base):].strip("/") if source.endswith("/") else ""
        spath = "/".join(x for x in (where[2], rel) if x) if source.endswith("/") else where[2]
        now = dt.datetime.now(dt.timezone.utc)
        rows: list[dict] = []
        try:
            size = await lakefiles.size_of(where[0], where[1], spath)
            if size > MAX_BYTES:
                raise ApiError(f"over {MAX_BYTES // 1024 // 1024} MB: left out")
            data = await lakefiles.read(where[0], where[1], spath)
            if column:
                items, left_out = await asyncio.to_thread(_rows_of, data, f, column, keep)
                out["skipped_rows"] += left_out
            else:
                items = [(await asyncio.to_thread(_text_of, data, f), [])]
        except Exception as e:                            # noqa: BLE001 — (the file can't be read: a row says why)
            items, rows = [], [{"file": f, "row": 0, "ai_error": f"can't be read: {str(e)[:250]}", "processed_at": now}]
        answers: dict[str, dict] = {}
        texts = []
        for text, _ in items:
            if text is None or not text.strip():
                continue
            t = text[:af.MAX_TEXT]
            if level != "off":
                clean, kinds = private_values(t)
                for k, v in kinds.items():
                    out["private"][k] = out["private"].get(k, 0) + v
                if level == "block":
                    t = clean
            if t not in answers:
                answers[t] = {}
                texts.append(t)
        for i in range(0, len(texts), af.MAX_BATCH):
            part = texts[i:i + af.MAX_BATCH]
            got = await af.run(user, function, part, o)
            for t, g in zip(part, got):
                answers[t] = g
        out["texts"] += len(texts)
        for i, (text, kept) in enumerate(items, start=1):
            r = {"file": f, "row": i if column else 0, "processed_at": now}
            r.update({f"src_{lakefiles._col(k)}": v for k, v in zip(keep, kept)})
            if text is not None and text.strip():
                t = text[:af.MAX_TEXT]
                if level == "block":
                    t = private_values(t)[0]
                g = answers.get(t) or {}
                if g.get("error"):
                    r["ai_error"] = g["error"][:300]
                elif function == "extract":
                    r.update({lakefiles._col(k): v for k, v in (g.get("value") or {}).items()})
                else:
                    r[RESULT[function]] = g.get("value")
            rows.append(r)
        out["errors"] += sum(1 for r in rows if r.get("ai_error"))
        try:
            await asyncio.to_thread(_write, user.token, catalog, schema, table, cols, [{c: r.get(c) for c in cols} for r in rows],
                                    f if f in seen else None)
        except ApiError:
            raise
        except Exception as e:                            # noqa: BLE001 — PyIceberg / catalog errors: readable
            raise ApiError(f"AI transform: writing {target} failed: {e}") from e
        db.x("insert or replace into ai_transform_seen values (?,?,?,?,?,?,?)", catalog, target, source, f, files[f], len(rows), time.time())
        out["files"] += 1
        out["rows"] += len(rows)
    out["left"] = len(todo) - out["files"]
    if out["private"]:
        audit.record(user.username or "", user.sub, "pipeline", "AI transform: private data " + ("left out" if level == "block" else "sent to the model"),
                     pid, f"{catalog}/{source} → {target}"[:300], True, {"found": json.dumps(out["private"]), "policy": level})
    return out


def forget(catalog: str, target: str | None = None):
    """What was seen (the table's rows are its own): after the table is dropped, a new run starts over."""
    if target:
        db.x("delete from ai_transform_seen where catalog=? and target=?", catalog, target)
    else:
        db.x("delete from ai_transform_seen where catalog=?", catalog)


# ── a folder that keeps being transformed: a pipeline ─────────────────────
async def watch(user, pid: str, catalog: str, folder: str, target: str, function: str, raw_options) -> int:
    """A pipeline with an AI transform step on the folder, started by new files there (a file trigger; a shortcut to another
    lakehouse's folder is looked at every 15 minutes instead) and once an hour for what a run left; it runs once now."""
    from . import pipelines as pl, shortcuts, triggers
    if pl.identity(pid) is None:
        raise ApiError("AI transforms run as the workspace identity: turn pipelines on first (Settings).")
    folder = folder.strip().strip("/")
    if not folder or ".." in folder.split("/"):
        raise ApiError("Pick a folder.")
    o = options(raw_options, function)
    name = f"AI {function} {folder} into {target}"
    if pl.same_name(pid, name, None):
        raise ApiError(f"There's a pipeline called {name} already.")
    steps = [{"kind": "ai", "name": "ai", "lakehouse": catalog, "source_url": f"Files/{folder}/", "target": target, "mode": function,
              "parameters": json.dumps(o)}]
    hit = shortcuts.files_shortcut_at(catalog, folder)
    elsewhere = bool(hit and "lakehouse" in hit[0]["source"])          # (another lakehouse's files: no file trigger sees them)
    settings = {"triggers": [] if elsewhere else [{"kind": "file", "lakehouse": catalog, "folder": folder, "pattern": "*", "subfolders": True,
                                                    "runs": "batch", "quiet": 60}],
                "notify": {"on": "failure", "emails": [e] if (e := str((user.claims or {}).get("email") or "")) else []}}
    schedule = "*/15 * * * *" if elsewhere else "7 * * * *"
    try:
        pipeline_id = pl.create(pid, name, steps, schedule, user, settings)
    except ApiError:
        pipeline_id = pl.create(pid, name, steps, schedule, user, {**settings, "notify": {}})      # (mail isn't set up)
    await triggers.baseline(pid, pipeline_id)
    try:
        await pl.launch(pl.get(pid, pipeline_id), user, trigger="manual", by=user.username)
    except ApiError as e:
        print(f"studio: first run of {name}: {e}", flush=True)
    return pipeline_id

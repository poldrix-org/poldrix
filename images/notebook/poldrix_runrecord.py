"""What every MLflow run records by itself (poldrix.mlflow() switches it on): enough to say later which data, code, packages
and prompts a model came from.

Tags of the run: poldrix.tables (each table read in this session before or during the run, with the snapshot it had when it was
read), poldrix.notebook (name, version), poldrix.git, poldrix.pipeline_run, poldrix.environment, poldrix.packages (a digest; the
list itself is the run's file poldrix/packages.txt), and, when used, poldrix.prompts and poldrix.ai (the AI functions' model
and how its last check went). What couldn't be found out says "not known". Best effort throughout: nothing here fails or
stops a training; one line says so when a part is missing."""
import concurrent.futures
import functools
import hashlib
import json
import os
import sys
import threading
import time

MISSING = "not known"
MOST = 60                                                  # tables listed in the tag (a tag holds 8,000 characters)
_seen: dict = {}                                           # table -> when it was last read
_prompts: list = []
_ai: list = []
_facts: dict = {}
_last: dict = {}                                           # the run being recorded: {"client", "id"}
_said: list = []
_pool = None
_tagging = threading.Lock()                                # (two look-ups at once: the later list is the one that stays)


# ── noticed while the notebook works ──────────────────────────────────────────────────────────────────────────────────
def run_now() -> str | None:
    """The run this thread is in, when it's the one being recorded. MLflow knows it per thread: a look-up in the background
    is told."""
    def now():
        import mlflow
        run = mlflow.active_run()
        return run.info.run_id if run and run.info.run_id == _last.get("id") else None
    return _quietly(now) if _last else None


def table_read(name: str, run: str | None = None):
    """poldrix._read: a table was read. During a run, the run hears of a table that's new at once (one read over and over in a
    loop isn't looked up each time)."""
    new = name not in _seen
    if len(_seen) < 500 or name in _seen:
        _seen[name] = time.time()
    if _last and new:
        _quietly(_tables_again, run)


def ai_used(function: str, options: dict):
    """poldrix_ai: an AI function ran."""
    x = {"function": function, **{k: str(options[k])[:500] for k in ("instructions", "prompt") if options.get(k)}}
    if x not in _ai and len(_ai) < 20:
        _ai.append(x)


def _prompt_loaded(p):
    x = {"name": getattr(p, "name", "") or MISSING, "version": getattr(p, "version", None) or MISSING}
    if x not in _prompts and len(_prompts) < 50:
        _prompts.append(x)


def _quietly(f, *a):
    try:
        return f(*a)
    except Exception as e:                                 # noqa: BLE001 — the training goes on
        if type(e).__name__ not in _said:
            _said.append(type(e).__name__)
            print(f"poldrix: part of this run's record is missing ({type(e).__name__}: {str(e)[:150]})", file=sys.stderr)
        return None


# ── the record ────────────────────────────────────────────────────────────────────────────────────────────────────────
def _snapshot(name: str, at: float):
    """The table's snapshot at that moment, from its own history."""
    import poldrix
    lh, rest = name.split(".", 1)
    meta = poldrix.lakehouse(lh).table(rest).metadata
    log = [e for e in meta.snapshot_log if e.timestamp_ms <= at * 1000]
    if log:
        return str(max(log, key=lambda e: e.timestamp_ms).snapshot_id)
    return MISSING if meta.snapshot_log else "empty"


_known: dict = {}                                          # (table, read at) -> snapshot: looked up once


def tables() -> list[dict]:
    import poldrix
    waiting = list(poldrix._pending)                       # (lh.sql reads still being looked up; one of them doesn't wait for itself)
    for t in waiting if threading.current_thread() not in waiting else ():
        t.join(3)
    out = []
    quiet, poldrix._quiet[0] = poldrix._quiet[0], True     # (looking a snapshot up isn't a read)
    try:
        for name, at in sorted(list(_seen.items()), key=lambda x: -x[1])[:MOST]:
            if (name, at) not in _known:
                try:
                    _known[name, at] = _snapshot(name, at)
                except Exception:                          # noqa: BLE001 — a view, another platform's table, no right to look
                    _known[name, at] = MISSING
            out.append({"table": name, "snapshot": _known[name, at], "read_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(at))})
    finally:
        poldrix._quiet[0] = quiet
    return out


def packages() -> str:
    from importlib.metadata import distributions
    return "\n".join(sorted({f"{d.metadata['Name']}=={d.version}" for d in distributions() if d.metadata["Name"]}, key=str.lower)) + "\n"


def _studio() -> dict:
    """What Studio knows (the notebook's version, the Git commit, the AI model): asked at most once a minute."""
    import poldrix
    from urllib.parse import urlencode
    if _facts and time.time() - _facts["at"] < 60 and _facts["ai"] == bool(_ai):
        return _facts["got"]
    w, nb = poldrix.current_workspace(), poldrix.current_notebook()
    got = {}
    if w:
        got = poldrix._get(f"{poldrix.STUDIO_URL}/api/v1/workspaces/{w['id']}/run-facts?" + urlencode(
            {"notebook": nb or "", "sha": os.environ.get("POLDRIX_NOTEBOOK_SHA", ""), "ai": "1" if _ai else ""}))
    _facts.update(at=time.time(), ai=bool(_ai), got=got)
    return got


def _fit(rows: list, limit: int = 7500) -> str:
    """As JSON, within a tag's length: the newest ones, and how many more there were."""
    n = len(rows)
    while len(text := json.dumps([*rows[:n], *([{"more": len(rows) - n}] if n < len(rows) else [])], default=str)) > limit:
        n = min(n - 1, int(n * 0.8))
    return text


def tags(pkgs: str) -> dict:
    import poldrix
    facts = _quietly(_studio) or {}
    nb = poldrix.current_notebook()
    out = {
        "poldrix.tables": _fit(_quietly(tables) or []) if _seen else "none read",
        "poldrix.notebook": json.dumps({"name": nb, "version": MISSING, **(facts.get("notebook") or {})}) if nb else MISSING,
        "poldrix.git": json.dumps(facts["git"]) if facts.get("git") else "not linked" if facts else MISSING,
        "poldrix.environment": os.environ.get("POLDRIX_ENVIRONMENT") or ("the workspace's" if os.environ.get("POLDRIX_RUN_ID") else "none picked"),
        "poldrix.packages": hashlib.sha256(pkgs.encode()).hexdigest()[:16] if pkgs else MISSING}
    if os.environ.get("POLDRIX_RUN_ID"):
        out["poldrix.pipeline_run"] = os.environ["POLDRIX_RUN_ID"]
    if _prompts:
        out["poldrix.prompts"] = _fit(_prompts)
    if _ai:
        out["poldrix.ai"] = json.dumps({**(facts.get("ai") or {"model": MISSING}), "used": _ai[:5]})[:7900]
    return out


def _set(client, run_id: str, values: dict):
    from mlflow.entities import RunTag
    client.log_batch(run_id, tags=[RunTag(k, str(v)) for k, v in values.items()])


def _tables_again(run: str | None = None):
    """A table read, or a prompt loaded, while the run is going. run: the one it was in, if another thread asks (it may have
    ended by now: its tags can still be set)."""
    run = run or run_now()
    if not run:
        return
    tables()                                               # (waits for look-ups: before the lock, which they need too)
    with _tagging:
        _set(_last["client"], run, {"poldrix.tables": _fit(tables()), **({"poldrix.prompts": _fit(_prompts)} if _prompts else {})})


def record(client, run_id: str):
    """Tags now; the package list in the background (a run in a sweep shouldn't wait for it)."""
    global _pool
    pkgs = _quietly(packages) or ""
    _quietly(_set, client, run_id, tags(pkgs))
    _last.update(client=client, id=run_id)
    if pkgs:
        _pool = _pool or concurrent.futures.ThreadPoolExecutor(1, thread_name_prefix="poldrix-run-record")
        _pool.submit(_quietly, client.log_text, run_id, pkgs, "poldrix/packages.txt")


def install(mlflow):
    """Every run this process makes is recorded: the ones of start_run, of autolog and of genai.evaluate all come from
    MlflowClient.create_run."""
    C = mlflow.MlflowClient
    if getattr(C.create_run, "_poldrix", False):
        return
    orig = C.create_run

    @functools.wraps(orig)
    def create_run(self, *a, **kw):
        run = orig(self, *a, **kw)
        _quietly(record, self, run.info.run_id)
        return run
    create_run._poldrix = True
    C.create_run = create_run
    for owner in (mlflow, getattr(mlflow, "genai", None)):
        load = getattr(owner, "load_prompt", None)
        if load is None or getattr(load, "_poldrix", False):
            continue

        def wrap(load=load):
            @functools.wraps(load)
            def load_prompt(*a, **kw):
                p = load(*a, **kw)
                _quietly(_prompt_loaded, p)
                if _last:
                    _quietly(_tables_again)
                return p
            load_prompt._poldrix = True
            return load_prompt
        setattr(owner, "load_prompt", wrap())

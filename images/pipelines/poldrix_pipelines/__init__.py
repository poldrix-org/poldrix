"""poldrix pipelines: one pipeline run, in a container of its own that Studio started (studio/app/launcher.py).

The run (python -m poldrix_pipelines.run) has its id and a one-time code in its environment. It exchanges the code at
Studio for a short-lived token of the *workspace identity* and the steps Studio stored for it, then executes the steps
as that identity:

* notebook — a workspace notebook, run with papermill; the executed copy goes back to Studio
* sql      — a statement on a lakehouse SQL endpoint (Trino)
* ...        (see StepConfig); steps that don't depend on one another run side by side (_Run)

Its log goes to Studio in batches, then how it ended (run.py). Studio queues, schedules, cancels and watches runs
(studio/app/runs.py).
"""

import contextlib
import hashlib
import json
import posixpath
import os
import random
import re
import sys
import tempfile
import time
import urllib.parse
import uuid

import requests

DOMAIN = os.environ["POLDRIX_DOMAIN"]
STUDIO = f"https://{DOMAIN}/api/v1"
# an Approval step waits this long in the run; unanswered, the run pauses (frees its slot) and the answer continues it
APPROVAL_HOLD = float(os.environ.get("POLDRIX_APPROVAL_HOLD_SECONDS", "120"))
TZ = os.environ.get("PIPELINES_TIMEZONE") or "UTC"           # (Studio passes the platform's: launcher.py)


class Failure(Exception):
    """A step or the run failed, with what a person reads about it (`description`)."""
    def __init__(self, description: str = ""):
        super().__init__(description)
        self.description = description


class Config:
    """Settings with their types and defaults (the annotated fields): a key Studio sends that isn't one is left out (a
    newer Studio may send more), a number given as text is read as a number. Not changed once made: model_copy."""
    def __init__(self, **values):
        for name, typ in self.fields().items():
            if name in values:
                v = values[name]
            elif hasattr(type(self), name):
                v = getattr(type(self), name)
            else:
                raise TypeError(f"{type(self).__name__}: {name} is missing")
            if typ is int and not isinstance(v, int):
                v = int(v or 0)
            elif typ is str and v is None:
                v = ""
            object.__setattr__(self, name, v)

    def __setattr__(self, name, value):
        raise AttributeError(f"{type(self).__name__} doesn't change: model_copy(update=...)")

    @classmethod
    def fields(cls) -> dict:
        out = {}
        for k in reversed(cls.__mro__):
            out.update(getattr(k, "__annotations__", {}))
        return out

    def model_dump(self) -> dict:
        return {n: getattr(self, n) for n in self.fields()}

    def model_copy(self, update: dict | None = None):
        return type(self)(**{**self.model_dump(), **(update or {})})

    def __repr__(self):
        return f"{type(self).__name__}({', '.join(f'{k}={v!r}' for k, v in self.model_dump().items() if v not in ('', 0))})"


class StepConfig(Config):
    kind: str                      # notebook, sql, script, copy, alert, mirror, web, lookup, set, ai, …
    name: str = ""                 # steps.<name>.<output> in later steps' templates
    variable: str = ""             # set: the variable's name (vars.<name>)
    value: str = ""                # set: its value; fail: the message; wait: seconds (templates)
    condition: str = ""            # if: an expression (true / false)
    actions: str = ""              # alert: JSON list of what Studio does when it fires
    cases: str = ""                # switch: JSON list of values
    tries: str = ""                # until: rounds at most
    to: str = ""                   # email: addresses (workspace members), comma-separated
    subject: str = ""              # email
    keys: str = ""                 # copy, mode upsert: the key columns, comma-separated
    items: str = ""                # foreach: an expression giving a list
    on_error: str = ""             # foreach: stop (default) or continue when an item fails
    watermark: str = ""            # copy from a database: only rows whose value here is above the table's highest
    deleted: str = ""              # copy from a database, upsert: rows gone from the source are left (""), delete or mark (deleted_at)
    leading_zeros: str = ""        # copy from CSV: values written with leading zeros (01234) stay text ("" / text: codes) or are read as numbers (number)
    tables: str = ""               # mirror: only these tables of the source schema, comma-separated ("": every table)
    at_once: str = ""              # foreach: items at the same time (1 to 4)
    inner: str = ""                # foreach: JSON list of the steps to run for every item
    after: str = ""                # JSON [{"step": name, "on": success|failure|completion|true|false}]
    notebook: str = ""
    lakehouse: str = ""
    sql: str = ""
    script: str = ""
    source_url: str = ""
    target: str = ""
    mode: str = ""
    connection: str = ""
    parameters: str = ""           # notebook: JSON object for papermill (replaces the parameters cell)
    method: str = ""               # web: GET / POST / PUT / PATCH / DELETE
    headers: str = ""              # web: JSON object
    body: str = ""                 # web: request body
    idempotent: str = ""           # eventhouse, sql, lookup: "true" when the statements may run again (transient.py retries them then)
    retries: int = 0               # any step: tries again this many times when it fails
    retry_wait: int = 30           # seconds between tries
    timeout: int = 0               # minutes a try may take (0: no limit)
    environment: str = ""          # notebook, script: a named environment of the workspace ("": the notebook's own choice, else requirements.txt)


class PipelineConfig(Config):
    pipeline_id: int
    workspace_id: str
    nonce: str
    steps: list[StepConfig]


def _bearer(token):
    return {"Authorization": f"Bearer {token}"}


def run_pipeline(context, nonce: str):
    """The run: `context` has the run's id, its tags (filled in from Studio's answer here) and its log (run.py)."""
    r = _to_studio("POST", f"{STUDIO}/pipelines/redeem", json={"nonce": nonce, "run_id": context.run_id}, timeout=30)
    if r.status_code != 200:
        raise Failure(f"Studio refused the run credential: {r.status_code} {r.text[:200]}")
    cred = r.json()
    token = cred["access_token"]
    # the steps, pipeline and workspace Studio stored for this code: a code isn't a licence to run whatever steps
    if "steps" not in cred:
        raise Failure("Studio didn't say which steps this run executes")
    context.run.tags.update(cred.get("tags") or {})
    if hasattr(context.log, "connected"):            # (from now on its lines go to Studio)
        context.log.connected(cred.get("connection_key", ""))
    raw_steps = cred["steps"]
    config = PipelineConfig(pipeline_id=cred["pipeline_id"], workspace_id=cred["workspace_id"],
                            nonce="", steps=[StepConfig(**st) for st in raw_steps])
    global _CONNECTION_KEY, _WS_ENV, _STEP_ENV   # in memory only: never in os.environ (the sandbox copies it)
    _CONNECTION_KEY = cred.get("connection_key", "")
    _WS_ENV, _STEP_ENV = "", ("", "")
    _ENVS.clear()
    os.environ["POLDRIX_TOKEN"] = token              # Poldrix helpers in notebooks use it
    os.environ["POLDRIX_LINEAGE_SOURCE"] = f"pipeline:{config.pipeline_id}"   # lineage: what wrote a table
    context.log.info(f"running as workspace identity {cred['identity']}")
    if context.run.tags.get("poldrix/params"):
        context.log.info(f"parameters: {context.run.tags['poldrix/params']}")
    _environments(context, config, token, config.steps)

    ctx = _context(context, config, cred)
    if (cred.get("resume") or {}).get("items"):
        ctx["_rerun"] = cred["resume"]["items"]     # For each steps to do only the items that failed before: {name: {"items", …}}
    _Run(context, config, token, cred, raw_steps, ctx).go()


class _Paused(Failure):
    """An Approval step had no answer in its first minutes: the run ends here to free its slot (not a failure of the step:
    no retries, no failure branch, nothing recorded for it); Studio continues it from this step once somebody answers."""


_PAUSABLE = False          # (only a top-level Approval step run in the run's own process pauses: see _Run._here)


class _Run:
    """A run's steps in dependency order. Steps that could run at the same time do, up to the
    pipeline's limit: each then in a worker process of its own (worker.py), so a time limit, a crash
    or running out of memory stays that step's. Pipelines whose steps all follow one another, and
    steps that only set a value or decide, run here, as before. Notebooks and scripts run one at a
    time: each may bring a Spark driver, and the container has memory for one."""
    HERE = ("set", "if", "fail", "switch")
    ONE = ("notebook", "script")

    def __init__(self, context, config, token, cred, raw_steps, ctx, prefix: str = "", at: int = 0):
        self.prefix, self.at = prefix, at              # (the steps of a pipeline run as a step: see _run_child)
        self.context, self.config, self.token, self.raw_steps, self.ctx = context, config, token, raw_steps, ctx
        self.resume = cred.get("resume") or {}
        self.kept = self.resume.get("kept") or {}
        self.n = len(config.steps)
        self.names = [s.name or f"step{i}" for i, s in enumerate(config.steps, start=1)]
        self.after = [json.loads(s.after) if s.after else ([{"step": self.names[i - 1], "on": "success"}] if i else [])
                      for i, s in enumerate(config.steps)]
        self.waits = [_waits_for(i, raw_steps, self.names, self.after) for i in range(self.n)]
        self.state: dict[str, str] = {}                # name -> success / failed / skipped
        self.handled = set()                           # failed steps a later step runs after on failure/completion
        self.record: dict[str, dict] = {}              # for a rerun from the failed step, if this run fails
        self.limit = max(1, min(int(cred.get("parallel") or 1), 4))
        self.running: dict[int, "_Worker"] = {}
        self.paused = ""                               # (an Approval step in a worker paused: the others finish, then the run ends)

    def label(self, i):
        if self.prefix:
            return f"{self.prefix} > {self.names[i]} ({self.config.steps[i].kind})"
        return f"step {i + 1}/{self.n} ({self.config.steps[i].kind})"

    def go(self):
        # could any two steps ever run at once? (else there's nothing to gain from workers)
        side_by_side = self.limit > 1 and any(not _leads(self.waits, a, b) for b in range(self.n) for a in range(b)
                                              if self.config.steps[a].kind not in self.HERE and self.config.steps[b].kind not in self.HERE)
        todo = list(range(self.n))
        try:
            while (todo and not self.paused) or self.running:
                moved = False
                for i in [] if self.paused else list(todo):
                    if any(self.names[w] not in self.state for w in self.waits[i]):
                        continue
                    if self._settled(i):               # kept or skipped
                        todo.remove(i)
                        moved = True
                        continue
                    kind = self.config.steps[i].kind
                    if not side_by_side or kind in self.HERE:
                        todo.remove(i)
                        self._here(i)
                        moved = True
                    elif (not self.running or sum(map(self._places, self.running)) + self._places(i) <= self.limit) and not (self._heavy(i) and any(self._heavy(k) for k in self.running)):
                        todo.remove(i)
                        self._start(i)
                        moved = True
                if not moved:
                    self._listen()
            if self.paused:                            # (what ran beside it finished, and is kept for the continuation)
                raise _Paused(self.paused)
        finally:
            for w in self.running.values():
                w.kill()
        unhandled = [nm for nm, st in self.state.items() if st == "failed" and nm not in self.handled]
        if unhandled:
            raise Failure((f"{self.prefix}: " if self.prefix else "") + f"failed: {', '.join(unhandled)}" + "".join(
                f"\n{nm}: {self.ctx['steps'][nm].get('error', '')}" for nm in unhandled))
        if any(st == "failed" for st in self.state.values()):
            self.context.log.info("finished: the failed step(s) were handled by later steps")

    def _places(self, i) -> int:
        """Of the run's limit: a For each that does several items at once counts as that many steps."""
        return _at_once(self.config.steps[i].at_once) if self.config.steps[i].kind == "foreach" else 1

    def _heavy(self, i) -> bool:
        """May it start a notebook or script (a Spark driver)? Another pipeline may, too."""
        s = self.config.steps[i]
        kinds = {s.kind} | {x["kind"] for x in (json.loads(s.inner) if s.inner else [])}
        return bool(kinds & {*self.ONE, "pipeline"})

    def _settled(self, i) -> bool:
        name, label, state, ctx, log = self.names[i], self.label(i), self.state, self.ctx, self.context.log
        if name in self.kept:
            state[name] = "success"
            ctx["steps"][name] = self.kept[name].get("out") or {}
            ctx["vars"].update(self.kept[name].get("vars") or {})
            self.record[name] = {"state": "success", **self.kept[name]}
            log.info(f"{label}: kept from run {self.resume['run'][:8]}")
            log.info(f"{label}: state success")
            return True
        unmet = [d for d in self.after[i] if not _met(d, state, ctx)]
        if unmet:
            d = unmet[0]
            was = state.get(d["step"], "not run")
            result = f", {str(ctx['steps'].get(d['step'], {}).get('result')).lower()}" if d["on"] in ("true", "false") and was == "success" else ""
            log.info(f"{label}: state skipped (runs after {d['step']} on {d['on']}; it was {was}{result})")
            state[name] = "skipped"
            return True
        self.handled |= {d["step"] for d in self.after[i] if d["on"] in ("failure", "completion")}   # (it runs: skipped, it handles nothing)
        return False

    def _here(self, i):
        self.token = _fresh(self.context, self.token)
        global _PAUSABLE
        before, step0 = dict(self.ctx["vars"]), self.config.steps[i]
        _PAUSABLE = step0.kind == "approval" and not self.prefix and not self.at     # (not inside a For each, Switch or child pipeline)
        try:
            ctx = self.ctx if not self.at else {**self.ctx, "_item": "-".join(str(x) for x in (self.ctx.get("_item"), self.names[i]) if x)}
            step, out = _attempts(self.context, self.config, self.token, self.at or i + 1, self.raw_steps[i], step0, ctx, self.label(i))
        except _Paused:
            raise                                        # (the run ends here; the answer continues it)
        except Exception as e:                           # noqa: BLE001 — the step failed; later steps may handle it
            _time_limit.check()                          # (not when it's the limit of the Run pipeline step around this one)
            return self._failed(i, _redact(_short(e)), getattr(e, "rerun", None))
        finally:
            _PAUSABLE = False
        if step0.kind == "set":
            self.ctx["vars"][step.variable] = out.get("value", "")
        self._done(i, out, {k: v for k, v in self.ctx["vars"].items() if before.get(k) != v})

    def _start(self, i):
        self.token = _fresh(self.context, self.token)
        self.context.log.info(f"{self.label(i)}: state running")
        self.running[i] = _Worker({"i": i + 1, "raw": self.raw_steps[i], "ctx": self.ctx, "label": self.label(i), "token": self.token,
                                   "key": _CONNECTION_KEY, "env": _WS_ENV, "envs": _ENVS, "secrets": sorted(_SECRETS), "run_id": self.context.run_id,
                                   "tags": dict(self.context.run.tags), "pipeline_id": self.config.pipeline_id,
                                   "workspace_id": self.config.workspace_id,
                                   "pausable": self.config.steps[i].kind == "approval" and not self.prefix and not self.at})

    def _listen(self):
        """Wait until a worker says something; log it, or take its result."""
        import selectors
        with selectors.DefaultSelector() as sel:
            for i, w in self.running.items():
                sel.register(w.out, selectors.EVENT_READ, i)
            for key, _ in sel.select(timeout=5):
                i = key.data
                for m in self.running[i].messages():
                    if "log" in m:
                        text = m["text"] if re.search(r"\bstep \d+/\d+\b", m["text"]) else f"{self.label(i)} {m['text']}"
                        getattr(self.context.log, m["log"])(text)
                    elif "result" in m:
                        self.running.pop(i).close()
                        _SECRETS.update(m.get("secrets") or [])
                        self.ctx["vars"].update(m["vars"])
                        self._done(i, m["result"], m["vars"])
                    elif "paused" in m:                  # (its Approval step: the run ends once the others finish)
                        self.running.pop(i).close()
                        self.context.log.info(f"{self.label(i)}: paused; steps running beside it finish first")
                        self.paused = m["paused"]
                    elif "error" in m:
                        self.running.pop(i).close()
                        _SECRETS.update(m.get("secrets") or [])
                        self._failed(i, _redact(m["error"]), m.get("rerun"))
                    elif "gone" in m:
                        code = self.running.pop(i).close()
                        self._failed(i, "the step's process was killed, probably out of memory" if code == -9 else
                                     f"the step's process ended unexpectedly ({code})")
                    if i not in self.running:
                        break

    def _done(self, i, out, new_vars):
        name, label = self.names[i], self.label(i)
        self.state[name] = "success"
        sensitive = isinstance(out, dict) and bool(out.pop(SENSITIVE, False))
        self.ctx["steps"][name] = out
        if not self.prefix:
            self.record[name] = {"state": "success", "partial": True} if sensitive else _recorded(out, new_vars)
            _save_record(self.context, self.token, self.record)
        if sensitive:
            self.context.log.info(f"{label}: output not logged or kept for a rerun (a secret went along: a rerun "
                                  f"sends the request again)")
        elif out:
            shown = {k: v for k, v in out.items() if k not in ("rows", "body", "row", "results")}
            self.context.log.info(f"{label}: output {_redact(json.dumps(shown, default=str))[:400]}")
        self.context.log.info(f"{label}: state success")

    def _failed(self, i, error: str, rerun: dict | None = None):
        name, label = self.names[i], self.label(i)
        if not self.prefix:
            self.record[name] = {"state": "failed", **_recorded_items(self.context, label, rerun)}
            _save_record(self.context, self.token, self.record)
        error = re.sub(rf"^(?:\s*{re.escape(label)}:\s*)+", "", error)       # (the step's label once, not twice)
        self.context.log.error(f"{label}: {error}")
        self.context.log.info(f"{label}: state failed")
        self.state[name] = "failed"
        self.ctx["steps"][name] = {"error": error}


def _waits_for(i: int, raw_steps: list[dict], names: list[str], after: list[list]) -> set[int]:
    """The earlier steps that must have ended before step i may start: the ones it runs after, and the
    ones whose outputs (steps.<name>) or variables (vars.<name>) it uses."""
    at = {nm: k for k, nm in enumerate(names)}
    out = {at[d["step"]] for d in after[i] if d["step"] in at}
    text = json.dumps(raw_steps[i])
    inner = [{x.get("name") for x in json.loads(s["inner"])} if s.get("inner") else set() for s in raw_steps]
    for ref in re.findall(r"\bsteps\.([A-Za-z_]\w*)", text):
        out |= {k for k in range(i) if names[k] == ref or (ref in inner[k])}
    for var in re.findall(r"\bvars\.([A-Za-z_]\w*)", text):
        out |= {k for k in range(i) if any(x.get("kind") == "set" and x.get("variable") == var
                                           for x in [raw_steps[k], *(json.loads(raw_steps[k]["inner"]) if raw_steps[k].get("inner") else [])])}
    return {k for k in out if k < i}


def _leads(waits: list[set[int]], a: int, b: int) -> bool:
    """Does step b always start after step a ended?"""
    todo, seen = [b], set()
    while todo:
        for w in waits[todo.pop()]:
            if w == a:
                return True
            if w not in seen:
                seen.add(w)
                todo.append(w)
    return False


class _Worker:
    """One step in a process of its own: the job goes in on stdin, messages (JSON lines) come back on
    a pipe of their own, so whatever a library prints can't be taken for one."""
    def __init__(self, job: dict):
        import subprocess
        r, w = os.pipe()
        env = dict(os.environ)
        self.p = subprocess.Popen([sys.executable, "-m", "poldrix_pipelines.worker", str(w)], stdin=subprocess.PIPE, pass_fds=(w,),
                                  env=env, start_new_session=True)
        os.close(w)
        os.set_blocking(r, False)
        self.out, self.buf = r, b""
        try:
            self.p.stdin.write(json.dumps(job, default=str).encode())
            self.p.stdin.close()
        except BrokenPipeError:
            pass

    def messages(self):
        """What has arrived; {"gone"} when the process ended without a result."""
        while True:
            try:
                part = os.read(self.out, 1 << 16)
            except BlockingIOError:
                return
            if not part:
                yield {"gone": True}
                return
            self.buf += part
            *lines, self.buf = self.buf.split(b"\n")
            for ln in lines:
                if ln.strip():
                    yield json.loads(ln)

    def close(self):
        try:
            os.close(self.out)
        except OSError:
            pass
        try:
            return self.p.wait(timeout=20)
        except Exception:                                # noqa: BLE001
            self.kill()
            return self.p.poll()

    def kill(self):
        import signal
        try:
            os.killpg(self.p.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass


MAX_RECORD = 1_000_000
SENSITIVE = "_sensitive"       # a step's output marked so (a Web step that carried a secret): not logged, not stored for a rerun


def _recorded(out: dict, new_vars: dict) -> dict:
    """A finished step as kept for a rerun. Outputs that are large or hold a secret aren't stored:
    such a step (and what follows it) runs again."""
    text = json.dumps({"out": out or {}, "vars": new_vars}, default=str)
    if len(text) > MAX_RECORD or any(v and len(v) >= 4 and (v in text or json.dumps(v)[1:-1] in text) for v in _SECRETS):
        return {"state": "success", "partial": True}
    return {"state": "success", **json.loads(text)}


def _recorded_items(context, label, rerun: dict | None) -> dict:
    """A For each's failed items as kept for a rerun of only those ({"items": …}; see _ItemsFailed). Too large, or holding a
    secret: the results of the items that succeeded are left out (the rerun's results are then only its own items'), and
    then the whole of it (a rerun does every item)."""
    if not rerun:
        return {}
    for keep in (rerun, {**rerun, "done": []}):
        text = json.dumps(keep, default=str)
        if len(text) <= MAX_RECORD and not any(v and len(v) >= 4 and (v in text or json.dumps(v)[1:-1] in text) for v in _SECRETS):
            return {"items": json.loads(text)}
    context.log.warning(f"{label}: the failed items are too large to keep: a rerun from the failed step does every item again")
    return {}


def _save_record(context, token, record: dict):
    try:
        _to_studio("PUT", f"{STUDIO}/pipelines/runs/{context.run_id}/record", json=record, timeout=30,
                     headers={**_bearer(token), "X-Poldrix-Connection-Key": _CONNECTION_KEY}).raise_for_status()
    except requests.RequestException as e:       # only a rerun needs it
        context.log.warning(f"what the steps produced wasn't stored for a rerun: {_short(e)}")


def _run_function(context, config, token, step, label):
    """A user data function, as the workspace identity (Studio: udf.py)."""
    item, _, fn = step.target.partition(".")
    args = json.loads(step.parameters) if step.parameters else {}
    context.log.info(f"{label}: {fn}({_redact(', '.join(f'{k}={v!r}' for k, v in args.items()))[:500]})")
    r = _to_studio("POST", f"{STUDIO}/workspaces/{config.workspace_id}/functions/{urllib.parse.quote(item)}/{urllib.parse.quote(fn)}", timeout=300,
                      json={"parameters": args, "via": "pipeline"}, headers=_bearer(token))
    try:
        out = r.json()
    except ValueError:
        out = {"detail": r.text[:300]}
    for line in str(out.get("log") or "").splitlines()[:200]:
        context.log.info(f"{label}: {_redact(line)[:1000]}")
    if r.status_code != 200 or "error" in out:
        raise Failure(f"{label}: {_redact(str(out.get('error') or out.get('detail') or r.status_code))[:1000]}")
    context.log.info(f"{label}: returned {_redact(json.dumps(out.get('result'), ensure_ascii=False))[:500]}")
    return {"result": out.get("result")}


_SIGNIN: dict = {}


def _fresh(context, token):
    """The run's sign-in lasts two hours: past an hour and a half, a new one (Studio gives it while the run runs), so a run
    that waits (Wait, Approval) or runs long goes on working."""
    s = _SIGNIN.setdefault("now", {"tokens": {token}, "token": token, "at": time.time()})
    if token not in s["tokens"]:
        return token                                              # (not this run's sign-in)
    if time.time() - s["at"] < 90 * 60:
        return s["token"]
    try:
        r = _to_studio("POST", f"{STUDIO}/pipelines/runs/{context.run_id}/renew", headers={"X-Poldrix-Connection-Key": _CONNECTION_KEY}, timeout=30)
        if r.status_code == 200:
            new = r.json()["access_token"]
            s["tokens"].add(new)
            s.update(token=new, at=time.time())
            os.environ["POLDRIX_TOKEN"] = new
            context.log.info("signed in again (a run's sign-in lasts two hours)")
        else:
            context.log.warning(f"couldn't sign in again: {r.status_code} {r.text[:200]}")
    except requests.RequestException as e:
        context.log.warning(f"couldn't sign in again: {e}")
    return s["token"]


def _run_approval(context, token, step, label):
    """An Approval step: Studio asks the approvers; the run looks for the answer every few seconds until it has one or the time is up."""
    key = {"X-Poldrix-Connection-Key": _CONNECTION_KEY}
    hours = float(step.value or 24)
    r = _to_studio("POST", f"{STUDIO}/pipelines/runs/{context.run_id}/approvals", timeout=120, headers={**_bearer(token), **key},
                      json={"step": step.name or label, "to": step.to, "subject": step.subject, "body": step.body, "hours": hours})
    if r.status_code != 200:
        try:
            msg = r.json().get("detail", r.text)
        except ValueError:
            msg = r.text
        raise Failure(f"{label}: {str(msg)[:300]}")
    a = r.json()
    if a.get("status") in ("approved", "rejected"):              # (answered while the run was paused: it goes on from here)
        return _answered(label, a, context)
    who = ", ".join(a["approvers"]) or "the workspace's admins and members"
    context.log.info(f"{label}: waiting for an answer from {who} (at most {hours:g} h): {a['link']}")
    until, quiet, hold = a["deadline"] + 120, 0, time.time() + APPROVAL_HOLD
    while time.time() < until:                                    # (a hard end: Studio's deadline, and a little)
        time.sleep(10)
        if _PAUSABLE and time.time() > hold:                      # (no answer yet: give the run's slot back; the answer continues it)
            p = _to_studio("POST", f"{STUDIO}/pipelines/runs/{context.run_id}/approvals/{a['id']}/pause", headers=key, timeout=30)
            if p.status_code == 200:
                context.log.info(f"{label}: no answer yet: the run pauses here, so it doesn't hold a place in the queue; "
                                 f"it goes on from this step once somebody answers (or the time is up): {a['link']}")
                raise _Paused(f"{label}: paused until somebody answers ({a['link']})")
            hold = until                                          # (answered meanwhile: read it below, as before)
        try:
            s = _to_studio("GET", f"{STUDIO}/pipelines/runs/{context.run_id}/approvals/{a['id']}", headers=key, timeout=30)
            s.raise_for_status()
            s, quiet = s.json(), 0
        except (requests.RequestException, ValueError) as e:
            quiet += 1
            if quiet in (6, 60):
                context.log.warning(f"{label}: Studio doesn't answer ({e}); still waiting")
            continue
        if s["status"] in ("approved", "rejected"):
            return _answered(label, s, context)
        if s["status"] in ("expired", "canceled"):
            break
    raise Failure(f"{label}: nobody answered in {hours:g} h")


def _answered(label, s, context=None):
    """An Approval step's answer: approved, its outputs; rejected, the step fails (a later step may handle that)."""
    if s["status"] == "rejected":
        raise Failure(f"{label}: rejected by {s['by']}" + (f": {s['comment']}" if s.get("comment") else ""))
    if context is not None:
        context.log.info(f"{label}: approved by {s['by']}" + (f": {s['comment']}" if s.get("comment") else ""))
    return {"approved": True, "by": s["by"], "comment": s.get("comment") or ""}


def _run_email(context, token, step, label):
    r = _to_studio("POST", f"{STUDIO}/pipelines/runs/{context.run_id}/email", timeout=120,
                      json={"to": step.to, "subject": step.subject, "body": step.body},
                      headers={**_bearer(token), "X-Poldrix-Connection-Key": _CONNECTION_KEY})
    if r.status_code != 200:
        try:
            msg = r.json().get("detail", r.text)
        except ValueError:
            msg = r.text
        raise Failure(f"{label}: {str(msg)[:300]}")
    out = r.json()
    context.log.info(f"{label}: {out['sent']} sent" + (f", {out['skipped']} test address(es) skipped" if out["skipped"] else ""))
    return out


def _run_report(context, token, step, label):
    """A report subscription: open the report as each recipient in turn in a headless browser (as the sandbox user),
    then Studio mails that recipient's picture or PDF to them only (subs.py: never one person's view to another)."""
    import subprocess
    head = {**_bearer(token), "X-Poldrix-Connection-Key": _CONNECTION_KEY}

    def answer(r):
        if r.status_code != 200:
            try:
                msg = r.json().get("detail", r.text)
            except ValueError:
                msg = r.text
            raise Failure(f"{label}: {str(msg)[:300]}")
        return r.json()

    def render(job):
        _SECRETS.add(job["token"])
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, f"report.{job['format']}")
            envfile = _sandbox(d, {"POLDRIX_RENDER": json.dumps({**job, "out": out}), "POLDRIX_TOKEN": "",
                                   "PLAYWRIGHT_BROWSERS_PATH": "/opt/playwright"})
            p = subprocess.run(["sudo", "-n", "-u", "runner", "/opt/poldrix/sandbox-run", envfile, sys.executable,
                                os.path.join(os.path.dirname(os.path.abspath(__file__)), "render.py")],
                               capture_output=True, text=True, timeout=360)
            line = next((x[7:] for x in reversed(p.stdout.splitlines()) if x.startswith("RENDER ")), None)
            if line is None:
                raise Failure(f"{label}: the browser failed: {_redact(p.stderr)[-500:]}")
            res = json.loads(line)
            if res.get("error"):
                raise Failure(f"{label}: {_redact(res['error'])}")
            with os.fdopen(os.open(out, os.O_RDONLY | os.O_NOFOLLOW), "rb") as f:     # (written by the sandbox user)
                return f.read(), res

    url = f"{STUDIO}/pipelines/runs/{context.run_id}/report"
    job = answer(requests.get(url, headers=head, timeout=60))
    parts = "parts" if job.get("kind") == "app" else "charts"
    total, failed = {"sent": 0, "charts": 0, "errors": 0}, []
    for i, to in enumerate(job.get("renders") or [None]):         # (one render per recipient, opened as them)
        try:
            if i:
                job = answer(requests.get(url, params={"to": to}, headers=head, timeout=60))
            context.log.info(f"{label}: opening the {job.get('kind', 'report')}" + (f" as {to}" if to else ""))
            data, res = render(job)
            context.log.info(f"{label}: {res['charts']} {parts}, {len(data) // 1024} kB" + (f", {res['errors']} with an error" if res["errors"] else ""))
            sent = answer(requests.post(url, params={"errors": res["errors"], **({"to": to} if to else {})}, data=data,
                                        headers={**head, "Content-Type": "application/octet-stream"}, timeout=180))
        except Failure as e:                       # (the others still get theirs; the step fails at the end)
            if not to:
                raise
            failed.append(to)
            context.log.error(f"{e} (for {to})")
            continue
        context.log.info(f"{label}: {sent['sent']} sent" + (f" to {to}" if to else "") + (f", {sent['skipped']} test address(es) skipped" if sent["skipped"] else ""))
        if sent.get("left_out"):
            context.log.warning(f"{label}: not sent to {'; '.join(sent['left_out'])}")
        total = {"sent": total["sent"] + sent["sent"], "charts": max(total["charts"], res["charts"]), "errors": total["errors"] + res["errors"]}
    if failed:
        raise Failure(f"{label}: not sent to {', '.join(failed)} (see above); the others got theirs")
    return total


def _run_refresh(context, token, step, label):
    what = "VIEW " + step.target if step.target else "VIEWS"
    _run_statement(context, token, step, f"REFRESH MATERIALIZED LAKE {what}", label)
    return {}


def _run_semantic(context, config, token, step, label):
    """Fabric's Semantic model refresh: Studio publishes the model again where it was published (semantic.publish), so its
    views follow its definition and the tables' columns now, and reports get its measures as they are."""
    out = _studio(label, f"/workspaces/{config.workspace_id}/semantic-models/{int(step.target)}/publish", {}, token)
    context.log.info(f"{label}: {out['model']} published in {out['lakehouse']}.{out['schema']}: {len(out['views'])} view(s)"
                     + (f", {len(out['dropped'])} dropped" if out.get("dropped") else ""))
    for n in out.get("notes") or []:
        context.log.info(f"{label}: {n}")
    return {"views": len(out["views"]), "dropped": len(out.get("dropped") or [])}


STUDIO_RESTART_WAIT = 120          # seconds a call waits out Studio restarting (a deploy) before it fails


def _to_studio(method, url, **kw):
    """A call to Studio that waits out a restart: the proxy's 502/503, or no connection at all, mean Studio never got
    the request, so it's sent again (for up to STUDIO_RESTART_WAIT seconds). A 504 or a read timeout isn't: Studio
    may have acted on it."""
    deadline = time.monotonic() + STUDIO_RESTART_WAIT
    wait = 2
    while True:
        try:
            r = requests.request(method, url, **kw)
        except requests.exceptions.ConnectionError:
            if time.monotonic() + wait > deadline:
                raise
        else:
            if r.status_code not in (502, 503) or time.monotonic() + wait > deadline:
                return r
        time.sleep(wait)
        wait = min(wait * 2, 15)


def _studio(label, path, body, token, timeout=1800):
    r = _to_studio("POST", f"{STUDIO}{path}", timeout=timeout, json=body, headers=_bearer(token))
    if r.status_code != 200:
        try:
            why = r.json().get("detail")
        except ValueError:
            why = r.text[:300]
        e = Failure(f"{label}: {_redact(str(why))[:1000]}")
        # what transient.py looks at: Studio's answer alone (the label may hold any text, an item's say)
        e.transient_text = _redact(str(why))[:1000] + (f" (HTTP {r.status_code})" if r.status_code in (502, 503) else "")
        raise e
    return r.json()


def _again(engine, step, sql, context, label, fn):
    """fn() (one statement), tried again after a transient error of the engine when the statement may run again
    (transient.py: the list, and what's safe)."""
    from poldrix_pipelines import transient
    return transient.run(fn, engine=engine, sql=sql, idempotent=getattr(step, "idempotent", ""), label=label,
                         log=context.log.warning, redact=_redact)


def _run_delete(context, token, step, label, raw=None):
    """Files, or a table's rows (Studio: lakefiles.delete_step, which checks what the templates made of it)."""
    days = step.value.strip()
    if str((raw or {}).get("value") or "").strip() and not days:
        raise Failure(f"{label}: the number of days is empty. Nothing is deleted (leave the field empty to delete all).")
    context.log.info(f"{label}: in {step.lakehouse}: {_redact(step.source_url)[:200]}" + (f", older than {step.value.strip()} days" if step.value.strip() not in ("", "0") else ""))
    n = _studio(label, f"/lakehouses/{urllib.parse.quote(step.lakehouse)}/delete", {"what": step.source_url, **({"days": days} if days else {})}, token)["deleted"]
    context.log.info(f"{label}: {n} {'file(s)' if step.source_url.strip().startswith('Files/') else 'row(s)'} deleted")
    return {"deleted": n}


def _run_eventhouse(context, config, token, step, label):
    """Statements on the workspace's eventhouse, in order; the outputs are the last one's."""
    out = {"columns": [], "rows": []}
    for stmt in split_sql(step.sql):
        context.log.info(f"{label}: on the eventhouse: {_redact(stmt)[:200]}")
        out = _again("eventhouse", step, stmt, context, label,
                     lambda: _studio(label, f"/workspaces/{config.workspace_id}/eventhouse/sql", {"sql": stmt}, token))
    rows = [dict(zip(out["columns"], r)) for r in out["rows"]]
    context.log.info(f"{label}: done ({len(rows)} row(s) returned)")
    return {"rows": rows, "count": len(rows), "value": out["rows"][0][0] if out["rows"] and out["rows"][0] else None, "row": rows[0] if rows else {}}


def _run_quality(context, token, step, label):
    """A lakehouse's data quality checks (Studio: quality.py); a failing one fails the step, unless mode is warn. Quarantine: the
    failing rows of one table's row checks move to <table>_quarantine first, so only what still fails fails the step."""
    r = _to_studio("POST", f"{STUDIO}/lakehouses/{urllib.parse.quote(step.lakehouse)}/quality/run", timeout=1800, json={"target": step.target, "mode": step.mode or ""},
                   headers=_bearer(token))
    if r.status_code != 200:
        try:
            why = r.json().get("detail")
        except ValueError:
            why = r.text[:300]
        raise Failure(f"{label}: {_redact(str(why))[:1000]}")
    bad, warned, tables = [], 0, r.json()["tables"]
    if r.json().get("warning"):                    # (warn mode, nothing to check: Studio says so and the step goes on)
        context.log.warning(_redact(f"{label}: {r.json()['warning']}")[:1000])
    q = r.json().get("quarantine") or {}
    for check, n in (q.get("moved") or {}).items():
        context.log.info(_redact(f"{label}: {n} row{'s' if n != 1 else ''} failing {check} moved to {q['table']}")[:1000])
    for t in tables:
        for c in t["checks"]:
            context.log.info(_redact(f"{label}: {t['table']}: {c['check']}: {'ok' if c['ok'] else 'FAILS' if c['severity'] == 'fail' else 'warning'} ({c['found']})")[:1000])
            if not c["ok"]:
                if c["severity"] == "fail":
                    bad.append(f"{t['table']}: {c['check']} ({c['found']})")
                else:
                    warned += 1
    if bad and step.mode != "warn":
        raise Failure(_redact(f"{label}: {len(bad)} check{'s' if len(bad) != 1 else ''} fail: " + "; ".join(bad[:10]))[:2000])
    return {"tables": len(tables), "failing": len(bad), "warnings": warned, "quarantined": sum((q.get("moved") or {}).values())}


AI_PER_RUN = 1000                  # texts an AI transform step asks at most in a run (Studio: aitransform.PER_RUN)


def _run_ai(context, token, step, label):
    """An AI transform (Studio: aitransform.py): the new or changed files of a folder through an AI function into a table,
    about 100 texts a call, until none are left or the run's share is used; what's left waits for the next run."""
    out = {"files": 0, "rows": 0, "errors": 0, "texts": 0, "left": 0}
    context.log.info(f"{label}: {step.mode} on {step.lakehouse}/{_redact(step.source_url)[:200]} into {step.target}")
    while True:
        got = _studio(label, f"/lakehouses/{urllib.parse.quote(step.lakehouse)}/ai-transform",
                      {"source": step.source_url, "target": step.target, "function": step.mode,
                       "options": json.loads(step.parameters or "{}"), "budget": min(100, AI_PER_RUN - out["texts"])}, token, timeout=3600)
        for k in ("files", "rows", "errors", "texts"):
            out[k] += got.get(k, 0)
        out["left"] = got.get("left", 0)
        if got.get("private"):
            context.log.info(f"{label}: private data found ({', '.join(f'{v} {k}' for k, v in got['private'].items())}): "
                             + ("replaced before it went to the model" if got.get("policy") == "block" else "sent, as the policy only warns"))
        if got.get("skipped_rows"):
            context.log.info(f"{label}: {got['skipped_rows']} row(s) past the first 300 of a file left out")
        context.log.info(f"{label}: {out['files']} file(s), {out['rows']} row(s) so far; {out['left']} file(s) to go")
        if not out["left"] or not got.get("files") or out["texts"] >= AI_PER_RUN:
            break
    if out["left"]:
        context.log.info(f"{label}: {out['left']} file(s) left for the next run (at most {AI_PER_RUN} texts a run)")
    if out["errors"]:
        context.log.warning(f"{label}: {out['errors']} row(s) without an answer (ai_error says why)")
    return out


def _attempts(context, config, token, i, raw: dict, step0, ctx: dict, label: str):
    """One step with its retries and time limit: (the step as filled in, its outputs)."""
    tries = max(0, min(step0.retries, 5)) + 1
    for attempt in range(1, tries + 1):
        try:
            with _time_limit(step0.timeout * 60, label):
                step, guard = _render(context, token, raw, ctx, label)
                return step, _run_step(context, config, token, i, step, label, guard, ctx, raw) or {}
        except _Paused:
            raise
        except Exception as e:                           # noqa: BLE001 — retried, then the step fails
            _time_limit.check()                          # an enclosing step's limit passed: no more tries
            if attempt >= tries:
                raise
            wait = max(0, min(step0.retry_wait, 3600))
            context.log.warning(f"{label}: try {attempt} of {tries} failed ({_redact(_short(e))}); trying again in {wait} s")
            time.sleep(wait)


MAX_ITEMS = 1000


class _ItemFailed(Exception):
    pass


def _at_once(v) -> int:
    return max(1, min(int(v or 1), 4))


def _one_item(context, config, token, i, inner, ctx, k, item, label) -> dict:
    """A For each's inner steps, in order, for one item."""
    c = {**ctx, "item": item, "index": k, "steps": dict(ctx["steps"]),                          # vars are the run's own
         "_item": "-".join(str(x) for x in (ctx.get("_item"), k) if x)}
    out, at = {}, ""
    try:
        for x in inner:
            at = x["name"]
            cfg = StepConfig(**x)
            done, out = _attempts(context, config, token, i, x, cfg, c, f"{label} item {k}, {at} ({x['kind']})")
            c["steps"][at] = out
            if cfg.kind == "set":
                ctx["vars"][done.variable] = out.get("value", "")
    except Exception as e:                               # noqa: BLE001
        _time_limit.check()
        raise _ItemFailed(f"item {k} ({_shown(item)}), {at}: {_redact(_short(e))}")
    return {"item": item, **{o: out[o] for o in ("value", "status", "exit_value", "count") if o in out}}


def _shown(item) -> str:
    return _redact(json.dumps(item, default=str))[:120]


def _side_by_side(context, config, token, i, step, inner, pairs, ctx, label, at_once, total) -> tuple[dict, list, list]:
    """Items ((index, item) pairs) at the same time, each in a worker process of its own: (results by index, errors as
    (index, text), the pairs never started). After a failure (unless it goes on) no new item starts; the ones under way finish."""
    import selectors
    todo, running, results, errors = list(pairs), {}, {}, []
    try:
        while running or (todo and (not errors or step.on_error == "continue")):
            while todo and len(running) < at_once and (not errors or step.on_error == "continue"):
                k, item = todo.pop(0)
                context.log.info(f"{label}: item {k}/{total} {_shown(item)}")
                running[k] = _Worker({"i": i, "item": [k, item], "inner": inner, "ctx": ctx, "label": label, "token": token, "key": _CONNECTION_KEY,
                                      "env": _WS_ENV, "envs": _ENVS, "secrets": sorted(_SECRETS), "run_id": context.run_id,
                                      "tags": dict(context.run.tags), "pipeline_id": config.pipeline_id, "workspace_id": config.workspace_id})
            with selectors.DefaultSelector() as sel:
                for k, w in running.items():
                    sel.register(w.out, selectors.EVENT_READ, k)
                for key, _ in sel.select(timeout=5):
                    k = key.data
                    for m in running[k].messages():
                        if "log" in m:
                            getattr(context.log, m["log"])(m["text"])
                            continue
                        code = running.pop(k).close()
                        _SECRETS.update(m.get("secrets") or [])
                        if "result" in m:
                            results[k] = m["result"]
                        else:
                            errors.append((k, _redact(m["error"]) if "error" in m else f"item {k}: its process was killed, probably out of memory"
                                           if code == -9 else f"item {k}: its process ended unexpectedly ({code})"))
                            context.log.warning(f"{label}: {errors[-1][1]}" + ("; going on with the other items" if step.on_error == "continue" else ""))
                        break
            _time_limit.check()
    finally:
        for w in running.values():
            w.kill()
    return results, errors, todo


class _ItemsFailed(Failure):
    """A For each whose items failed. `rerun` is what a rerun from the failed step needs to do only those items:
    {"items": [[index, item], …] (the failed ones, and the ones a stop left undone), "failed": [index, …],
    "done": [[index, result], …] (the ones that succeeded), "count": all items}."""
    def __init__(self, message, rerun):
        super().__init__(message)
        self.rerun = rerun


def _failed_items_text(failed: list, values: dict, total: int, errors: list) -> str:
    """The items that failed, by index and (short) value, then the first error: "2 of 40 items failed: item 5 ({…}), …"."""
    named = ", ".join(f"item {k} ({_shown(values[k])[:40]})" for k in failed[:8]) + (f" and {len(failed) - 8} more" if len(failed) > 8 else "")
    return f"{len(failed)} of {total} items failed: {named}; first error: {errors[0][1][:200]}"


def _run_each(context, config, token, i, step, label, ctx, raw) -> dict:
    """For each: the inner steps in order for every item, one item at a time or up to four. An inner
    step that fails ends its item; then the rest stops, or (continue) goes on and the step fails at the end.
    A rerun from the failed step (ctx["_rerun"][<name>]) does only the items that failed (or weren't done), with their values then."""
    from jinja2 import Undefined
    from poldrix_pipelines import templates as T
    again = ((ctx.get("_rerun") or {}).get(step.name) or {}) if step.name else {}
    if again.get("items"):
        pairs = [(int(k), item) for k, item in again["items"]]
        total = int(again.get("count") or len(pairs))
        done = {int(k): r for k, r in again.get("done") or []}
        context.log.info(f"{label}: rerun of the items that failed: {', '.join(str(k) for k, _ in pairs[:50])}"
                         + (f" and {len(pairs) - 50} more" if len(pairs) > 50 else "") + f" (of {total}; the others succeeded before)")
    else:
        try:
            items = T.evaluate(step.items, ctx, label)
        except T.TemplateProblem as e:
            raise Failure(str(e))
        if isinstance(items, str):
            try:
                items = json.loads(items)
            except ValueError:
                pass
        if isinstance(items, Undefined) or not isinstance(items, (list, tuple)):
            raise Failure(f"{label}: {step.items} isn't a list (a Lookup with all rows gives one: steps.<name>.rows)")
        if len(items) > MAX_ITEMS:
            raise Failure(f"{label}: {len(items)} items; at most {MAX_ITEMS}")
        pairs, total, done = list(enumerate(items, start=1)), len(items), {}
    inner = json.loads(raw.get("inner") or "[]")
    results, errors, left = dict(done), [], []
    at_once = min(_at_once(step.at_once), len(pairs) or 1)
    context.log.info(f"{label}: {len(pairs)} item(s)" + (f", {at_once} at a time" if at_once > 1 else ""))
    if at_once > 1:
        got, errors, left = _side_by_side(context, config, token, i, step, inner, pairs, ctx, label, at_once, total)
        results.update(got)
    for n, (k, item) in enumerate(pairs if at_once == 1 else []):
        context.log.info(f"{label}: item {k}/{total} {_shown(item)}")
        try:
            results[k] = _one_item(context, config, token, i, inner, ctx, k, item, label)
        except _ItemFailed as e:
            errors.append((k, str(e)))
            if step.on_error != "continue":
                left = pairs[n + 1:]
                break
            context.log.warning(f"{label}: {e}; going on with the next item")
    if errors:
        values = dict(pairs)
        failed = [k for k, _ in errors]
        again = {"items": [[k, values[k]] for k in failed] + [[k, it] for k, it in left], "failed": failed,
                 "done": [[k, results[k]] for k in sorted(results)], "count": total}
        if step.on_error != "continue":
            msg = f"{label}: {errors[0][1]}" + (f" ({len(left)} item(s) not started)" if left else "")
        else:
            msg = f"{label}: {_failed_items_text(failed, values, total, errors)}"
        raise _ItemsFailed(msg, again)
    return {"count": total, "results": [results[k] for k in sorted(results)]}


def _run_until(context, config, token, i, step, label, ctx, raw) -> dict:
    """Until: the inner steps in order, again and again, until the condition holds after a round."""
    from jinja2 import Undefined
    from poldrix_pipelines import templates as T
    inner, tries, wait = json.loads(raw.get("inner") or "[]"), int(step.tries or 10), int(step.value or 30)
    for k in range(1, tries + 1):
        c = {**ctx, "index": k, "steps": dict(ctx["steps"]), "_item": "-".join(str(x) for x in (ctx.get("_item"), k) if x)}
        out = {}
        for x in inner:
            done, out = _attempts(context, config, token, i, x, StepConfig(**x), c, f"{label} try {k}, {x['name']} ({x['kind']})")
            c["steps"][x["name"]] = out
            if x["kind"] == "set":
                ctx["vars"][done.variable] = out.get("value", "")
        try:
            met = T.evaluate(step.condition, c, label)
            met = False if isinstance(met, Undefined) else bool(met)
        except T.TemplateProblem as e:
            raise Failure(str(e))
        context.log.info(f"{label}: try {k}/{tries}: {_redact(step.condition)[:160]} → {str(met).lower()}")
        if met:
            return {"tries": k, **{o: out[o] for o in ("value", "status", "exit_value", "count") if o in out}}
        if k < tries:
            time.sleep(wait)
            _time_limit.check()
    raise Failure(f"{label}: still not {_redact(step.condition)[:160]} after {tries} tries")


def _studio_answer(r, label):
    if r.status_code != 200:
        try:
            msg = r.json().get("detail", r.text)
        except ValueError:
            msg = r.text
        raise Failure(f"{label}: {str(msg)[:300]}")
    return r.json()


def _run_other(context, token, step, label) -> dict:
    """Run pipeline in another workspace (one that lets this workspace start it): a run of its own there, as that workspace's
    identity. Only its run id and how it ended come back; with mode "wait" the step waits for it and fails when it fails."""
    head = {**_bearer(token), "X-Poldrix-Connection-Key": _CONNECTION_KEY}
    got = _studio_answer(_to_studio("POST", f"{STUDIO}/pipelines/runs/{context.run_id}/start-other", timeout=120, headers=head,
                                       json={"target": step.target, "parameters": json.loads(step.parameters) if step.parameters else {}}), label)
    context.log.info(f"{label}: started {got['pipeline']} in {got['workspace']}: run {got['run_id'][:8]}")
    if step.mode != "wait":
        return {"run_id": got["run_id"], "status": "started"}
    while True:
        time.sleep(10)
        _time_limit.check()
        st = _studio_answer(_to_studio("GET", f"{STUDIO}/pipelines/runs/{context.run_id}/started/{got['run_id']}", timeout=60, headers=head), label)["status"]
        if st in ("SUCCESS", "FAILURE", "CANCELED"):
            break
    if st != "SUCCESS":
        raise Failure(f"{label}: {got['pipeline']} in {got['workspace']} {'failed' if st == 'FAILURE' else 'was canceled'} (run {got['run_id'][:8]}; its workspace has the details)")
    context.log.info(f"{label}: {got['pipeline']} in {got['workspace']} succeeded")
    return {"run_id": got["run_id"], "status": "success"}


def _run_child(context, config, token, i, step, label, ctx) -> dict:
    """Run pipeline: the other pipeline's steps, in this run (a run of its own would need one of the
    few places runs have, and wait for it while holding one). Another workspace's pipeline: _run_other."""
    import types
    if step.kind == "pipeline" and "/" in step.target:
        return _run_other(context, token, step, label)
    depth = ctx.get("_depth", 0) + 1
    if depth > 5:
        raise Failure(f"{label}: pipelines running pipelines more than 5 deep")
    r = _to_studio("POST", f"{STUDIO}/pipelines/runs/{context.run_id}/child", timeout=60,
                      json={"dataflow": int(step.target)} if step.kind == "dataflow" else
                      {"pipeline": int(step.target), "parameters": json.loads(step.parameters) if step.parameters else {}},
                      headers={**_bearer(token), "X-Poldrix-Connection-Key": _CONNECTION_KEY})
    if r.status_code != 200:
        try:
            msg = r.json().get("detail", r.text)
        except ValueError:
            msg = r.text
        raise Failure(f"{label}: {str(msg)[:300]}")
    child = r.json()
    steps = [StepConfig(**s) for s in child["steps"]]
    _environments(context, config, token, steps)
    mine = {k: ctx[k] for k in ("run_date", "run_time", "run_datetime", "workspace", "run_id", "_item", "library") if k in ctx}
    inner = {**mine, "trigger": "pipeline", "trigger_file": "", "trigger_files": [], "trigger_event": {}, "trigger_events": [], **child["params"], "pipeline": child["name"],
             "steps": {}, "vars": {}, "_depth": depth}
    context.log.info(f"{label}: running {child['name']}, {len(steps)} step(s)" + (
        ", with " + _redact(", ".join(f"{k}={v!r}" for k, v in child["params"].items()))[:300] if child["params"] else ""))
    cfg = types.SimpleNamespace(pipeline_id=config.pipeline_id, workspace_id=config.workspace_id, steps=steps)
    _Run(context, cfg, token, {"parallel": 1}, child["steps"], inner, prefix=label, at=i).go()
    return {"vars": inner["vars"], "ran": len(steps)}


def _met(d: dict, state: dict, ctx: dict) -> bool:
    """Is a dependency's condition met: the step it names ran and ended as required."""
    st = state.get(d["step"])
    on = d.get("on", "success")
    if on == "success":
        return st == "success"
    if on == "failure":
        return st == "failed"
    if on == "completion":
        return st in ("success", "failed")
    if on.startswith("case:") or on == "default":       # after a Switch
        return st == "success" and str(ctx["steps"].get(d["step"], {}).get("result")) == on.removeprefix("case:")
    if on in ("true", "false"):
        return st == "success" and bool(ctx["steps"].get(d["step"], {}).get("result")) == (on == "true")
    return False

def _context(context, config, cred) -> dict:
    """What templates see: parameters, built-ins, and (filled in as the run goes) steps / vars."""
    import datetime
    from zoneinfo import ZoneInfo
    now = datetime.datetime.now(ZoneInfo(TZ))
    ctx = {"run_date": now.strftime("%Y-%m-%d"), "run_time": now.strftime("%H:%M:%S"),
           "run_datetime": now.isoformat(timespec="seconds"), "pipeline": cred.get("pipeline_name", ""),
           "trigger": context.run.tags.get("poldrix/trigger", ""), "workspace": config.workspace_id,
           "run_id": context.run_id, "trigger_file": "", "trigger_files": [], "trigger_event": {}, "trigger_events": []}
    ctx.update(cred.get("params") or {})
    ctx.update({"steps": {}, "vars": {}, "library": cred.get("library") or {}})      # (library: the workspace's variable libraries)
    return ctx


_SECRETS: set[str] = set()        # every secret value this run handed out: masked wherever the run logs


def _redact(text: str, keep_length: bool = False) -> str:
    """Every secret this run handed out masked: as itself, percent-encoded (in a URL) and escaped (in JSON). Mask a
    text before cutting it short (a secret cut in two isn't recognised); keep_length: as many dots as it had, so
    positions in the text stay where they were."""
    for v in _SECRETS:
        if v and len(v) >= 4:
            for form in sorted({v, urllib.parse.quote(v, safe=""), urllib.parse.quote_plus(v, safe=""), json.dumps(v)[1:-1]}, key=len, reverse=True):
                text = text.replace(form, "•" * len(form) if keep_length else "•••")
    return text


_URL_ODD = re.compile(r"[\s\\\x00-\x1f\x7f]")       # (a space, backslash or control character: parsers read those differently)


def _url_origin(url: str) -> tuple[str, str, int] | None:
    """(scheme, host, port) a URL is sent to, the port filled in (443 / 80); None when it can't be read one way only:
    a space, backslash or control character, a port that isn't one, or Python's and the HTTP library's (urllib3's)
    readings disagree (https://evil.example\\@api.example/ is api.example to one and evil.example to the other)."""
    if not isinstance(url, str) or _URL_ODD.search(url):
        return None
    p = urllib.parse.urlsplit(url)
    scheme = p.scheme.lower()
    if scheme not in ("http", "https") or not p.hostname:
        return None
    try:
        port = p.port or (443 if scheme == "https" else 80)
    except ValueError:
        return None
    host = p.hostname.lower().removesuffix(".")
    try:
        from urllib3.util import parse_url              # (what requests sends to)
    except ImportError:
        return scheme, host, port
    try:
        q = parse_url(url)
    except Exception:                                    # noqa: BLE001 — unreadable to it: not sent
        return None
    if ((q.scheme or "").lower(), (q.host or "").lower().removesuffix("."), q.port or (443 if scheme == "https" else 80)) != (scheme, host, port):
        return None
    return scheme, host, port


def _secret_origin(c: dict) -> tuple[str, str, int]:
    """Where a secret connection's value may go: HTTPS to its host and port (443 unless saved with another), or plain
    HTTP (port 80 unless another) only for one saved with Plain HTTP, an API on your own network without TLS."""
    try:
        plain = bool(json.loads(c.get("options") or "{}").get("plain"))
    except (ValueError, AttributeError):
        plain = False
    return ("http" if plain else "https"), str(c["host"]).lower().removesuffix("."), int(c.get("port") or (80 if plain else 443))


def _show_origin(o: tuple[str, str, int]) -> str:
    scheme, host, port = o
    return f"{scheme}://{host}" + ("" if port == (443 if scheme == "https" else 80) else f":{port}")


class _SecretGuard:
    """secret('<connection>') in a Web step: the value of a secret connection, which may only be sent to the address
    stored with it: HTTPS, its host, its port (_secret_origin). Checked against the rendered URL before the request
    (and the request follows no redirect)."""
    def __init__(self, context, token):
        self.context, self.token, self.used = context, token, {}

    def __call__(self, name):
        c = _connection(self.context, self.token, name)
        if c.get("kind") != "secret":
            raise Failure(f"{name} isn't a secret connection")
        self.used[name] = _secret_origin(c)
        _SECRETS.add(c["password"])
        return c["password"]

    def check(self, url: str, label: str):
        got = _url_origin(url)
        for name, allowed in self.used.items():
            if got == allowed:
                continue
            to = f"{label}: secret {name} may only be sent to {_show_origin(allowed)}"
            if got is None:
                raise Failure(f"{to}; this URL can't be read one way only (a space, backslash or control character, or an odd "
                              "port or user@ part): write it plainly")
            why = ""
            if got[0] == "http" and allowed[0] == "https":
                why = (" (secrets go over HTTPS only; for an API on your own network without TLS, save the connection again "
                       "with Plain HTTP)")
            raise Failure(f"{to}, not {_redact(_show_origin(got))}{why}")


def _render(context, token, raw: dict, ctx: dict, label: str):
    from poldrix_pipelines import templates as T
    guard = _SecretGuard(context, token) if raw.get("kind") == "web" else None
    c = dict(ctx)
    if guard:
        c["secret"] = guard
    try:
        rendered = T.render_step(raw, c, label)
    except T.TemplateProblem as e:
        raise Failure(str(e))
    return StepConfig(**rendered), guard


def _short(e: Exception) -> str:
    """An error as a person reads it: Trino's message without its wrapping (TrinoUserError(type=…, message="…"))."""
    return (getattr(e, "description", None) or getattr(e, "message", None) or str(e) or type(e).__name__)[:600]


def _run_step(context, config, token, i, step, label, guard=None, ctx=None, raw=None) -> dict | None:
    """Runs one step; returns its outputs (steps.<name>.<output> for later steps)."""
    if step.kind == "foreach":
        return _run_each(context, config, token, i, step, label, ctx or {}, raw or {})
    if step.kind == "until":
        return _run_until(context, config, token, i, step, label, ctx or {}, raw or {})
    if step.kind in ("pipeline", "dataflow"):
        return _run_child(context, config, token, i, step, label, ctx or {})
    if step.kind == "switch":
        from poldrix_pipelines import templates as T
        from jinja2 import Undefined
        try:
            value = T.evaluate(step.condition, ctx or {}, label)
        except T.TemplateProblem as e:
            raise Failure(str(e))
        if isinstance(value, Undefined):
            raise Failure(f"{label}: {step.condition} has no value")
        value = str(value)
        result = value if value in json.loads(step.cases or "[]") else "default"
        context.log.info(f"{label}: {_redact(step.condition)[:120]} is {_redact(value)[:80]!r} → {result}")
        return {"result": result, "value": value}
    if step.kind == "if":
        from poldrix_pipelines import templates as T
        try:
            result = bool(T.evaluate(step.condition, ctx or {}, label))
        except T.TemplateProblem as e:
            raise Failure(str(e))
        context.log.info(f"{label}: {_redact(step.condition)[:200]} → {str(result).lower()}")
        return {"result": result}
    if step.kind == "fail":
        raise Failure(step.value[:2000] or "Fail step")
    if step.kind == "wait":
        secs = max(1, min(int(float(step.value or 1)), 6 * 3600))
        context.log.info(f"{label}: waiting {secs} s")
        time.sleep(secs)
        return {}
    if step.kind == "notebook":
        return _run_notebook(context, config, token, i, step, label, (ctx or {}).get("_item"))
    elif step.kind == "sql":
        return _run_sql(context, token, step, label)
    elif step.kind == "refresh":
        return _run_refresh(context, token, step, label)
    elif step.kind == "semantic":
        return _run_semantic(context, config, token, step, label)
    elif step.kind == "quality":
        return _run_quality(context, token, step, label)
    elif step.kind == "delete":
        return _run_delete(context, token, step, label, raw)
    elif step.kind == "eventhouse":
        return _run_eventhouse(context, config, token, step, label)
    elif step.kind == "ai":
        return _run_ai(context, token, step, label)
    elif step.kind == "report":
        return _run_report(context, token, step, label)
    elif step.kind == "function":
        return _run_function(context, config, token, step, label)
    elif step.kind == "email":
        return _run_email(context, token, step, label)
    elif step.kind == "approval":
        return _run_approval(context, token, step, label)
    elif step.kind == "lookup":
        return _run_lookup(context, token, step, label)
    elif step.kind == "set":
        context.log.info(f"{label}: {step.variable} = {_redact(step.value)[:200]!r}")
        return {"value": step.value}
    elif step.kind == "script":
        _run_script(context, config, token, step, label)
    elif step.kind == "alert":
        _run_alert(context, config, token, step, label)
    elif step.kind == "copy" and step.connection:
        return _copy_from_db(context, token, step, label)
    elif step.kind == "copy":
        return _run_copy(context, token, step, label)
    elif step.kind == "mirror":
        return _mirror(context, config, token, step, label)
    elif step.kind == "web":
        return _run_web(context, step, label, guard)
    else:
        raise Failure(f"{label}: unknown step type {step.kind!r}")


class StepTimeout(Exception):
    pass


class _time_limit:
    """A step's time limit: SIGALRM in the op's (main) thread interrupts what the step waits on
    (a query, a request, the notebook's kernel), and the step fails with a timeout. Limits nest
    (a For each and the steps in it): the timer always runs to the nearest end."""
    active: list = []

    def __init__(self, seconds: int, label: str):
        self.seconds, self.label = int(seconds or 0), label

    @classmethod
    def check(cls):
        """Fail when an enclosing limit has passed (something caught its interruption)."""
        for lim in cls.active:
            if time.monotonic() >= lim.end:
                raise StepTimeout(f"{lim.label}: took longer than {lim.seconds // 60} min (the step's timeout)")

    @classmethod
    def _arm(cls):
        import signal
        if cls.active:
            signal.setitimer(signal.ITIMER_REAL, max(0.05, min(x.end for x in cls.active) - time.monotonic()))
        else:
            signal.setitimer(signal.ITIMER_REAL, 0)

    def __enter__(self):
        import signal
        import threading
        self.on = self.seconds > 0 and threading.current_thread() is threading.main_thread()
        if self.on:
            self.end = time.monotonic() + self.seconds
            self.old = signal.signal(signal.SIGALRM, lambda *_: (_time_limit.check(), _time_limit._arm()))
            self.active.append(self)
            self._arm()
        return self

    def __exit__(self, *exc):
        if self.on:
            import signal
            self.active.remove(self)
            if not self.active:
                signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, self.old)
            self._arm()
        return False


def _plain(v):
    import datetime
    import decimal
    if isinstance(v, (datetime.date, datetime.datetime, datetime.time)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return int(v) if v == v.to_integral_value() else float(v)
    if isinstance(v, (bytes, bytearray)):
        return v.hex()
    return v


def _run_lookup(context, token, step, label):
    """Fabric's Lookup: a query's first row (or up to 1,000 rows) for later steps:
    steps.<name>.value (first column of the first row), .row, .rows, .count."""
    import trino
    conn = trino.dbapi.connect(host=f"trino.{DOMAIN}", port=443, http_scheme="https",
                               auth=trino.auth.JWTAuthentication(token), catalog=step.lakehouse, schema="dbo",
                               source=f"pipeline:{os.environ.get('POLDRIX_LINEAGE_SOURCE', 'pipeline:').split(':')[1]}")
    context.log.info(f"{label}: on {step.lakehouse}: {_redact(step.sql)[:200]}")
    many = step.mode == "all"

    def execute():
        cur = conn.cursor()
        cur.execute(step.sql)
        return cur, (cur.fetchmany(1001) if many else cur.fetchmany(1))
    cur, rows = _again("trino", step, step.sql, context, label, execute)
    cols = [d[0] for d in cur.description or []]
    dicts = [dict(zip(cols, [_plain(v) for v in r])) for r in rows[:1000]]
    if many and len(rows) > 1000:
        context.log.warning(f"{label}: more than 1,000 rows: the first 1,000 are kept")
    first = dicts[0] if dicts else {}
    return {"value": next(iter(first.values()), None) if first else None, "row": first,
            "rows": dicts if many else ([first] if first else []), "count": len(dicts)}


def _status_name(code: int) -> str:
    """A status's standard name (401 Unauthorized), not the reason text the server sent along with it."""
    import http
    try:
        return http.HTTPStatus(code).phrase
    except ValueError:
        return {1: "informational", 2: "success", 3: "redirect", 4: "client error", 5: "server error"}.get(code // 100, "status")


def _fetch(context, label, fn, **kw):
    """fn() (a read over the network) with transient.fetch's tries, logged without credentials."""
    from poldrix_pipelines import transient
    kw.setdefault("say", lambda e: _no_credentials(_redact(f"{type(e).__name__}: {e}")))
    return transient.fetch(fn, log=context.log.warning, label=label, check=_time_limit.check, **kw)


def _run_web(context, step, label, guard=None):
    """Fabric's Web activity: one HTTP request; an error status fails the step.
    Without a secret along, the start of the answer is logged (an error's in the failure too), secrets masked.
    With one, only what can't carry it: the address it went to (no path or query), the status and its standard name,
    where a JSON body breaks. Never the request's or the answer's text: a secret can be in either in a form masking
    doesn't recognise (encoded otherwise, cut short), and an answer, its reason phrase too, is the remote server's own text."""
    method = (step.method or "GET").upper()
    headers = json.loads(step.headers) if step.headers else {}
    data = step.body.encode() if step.body else None
    secret = bool(guard and guard.used)
    if data and not any(k.lower() == "content-type" for k in headers):
        headers["Content-Type"] = "application/json" if step.body.lstrip()[:1] in "{[" else "text/plain"
    ctype = next((v for k, v in headers.items() if k.lower() == "content-type"), "")
    if data and "json" in ctype.lower():                 # (a value pasted in without | json, or one that came out empty)
        try:
            json.loads(step.body)
        except ValueError as e:
            pos, msg = getattr(e, "pos", 0), getattr(e, "msg", "not JSON")
            near = "" if secret else _redact(step.body, keep_length=True)[max(0, pos - 60):pos + 20].replace("\n", " ")
            raise Failure(f"{label}: the body isn't valid JSON ({msg}, at character {pos}" + (f": …{near}…" if near else "")
                          + "); a value put in without | json, or one that came out empty, usually does this"
                          + (" (a secret goes along: the body isn't shown)" if secret else "")) from None
    if secret:
        guard.check(step.source_url, label)
        context.log.info(f"{label}: {method} {_show_origin(_url_origin(step.source_url))} (a secret goes along: only where to is logged)")
    else:
        context.log.info(f"{label}: {method} {_redact(step.source_url.split('?')[0])}")
    # with a secret along, no redirects: a redirect could carry it to another host
    ask = lambda: requests.request(method, step.source_url, headers=headers, data=data,                          # noqa: E731
                                   timeout=(15, max(60, min((step.timeout or 5) * 60, 3600))), allow_redirects=not secret)
    try:
        if method in ("GET", "HEAD"):                    # (only a read is sent again, and only when no answer came at all)
            r = _fetch(context, label, ask, again=lambda e: isinstance(e, requests.ConnectionError) and not isinstance(e, requests.exceptions.SSLError),
                       **({"say": lambda e: type(e).__name__} if secret else {}))
        else:
            r = ask()
    except requests.RequestException as e:
        if not secret:
            raise
        # (its text names the URL, path and query too: only what kind of failure, and where to)
        raise Failure(f"{label}: {method} {_show_origin(_url_origin(step.source_url))} failed: {type(e).__name__} "
                      "(a secret goes along: the details aren't shown)") from None
    bad = r.status_code >= 400
    if secret:
        reason, shown = _status_name(r.status_code), ""
    else:                                                # (the server's own reason phrase: masked, one line, short)
        reason = re.sub(r"[\x00-\x1f\x7f]+", " ", _redact(str(r.reason or ""))).strip()[:100]
        shown = _redact(r.text[:1000 + 4096])[:1000].replace("\n", " ")
    context.log.info(f"{label}: {r.status_code} {reason}" + (f": {shown}" if shown.strip() else ""))
    if bad:
        raise Failure(f"{label}: {method} answered {r.status_code} {reason}" + (f": {shown[:300]}" if shown.strip() else "")
                      + (" (a secret went along: the answer's text isn't shown)" if secret else ""))
    try:
        parsed = r.json()
    except ValueError:
        parsed = None
    out = {"status": r.status_code, "body": r.text[:100_000], "json": parsed}
    # (with a secret along, the answer is the remote server's and may hold one too, e.g. a token: the run keeps it for the
    # steps after this one, but doesn't log it or store it for a rerun; see _done)
    return {**out, SENSITIVE: True} if secret else out


SECRET_ENV = re.compile(r"PASSWORD|SECRET|NONCE|_KEY$|^PG", re.I)
_WS_ENV = ""                                   # where this run's Environment was installed (by runner)
_ENVS: dict = {}                               # its named environments that are ready: {name: where}
_STEP_ENV = ("", "")                           # the one of the step going on: (name, where)
SANDBOX_GID = 1501                             # group poldrix-sbx (images/pipelines/Dockerfile)


def _default_lakehouse_env(notebook: bytes) -> dict:
    """The notebook's default lakehouse (Studio's metadata, or Fabric's) for `lh` / `spark` /
    `%%sql` in the kernel (poldrix.default_lakehouse): there's no notebook server to ask in a run."""
    try:
        meta = json.loads(notebook).get("metadata") or {}
    except ValueError:
        return {}
    name = ((meta.get("poldrix") or {}).get("lakehouse")
            or ((meta.get("dependencies") or {}).get("lakehouse") or {}).get("default_lakehouse_name"))
    env = {}
    kname = ((meta.get("kernelspec") or {}).get("name")) or ""
    mode = {"poldrix-python": "python", "poldrix-sql": "sql"}.get(kname)
    if mode:                                   # the notebook's kernel (poldrix.kernel_mode)
        env["POLDRIX_KERNEL_MODE"] = mode
    if not name:
        return env
    extra = [str(a.get("name")) for a in (meta.get("poldrix") or {}).get("lakehouses") or []
             if isinstance(a, dict) and a.get("name")]
    env["POLDRIX_DEFAULT_LAKEHOUSE"] = str(name)
    if extra:                                  # + Add lakehouse: their Files for Spark too
        env["POLDRIX_ATTACHED_LAKEHOUSES"] = ",".join(extra)
    return env


def _place(path: str, mode: str = "wb"):
    """A new file of this process's in a folder user code writes in too: whatever is there by that name goes, and a link
    planted there is never written through (it could lead to this process's own code)."""
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o640)
    os.fchmod(fd, 0o640)                       # (its group: the folder's, setgid)
    return os.fdopen(fd, mode)


def _sandbox(work: str, extra: dict | None = None) -> str:
    """Prepare `work` for user code running as `runner`: group-accessible, plus the environment
    it gets (this run's, minus database credentials and other secrets; POLDRIX_TOKEN, the
    workspace identity's own token, stays). Returns the env file."""
    os.chown(work, -1, SANDBOX_GID)            # shared with runner through group poldrix-sbx only
    os.chmod(work, 0o2770)                     # (setgid: files made here belong to that group too)
    env = {k: v for k, v in os.environ.items() if not SECRET_ENV.search(k)}
    env.update(HOME="/home/runner", USER="runner", LOGNAME="runner", __cwd__=work,
               PYTHONSAFEPATH="1")          # the shared work directory isn't an import location
    env.update(extra or {})
    if _STEP_ENV[0]:
        env["POLDRIX_ENVIRONMENT"] = _STEP_ENV[0]
    if _STEP_ENV[1] or _WS_ENV:                # the step's named environment, or the workspace's: for user code only
        env["PYTHONPATH"] = (_STEP_ENV[1] or _WS_ENV) + os.pathsep + env.get("PYTHONPATH", "")
    path = os.path.join(work, "sandbox-env.json")
    with _place(path, "w") as f:
        json.dump(env, f)
    return path


def _run_notebook(context, config, token, i, step, label, item=None):
    import papermill as pm

    name = urllib.parse.quote(step.notebook)
    r = _to_studio("GET", f"{STUDIO}/workspaces/{config.workspace_id}/files/{name}",
                     headers=_bearer(token), timeout=60)
    if r.status_code != 200:
        raise Failure(f"{label}: " + (f"there's no notebook called {step.notebook.removesuffix('.ipynb')!r} in this workspace (renamed or deleted?)" if r.status_code == 404 else
                                          f"can't read notebook {step.notebook!r}: {r.status_code}"))
    with tempfile.TemporaryDirectory() as d, tempfile.TemporaryDirectory() as mine:
        # the executed copy goes to a directory only this process can enter: `d` is shared with the
        # sandboxed code, which could swap a file there for a symlink to /proc/self/environ
        src, out = os.path.join(d, "in.ipynb"), os.path.join(mine, "out.ipynb")
        os.chmod(mine, 0o700)
        open(src, "wb").write(r.content)
        _use_environment(context, config, token, step, r.content)
        context.log.info(f"{label}: executing {step.notebook}" + (f" in environment {_STEP_ENV[0]}" if _STEP_ENV[0] else ""))
        error, exit_value = None, None
        os.environ["POLDRIX_LINEAGE_SOURCE"] = f"pipeline:{config.pipeline_id}:{step.notebook}"[:300]
        exit_file = os.path.join(d, "exit-value")     # notebookutils.notebook.exit() writes its value here
        advice = os.path.join(d, "advice.jsonl")       # the Spark advisor's measures, a line per cell (poldrix_advisor)
        _sandbox(d, {**_default_lakehouse_env(r.content), "POLDRIX_WORKSPACE_ID": config.workspace_id,
                     "POLDRIX_NOTEBOOK_NAME": step.notebook, "POLDRIX_RUN_ID": context.run_id,
                     "POLDRIX_NOTEBOOK_SHA": hashlib.sha256(r.content).hexdigest(),
                     "POLDRIX_EXIT_FILE": exit_file, "POLDRIX_ADVICE_FILE": advice})
        os.environ["POLDRIX_SANDBOX_DIR"] = d
        memory = _memory_now()
        try:
            params = json.loads(step.parameters) if step.parameters else {}
            if params:
                params = typed_parameters(params, _parameter_defaults(pm, src))
                context.log.info(f"{label}: parameters " + _redact(", ".join(f"{k}={v!r}" for k, v in params.items())))
            pm.execute_notebook(src, out, kernel_name="poldrix-sandbox", cwd=d, log_output=True,
                                progress_bar=False, parameters=params)
        except Exception as e:            # keep the partially executed notebook (a timeout too: StepTimeout)
            error = e
            exited = _read_regular(exit_file, 200_000)          # (sandbox-written: no symlinks followed)
            if exited is not None:                              # notebookutils.notebook.exit(value)
                exit_value = exited.decode(errors="replace")
                context.log.info(f"{label}: exit value {exit_value!r}")
                error = None
        body = _read_regular(out)
        if error is not None and (type(error).__name__ == "DeadKernelError" or "Kernel died" in str(error)):
            error = kernel_died(body, _memory_now())          # (what it was and where: the run's log, and the cell's error)
            body = with_cell_error(body, str(error))
        if body is not None:
            up = _to_studio("PUT", f"{STUDIO}/pipelines/runs/{context.run_id}/outputs/{i}",
                              params={"name": step.notebook if item is None else
                                      f"{step.notebook.removesuffix('.ipynb')} ({'item ' if str(item).isdigit() else ''}{item}).ipynb"}, data=body,
                              headers={**_bearer(token), "X-Poldrix-Connection-Key": _CONNECTION_KEY}, timeout=120)   # (the run itself: Studio asks)
            context.log.info(f"{label}: output saved ({up.status_code})")
        os.environ["POLDRIX_LINEAGE_SOURCE"] = f"pipeline:{config.pipeline_id}"
        _hand_advice(context, label if item is None else f"{label} ({item})", advice)
        if error:
            raise Failure(f"{label}: " + (spark_lost(error, memory, _memory_now()) or cell_error(error) or f"{step.notebook} failed: {error}"))
        return {"exit_value": exit_value}


# ── a failed cell, in one line ──────────────────────────────────────────────────────────────────────────────────────
_CREDENTIALS = [
    (re.compile(r"(\b[a-z][a-z0-9+.-]*://)[^\s/@'\"]+@", re.I), r"\1•••@"),                                       # user:password@host
    (re.compile(r"\b(bearer|basic)\s+[\w.~+/=-]{8,}", re.I), r"\1 •••"),
    # key=…, "password": "…", ?sig=…: a name that says it's a credential, and its value
    (re.compile(r"""(?<![A-Za-z0-9])((?:[A-Za-z0-9]+[_-])*(?:pass(?:word|wd|phrase)?|pwd|secret|token|api[_-]?key|access[_-]?key|account[_-]?key|sig|signature|credentials?|auth(?:orization)?)["']?\s*[=:]\s*)"""
                r"""(?:(["']).*?\2|[^\s"'&,;)}\]]+)""", re.I), r"\1•••"),
    (re.compile(r"([?&]key=)[^\s&'\"]+", re.I), r"\1•••"),
]


def _no_credentials(text: str) -> str:
    """What a notebook's own error or code may quote masked too: secrets the notebook got itself aren't known to the run."""
    for rx, to in _CREDENTIALS:
        text = rx.sub(to, text)
    return text


def cell_error(e: Exception) -> str:
    """A cell's error as a person needs it, in one line: "HTTPError: 404 Client Error … (cell 2, line 8: rr.raise_for_status())".
    papermill's own text is the traceback, whose last line (the message) is what a cut leaves out. "" for another error.
    Secrets are masked before anything is cut short; it's kept with the run."""
    name, frames = getattr(e, "ename", None), getattr(e, "traceback", None)
    if not name or not isinstance(frames, (list, tuple)):
        return ""
    clean = lambda t: " ".join(_no_credentials(_redact(re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", str(t or "")))).split())   # noqa: E731
    cut = lambda t, n: t if len(t) <= n else t[:n - 1] + "…"                                                      # noqa: E731
    cell = getattr(e, "exec_count", None)
    said, where = cut(clean(getattr(e, "evalue", "")), 340), f"cell {cell}" if cell else ""
    text = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", "\n".join(map(str, frames)))
    m = re.search(rf"Cell In\s?\[{cell}\], line (\d+)", text) if cell else None
    if m:
        lines, n = str(getattr(e, "source", "") or "").splitlines(), int(m[1])
        code = cut(clean(lines[n - 1]), 120) if 0 < n <= len(lines) else ""
        where += f", line {n}" + (f": {code}" if code else "")
    return f"{clean(name)}" + (f": {said}" if said else "") + (f" ({where})" if where else "")


# ── a notebook's parameters, as its parameters cell has them ────────────────────────────────────────────────────────
def _parameter_defaults(pm, path: str) -> dict:
    """The parameters cell's names and their defaults' types ({name: "int"}), papermill's reading; {} when there's none."""
    try:
        return {k: str((v or {}).get("inferred_type_name") or "") for k, v in (pm.inspect_notebook(path) or {}).items()}
    except Exception:                                    # noqa: BLE001 — the values go in as they are
        return {}


def typed_parameters(values: dict, types: dict) -> dict:
    """Values from pipeline parameters and {{ }} come as text: each one the type of its default in the notebook's parameters
    cell (max_minutes = 45: "45" -> 45). A value that doesn't read as that type is refused, naming the parameter (an empty
    one stays text, as before: a notebook may treat "" as "not given")."""
    out, kinds = {}, {"int": "a whole number", "float": "a number", "bool": "true or false", "list": "a JSON list", "dict": "a JSON object"}
    for k, v in values.items():
        t = (types.get(k) or "").split(" ")[0].lower()
        if isinstance(v, str) and t:
            s = v.strip()
            try:
                if t == "int":
                    v = int(s)
                elif t == "float":
                    v = float(s)
                elif t == "bool" and s.lower() in ("true", "false", "1", "0", "yes", "no"):
                    v = s.lower() in ("true", "1", "yes")
                elif t == "bool" and s:
                    raise ValueError(s)
                elif t in ("list", "dict") and s:
                    got = json.loads(s)
                    if not isinstance(got, list if t == "list" else dict):
                        raise ValueError(s)
                    v = got
                elif t == "none" and s.lower() in ("", "none", "null"):
                    v = None
            except ValueError:
                if s:
                    raise ValueError(f"parameter {k}: {v!r} isn't {kinds.get(t, t)}, like its default in the notebook's "
                                     "parameters cell: give it one that is") from None
        out[k] = v
    return out


# ── a kernel that died ──────────────────────────────────────────────────────────────────────────────────────────────
def _memory_now() -> dict:
    """The run container's memory (cgroup v2: its own under /sys/fs/cgroup): limit, peak and out-of-memory kills."""
    def read(name):
        try:
            with open(f"/sys/fs/cgroup/{name}") as f:
                return f.read()
        except OSError:
            return ""
    out = {}
    for k, name in (("limit", "memory.max"), ("peak", "memory.peak")):
        v = read(name).strip()
        if v.isdigit():
            out[k] = int(v)
    m = re.search(r"^oom_kill (\d+)", read("memory.events"), re.M)
    if m:
        out["oom_kills"] = int(m.group(1))
    return out


def _running_cell(cells: list) -> dict | None:
    """The code cell papermill was in when the kernel went (it marks it "running")."""
    return next((c for c in cells if c.get("cell_type") == "code"
                 and ((c.get("metadata") or {}).get("papermill") or {}).get("status") == "running"), None)


def with_cell_error(notebook: bytes | None, text: str) -> bytes | None:
    """The executed notebook with the error on the cell the kernel died in, like any cell's error (the run page, get_run)."""
    try:
        nb = json.loads(notebook)
    except (TypeError, ValueError):
        return notebook
    c = _running_cell(nb.get("cells") or [])
    if c is None:
        return notebook
    c["outputs"] = [*(c.get("outputs") or []), {"output_type": "error", "ename": "KernelDied", "evalue": text, "traceback": [text]}]
    c.setdefault("metadata", {}).setdefault("papermill", {})["status"] = "failed"
    return json.dumps(nb).encode()


def kernel_died(notebook: bytes | None, mem: dict) -> str:
    """Why a notebook's kernel died, in words: out of memory (the run's container killed it) and in which cell, if that's it."""
    where = ""
    try:
        cells = json.loads(notebook or b"{}").get("cells") or []
    except ValueError:
        cells = []
    code = [c for c in cells if c.get("cell_type") == "code"]
    for i, c in enumerate(code, 1):
        if c is _running_cell(code):
            src = "".join(c.get("source") or []) if isinstance(c.get("source"), list) else str(c.get("source") or "")
            first = next((l.strip() for l in src.splitlines() if l.strip() and not l.strip().startswith("#")), "")
            where = f"code cell {i}" + (f" ({first[:80]})" if first else "")
            break
    gb = lambda b: f"{b / 2**30:.1f} GB"
    if mem.get("oom_kills"):
        limit = f"limit {gb(mem['limit'])}" if "limit" in mem else "the run's limit"
        peak = f", peak {gb(mem['peak'])}" if "peak" in mem else ""
        return (f"out of memory{' in ' + where if where else ''} ({limit}{peak}; the Spark driver counts in it): free large objects "
                "(del, then gc.collect()), write a result that fits in pandas with PyIceberg instead of starting Spark, work in "
                "slices (a month at a time), or give the pipeline more memory (its settings)")
    return f"the notebook's kernel died{' in ' + where if where else ''} (not out of memory: a crash in a library?)"


SPARK_LOST = ("Py4JNetworkError", "Py4JError", "ConnectionRefusedError", "ConnectionResetError")


def spark_lost(error, before: dict, now: dict) -> str:
    """Why a cell lost Spark, when that was memory: its JVM was stopped (an out-of-memory stop during this step), which the
    notebook only sees as a refused connection. "" otherwise."""
    if getattr(error, "ename", "") not in SPARK_LOST or now.get("oom_kills", 0) <= before.get("oom_kills", 0):
        return ""
    cell = getattr(error, "exec_count", None)
    limit = f" (limit {now['limit'] / 2**30:.1f} GB)" if "limit" in now else ""
    return (f"Spark ran out of memory and was stopped{f' in cell {cell}' if cell else ''}{limit}: work on fewer rows or in slices, "
            "or give the pipeline more memory (its settings)")


def _hand_advice(context, step: str, path: str):
    """The Spark advisor's lines of a step (poldrix_advisor, written by the sandboxed code) to Studio, which keeps them with the
    run (sparkadvice.py: the run page, get_run, the run series). Best effort: the run goes on without."""
    raw = _read_regular(path, 2 * 1024 * 1024)
    if not raw:
        return
    lines = []
    for line in raw.decode(errors="replace").splitlines()[:300]:
        try:
            x = json.loads(line)
        except ValueError:
            continue
        if isinstance(x, dict):
            lines.append(x)
    if not lines:
        return
    try:
        r = _to_studio("POST", f"{STUDIO}/pipelines/runs/{context.run_id}/spark-advice", json={"step": step, "lines": lines},
                       headers={"X-Poldrix-Connection-Key": _CONNECTION_KEY}, timeout=30)
        if r.status_code != 200:
            context.log.warning(f"{step}: the Spark advisor's notes weren't kept: {r.status_code}")
    except requests.RequestException as e:
        context.log.warning(f"{step}: the Spark advisor's notes weren't kept: {_short(e)}")


def _read_regular(path: str, limit: int = 200 * 1024 * 1024) -> bytes | None:
    """A file's bytes if it is a regular file (never through a symlink), else None."""
    import stat
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        return None
    with os.fdopen(fd, "rb") as f:
        st = os.fstat(f.fileno())
        if not stat.S_ISREG(st.st_mode) or st.st_size > limit:
            return None
        return f.read(limit)


_LAKE_VIEW = re.compile(r"^\s*(--[^\n]*\n\s*)*(create\s+(or\s+replace\s+)?|refresh\s+|drop\s+)"
                        r"materialized\s+lake\s+views?\b", re.I)


def split_sql(text: str) -> list[str]:
    """A script's statements, split at semicolons outside quotes and comments; comment-only parts
    dropped. (Same as studio/app/services.py split_sql: a unit test keeps the two equal.)"""
    out, cur, i, n = [], [], 0, len(text)
    while i < n:
        c = text[i]
        if c in ("'", '"'):
            j = i + 1
            while j < n:
                if text[j] == c:
                    if j + 1 < n and text[j + 1] == c:
                        j += 2
                        continue
                    break
                j += 1
            cur.append(text[i:j + 1]); i = j + 1
        elif text.startswith("--", i):
            j = text.find("\n", i)
            j = n if j < 0 else j
            cur.append(text[i:j]); i = j
        elif text.startswith("/*", i):
            j = text.find("*/", i + 2)
            j = n if j < 0 else j + 2
            cur.append(text[i:j]); i = j
        elif c == ";":
            out.append("".join(cur)); cur = []; i += 1
        else:
            cur.append(c); i += 1
    out.append("".join(cur))
    code_only = lambda q: re.sub(r"--[^\n]*|/\*.*?\*/", "", q, flags=re.S).strip()
    return [q.strip() for q in out if code_only(q)]


def _run_sql(context, token, step, label):
    """A SQL step: one statement or a script (statements separated by ;), in order; the first
    failing statement fails the step (Fabric's Script activity). With a connection: on that database (_run_sql_on_db)."""
    if step.connection:
        return _run_sql_on_db(context, token, step, label)
    parts = split_sql(step.sql)
    n = 0
    for k, stmt in enumerate(parts, start=1):
        n = _run_statement(context, token, step, stmt, label if len(parts) == 1 else f"{label} [{k}/{len(parts)}]")
    return {"rows": n or 0}


def _db_connect(conn, multi=False):
    """A new connection to a database connection's server, with its login (not in autocommit: dbscript commits)."""
    from poldrix_pipelines import dbtls
    if conn["kind"] == "postgres":
        import psycopg
        return psycopg.connect(host=conn["host"], port=conn["port"], dbname=conn["database"],
                               user=conn["username"], password=conn["password"], connect_timeout=15, **_pg_limits(conn), **dbtls.pg(conn))
    if conn["kind"] == "mssql":
        return _mssql(conn)
    from pymysql.constants import CLIENT
    # (MySQL's own limit is for SELECT only: for the rest we stop waiting a little later, and _mysql_stop ends it there)
    c = dbtls.mysql_connect(conn, host=conn["host"], port=conn["port"], database=conn["database"], user=conn["username"],
                            password=conn["password"], connect_timeout=15, client_flag=CLIENT.MULTI_STATEMENTS if multi else 0,
                            **({"read_timeout": _seconds(conn) + 5} if _seconds(conn) else {}))
    with c.cursor() as cur:
        _mysql_limits(conn, cur)
    return c


def _mysql_stop(conn, c, e) -> str | None:
    """A statement we stopped waiting for still runs on the server: it's ended there, from a second connection. What to say
    instead of the driver's "Lost connection"; None: another error."""
    if not _seconds(conn) or not e.args or e.args[0] != 2013 or "timed out" not in str(e):
        return None
    said = f"it took longer than {_seconds(conn):,} seconds, the limit of this connection"
    left = _mysql_kill(conn, c)
    return f"{said}; it couldn't be stopped on the server and may still be running there ({left})" if left else said


def _mysql_kill(conn, c) -> str:
    """Ends a connection's statement on the server, from a second connection. Returns why it couldn't ("": done)."""
    try:
        k = _db_connect(conn)
        try:
            with k.cursor() as cur:
                cur.execute(f"KILL {int(c.thread_id())}")
        finally:
            k.close()
    except Exception as e:                                 # noqa: BLE001
        return type(e).__name__
    return ""


@contextlib.contextmanager
def _mysql_clock(conn, c, used: dict):
    """Around each wait for rows of a copy: MySQL's own limit would go on counting while we write what was read, so we count the
    waiting ourselves and end the query on the server once it's over the connection's seconds. used: {"seconds", "over"}."""
    import threading

    def end():
        used["over"] = True
        _mysql_kill(conn, c)
    began = time.monotonic()
    t = threading.Timer(max(0.01, _seconds(conn) - used["seconds"]), end)
    t.daemon = True
    t.start()
    try:
        yield
    except Exception:
        if not used["over"]:
            raise
    finally:
        t.cancel()
        used["seconds"] += time.monotonic() - began
    if used["over"]:
        raise Failure(f"reading took longer than {_seconds(conn):,} seconds, the limit of this connection: copy only what's new, or ask its workspace's admins")


def _run_sql_on_db(context, token, step, label):
    """Fabric's Script / Stored procedure activity on an outside database (poldrix_pipelines/dbscript.py): the statements, then
    the procedure (target) with its parameters, in one transaction, with the connection's login. It writes there.
    Outputs as a Lookup's (rows of the last query, up to 1,000), and changed."""
    from poldrix_pipelines import dbscript
    conn = _connection(context, token, step.connection)
    if conn["kind"] not in ("postgres", "mysql", "mssql"):
        raise Failure(f"{label}: {step.connection} isn't a Postgres, MySQL/MariaDB or SQL Server connection")
    statements = ([step.sql.strip()] if step.mode == "batch" else split_sql(step.sql)) if step.sql.strip() else []
    params = json.loads(step.parameters) if step.parameters else {}
    try:
        with _turn(conn):
            out = dbscript.run(conn["kind"], lambda: _db_connect(conn, multi=step.mode == "batch"), statements,
                           step.target, params, tag=lambda q: _tagged(conn, q), log=lambda m: context.log.info(f"{label}: on {step.connection}: {_redact(m)}"),
                           error_text=_mssql_error if conn["kind"] == "mssql" else (lambda e: str(e).strip()[:1000] or type(e).__name__), passthrough=(StepTimeout,),
                           stopped=(lambda c, e: _mysql_stop(conn, c, e)) if conn["kind"] == "mysql" else None)
    except dbscript.ScriptError as e:
        raise Failure(f"{label}: {_redact(str(e))[:1000]} (nothing of this step was committed)") from None
    context.log.info(f"{label}: committed: {out['count']} row(s) returned" + (" (only the first 1,000 kept)" if out.pop("more") else "")
                     + f", {out['changed']} row(s) changed")
    return out


def _run_statement(context, token, step, sql, label):
    import trino

    if _LAKE_VIEW.match(sql):
        # Fabric's materialized lake views: Studio keeps them and refreshes them on Trino, as us
        context.log.info(f"{label}: on {step.lakehouse}: {_redact(sql)[:200]}")

        def refresh():
            r = _to_studio("POST", f"{STUDIO}/lakehouses/{step.lakehouse}/lake-views/sql", json={"sql": sql, "dialect": "trino"},
                           headers=_bearer(token), timeout=6 * 3600)
            if r.status_code != 200:
                try:
                    msg = r.json().get("detail", r.text)
                except ValueError:
                    msg = r.text
                e = Failure(f"{label}: {msg}")
                e.transient_text = f"{str(msg)[:1000]}" + (f" (HTTP {r.status_code})" if r.status_code in (502, 503) else "")
                raise e
            return r.json()
        out = _again("trino", step, sql, context, label, refresh)
        for row in out["rows"]:
            context.log.info(f"{label}: " + ", ".join(f"{c} {v}" for c, v in zip(out["columns"], row)))
        context.log.info(f"{label}: done")
        return

    conn = trino.dbapi.connect(host=f"trino.{DOMAIN}", port=443, http_scheme="https",
                               auth=trino.auth.JWTAuthentication(token), catalog=step.lakehouse, schema="dbo",
                               source=f"pipeline:{os.environ.get('POLDRIX_LINEAGE_SOURCE', 'pipeline:').split(':')[1]}")
    context.log.info(f"{label}: on {step.lakehouse}: {_redact(sql)[:200]}")

    def execute():
        def one(q):
            cur = conn.cursor()
            cur.execute(q)
            return cur.fetchall()
        from poldrix_pipelines import viewsec          # (views run as their reader unless they say otherwise: Studio's viewsec.py)
        return viewsec.run_view(one, sql, step.lakehouse, "dbo", context.log.info)
    rows = _again("trino", step, sql, context, label, execute)
    context.log.info(f"{label}: done ({len(rows)} row(s) returned)")
    return len(rows)


ENV_COPY_MAX = 2 << 30                          # bytes, packed (Studio's limits.py has the same)


def _environment(context, config, token):
    """Fabric 'Environment': the workspace's requirements.txt, installed for this run."""
    import subprocess
    import sys
    r = _to_studio("GET", f"{STUDIO}/workspaces/{config.workspace_id}/files/requirements.txt",
                     headers=_bearer(token), timeout=60)
    if r.status_code == 404:
        return
    r.raise_for_status()
    # installed by the sandbox user, with the sandbox's environment: building a package runs its
    # code, and the packages are user code; this process (it holds the connection key) never
    # imports from there, only the sandboxed notebook/script steps do
    global _WS_ENV
    work = tempfile.mkdtemp(prefix="wsenv-")
    target = os.path.join(work, "site")
    req = os.path.join(work, "requirements.txt")
    envfile = _sandbox(work)
    with _place(req) as f:
        f.write(r.content)
    context.log.info("installing the workspace environment (requirements.txt)")
    p = subprocess.run(["sudo", "-n", "-u", "runner", "/opt/poldrix/sandbox-run", envfile, sys.executable, "-m", "pip",
                        "install", "--quiet", "--disable-pip-version-check", "--no-cache-dir",
                        "--target", target, "-r", req], capture_output=True, text=True, timeout=1800)
    if p.returncode != 0:
        why = (p.stderr or p.stdout)[-3000:]
        if not (offline := _NO_INDEX.search(why)) or not _kept_environment(context, token, r.content, work, envfile, target + "-kept"):
            raise Failure(("the package index can't be reached, so requirements.txt can't be installed (no copy of it is kept yet):\n" if offline
                           else "requirements.txt failed to install:\n") + why)
        target += "-kept"
        context.log.warning("the package index can't be reached: using the packages an earlier run installed for this requirements.txt")
    else:
        _keep_environment(context, token, r.content, work, envfile, target)
    _WS_ENV = target
    context.log.info("workspace environment ready")


# pip's words when it can't reach its index (it then also says "No matching distribution found", which misleads)
_NO_INDEX = re.compile(r"after connection broken|NewConnectionError|NameResolutionError|Temporary failure in name resolution|ConnectTimeout|"
                       r"Read timed out|Network is unreachable|Max retries exceeded")


def _kept(context, token, requirements: bytes) -> tuple[str, dict]:
    """Where the copy for this requirements.txt is kept (Studio: environments.py), and the headers to ask with."""
    import poldrix_envs as envs
    key = envs.key(envs.lock_text(requirements.decode(errors="replace"), ""))
    return (f"{STUDIO}/pipelines/runs/{context.run_id}/environments/requirements-txt/{key}",
            {**_bearer(token), "X-Poldrix-Connection-Key": _CONNECTION_KEY})


def _sandboxed(envfile, *cmd, timeout=1800):
    import subprocess
    return subprocess.run(["sudo", "-n", "-u", "runner", "/opt/poldrix/sandbox-run", envfile, *cmd], capture_output=True, text=True, timeout=timeout)


def _kept_environment(context, token, requirements, work, envfile, target) -> bool:
    """Unpack the copy an earlier run kept; False: there's none that can be used."""
    url, headers = _kept(context, token, requirements)
    copy = os.path.join(work, "copy.tar.gz")
    with _to_studio("GET", url, headers=headers, timeout=600, stream=True) as r:
        if r.status_code != 200:
            return False
        with _place(copy) as f:
            for part in r.iter_content(1 << 20):
                f.write(part)
    p = _sandboxed(envfile, "sh", "-c", 'mkdir -p "$2" && tar -xzf "$1" -C "$2"', "sh", copy, target)
    os.unlink(copy)
    return p.returncode == 0


def _keep_environment(context, token, requirements, work, envfile, target):
    """Keep what this run installed for a day the index can't be reached; once per requirements.txt. Never stops the run."""
    import subprocess
    try:
        url, headers = _kept(context, token, requirements)
        with requests.get(url, headers=headers, timeout=60, stream=True) as r:
            if r.status_code != 404:
                return
        out = os.path.join(work, "new.tar.gz")
        p = _sandboxed(envfile, "tar", "-C", target, "--exclude=__pycache__", "-I", "gzip -1", "-cf", out, ".")
        with os.fdopen(os.open(out, os.O_RDONLY | os.O_NOFOLLOW), "rb") as f:
            if p.returncode == 0 and os.fstat(f.fileno()).st_size <= ENV_COPY_MAX:
                requests.put(url, headers=headers, data=f, timeout=900).raise_for_status()
                context.log.info("kept a copy of these packages, for when the package index can't be reached")
    except (OSError, requests.RequestException, subprocess.TimeoutExpired) as e:
        context.log.warning(f"these packages aren't kept for when the index can't be reached: {e}")


def _environments(context, config, token, steps):
    """Make ready what the notebook and script steps need before the first starts: the named environments they pick (the
    step's setting, or poldrix.environment(name=…) in the notebook), and requirements.txt when a step has no choice of its own."""
    import poldrix_envs
    todo = []
    for s in steps:
        for x in [{"kind": s.kind, "notebook": s.notebook, "script": s.script, "environment": s.environment}, *(json.loads(s.inner) if s.inner else [])]:
            if x.get("kind") in ("notebook", "script"):
                todo.append(x)
    if not todo:
        return
    r = _to_studio("GET", f"{STUDIO}/workspaces/{config.workspace_id}/files", headers=_bearer(token), timeout=60)
    r.raise_for_status()
    named = any(re.fullmatch(r"env-[a-z][a-z0-9-]*\.txt", f["name"]) for f in r.json()["files"])
    picks = set()
    for x in todo:
        pick, file = x.get("environment") or "", x.get(x["kind"]) or ""
        if not pick and named and file and "{{" not in file:
            f = _to_studio("GET", f"{STUDIO}/workspaces/{config.workspace_id}/files/{urllib.parse.quote(file)}", headers=_bearer(token), timeout=60)
            pick = poldrix_envs.asked_for(f.content, x["kind"] == "notebook") if f.status_code == 200 else ""
        picks.add(pick)
    if "" in picks and not _WS_ENV:
        _environment(context, config, token)
    for name in sorted(picks - {""}):
        _named_environment(context, config, token, name)


def _use_environment(context, config, token, step, content: bytes):
    """The environment of the step that starts now."""
    global _STEP_ENV
    import poldrix_envs
    name = step.environment or poldrix_envs.asked_for(content, step.kind == "notebook")
    _STEP_ENV = (name, _named_environment(context, config, token, name)) if name else ("", "")


def _named_environment(context, config, token, name: str) -> str:
    """Where a named environment is installed for this run: unpacked from the copy an earlier run stored, else installed from its
    lock, else resolved from its requirements (then locked), and stored for the next run. As the sandbox user, like _environment."""
    global _STEP_ENV
    import subprocess
    import poldrix_envs as envs
    if name in _ENVS:
        return _ENVS[name]
    _STEP_ENV = ("", "")
    base = f"{STUDIO}/workspaces/{config.workspace_id}/files"
    txt, lockfile = envs.files(name)
    r = _to_studio("GET", f"{base}/{urllib.parse.quote(txt)}", headers=_bearer(token), timeout=60)
    if r.status_code == 404:
        raise Failure(f"this workspace has no environment called {name!r} (deleted or renamed?)")
    r.raise_for_status()
    req = r.text
    r = _to_studio("GET", f"{base}/{lockfile}", headers=_bearer(token), timeout=60)
    lock = r.text if r.status_code == 200 else ""
    had = envs.usable(req, lock)
    work = tempfile.mkdtemp(prefix="env-")
    target, envfile = os.path.join(work, "site"), _sandbox(work)

    def run(*cmd, timeout=1800):
        return subprocess.run(["sudo", "-n", "-u", "runner", "/opt/poldrix/sandbox-run", envfile, *cmd], capture_output=True, text=True, timeout=timeout)

    def stored(key):
        return f"{STUDIO}/pipelines/runs/{context.run_id}/environments/{name}/{key}"
    keyed = {**_bearer(token), "X-Poldrix-Connection-Key": _CONNECTION_KEY}
    if had:
        with _to_studio("GET", stored(envs.key(lock)), headers=keyed, timeout=600, stream=True) as r:
            if r.status_code == 200:
                copy = os.path.join(work, "copy.tar.gz")
                with _place(copy) as f:
                    for part in r.iter_content(1 << 20):
                        f.write(part)
                p = run("sh", "-c", 'mkdir -p "$2" && tar -xzf "$1" -C "$2"', "sh", copy, target)
                os.unlink(copy)
                if p.returncode == 0:
                    context.log.info(f"environment {name}: ready (its stored copy)")
                    _ENVS[name] = target
                    return target
                context.log.warning(f"environment {name}: its stored copy can't be used, installing it again: {p.stderr[-300:]}")
                target = os.path.join(work, "site2")
    context.log.info(f"environment {name}: installing " + ("its locked versions" if had else "and locking the versions"))
    file = os.path.join(work, "requirements.txt")
    with _place(file, "w") as f:
        f.write(lock if had else req)
    p = run(*envs.pip_install(sys.executable, target, file, had))
    if p.returncode != 0:
        raise Failure(f"environment {name} couldn't be installed:\n" + (p.stderr or p.stdout)[-3000:])
    if not had:
        p = run(*envs.pip_freeze(sys.executable, target), timeout=120)
        if p.returncode != 0:
            raise Failure(f"environment {name}: its versions couldn't be read:\n" + p.stderr[-1000:])
        lock = envs.lock_text(req, p.stdout)
        r = _to_studio("PUT", f"{base}/{lockfile}", headers=_bearer(token), data=lock.encode(), timeout=60)
        if r.status_code >= 300:
            context.log.warning(f"environment {name}: its versions couldn't be locked ({r.status_code} {r.text[:200]}): the next run may get others")
    _ENVS[name] = target
    try:                                         # (for the next run; without it, that one installs again)
        out = os.path.join(work, "new.tar.gz")
        p = run("tar", "-C", target, "--exclude=__pycache__", "-I", "gzip -1", "-cf", out, ".")
        fd = os.open(out, os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(fd, "rb") as f:
            size = os.fstat(f.fileno()).st_size
            if p.returncode != 0 or size > ENV_COPY_MAX:
                context.log.info(f"environment {name}: too large to keep ready ({size >> 20:,} MB): each run installs it")
            else:
                r = requests.put(stored(envs.key(lock)), headers=keyed, data=f, timeout=900)
                context.log.info(f"environment {name}: ready, " + ("kept for later runs" if r.status_code < 300 else f"but not kept ({r.status_code})"))
    except (OSError, requests.RequestException, subprocess.TimeoutExpired) as e:
        context.log.warning(f"environment {name}: ready, but not kept for later runs: {e}")
    return target


def _run_alert(context, config, token, step, label):
    """Fabric Activator: when the SQL condition returns rows, Studio decides whether it fires and does
    the alert's actions (email, pipeline, notebook: studio/app/alerts.py); the webhook is called here."""
    import datetime
    import trino
    conn = trino.dbapi.connect(host=f"trino.{DOMAIN}", port=443, http_scheme="https",
                               auth=trino.auth.JWTAuthentication(token), catalog=step.lakehouse, schema="dbo",
                               source="poldrix-alerts")

    def execute():
        cur = conn.cursor()
        cur.execute(step.sql)
        return cur, cur.fetchmany(21)
    cur, rows = _again("trino", step, step.sql, context, label, execute)
    cols = [d[0] for d in cur.description or []]
    name = context.run.tags.get("poldrix/pipeline-name", "alert")
    import decimal
    sample = [dict(zip(cols, [v.isoformat() if isinstance(v, (datetime.date, datetime.datetime))
                              else float(v) if isinstance(v, decimal.Decimal) else v
                              for v in r])) for r in rows[:20]]
    msg = f"{name}: condition met on {step.lakehouse} ({len(rows)}{'+' if len(rows) > 20 else ''} rows)"
    body = {"alert": name, "workspace": config.workspace_id, "lakehouse": step.lakehouse,
            "message": msg, "rows": sample, "columns": cols, "more": len(rows) > 20,
            "run_id": context.run_id}
    r = _to_studio("POST", f"{STUDIO}/pipelines/runs/{context.run_id}/alert", timeout=180,
                      data=json.dumps({"step": step.name, "count": len(rows), "more": len(rows) > 20, "rows": sample}, default=str),
                      headers={**_bearer(token), "X-Poldrix-Connection-Key": _CONNECTION_KEY, "Content-Type": "application/json"})
    if r.status_code != 200:
        raise Failure(f"{label}: Studio: {r.status_code} {r.text[:200]}")
    done = r.json()
    if not rows:
        context.log.info(f"{label}: condition not met (no rows)")
        return
    if not done["fire"]:
        context.log.info(f"{label}: condition met, not acting: {done['reason']}")
        return
    context.log.info(f"{label}: FIRED: {msg}")
    for a in done["actions"]:
        (context.log.info if a["ok"] else context.log.error)(f"{label}: {a['action']}: {a['text']}")
    failed = [f"{a['action']}: {a['text']}" for a in done["actions"] if not a["ok"]]
    if step.source_url:
        failed += _alert_webhook(context, step, label, name, msg, body)
    if failed:
        raise Failure(f"{label}: " + "; ".join(failed))


def _alert_webhook(context, step, label, name, msg, body) -> list[str]:
    url = step.source_url
    if "ntfy" in url:                       # ntfy: plain-text body reads better on phones
        r = requests.post(url, data=msg.encode(), headers={"Title": name}, timeout=30)
    elif "hooks.slack.com" in url or "discord.com/api/webhooks" in url:
        r = requests.post(url, json={"text": msg, "content": msg}, timeout=30)
    else:
        import json as _json
        r = requests.post(url, data=_json.dumps(body, default=str), timeout=30,
                          headers={"Content-Type": "application/json"})
    context.log.info(f"{label}: webhook answered {r.status_code}")
    return [f"webhook failed with {r.status_code}: {r.text[:200]}"] if r.status_code >= 400 else []


def _run_script(context, config, token, step, label):
    """Fabric 'Spark job definition': a .py file from the workspace, run as the identity."""
    import subprocess
    name = urllib.parse.quote(step.script)
    r = _to_studio("GET", f"{STUDIO}/workspaces/{config.workspace_id}/files/{name}",
                     headers=_bearer(token), timeout=60)
    if r.status_code != 200:
        raise Failure(f"{label}: can't read script {step.script!r}: {r.status_code}")
    _use_environment(context, config, token, step, r.content)
    with tempfile.TemporaryDirectory() as d:
        base = os.path.basename(step.script) if step.lakehouse else "script.py"      # (a Spark job: its own name, in tracebacks and argv[0])
        path = os.path.join(d, base if re.fullmatch(r"[\w.\- ]{1,200}\.py", base) else "script.py")
        open(path, "wb").write(r.content)
        cmd = [sys.executable, path]
        if step.lakehouse and json.loads(step.parameters or "{}").get("mode") == "streaming":
            return _run_streaming(context, config, token, step, label, d, path, json.loads(step.parameters))
        if step.lakehouse:                         # a Spark job definition: `spark` on its lakehouse, its arguments, its settings
            job = json.loads(step.parameters or "{}")
            with open(os.path.join(d, "spark-job.json"), "w") as f:
                json.dump({"lakehouse": step.lakehouse, "main": step.script, "path": path, "app": step.script, "advice_file": os.path.join(d, "advice.jsonl"),
                           "args": [str(a) for a in job.get("args") or []], "conf": {str(k): str(v) for k, v in (job.get("conf") or {}).items()}}, f)
            cmd = [sys.executable, "-m", "poldrix_sparkjob", os.path.join(d, "spark-job.json")]
            context.log.info(f"{label}: running {step.script} with Spark on {step.lakehouse}"
                             + (f", arguments {_redact(' '.join(job.get('args') or []))}" if job.get("args") else "")
                             + (f", {len(job.get('conf'))} Spark setting(s)" if job.get("conf") else ""))
        else:
            context.log.info(f"{label}: running {step.script}")
        envfile = _sandbox(d, {"POLDRIX_ADVICE_FILE": os.path.join(d, "advice.jsonl"), "POLDRIX_RUN_ID": context.run_id} if step.lakehouse else None)
        p = subprocess.run(["sudo", "-n", "-u", "runner", "/opt/poldrix/sandbox-run", envfile, *cmd],
                           capture_output=True, text=True, timeout=6 * 3600)
        if step.lakehouse:
            _hand_advice(context, label, os.path.join(d, "advice.jsonl"))
        for line in (p.stdout or "").splitlines()[-200:]:
            context.log.info(f"  | {line}")
        if p.returncode != 0:
            for line in (p.stderr or "").splitlines()[-60:]:
                context.log.error(f"  | {line}")
            raise Failure(f"{label}: {step.script} exited with {p.returncode}")


# ── streaming Spark job definitions (Studio: streamjobs.py; the job itself: images/notebook/poldrix_sparkjob.py) ──
STREAM_RENEW = 20 * 60          # the job's sign-in, renewed this often (it lasts two hours; Spark sessions take theirs for 45 min)
STREAM_REPORT = 30              # Studio hears from the job at least this often
STREAM_LOG = 120                # log lines a minute, at most (a chatty job can't flood the run's log)


def _write_token(d: str, tok: str):
    """The renewed sign-in for the job (poldrix.token reads POLDRIX_TOKEN_FILE): a new file put in place, so the sandbox
    (which may write in `d`) can't have it written through a link of its own."""
    fd, tmp = tempfile.mkstemp(dir=d, prefix=".token-")
    try:
        os.fchmod(fd, 0o640)
        os.write(fd, tok.encode())
    finally:
        os.close(fd)
    os.replace(tmp, os.path.join(d, "token"))


def _stream_kafka(context, step, label) -> dict:
    job = json.loads(step.parameters or "{}")
    if not job.get("eventstreams"):
        return {}
    for _ in range(6):                             # (Studio notes the run as the job's just after launching it)
        r = _to_studio("GET", f"{STUDIO}/pipelines/runs/{context.run_id}/stream-kafka", headers={"X-Poldrix-Connection-Key": _CONNECTION_KEY}, timeout=30)
        if r.status_code != 403:
            break
        time.sleep(5)
    if r.status_code != 200:
        raise Failure(f"{label}: Studio didn't give the job its Kafka key: {r.status_code} {r.text[:200]}")
    k = r.json()
    _SECRETS.add(k.get("password") or "")
    return k


def _stream_report(context, status: dict) -> bool:
    """Tell Studio how the job goes; True when Studio says it should stop."""
    try:
        r = _to_studio("POST", f"{STUDIO}/pipelines/runs/{context.run_id}/stream-status", json=status,
                       headers={"X-Poldrix-Connection-Key": _CONNECTION_KEY}, timeout=30)
        return r.status_code == 200 and bool(r.json().get("stop"))
    except (requests.RequestException, ValueError) as e:
        context.log.warning(f"couldn't tell Studio how the streaming job goes: {_short(e)}")
        return False


def _run_streaming(context, config, token, step, label, d, path, job):
    """A streaming Spark job definition: its queries kept running (poldrix_sparkjob.stream_main, in the sandbox) for as long as
    Studio wants it. The job's lines go to the run's log as they come (a few a minute at most), its status lines to Studio;
    its sign-in is renewed in a file it reads; when Studio says stop, it's asked to (a file "stop"), then ended."""
    import queue
    import subprocess
    import threading
    kafka = _stream_kafka(context, step, label)
    with open(os.path.join(d, "spark-job.json"), "w") as f:
        json.dump({"lakehouse": step.lakehouse, "main": step.script, "path": path, "app": step.script, "mode": "streaming",
                   "job": f"job-{config.pipeline_id}", "workdir": d, "max_failures": job.get("max_failures") or 5,
                   "failure_window": job.get("failure_window") or 30,
                   "args": [str(a) for a in job.get("args") or []], "conf": {str(k): str(v) for k, v in (job.get("conf") or {}).items()}}, f)
    tok = _fresh(context, token)
    _write_token(d, tok)
    env = {"POLDRIX_TOKEN_FILE": os.path.join(d, "token"), "POLDRIX_WORKSPACE_ID": config.workspace_id, "POLDRIX_RUN_ID": context.run_id}
    if kafka:
        env["POLDRIX_KAFKA"] = json.dumps({k: kafka[k] for k in ("bootstrap", "username", "password", "security_protocol", "sasl_mechanism",
                                                               "group_prefix", "eventstreams") if k in kafka})
    envfile = _sandbox(d, env)
    context.log.info(f"{label}: streaming {step.script} with Spark on {step.lakehouse}"
                     + (f", reading {', '.join(job.get('eventstreams'))}" if job.get("eventstreams") else "")
                     + f"; it restarts itself, and gives up after {job.get('max_failures') or 5} failures within {job.get('failure_window') or 30} minutes")
    p = subprocess.Popen(["sudo", "-n", "-u", "runner", "/opt/poldrix/sandbox-run", envfile, sys.executable, "-m", "poldrix_sparkjob",
                          os.path.join(d, "spark-job.json")], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
    lines: "queue.Queue[str | None]" = queue.Queue()

    def read():
        for line in p.stdout:
            lines.put(line.rstrip("\n"))
        lines.put(None)
    threading.Thread(target=read, daemon=True, name="poldrix-stream-out").start()
    renewed, reported, minute, logged, held = time.time(), 0.0, time.time(), 0, 0
    status, last_error, stop_asked, done = {}, "", None, False
    while not done:
        try:
            line = lines.get(timeout=1)
        except queue.Empty:
            line = ""
        if line is None:
            done = True
        elif line.startswith("POLDRIX-STREAM "):
            try:
                new = json.loads(line[len("POLDRIX-STREAM "):])
            except ValueError:
                new = None
            if isinstance(new, dict):
                if new.get("state") != status.get("state") or new.get("error") != status.get("error"):
                    reported = 0.0                     # (a change: said at once)
                    if new.get("error"):
                        last_error = _redact(str(new["error"]))[:500]
                        context.log.warning(f"{label}: {new.get('state')}: {last_error}")
                status = new
        elif line:
            if time.time() - minute >= 60:
                if held:
                    context.log.info(f"  | … {held:,} more line(s) not shown")
                minute, logged, held = time.time(), 0, 0
            if logged < STREAM_LOG:
                context.log.info(f"  | {_redact(line)[:1000]}")
                logged += 1
            else:
                held += 1
        if status and time.time() - reported >= STREAM_REPORT:
            if _stream_report(context, {**status, "error": _redact(str(status.get("error") or ""))[:1000]}) and stop_asked is None:
                context.log.info(f"{label}: Studio says stop: stopping the queries")
                _place(os.path.join(d, "stop")).close()
                stop_asked = time.time()
            reported = time.time()
        if time.time() - renewed >= STREAM_RENEW:
            _SIGNIN.get("now", {})["at"] = 0               # (a new sign-in now, not at an hour and a half)
            _write_token(d, _fresh(context, token))
            renewed = time.time()
        if stop_asked and time.time() - stop_asked > 90 and p.poll() is None:
            p.terminate()
    rc = p.wait()
    if status:
        _stream_report(context, {**status, "error": _redact(str(status.get("error") or ""))[:1000]})
    if rc != 0 and not stop_asked:
        raise Failure(f"{label}: the streaming job gave up{': ' + last_error if last_error else ''} (exit {rc})")
    context.log.info(f"{label}: the streaming job {'stopped' if stop_asked else 'ended'}")


# ── database sources (Connections) ──────────────────────────────────────────────────
_CONNECTION_KEY = ""


def _connection(context, token, name):
    r = _to_studio("GET", f"{STUDIO}/connections/{urllib.parse.quote(name)}", params={"run_id": context.run_id},
                     headers={**_bearer(token), "X-Poldrix-Connection-Key": _CONNECTION_KEY}, timeout=30)
    if r.status_code != 200:
        raise Failure(f"connection {name!r}: {r.status_code} {r.text[:200]}")
    c = r.json()
    if c.get("password"):                         # (masked wherever the run logs: an API key in a URL's query, an error that quotes it)
        _SECRETS.add(c["password"])
        _SECRETS.update(x for x in c["password"].splitlines() if len(x) >= 16)    # (a private key's lines too)

    def ask(op, body):                           # (its turn, when the connection has limits: Studio's sourceguard.py)
        r = _to_studio("POST", f"{STUDIO}/connections/{urllib.parse.quote(name)}/turn/{op}", params={"run_id": context.run_id}, json=body,
                       headers={**_bearer(_fresh(context, token)), "X-Poldrix-Connection-Key": _CONNECTION_KEY}, timeout=30)
        if r.status_code != 200:
            raise Failure(f"connection {name!r}: {r.status_code} {r.text[:200]}")
        return r.json()
    from poldrix_pipelines import sourceturn
    c["turn"] = sourceturn.Turn(name, c.get("limits"), ask, context.log.info, Failure)
    return c


def _tagged(conn, sql):
    """The statement, saying who asks (a comment the source's own query list shows)."""
    return f"/* {conn['label']} */ {sql}" if conn.get("label") else sql


def _turn(conn):
    return conn["turn"].take() if conn.get("turn") else contextlib.nullcontext()


def _seconds(conn) -> int:
    return int((conn.get("limits") or {}).get("seconds") or 0)


def _pg_limits(conn) -> dict:
    """The time limit, and the label as the session's name: a copy reads through a cursor, so while it's busy the server
    lists its FETCH, not the labelled statement."""
    return {**({"options": f"-c statement_timeout={_seconds(conn) * 1000}"} if _seconds(conn) else {}),
            **({"application_name": conn["label"][:63]} if conn.get("label") else {})}


def _mysql_limits(conn, cur):
    for limit in (f"SET SESSION max_statement_time = {_seconds(conn)}", f"SET SESSION MAX_EXECUTION_TIME = {_seconds(conn) * 1000}") if _seconds(conn) else ():
        try:                                     # (MariaDB's, then MySQL's)
            cur.execute(limit)
            return
        except Exception:                        # noqa: BLE001 — (the other one's name for it)
            continue


def _db_columns(conn, sql) -> list[str]:
    """The columns a query on a database connection returns."""
    if conn["kind"] == "mssql":
        return list(_mssql_types(conn, sql))
    return next(_db_batches(conn, f"SELECT * FROM ({sql.strip().rstrip(';')}\n) AS _src WHERE 1 = 0", columns=True))


def _db_batches(conn, sql, batch_rows=100_000, params=None, columns=False):
    """_db_read within the connection's limits: when it's its turn, and no more rows or seconds than allowed (then it fails:
    a copy is never cut short without saying so). The seconds are the ones spent reading: not waiting for its turn, nor writing
    what was read."""
    limits, n, spent = conn.get("limits") or {}, 0, 0.0
    with _turn(conn), contextlib.closing(_db_read(conn, sql, batch_rows, params, columns)) as batches:
        while True:
            began = time.monotonic()
            t = next(batches, None)
            spent += time.monotonic() - began
            if t is None:
                return
            if not columns:
                n += t.num_rows
                if limits.get("rows") and n > limits["rows"]:
                    raise Failure(f"the query reads more than {limits['rows']:,} rows, the limit of this connection: copy only what's new, or ask its workspace's admins")
                if _seconds(conn) and spent > _seconds(conn):
                    raise Failure(f"reading took longer than {_seconds(conn):,} seconds, the limit of this connection: copy only what's new, or ask its workspace's admins")
            yield t


def _db_read(conn, sql, batch_rows=100_000, params=None, columns=False):
    """Yield pyarrow tables of `batch_rows` from a query on a database connection (columns: only its
    column names), in the types the database declares for them (poldrix_pipelines.dbtypes), not guessed from the rows."""
    import pyarrow as pa
    from poldrix_pipelines import dbtypes
    declared = {}
    if conn["kind"] == "mssql" and not columns:
        try:                                   # pymssql fills %s in itself: described with NULLs, the types are the same
            described = re.sub(r"(?<!%)%s", "NULL", sql).replace("%%", "%") if params else sql
            declared = {re.sub(r"[^a-z0-9_]+", "_", n.strip().lower()).strip("_") or "col": dbtypes.mssql(t)
                        for n, t in _mssql_types(conn, described).items()}
        except Exception:                      # noqa: BLE001 — (a query SQL Server can't describe: types guessed as before)
            declared = {}
    from poldrix_pipelines import dbtls
    if conn["kind"] == "postgres":
        import psycopg
        c = psycopg.connect(host=conn["host"], port=conn["port"], dbname=conn["database"],
                            user=conn["username"], password=conn["password"], connect_timeout=15, **_pg_limits(conn), **dbtls.pg(conn))
        cur = c.cursor(name="poldrix_copy")          # server-side cursor: streams
    elif conn["kind"] == "mssql":
        c = _mssql(conn)
        cur = c.cursor()                           # (reads row by row)
    else:
        import pymysql.cursors
        c = dbtls.mysql_connect(conn, host=conn["host"], port=conn["port"], database=conn["database"],
                                user=conn["username"], password=conn["password"], connect_timeout=15,
                                cursorclass=pymysql.cursors.SSCursor, **({"read_timeout": _seconds(conn) + 30} if _seconds(conn) else {}))
        cur = c.cursor()
        cur.execute("SET SESSION net_write_timeout = 3600")     # (how long it waits for us while we write: 60 seconds otherwise)
    sql = _tagged(conn, sql)
    used = {"seconds": 0.0, "over": False}
    clock = (lambda: _mysql_clock(conn, c, used)) if conn["kind"] == "mysql" and _seconds(conn) else contextlib.nullcontext
    try:
        with clock():
            cur.execute(sql, params) if params else cur.execute(sql)
        cols = None
        while True:
            with clock():
                rows = cur.fetchmany(batch_rows)
            if cols is None:
                cols = [d[0] for d in cur.description]
                if columns:
                    yield cols
                    break
                if conn["kind"] == "postgres":
                    declared = {d.name: dbtypes.postgres(d.type_code, d.precision, d.scale) for d in cur.description}
                elif conn["kind"] != "mssql":
                    declared = {d[0]: dbtypes.mysql(d[1]) for d in cur.description}
                declared = {k: v for k, v in declared.items() if v is not None}
                if conn["kind"] == "mssql":    # (described under normalized names: match the query's own names)
                    declared = {c: declared[k] for c in cols for k in [re.sub(r"[^a-z0-9_]+", "_", c.strip().lower()).strip("_") or "col"] if k in declared}
            if not rows:
                break
            if conn["kind"] == "mssql":                # (uniqueidentifier: text)
                rows = [[str(v) if isinstance(v, uuid.UUID) else v for v in r] for r in rows]
            yield dbtypes.apply(pa.Table.from_pylist([dict(zip(cols, r)) for r in rows]), declared)
    finally:
        c.close()


def _mssql(conn):
    import pymssql
    try:
        return pymssql.connect(server=conn["host"], port=str(conn["port"]), database=conn["database"], user=conn["username"], password=conn["password"],
                               login_timeout=15, timeout=_seconds(conn), encryption="require", appname=(conn.get("label") or "poldrix")[:128])
    except pymssql.Error as e:
        raise Failure(f"{conn['host']}: {_mssql_error(e)}") from e


def _mssql_error(e) -> str:
    """What SQL Server said, without the driver's noise (which drops the text of an error it has had before)."""
    args = e.args[0] if e.args and isinstance(e.args[0], tuple) else e.args
    code, text = args[:2] if len(args) > 1 else ("", str(e))
    text = text.decode(errors="replace") if isinstance(text, bytes) else str(text)
    text = " ".join(ln for ln in text.splitlines() if ln.strip() and not ln.startswith(("General SQL Server error", "TDS server connection", "Adaptive Server")) ).split("DB-Lib error")[0].strip()
    return text or {18456: "Login failed: the user or the password isn't right.", 4060: "Login failed: the database can't be opened (its name, or the user's rights).",
                    20009: "The server can't be reached (host, port, firewall)."}.get(code, f"SQL Server error {code}.")


def _mssql_types(conn, sql) -> dict[str, str]:
    """{column: type} of a query on SQL Server, without running it."""
    c = _mssql(conn)
    try:
        cur = c.cursor()
        cur.execute(_tagged(conn, "SELECT name, system_type_name, error_message FROM sys.dm_exec_describe_first_result_set(%s, NULL, 0) ORDER BY column_ordinal"), (sql.strip().rstrip(";"),))
        rows = cur.fetchall()
    finally:
        c.close()
    if not rows or rows[0][2]:
        raise Failure("SQL Server: " + ((rows[0][2] if rows else "") or "the query has no columns"))
    return {n or "": t for n, t, _ in rows}


def _readable(context, label, conn, sql):
    """The query, with SQL Server's spatial and CLR columns read as values a table can hold (dbtypes.mssql_readable)."""
    if conn["kind"] != "mssql":
        return sql
    from poldrix_pipelines import dbtypes
    try:
        types = _mssql_types(conn, sql)
    except Exception:                          # noqa: BLE001 — (the copy itself says what's wrong with the query)
        return sql
    out, notes = dbtypes.mssql_readable(sql, types)
    for n in notes:
        context.log.info(f"{label}: {n}")
    return out


def _quoted(kind: str, *parts: str) -> str:
    """A name as the source database quotes it."""
    if kind == "mssql":
        return ".".join("[" + p.replace("]", "]]") + "]" for p in parts)
    q = "`" if kind == "mysql" else '"'
    return ".".join(q + p.replace(q, q * 2) + q for p in parts)


def _normalize(t):
    """Iceberg-friendly arrow table: lowercase names, us timestamps, decimals kept. A column without a
    value keeps no type: _fit gives it the table's. Decimals guessed from the rows get one precision for every batch;
    declared ones (a database's types, dbtypes.apply) stay as declared."""
    import re
    import pyarrow as pa
    declared = bool(t.schema.metadata and t.schema.metadata.get(b"poldrix.declared"))
    cols, fields = [], []
    for f, col in zip(t.schema, t.columns):
        n = re.sub(r"[^a-z0-9_]+", "_", f.name.strip().lower()).strip("_") or "col"
        typ = f.type
        if pa.types.is_timestamp(typ) and typ.unit == "ns":
            typ = pa.timestamp("us", tz=typ.tz and "UTC")
            try:
                col = col.cast(typ)
            except pa.ArrowInvalid:                 # sub-microsecond digits: truncate
                col = col.cast(typ, safe=False)
        elif pa.types.is_timestamp(typ) and typ.tz not in (None, "UTC"):      # (an offset: the same moment in UTC)
            typ = pa.timestamp("us", tz="UTC")
            col = col.cast(typ)
        elif pa.types.is_decimal(typ) and not declared:     # batch-independent precision, so appends line up
            typ = pa.decimal128(38, 10)
            col = col.cast(typ)
        elif pa.types.is_time(typ) or pa.types.is_duration(typ):
            col, typ = col.cast(pa.string()), pa.string()
        cols.append(col)
        fields.append(pa.field(n, typ))
    return pa.Table.from_arrays(cols, schema=pa.schema(fields))


def _coalesce(batches, target_bytes=256 * 1024 * 1024):
    """Group small arrow tables into ~target_bytes chunks (one data file each)."""
    import pyarrow as pa
    buf, size = [], 0
    for b in batches:
        buf.append(b)
        size += b.nbytes
        if size >= target_bytes:
            yield pa.concat_tables(buf, promote_options="permissive")
            buf, size = [], 0
    if buf:
        yield pa.concat_tables(buf, promote_options="permissive")


def _fit(t, types: dict | None, texts: set):
    """Columns without a value as the table's type (a new table: text, noted in `texts`); a later batch's
    values of such a column become text too. Into an existing table, a column whose type differs from the table's
    (an int into a table made with bigint, decimal(18,2) into decimal(38,10)) is cast to the table's."""
    import pyarrow as pa
    cols, fields = [], []
    for f, col in zip(t.schema, t.columns):
        typ = f.type
        if pa.types.is_null(typ):
            typ = (types or {}).get(f.name) or pa.string()
            if types is None:
                texts.add(f.name)
            col = pa.chunked_array([pa.nulls(t.num_rows, typ)], type=typ)
        elif f.name in texts and not pa.types.is_string(typ):
            col, typ = col.cast(pa.string()), pa.string()
        elif types and f.name in types and types[f.name] != typ:
            try:
                col, typ = col.cast(types[f.name]), types[f.name]
            except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError):
                pass                                # (left as it is: the write says what doesn't fit)
        cols.append(col)
        fields.append(pa.field(f.name, typ))
    return pa.Table.from_arrays(cols, schema=pa.schema(fields))


def _write_batches(lh, schema, table, batches, overwrite=True):
    """Write a stream of arrow tables to an Iceberg table in ONE commit (a single transaction)."""
    from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError, TableAlreadyExistsError
    cat = lh.catalog
    if (schema,) not in cat.list_namespaces():
        try:
            cat.create_namespace(schema)
        except NamespaceAlreadyExistsError:          # (another step made it just now)
            pass
    it, tx, n, types, texts = None, None, 0, None, set()
    for b in _coalesce(_normalize(x) for x in batches):
        if tx is None:
            try:
                it = cat.load_table((schema, table))
                types = {f.name: f.type for f in it.schema().as_arrow()}
            except NoSuchTableError:
                b = _fit(b, None, texts)
                try:
                    it = cat.create_table((schema, table), schema=b.schema)
                    overwrite = False
                except TableAlreadyExistsError:
                    it = cat.load_table((schema, table))
                types = {f.name: f.type for f in it.schema().as_arrow()}
            b = _fit(b, types, texts)
            tx = it.transaction()
            if overwrite:
                tx.overwrite(b)
            else:
                tx.append(b)
        else:
            b = _fit(b, types, texts)
            tx.append(b)
        n += b.num_rows
    if tx is not None:
        tx.commit_transaction()
    elif overwrite:                              # empty result: empty the table if it exists
        try:
            cat.load_table((schema, table)).delete()
        except NoSuchTableError:
            pass
    return n


STAGING = "_upsert_"               # temporary tables of upserts (Studio leaves them out of lineage and lists)


def _trino_exec(token, lakehouse, sql):
    """Run one statement as the workspace identity: (rows, rows affected)."""
    import trino
    conn = trino.dbapi.connect(host=f"trino.{DOMAIN}", port=443, http_scheme="https",
                               auth=trino.auth.JWTAuthentication(token), catalog=lakehouse, schema="dbo",
                               source=f"pipeline:{os.environ.get('POLDRIX_LINEAGE_SOURCE', 'pipeline:').split(':')[1]}")
    cur = conn.cursor()
    cur.execute(sql)
    return cur.fetchall(), cur.rowcount


def _sql_q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _merge_sql(target: str, staging: str, keys: list[str], cols: list[tuple[str, str, str]]) -> str:
    """MERGE staging into target on keys; cols: (name, type in the target, type in the staging
    table). Rows that didn't change aren't rewritten."""
    val = lambda n, t, st: f"s.{_sql_q(n)}" if t == st else f"CAST(s.{_sql_q(n)} AS {t})"
    kinds = {n: (t, st) for n, t, st in cols}
    on = " AND ".join(f"t.{_sql_q(k)} = {val(k, *kinds[k])}" for k in keys)
    rest = [c for c in cols if c[0] not in keys]
    sql = f"MERGE INTO {target} t USING {staging} s ON {on}"
    if rest:
        changed = " OR ".join(f"t.{_sql_q(c[0])} IS DISTINCT FROM {val(*c)}" for c in rest)
        sql += f" WHEN MATCHED AND ({changed}) THEN UPDATE SET " + ", ".join(f"{_sql_q(c[0])} = {val(*c)}" for c in rest)
    return (sql + f" WHEN NOT MATCHED THEN INSERT ({', '.join(_sql_q(c[0]) for c in cols)}) "
            f"VALUES ({', '.join(val(*c) for c in cols)})")


def _gone_sql(target: str, staging: str, keys: list[tuple[str, str, str]], what: str) -> list[str]:
    """The statements that delete, or mark, the target's rows whose key isn't in staging; keys: (name,
    type in the target, type in staging). Rows of the target without a key match nothing and stay."""
    val = lambda n, t, st: f"k.{_sql_q(n)}" if t == st else f"CAST(k.{_sql_q(n)} AS {t})"
    names = [_sql_q(k[0]) for k in keys]
    join = " AND ".join(f"o.{_sql_q(n)} = {val(n, t, st)}" for n, t, st in keys)
    on = " AND ".join(f"t.{n} = s.{n}" for n in names)
    gone = (f"SELECT DISTINCT {', '.join(f'o.{n}' for n in names)} FROM {target} o LEFT JOIN {staging} k ON {join} "
            f"WHERE k.{names[0]} IS NULL" + (" AND o.deleted_at IS NULL" if what == "mark" else ""))
    if what == "delete":
        return [f"MERGE INTO {target} t USING ({gone}) s ON {on} WHEN MATCHED THEN DELETE"]
    back = f"SELECT DISTINCT {', '.join(f'o.{n}' for n in names)} FROM {target} o JOIN {staging} k ON {join} WHERE o.deleted_at IS NOT NULL"
    return [f"MERGE INTO {target} t USING ({gone}) s ON {on} WHEN MATCHED AND t.deleted_at IS NULL THEN UPDATE SET deleted_at = current_timestamp",
            f"MERGE INTO {target} t USING ({back}) s ON {on} WHEN MATCHED THEN UPDATE SET deleted_at = NULL"]


def _lossy_sql(cols: list[tuple[str, str, str]]) -> list[tuple[str, str]]:
    """(column, condition) for values a cast into the target's type would silently change: a
    fraction into a whole-number column, a time of day into a date column."""
    out = []
    for n, t, st in cols:
        c = _sql_q(n)
        if t in ("tinyint", "smallint", "integer", "bigint") and (st in ("double", "real") or st.startswith("decimal")):
            out.append((n, f"{c} <> floor({c})"))
        elif t == "date" and st.startswith("timestamp"):
            out.append((n, f"{c} <> date_trunc('day', {c})"))
    return out


def _attach(name):
    """A lakehouse, its catalog connected. Lakekeeper can refuse one of two connections that the same
    identity makes at the same moment (500, "Error creating or updating user"), as parallel steps
    do: tried again."""
    import poldrix
    for attempt in range(1, 5):
        lh = poldrix.lakehouse(name)
        try:
            lh.catalog
            return lh
        except Exception as e:                  # noqa: BLE001
            if attempt == 4 or "updating user" not in str(e):
                raise
            time.sleep(attempt * 0.5 + random.random())


def _columns(lh, schema, table) -> dict[str, str] | None:
    """A table's columns and types (None when it doesn't exist)."""
    from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError
    try:
        return {f.name: str(f.field_type) for f in lh.catalog.load_table((schema, table)).schema().fields}
    except (NoSuchTableError, NoSuchNamespaceError):
        return None


# table types a file's column can be read as when the reader took 01234 for text
AS_NUMBER = {"int": "INTEGER", "long": "BIGINT", "float": "FLOAT", "double": "DOUBLE"}


NUMBERS = ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "FLOAT", "DOUBLE")


def _col(c: str) -> str:
    """A file's column name as _normalize makes it."""
    return re.sub(r"[^a-z0-9_]+", "_", c.strip().lower()).strip("_") or "col"


def _padded_sql(columns, types, table: dict[str, str] | None) -> tuple[list[str], str]:
    """The columns that are numbers (to the reader, or in the table they go to), and a query telling
    which have values written with leading zeros (01234: codes, not numbers); the file is read as
    text for it."""
    # (DuckDB's reader itself takes 01234 for text since 2.0: a text column of whole numbers is one too)
    nums = [c for c, t in zip(columns, types) if str(t).upper().split("(")[0] in NUMBERS or str(t).upper().startswith("DECIMAL")
            or str(t).upper() == "VARCHAR" or (table or {}).get(_col(c), "") in AS_NUMBER]
    cols = ", ".join(f"coalesce(bool_or(regexp_matches(trim({_sql_q(c)}), '^[+-]?0[0-9]')) "
                     f"AND bool_and({_sql_q(c)} IS NULL OR regexp_matches(trim({_sql_q(c)}), '^[+-]?[0-9]+$')), false)" for c in nums)
    return nums, f"SELECT {cols} FROM read_csv($p, delim = $d, header = true, all_varchar = true)"


def _csv_types(columns, table: dict[str, str]) -> dict[str, str]:
    """read_csv types for the file's columns that land in text columns: kept as written (the reader
    guesses types: f would become false, 01234 would become 1234)."""
    return {c: "VARCHAR" for c in columns if table.get(_col(c)) == "string"}


def _keys(step) -> list[str]:
    return [_col(k) for k in step.keys.split(",") if k.strip()]


def _staging(context, lh, step, label) -> str:
    """The name of a temporary table beside the target; those a killed run left are removed."""
    schema = step.target.split(".")[0]
    mine = f"{STAGING}{os.environ.get('POLDRIX_LINEAGE_SOURCE', 'pipeline:0').split(':')[1]}_"
    try:                                    # left by a run that was killed more than a day ago
        for s, t in lh.catalog.list_tables(schema):
            m = re.match(rf"^{re.escape(mine)}(\d+)_[0-9a-f]+$", t)
            if m and time.time() - int(m[1]) > 86400:
                lh.catalog.drop_table((s, t))
    except Exception as e:                  # noqa: BLE001 — (the schema may not exist yet); housekeeping only
        context.log.debug(f"{label}: {e}")
    return f"{mine}{int(time.time())}_{os.urandom(4).hex()}"


def _drop_staging(context, lh, schema, name, label):
    try:
        if lh.catalog.table_exists((schema, name)):
            lh.catalog.drop_table((schema, name))
    except Exception as e:                  # noqa: BLE001 — removed by a later run
        context.log.warning(f"{label}: temporary table {name} not removed: {e}")


def _gone(context, token, step, label, conn) -> int:
    """After an upsert: the target's rows that the source query doesn't return any more are deleted, or
    marked. The query's keys are read again, all of them: an incremental copy only saw what's new."""
    lh = _attach(step.lakehouse)
    schema, table = step.target.split(".")
    keys, name = _keys(step), _staging(context, lh, step, label)
    tgt, stg = f"{_sql_q(schema)}.{_sql_q(table)}", f"{_sql_q(schema)}.{_sql_q(name)}"
    q = lambda sql: _trino_exec(token, step.lakehouse, sql)
    if not q(f"SELECT 1 FROM information_schema.tables WHERE table_schema = '{schema}' AND table_name = '{table}'")[0]:
        return 0
    src = {_col(c): c for c in _db_columns(conn, step.sql)}
    missing = [k for k in keys if k not in src]
    if missing:
        raise Failure(f"{label}: no key column {', '.join(missing)} in the source (columns: {', '.join(src)})")
    if step.deleted == "mark":
        if "deleted_at" in src:
            raise Failure(f"{label}: the source has a deleted_at column of its own: rename it in the query, or don't mark deleted rows")
        q(f"ALTER TABLE {tgt} ADD COLUMN IF NOT EXISTS deleted_at timestamp(6) with time zone")
    have = {r[0]: r[1] for r in q(f"DESCRIBE {tgt}")[0]}
    if step.deleted == "mark" and not have["deleted_at"].startswith("timestamp"):
        raise Failure(f"{label}: {step.target}.deleted_at is a {have['deleted_at']} column: deleted rows are marked with a time")
    cols = ", ".join("_src." + _quoted(conn["kind"], src[k]) for k in keys)
    sql = f"SELECT {cols} FROM ({step.sql.strip().rstrip(';')}\n) AS _src"
    try:
        if not _write_batches(lh, schema, name, _db_batches(conn, sql), overwrite=True):
            if q(f"SELECT 1 FROM {tgt} LIMIT 1")[0]:
                raise Failure(f"{label}: the source has no rows at all, so {step.target} was left as it is. If the source is really empty, empty the table yourself.")
            return 0
        types = {r[0]: r[1] for r in q(f"DESCRIBE {stg}")[0]}
        trio = [(k, have[k], types[k]) for k in keys]
        bad = [f"{_sql_q(k)} IS NULL" for k in keys] + [f"({c})" for _, c in _lossy_sql(trio)]
        n = q(f"SELECT count(*) FROM {stg} WHERE {' OR '.join(bad)}")[0][0][0]
        if n:
            raise Failure(f"{label}: {n} row(s) of the source have a key that's empty or doesn't fit the table's key ({', '.join(keys)}): no rows were {'deleted' if step.deleted == 'delete' else 'marked'}")
        done = [max(0, q(s)[1] or 0) for s in _gone_sql(tgt, stg, trio, step.deleted)]
    finally:
        _drop_staging(context, lh, schema, name, label)
    context.log.info(f"{label}: {done[0]} row(s) gone from the source: {'deleted' if step.deleted == 'delete' else 'marked in deleted_at'}"
                     + (f"; {done[1]} back again" if len(done) > 1 and done[1] else ""))
    return done[0]


def _upsert(context, token, step, label, batches) -> dict:
    """Copy, mode upsert: the source goes into a temporary table beside the target (streamed, like
    any copy), then one MERGE updates the rows whose key columns match and inserts the others.
    Checked before the target is touched: keys present, never empty, unique in the source, and no
    column the target doesn't have."""
    lh = _attach(step.lakehouse)
    schema, table = step.target.split(".")
    keys = _keys(step)
    if not keys:
        raise Failure(f"{label}: upsert needs key columns")
    name = _staging(context, lh, step, label)
    tgt, stg = f"{_sql_q(schema)}.{_sql_q(table)}", f"{_sql_q(schema)}.{_sql_q(name)}"
    try:
        n = _write_batches(lh, schema, name, batches, overwrite=True)
        if not n:
            context.log.info(f"{label}: the source has no rows; nothing to update")
            return {"rows": 0, "changed": 0}
        q = lambda sql: _trino_exec(token, step.lakehouse, sql)
        src = {r[0]: r[1] for r in q(f"DESCRIBE {stg}")[0]}
        missing = [k for k in keys if k not in src]
        if missing:
            raise Failure(f"{label}: no key column {', '.join(missing)} in the source (columns: {', '.join(src)})")
        kl = ", ".join(_sql_q(k) for k in keys)
        nulls = q(f"SELECT count(*) FROM {stg} WHERE " + " OR ".join(f"{_sql_q(k)} IS NULL" for k in keys))[0][0][0]
        if nulls:
            raise Failure(f"{label}: {nulls} source row(s) have an empty key ({', '.join(keys)})")
        dup = q(f"SELECT {kl}, count(*) FROM {stg} GROUP BY {kl} HAVING count(*) > 1 LIMIT 1")[0]
        if dup:
            raise Failure(f"{label}: the key isn't unique in the source: "
                             + ", ".join(f"{k} = {v}" for k, v in zip(keys, dup[0])) + f" occurs {dup[0][-1]} times")
        found = q(f"SELECT 1 FROM information_schema.tables WHERE table_schema = '{schema}' AND table_name = '{table}'")[0]
        changed = None
        if not found:
            try:
                q(f"CREATE TABLE {tgt} AS SELECT * FROM {stg}")
                changed = n
            except Exception as e:                       # noqa: BLE001 — another step made it just now: update that one
                if "already exists" not in str(e).lower():
                    raise
        if changed is None:
            have = {r[0]: r[1] for r in q(f"DESCRIBE {tgt}")[0]}
            extra = [c for c in src if c not in have]
            if extra:
                raise Failure(f"{label}: {step.target} has no column {', '.join(extra)} (add it to the table, or leave it out of the source)")
            cols = [(c, have[c], t) for c, t in src.items()]
            for c, cond in _lossy_sql(cols):
                bad = q(f"SELECT count(*) FROM {stg} WHERE {cond}")[0][0][0]
                if bad:
                    raise Failure(f"{label}: {bad} value(s) of {c} don't fit the table's {have[c]} column without losing precision")
            _, changed = q(_merge_sql(tgt, stg, keys, cols))
        context.log.info(f"{label}: {n} rows -> {step.lakehouse}.{step.target} (upsert on {', '.join(keys)}: "
                         f"{changed} changed or new, {max(0, n - max(0, changed))} already up to date)")
        return {"rows": n, "changed": max(0, changed)}
    finally:
        _drop_staging(context, lh, schema, name, label)


def _lineage(context, token, inputs: list[tuple], outputs: list[tuple]):
    """Report what a copy/mirror step wrote from where (OpenLineage, like Spark and Trino do for
    the other steps): (namespace, name) pairs; "poldrix" = a lakehouse table "lh.schema.table"."""
    import uuid
    try:
        k = _to_studio("GET", f"{STUDIO}/openlineage/key", headers=_bearer(token), timeout=30).json()
        ds = lambda pairs: [{"namespace": n, "name": x} for n, x in pairs]
        ev = {"eventType": "COMPLETE", "eventTime": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "producer": "https://github.com/poldrix-org/poldrix/pipelines",
              "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
              "run": {"runId": str(uuid.uuid4())},
              "job": {"namespace": os.environ.get("POLDRIX_LINEAGE_SOURCE", "pipeline:"), "name": "copy"},
              "inputs": ds(inputs), "outputs": ds(outputs)}
        requests.post(f"https://{DOMAIN}{k['endpoint']}", json=ev, timeout=30,
                      headers={"Authorization": f"Bearer {k['key']}"}).raise_for_status()
    except Exception as e:                       # lineage never fails a run
        context.log.warning(f"lineage not reported: {e}")


WATERMARKS = ("tinyint", "smallint", "integer", "bigint", "real", "double", "decimal", "date", "timestamp")


def _since_sql(kind: str, sql: str, column: str, again: bool) -> str:
    """The source query, only what's new. `again`: the highest value itself too (rows that arrived
    with the same value after the last copy; an upsert can take them twice)."""
    return f"SELECT * FROM ({sql.strip().rstrip(';').replace('%', '%%')}\n) AS _src WHERE _src.{_quoted(kind, column)} {'>=' if again else '>'} %s"


def _mssql_since(since, typ: str, again: bool) -> tuple[str, object]:
    """(the placeholder, its value) of the highest value copied, as the column's own type: SQL Server keeps times finer
    (datetime2: 100 ns) or coarser (datetime: 1/300 s) than the copy does, so compared as such the last row would come again."""
    import datetime
    t = typ.lower()
    if not isinstance(since, (datetime.datetime, datetime.date)):
        return "%s", since
    if not isinstance(since, datetime.datetime):
        return "CONVERT(date, %s, 126)", since.isoformat()
    if t.startswith("datetimeoffset"):
        at = (since if since.tzinfo else since.replace(tzinfo=datetime.timezone.utc)).astimezone(datetime.timezone.utc)
        return f"CAST(%s AS {t})", at.strftime("%Y-%m-%dT%H:%M:%S.%f") + ("" if again or not t.endswith("(7)") else "9") + "+00:00"
    at = since.astimezone(datetime.timezone.utc).replace(tzinfo=None) if since.tzinfo else since
    if t.startswith("datetime2"):
        return f"CONVERT({t}, %s, 126)", at.strftime("%Y-%m-%dT%H:%M:%S.%f") + ("" if again or not t.endswith("(7)") else "9")
    if t in ("datetime", "smalldatetime"):
        return f"CONVERT({t}, %s, 126)", at.strftime("%Y-%m-%dT%H:%M:%S.") + f"{at.microsecond // 1000:03d}"
    return f"CONVERT({t}, %s, 126)", at.date().isoformat()


def _highest(token, step, label):
    """The highest value of the watermark column in the target (None: no table, or no rows): the
    table itself remembers how far the copy got, so a restored or emptied table is caught up again."""
    col = re.sub(r"[^a-z0-9_]+", "_", step.watermark.strip().lower()).strip("_") or "col"
    schema, table = step.target.split(".")
    q = lambda sql: _trino_exec(token, step.lakehouse, sql)[0]
    if not q(f"SELECT 1 FROM information_schema.tables WHERE table_schema = '{schema}' AND table_name = '{table}'"):
        return None
    tgt = f"{_sql_q(schema)}.{_sql_q(table)}"
    types = {r[0]: r[1] for r in q(f"DESCRIBE {tgt}")}
    if col not in types:
        raise Failure(f"{label}: {step.target} has no column {col}, so there's no telling what's new (the column must come along in the copy)")
    if not types[col].startswith(WATERMARKS):
        raise Failure(f"{label}: {col} is a {types[col]} column: only a number, a date or a timestamp can tell what's new")
    return q(f"SELECT max({_sql_q(col)}) FROM {tgt}")[0][0]


def _copy_from_rest(context, token, step, label, conn):
    """An API's records (a REST connection) into a table: overwrite, append or upsert on keys (copysources.py)."""
    from poldrix_pipelines import copysources as cs
    log = lambda m: context.log.info(f"{label}: {_redact(m)}")         # noqa: E731
    opts = json.loads(step.parameters) if step.parameters else {}
    if (step.method or "GET").upper() == "POST" and (step.body or "").strip():     # (the step's body, templates filled in)
        try:
            opts["body"] = json.loads(step.body)
        except ValueError as e:
            raise Failure(f"{label}: the request's body isn't JSON ({e})") from None
    schema, table = step.target.split(".")
    s = requests.Session()
    log(f"{step.method or 'GET'} {cs.base_url(conn)}{step.source_url.split('?')[0]} (paging: {opts.get('paging', 'none')})")
    got = []

    def batches():                                   # (written every 20,000 records or ~64 MB of JSON, whichever first)
        buf, size = [], 0
        for recs in cs.pages(cs.requester(s, log), conn, step.source_url, opts, log, (step.method or "GET").upper()):
            if recs:
                got.append(len(recs))
            buf += recs
            size += len(json.dumps(recs, default=str)) if recs else 0
            if len(buf) >= 20_000 or size >= 64 * 2**20:
                yield cs.table_of(buf)
                buf, size = [], 0
        if buf:
            yield cs.table_of(buf)
    try:
        if step.mode == "upsert":
            out = _upsert(context, token, step, label, batches())
        else:
            n = _write_batches(_attach(step.lakehouse), schema, table, batches(), overwrite=step.mode != "append")
            out = {"rows": n}
    except cs.Problem as e:
        raise Failure(f"{label}: {_redact(str(e))}") from None
    log(f"{sum(got)} record(s) in {len(got)} page(s) -> {step.lakehouse}.{step.target} ({step.mode or 'overwrite'})")
    _lineage(context, token, [(f"connection:{step.connection}", cs.base_url(conn) + step.source_url.split("?")[0])],
             [("poldrix", f"{step.lakehouse}.{step.target}")])
    return {**out, "pages": len(got)}


def _copy_from_sftp(context, token, step, label, conn):
    """An SFTP server's files (one, or a wildcard in a folder) into Files/<folder> or a table. Only new or changed files
    each run (by size and time); a table is replaced by the matching files on overwrite, added to on append."""
    from poldrix_pipelines import copysources as cs
    log = lambda m: context.log.info(f"{label}: {_redact(m)}")         # noqa: E731
    lh = _attach(step.lakehouse)
    to_files = step.target.startswith("Files/")
    # (what was copied, per target: a table made anew, another lakehouse or another server starts over)
    prefix = f"sftp/{conn['host']}:{conn.get('port') or 22}{step.source_url}>"
    scope_now = lambda: prefix + (f"{step.lakehouse}/{step.target}" if to_files else _table_scope(lh, step))     # noqa: E731
    known = _Copied(context, token, step, scope_now())
    hostkeys = _Copied(context, token, step, f"sftp-hostkey/{conn['host']}:{conn.get('port') or 22}")
    try:
        t, sftp, fp = _fetch(context, label, lambda: cs.sftp_open(conn, log, hostkeys.seen.get("key", "")),
                             again=lambda e: isinstance(e, OSError))      # (no connection; not a refused login or another key)
        if not hostkeys.seen.get("key"):
            hostkeys.add({"key": fp})                    # (trust on first use: from now on only this key, unless one is pinned)
    except cs.Problem as e:
        raise Failure(f"{label}: {_redact(str(e))}") from None
    except Exception as e:                                # noqa: BLE001 — the server, the network, the login
        raise Failure(f"{label}: SFTP {conn['host']}: {_redact(_short(e))}") from None
    copied, rows = 0, 0
    try:
        files = cs.matching(sftp, step.source_url)
        fresh = [(p, size, mtime) for p, size, mtime in files if known.seen.get(p) != f"{size}:{mtime}"]
        whole = not to_files and step.mode == "overwrite"
        todo = files if whole and fresh else fresh       # (a table replaced: from all the files; nothing new: as it is)
        log(f"{len(files)} file(s) match {step.source_url}; {len(todo)} to copy")
        with tempfile.TemporaryDirectory() as tmp:
            for k, (path, size, mtime) in enumerate(todo):
                local = os.path.join(tmp, "f")
                sftp.get(path, local)
                name = posixpath.basename(path)
                if to_files:
                    lh.fs.put_file(local, lh.files_root + step.target[len("Files/"):].strip("/") + "/" + name)
                else:                                     # (through Files and the file loader: its types, CSV care, streaming)
                    stage = f"_staging/sftp-{context.run_id[:8]}/{k}-{name}"
                    try:
                        lh.fs.put_file(local, lh.files_root + stage)
                        one = step.model_copy(update={"source_url": "Files/" + stage, "watermark": "", "connection": "",
                                                      "mode": "overwrite" if whole and k == 0 else ("append" if step.mode != "upsert" else "upsert")})
                        out = _load_file(context, token, one, label) or {}
                        rows += int(out.get("rows") or 0)
                    finally:
                        try:
                            lh.fs.rm(lh.files_root + stage)
                        except Exception:                 # noqa: BLE001 — not there (the upload failed)
                            pass
                known.add({path: f"{size}:{mtime}"}, scope_now())   # (as the table is now: the first run makes it)
                copied += 1
    finally:
        sftp.close()
        t.close()
    _lineage(context, token, [(f"connection:{step.connection}", f"sftp://{conn['host']}{step.source_url}")],
             [("poldrix-files", f"{step.lakehouse}/{step.target}") if to_files else ("poldrix", f"{step.lakehouse}.{step.target}")])
    return {"files": copied, "rows": rows}


def _copy_from_db(context, token, step, label):
    """Copy data from a database query (via a workspace Connection) into a lakehouse table."""
    conn = _connection(context, token, step.connection)
    if conn["kind"] == "rest":
        return _copy_from_rest(context, token, step, label, conn)
    if conn["kind"] == "sftp":
        return _copy_from_sftp(context, token, step, label, conn)
    schema, table = step.target.split(".")
    context.log.info(f"{label}: {conn['kind']} {conn['host']}/{conn['database']}: {step.sql[:200]}")
    step = step.model_copy(update={"sql": _readable(context, label, conn, step.sql)})
    sql, params, since = step.sql, None, None
    if step.watermark:
        since = _highest(token, step, label)
        if since is None:
            context.log.info(f"{label}: {step.target} is new or empty: copying everything")
        else:
            sql, params = _since_sql(conn["kind"], step.sql, step.watermark.strip(), step.mode == "upsert"), (since,)
            if conn["kind"] == "mssql":
                typ = {k.lower(): v for k, v in _mssql_types(conn, step.sql).items()}.get(step.watermark.strip().lower(), "")
                mark, value = _mssql_since(since, typ, step.mode == "upsert")
                sql, params = sql[:-2] + mark, (value,)
            context.log.info(f"{label}: only rows with {step.watermark.strip()} {'from' if step.mode == 'upsert' else 'above'} {since}")
    if step.mode == "upsert":
        out = _upsert(context, token, step, label, _db_batches(conn, sql, params=params))
        if step.deleted:
            out["deleted"] = _gone(context, token, step, label, conn)
    else:
        n = _write_batches(_attach(step.lakehouse), schema, table, _db_batches(conn, sql, params=params),
                           overwrite=step.mode != "append")
        context.log.info(f"{label}: {n} rows -> {step.lakehouse}.{step.target} ({step.mode or 'overwrite'})")
        out = {"rows": n}
    if step.watermark:
        out["since"] = "" if since is None else str(since)
    _lineage(context, token, [(f"connection:{step.connection}", f"{conn['kind']}://{conn['host']}/{conn['database']}")],
             [("poldrix", f"{step.lakehouse}.{step.target}")])
    return out


def _mirror_only(step) -> list[str]:
    """A mirror's table list (step.tables, "a,b"): [] = every table of the schema."""
    return [t.strip() for t in (step.tables or "").split(",") if t.strip()]


def _change_source(context, config, token, step, conn, src_schema, log):
    """The source of a database's changes: its own slot or binlog, or, for a SQL database of the platform, Studio's slot
    (only the tables of the mirror's list, when it has one: cdc.picked)."""
    src = _change_source_of(context, config, token, step, conn, src_schema, log)
    src.only = _mirror_only(step)
    return src


def _change_source_of(context, config, token, step, conn, src_schema, log):
    from poldrix_pipelines import cdc
    if conn.get("changes_via") == "studio":
        def ask(op, body):
            r = _to_studio("POST", f"{STUDIO}/connections/{urllib.parse.quote(step.connection)}/changes/{op}", params={"run_id": context.run_id}, json=body,
                              headers={**_bearer(token), "X-Poldrix-Connection-Key": _CONNECTION_KEY}, timeout=200)
            if r.status_code != 200:
                raise cdc.Problem(f"Studio: {r.status_code} {r.text[:300]}")
            return r.json()
        return cdc.StudioPostgres(conn, src_schema, cdc.slot_name(config.workspace_id, step), log, ask)
    if conn["kind"] == "mssql":
        return cdc.SqlServer(conn, src_schema, cdc.slot_name(config.workspace_id, step), log, _mssql)
    return {"postgres": cdc.Postgres, "mysql": cdc.MySQL}[conn["kind"]](conn, src_schema, cdc.slot_name(config.workspace_id, step), log)


def _mirror_changes(context, config, token, step, label, conn):
    """Mirroring with change data capture (cdc.py): a full copy first, then only the rows that changed."""
    import types as types_
    import pyarrow as pa
    from poldrix_pipelines import cdc
    lh, schema = _attach(step.lakehouse), step.target
    q = lambda sql: _trino_exec(token, step.lakehouse, sql)
    log = lambda s: context.log.info(f"{label}: {s}")
    known = _Copied(context, token, step, f"cdc/{step.lakehouse}.{step.target}")
    src_schema = step.source_url or {"postgres": "public", "mssql": "dbo"}.get(conn["kind"], conn["database"])
    source = _change_source(context, config, token, step, conn, src_schema, log)

    def lineage(t):
        _lineage(context, token, [(f"connection:{step.connection}", f"{conn['kind']}://{conn['host']}/{conn['database']}/{src_schema}.{t}")], [("poldrix", f"{step.lakehouse}.{schema}.{t.lower()}")])

    def snapshot(t, sql):
        name = t.lower()
        try:
            n = _write_batches(lh, schema, name, _db_batches(conn, sql), overwrite=True)
        except (ValueError, TypeError, pa.ArrowException) as e:      # rows that don't fit the table as it was: made anew, beside it first
            if not lh.catalog.table_exists((schema, name)):
                raise
            context.log.warning(f"{label}: {schema}.{name} doesn't take the source's rows as it is ({_redact(_short(e))}): it's made anew")
            stage = _staging(context, lh, types_.SimpleNamespace(target=f"{schema}.{name}"), label)
            try:
                n = _write_batches(lh, schema, stage, _db_batches(conn, sql), overwrite=True)
                if not n:
                    raise                                # (nothing to make it from)
                lh.catalog.drop_table((schema, name))
                lh.catalog.rename_table((schema, stage), (schema, name))
            finally:
                _drop_staging(context, lh, schema, stage, label)
        lineage(t)
        return n

    def table(names, rows):
        return pa.Table.from_pylist([dict(zip(names, (str(v) if isinstance(v, uuid.UUID) else v for v in r))) for r in rows])

    def apply(t, pk, parts):
        """Upsert the rows and delete the keys that are gone."""
        name, keys = t.lower(), [_col(c) for c in pk]
        tgt = f"{_sql_q(schema)}.{_sql_q(name)}"
        have = {r[0]: r[1] for r in q(f"SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = '{schema}' AND table_name = '{name.replace(chr(39), chr(39) * 2)}'")[0]}
        if not have:
            raise cdc.Redo("it wasn't in the lakehouse any more")
        up = gone = 0
        for what, batches in (("rows", [table(c, r) for c, r, _ in parts if r]), ("gone", [table(pk, g) for _, _, g in parts if g])):
            if not batches:
                continue
            stage = _staging(context, lh, types_.SimpleNamespace(target=f"{schema}.{name}"), label)
            stg = f"{_sql_q(schema)}.{_sql_q(stage)}"
            try:
                _write_batches(lh, schema, stage, iter(batches), overwrite=True)
                types = {r[0]: r[1] for r in q(f"DESCRIBE {stg}")[0]}
                if any(k not in have or k not in types for k in keys):
                    raise cdc.Redo("its key changed")
                if what == "gone":
                    on = " AND ".join(f"t.{_sql_q(k)} = " + (f"s.{_sql_q(k)}" if have[k] == types[k] else f"CAST(s.{_sql_q(k)} AS {have[k]})") for k in keys)
                    gone += max(0, q(f"MERGE INTO {tgt} t USING {stg} s ON {on} WHEN MATCHED THEN DELETE")[1] or 0)
                    continue
                for c in [c for c in types if c not in have]:
                    q(f"ALTER TABLE {tgt} ADD COLUMN {_sql_q(c)} {types[c]}")
                    have[c] = types[c]
                cols = [(c, have[c], types[c]) for c in types]
                if any(q(f"SELECT count(*) FROM {stg} WHERE {cond}")[0][0][0] for _, cond in _lossy_sql(cols)):
                    raise cdc.Redo("its values don't fit the table's columns any more")
                try:
                    up += max(0, q(_merge_sql(tgt, stg, keys, cols))[1] or 0)
                except Exception as e:                   # noqa: BLE001 — a cast that fails: the column's type changed
                    if "cast" not in str(e).lower() and "type" not in str(e).lower():
                        raise
                    raise cdc.Redo(f"its rows don't fit the table any more ({_short(e)})") from e
            finally:
                _drop_staging(context, lh, schema, stage, label)
        lineage(t)
        return up, gone
    try:
        m = cdc.Mirror(source, known.seen, snapshot, apply, known.add, log)
        try:
            out = m.run()
        except cdc.Lost as e:
            log(f"the change log doesn't go back far enough ({_redact(str(e))}): everything is copied again")
            known.seen.pop("pos", None)
            out = m.run()
    except cdc.Problem as e:
        raise Failure(f"{label}: {_redact(str(e))}") from e
    finally:
        source.close()
    log(f"{out['tables']} tables: {out['changed']} rows changed or new, {out['deleted']} deleted, {out['copied']} tables copied whole ({out['rows']} rows)")
    return out


def _mirror_stream(context, config, token, step, label, conn):
    """A database's changes into an eventstream (cdc.Stream): each batch of events goes to Studio, which writes it to the topic
    (the run holds no Kafka credentials)."""
    from poldrix_pipelines import cdc
    log = lambda s: context.log.info(f"{label}: {s}")
    known = _Copied(context, token, step, f"stream/{step.target}")
    src_schema = step.source_url or {"postgres": "public", "mssql": "dbo"}.get(conn["kind"], conn["database"])

    def plain(v):
        """JSON as consumers can read it: bytes as base64, times ISO, decimals and ids as text, NaN as null."""
        import base64
        import datetime as dt_
        import decimal
        import math
        if isinstance(v, dict):
            return {str(k): plain(x) for k, x in v.items()}
        if isinstance(v, (list, tuple)):
            return [plain(x) for x in v]
        if isinstance(v, (bytes, bytearray, memoryview)):
            return base64.b64encode(bytes(v)).decode()
        if isinstance(v, (dt_.datetime, dt_.date, dt_.time)):
            return v.isoformat()
        if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
            return None
        if isinstance(v, (decimal.Decimal, uuid.UUID)):
            return str(v)
        return v

    def send(events):
        body = json.dumps({"step": step.name, "events": plain(events)}, default=str, allow_nan=False)
        for attempt in range(3):
            r = _to_studio("POST", f"{STUDIO}/pipelines/runs/{context.run_id}/stream", data=body, timeout=120,
                              headers={**_bearer(token), "X-Poldrix-Connection-Key": _CONNECTION_KEY, "Content-Type": "application/json"})
            if r.status_code < 500:
                break
            time.sleep(5 * (attempt + 1))
        if r.status_code >= 300:
            raise Failure(f"{label}: the eventstream didn't take the events: {r.status_code} {r.text[:200]}")
    from poldrix_pipelines import sources
    if conn["kind"] in sources.KINDS:                     # (an outside stream source: Kafka, MQTT, RabbitMQ, Kinesis, Pub/Sub)
        try:
            out = sources.pull(conn["kind"], conn, step.source_url, known.seen, known.add, send, log,
                               cdc.slot_name(config.workspace_id, step).replace("_", "-"))
        except Failure:
            raise
        except Exception as e:                           # noqa: BLE001 — said as it is, without the connection's secrets
            raise Failure(f"{label}: {conn['kind']} {conn['host']}: {_redact(_short(e))}") from None
        log(f"{out['events']} event(s) from {conn['kind']} {step.source_url} → eventstream {step.target}")
        return out
    source = _change_source(context, config, token, step, conn, src_schema, log)
    try:
        st = cdc.Stream(source, known.seen, send, known.add, log)
        try:
            out = st.run()
        except cdc.Lost as e:                            # (changes in between can't be sent: said so, as an event too)
            log(f"the change log doesn't go back far enough ({_redact(str(e))}): changes from then to now are missed; it follows from now on")
            send([{"op": "gap", "table": "", "note": "changes were missed: the source's change log didn't go back far enough"}])
            known.seen.pop("pos", None)
            out = st.run()
    except cdc.Lost as e:
        raise Failure(f"{label}: the change log was lost twice in a row ({_redact(str(e))}): try again") from None
    except cdc.Problem as e:
        raise Failure(f"{label}: {_redact(str(e))}") from None
    finally:
        source.close()
    return out


ROW_MARKER = "__rowMarker__"                 # Fabric open mirroring: 0 insert, 1 update, 2 delete, 4 upsert (none: upsert)


def _open_mirror(context, token, step, label):
    """Fabric open mirroring: another tool keeps tables current by dropping change files into a landing zone in Files,
    a folder per table (Files/<zone>/<table>/) with _metadata.json ({"keyColumns": [...]}) and Parquet files numbered
    in order (00000000000000000001.parquet, ...). Each run applies the files it hasn't yet, in order: within a file the
    last change of a key wins; deletes leave the table, the rest is merged in (new columns are added)."""
    import io
    import types as types_
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    lh, schema = _attach(step.lakehouse), step.target
    zone = step.source_url.removeprefix("Files/").strip("/")
    q = lambda sql: _trino_exec(token, step.lakehouse, sql)
    known = _Copied(context, token, step, f"openmirror/{step.lakehouse}/{zone}")
    base = lh.file_key(zone).rstrip("/")
    try:
        folders = sorted(x["name"].rsplit("/", 1)[-1] for x in lh.fs.ls(base, detail=True) if x["type"] == "directory")
    except FileNotFoundError:
        folders = []
    out = {"tables": 0, "files": 0, "rows": 0, "deleted": 0}
    for folder in folders:
        name = re.sub(r"[^a-z0-9_]", "_", folder.lower())
        if not re.match(r"^[a-z][a-z0-9_]{0,62}$", name):
            context.log.warning(f"{label}: {folder}: not a table name (letters, digits, _): left alone")
            continue
        try:
            with lh.fs.open(f"{base}/{folder}/_metadata.json", "rb") as f:
                keys = [_col(k) for k in (json.load(f).get("keyColumns") or [])]
        except (FileNotFoundError, ValueError):
            context.log.warning(f"{label}: {folder}: no _metadata.json with keyColumns: left alone")
            continue
        if not keys:
            context.log.warning(f"{label}: {folder}: _metadata.json names no keyColumns: left alone")
            continue
        files = sorted(x["name"].rsplit("/", 1)[-1] for x in lh.fs.ls(f"{base}/{folder}", detail=True)
                       if x["type"] == "file" and x["name"].lower().endswith(".parquet") and not x["name"].rsplit("/", 1)[-1].startswith(("_", ".")))
        last = known.seen.get(folder, "")
        new = [f for f in files if f > last]
        if not new:
            continue
        out["tables"] += 1
        tgt = f"{_sql_q(schema)}.{_sql_q(name)}"
        for fname in new:
            with lh.fs.open(f"{base}/{folder}/{fname}", "rb") as f:
                t = pq.read_table(io.BytesIO(f.read()))
            t = t.rename_columns([_col(c) for c in t.column_names])
            missing = [k for k in keys if k not in t.column_names]
            if missing:
                raise Failure(f"{label}: {folder}/{fname} has no key column {missing[0]} (its _metadata.json names it)")
            marker = _col(ROW_MARKER)
            if marker in t.column_names:                 # the last change of each key in the file is the one that counts
                rows = t.to_pylist()
                last_of = {}
                for i, r in enumerate(rows):
                    last_of[tuple(r[k] for k in keys)] = i
                t = t.take(sorted(last_of.values()))
                m = pc.fill_null(t.column(marker).cast(pa.int32()), 4)
                gone, t = t.filter(pc.equal(m, 2)).select(keys), t.filter(pc.not_equal(m, 2)).drop_columns([marker])
            else:
                gone = t.select(keys).slice(0, 0)
            exists = lh.catalog.table_exists((schema, name))
            if not exists:
                if t.num_rows:
                    _write_batches(lh, schema, name, iter([t]), overwrite=True)
                    out["rows"] += t.num_rows
                known.add({folder: fname})
                out["files"] += 1
                continue
            have = {r[0]: r[1] for r in q(f"SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = '{schema}' AND table_name = '{name}'")[0]}
            for what, batch in (("rows", t), ("gone", gone)):
                if not batch.num_rows:
                    continue
                stage = _staging(context, lh, types_.SimpleNamespace(target=f"{schema}.{name}"), label)
                stg = f"{_sql_q(schema)}.{_sql_q(stage)}"
                try:
                    _write_batches(lh, schema, stage, iter([batch]), overwrite=True)
                    stypes = {r[0]: r[1] for r in q(f"DESCRIBE {stg}")[0]}
                    if what == "gone":
                        on = " AND ".join(f"t.{_sql_q(k)} = " + (f"s.{_sql_q(k)}" if have.get(k) == stypes[k] else f"CAST(s.{_sql_q(k)} AS {have.get(k)})") for k in keys)
                        out["deleted"] += max(0, q(f"MERGE INTO {tgt} t USING {stg} s ON {on} WHEN MATCHED THEN DELETE")[1] or 0)
                        continue
                    for c in [c for c in stypes if c not in have]:
                        q(f"ALTER TABLE {tgt} ADD COLUMN {_sql_q(c)} {stypes[c]}")
                        have[c] = stypes[c]
                    out["rows"] += max(0, q(_merge_sql(tgt, stg, keys, [(c, have[c], stypes[c]) for c in stypes]))[1] or 0)
                finally:
                    _drop_staging(context, lh, schema, stage, label)
            known.add({folder: fname})
            out["files"] += 1
        _lineage(context, token, [("poldrix", f"{step.lakehouse}.Files/{zone}/{folder}")], [("poldrix", f"{step.lakehouse}.{schema}.{name}")])
    context.log.info(f"{label}: {out['files']} change file(s) into {out['tables']} table(s): {out['rows']} rows in, {out['deleted']} deleted")
    return out


def _mirror(context, config, token, step, label):
    """Fabric Mirroring: every table of a source schema -> lakehouse schema, whole or (mode cdc) what changed."""
    if step.mode == "open":
        return _open_mirror(context, token, step, label)
    conn = _connection(context, token, step.connection)
    if step.mode == "cdc":
        return _mirror_changes(context, config, token, step, label, conn)
    if step.mode == "stream":
        return _mirror_stream(context, config, token, step, label, conn)
    src = step.source_url or {"postgres": "public", "mssql": "dbo"}.get(conn["kind"], conn["database"])
    lst = ("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = '%s' "
           "AND TABLE_TYPE = 'BASE TABLE' ORDER BY 1" % src.replace("'", "''"))
    tables = [b.column(0).to_pylist() for b in _db_batches(conn, lst)]
    tables = [t for chunk in tables for t in chunk]
    if not tables:
        raise Failure(f"{label}: no tables in {conn['database']}.{src}")
    from poldrix_pipelines import cdc
    try:
        tables = list(cdc.picked({t: None for t in tables}, _mirror_only(step), context.log.warning, f"{label}: {src}"))
    except cdc.Problem as e:
        raise Failure(f"{label}: {e}") from None
    lh = _attach(step.lakehouse)
    total, known = 0, None

    def note(what):                              # (for the mirror's page only: never the run's problem)
        nonlocal known
        try:
            known = known or _Copied(context, token, step, f"mirror/{step.lakehouse}.{step.target}")
            known.add(what)
        except requests.RequestException as e:
            context.log.warning(f"{label}: the mirror's status wasn't noted: {type(e).__name__}")
    for t in tables:
        sql = _readable(context, label, conn, f"SELECT * FROM {_quoted(conn['kind'], src, t)}")
        n = _write_batches(lh, step.target, t.lower(), _db_batches(conn, sql), overwrite=True)
        total += n
        note({"t:" + t: json.dumps({"rows": n, "at": int(time.time())})})
        context.log.info(f"{label}: {src}.{t} -> {step.lakehouse}.{step.target}.{t.lower()}: {n} rows")
        _lineage(context, token, [(f"connection:{step.connection}", f"{conn['kind']}://{conn['host']}/{conn['database']}/{src}.{t}")],
                 [("poldrix", f"{step.lakehouse}.{step.target}.{t.lower()}")])
    note({"synced": str(int(time.time()))})
    context.log.info(f"{label}: mirrored {len(tables)} tables, {total} rows")
    return {"tables": len(tables), "rows": total}


def _source_files(url):
    """(relative name, url) pairs: an Azure Blob folder (public container) or a single file."""
    import re
    import xml.etree.ElementTree as ET
    m = re.match(r"^(https://[^/]+\.blob\.core\.windows\.net/[^/?]+)/?([^?]*)$", url)
    if not m or not (url.endswith("/") or "." not in url.rsplit("/", 1)[-1]):
        return [(url.split("?")[0].rsplit("/", 1)[-1], url)]
    base, prefix = m.group(1), m.group(2).strip("/")
    out, marker = [], ""
    while True:
        r = requests.get(base, params={"restype": "container", "comp": "list", "prefix": prefix + "/",
                                       "maxresults": 5000, **({"marker": marker} if marker else {})},
                         timeout=60)
        r.raise_for_status()
        x = ET.fromstring(r.content)
        for b in x.iter("Blob"):
            name = b.findtext("Name")
            size = int(b.findtext("Properties/Content-Length") or 0)
            if size and not name.endswith("/"):
                out.append((name[len(prefix) + 1:], f"{base}/{name}"))
        marker = x.findtext("NextMarker") or ""
        if not marker:
            return out


def _copy_to_files(context, token, step, label):
    """Copy data into Files/<folder> (binary, as-is), like Fabric's copy into the lakehouse Files."""
    lh = _attach(step.lakehouse)
    fs, root = lh.fs, lh.files_root + step.target[len("Files/"):].strip("/")
    files = _fetch(context, label, lambda: _source_files(step.source_url))
    if not files:
        raise Failure(f"{label}: nothing to copy at {step.source_url}")
    known, all_files = None, len(files)
    if step.watermark:                           # only what's new or changed; what's there stays
        known = _Copied(context, token, step, f"{step.lakehouse}/{step.target.strip('/')}")
        stamps = {}
        for rel, url in files:
            h = _fetch(context, label, lambda url=url: requests.head(url, timeout=(30, 60), allow_redirects=True))
            stamps[rel] = _stamp(h.headers) if h.ok else ""
        files = [(rel, url) for rel, url in files if not stamps[rel] or known.seen.get(rel) != stamps[rel] or not fs.exists(f"{root}/{rel}")]
        context.log.info(f"{label}: {len(files)} new or changed of {all_files} file(s)")
    elif step.mode == "overwrite" and fs.exists(root):
        fs.rm(root, recursive=True)
    import threading
    from concurrent.futures import ThreadPoolExecutor, as_completed
    lock, done, total = threading.Lock(), [0], [0]

    def one(rel, url, tmp):
        local = os.path.join(tmp, f"{abs(hash(rel))}.part")
        def once():                          # Fabric's copy retries too
            n = 0
            with requests.get(url, stream=True, timeout=(30, 60)) as r:
                r.raise_for_status()
                with open(local, "wb") as f:
                    for chunk in r.iter_content(1024 * 1024):
                        f.write(chunk)
                        n += len(chunk)
            fs.put_file(local, f"{root}/{rel}")
            return n
        n = _fetch(context, f"{label}: {rel}", once)
        os.remove(local)
        if known is not None and stamps[rel]:
            known.add({rel: stamps[rel]})
        with lock:
            done[0] += 1
            total[0] += n

    with tempfile.TemporaryDirectory() as tmp, ThreadPoolExecutor(4) as ex:
        futs = [ex.submit(one, rel, url, tmp) for rel, url in files]
        for i, fut in enumerate(as_completed(futs), 1):
            fut.result()
            if i % 10 == 0 or i == len(files):
                context.log.info(f"{label}: {i}/{len(files)} files, {total[0] / 1e6:.1f} MB")
    total = total[0]
    context.log.info(f"{label}: copied {len(files)} files ({total / 1e6:.1f} MB) to "
                     f"{step.lakehouse} {step.target}")


DATA_FILES = (".csv", ".tsv", ".json", ".jsonl", ".ndjson", ".parquet", ".xlsx")


def excel_table(source, max_rows: int = 2_000_000):
    """An Excel workbook's first sheet as an arrow table (.xlsx): its first row names the columns; a column whose values
    are of mixed kinds becomes text; empty rows are skipped; formulas count as their last computed value."""
    import datetime as dt
    import pyarrow as pa
    from openpyxl import load_workbook
    opened = None
    if isinstance(source, (str, bytes)) or hasattr(source, "__fspath__"):
        source = opened = open(source, "rb")               # (a path without .xlsx in its name: openpyxl goes by the name, not the bytes)
    try:
        wb = load_workbook(source, read_only=True, data_only=True)
    except Exception:
        if opened:
            opened.close()
        raise
    try:
        ws = wb.worksheets[0]
        rows = ws.iter_rows(values_only=True)
        header = None
        for r in rows:
            if r and any(v is not None and str(v).strip() for v in r):
                header = [str(v).strip() if v is not None and str(v).strip() else f"column_{i + 1}" for i, v in enumerate(r)]
                break
        if header is None:
            raise ValueError("the sheet is empty")
        seen, names = {}, []
        for h in header:                                   # (two columns called the same: the second gets _2)
            seen[h] = seen.get(h, 0) + 1
            names.append(h if seen[h] == 1 else f"{h}_{seen[h]}")
        cols = [[] for _ in names]
        n = 0
        for r in rows:
            if not r or not any(v is not None and str(v).strip() != "" for v in r):
                continue
            n += 1
            if n > max_rows:
                raise ValueError(f"more than {max_rows:,} rows: use a CSV or Parquet file")
            for i in range(len(names)):
                cols[i].append(r[i] if i < len(r) else None)
    finally:
        wb.close()
        if opened:
            opened.close()

    def kind(v):
        if isinstance(v, bool):
            return "bool"
        if isinstance(v, int):
            return "int"
        if isinstance(v, float):
            return "float"
        if isinstance(v, dt.datetime):
            return "datetime"
        if isinstance(v, dt.date):
            return "date"
        return "str"
    arrays = []
    for vals in cols:
        kinds = {kind(v) for v in vals if v is not None}
        if kinds == {"int", "float"}:
            vals = [float(v) if v is not None else None for v in vals]
        elif len(kinds) > 1 or kinds - {"bool", "int", "float", "datetime", "date"}:
            vals = [None if v is None else v.isoformat() if isinstance(v, (dt.date, dt.datetime)) else str(v) for v in vals]
        arrays.append(pa.array(vals))
    return pa.table(arrays, names=names)



class _Copied:
    """What a step with "only what's new" copied before: {path: stamp}, kept by Studio per pipeline, step
    and target. A table made anew starts over (its id is part of the target); files are noted after
    they're in, so a run that dies in between may copy one again."""
    def __init__(self, context, token, step, scope: str):
        self.url = f"{STUDIO}/pipelines/runs/{context.run_id}/copied"
        self.q = {"step": step.name or "copy", "scope": scope}
        self.head = {**_bearer(token), "X-Poldrix-Connection-Key": _CONNECTION_KEY}
        r = requests.get(self.url, params=self.q, headers=self.head, timeout=60)
        r.raise_for_status()
        self.seen = r.json()

    def add(self, files: dict, scope: str = ""):
        requests.put(self.url, params={**self.q, **({"scope": scope} if scope else {})}, json=files, headers=self.head, timeout=60).raise_for_status()


def _table_scope(lh, step) -> str:
    """The target table as it is now: its name and id ("": there's none yet)."""
    from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError
    try:
        t = lh.catalog.load_table(tuple(step.target.split(".")))
        return f"{step.lakehouse}.{step.target}:{t.metadata.table_uuid}"
    except (NoSuchTableError, NoSuchNamespaceError):
        return f"{step.lakehouse}.{step.target}:"


def _stamp(headers, data_file: str = "") -> str:
    """What tells a changed download from the same one: its ETag, else its date, else its content."""
    tag = headers.get("ETag") or headers.get("Last-Modified")
    if tag:
        return f"{tag}:{headers.get('Content-Length', '')}"
    if not data_file:
        return ""
    import hashlib
    h = hashlib.sha256()
    with open(data_file, "rb") as f:
        for part in iter(lambda: f.read(1 << 20), b""):
            h.update(part)
    return "sha256:" + h.hexdigest()


def _copy_new_files(context, token, step, label) -> dict:
    """Copy from Files, only what's new: the data files of a folder (or one file) that weren't loaded
    into the table before, or changed since; each is one commit."""
    lh = _attach(step.lakehouse)
    path = step.source_url.removeprefix("Files/")
    known = _Copied(context, token, step, _table_scope(lh, step))
    if path.endswith("/") or not path:
        base = lh.file_key(path.strip("/")).rstrip("/")
        found = [x for x in lh.fs.find(base, detail=True).values() if x["type"] == "file" and x["name"].lower().endswith(DATA_FILES)
                 and not any(p.startswith((".", "_")) for p in x["name"][len(base):].strip("/").split("/"))]
        strip = len(lh.file_key("").rstrip("/")) + 1
    else:
        found, strip = [lh.fs.info(lh.file_key(path))], len(lh.file_key("").rstrip("/")) + 1
    files = {x["name"][strip:]: f"{x.get('LastModified') or x.get('mtime') or ''}:{x['size']}" for x in found}
    new = sorted(f for f, st in files.items() if known.seen.get(f) != st)
    context.log.info(f"{label}: {len(new)} new or changed of {len(files)} file(s) in {step.lakehouse}/Files/{path}")
    out = {"rows": 0, "files": len(new)}
    for f in new:
        got = _load_file(context, token, step.model_copy(update={"source_url": "Files/" + f}), label) or {}
        out["rows"] += got.get("rows", 0)
        if "changed" in got:
            out["changed"] = out.get("changed", 0) + got["changed"]
        known.add({f: files[f]}, _table_scope(lh, step))
    return out


def _run_copy(context, token, step, label):
    """Fabric 'Copy data': into Files/<folder> as-is, or a CSV / JSON lines / Parquet file into a table."""
    if step.watermark and step.source_url.startswith("Files/") and ".." not in step.source_url.split("/"):
        return _copy_new_files(context, token, step, label)
    return _load_file(context, token, step, label)


def _load_file(context, token, step, label):
    from_files = step.source_url.startswith("Files/")
    if not from_files and not step.source_url.startswith(("https://", "http://")):
        raise Failure(f"{label}: the source isn't a URL or Files/<path>: {_redact(step.source_url)[:200]}")
    if from_files and (step.target.startswith("Files/") or ".." in step.source_url.split("/")):
        raise Failure(f"{label}: Copy from Files loads one file into a table")
    if step.target.startswith("Files/"):
        _copy_to_files(context, token, step, label)
        _lineage(context, token, [("url", step.source_url.split("?")[0])],
                 [("poldrix-files", f"{step.lakehouse}/{step.target.rstrip('/')}")])
        return
    import pyarrow as pa
    import pyarrow.json as pjson

    low = step.source_url.lower().split("?")[0]
    existing = _columns(_attach(step.lakehouse), *step.target.split("."))     # None: a new table
    with tempfile.TemporaryDirectory() as tmp:
        local, ctype = os.path.join(tmp, "source"), ""
        if from_files:
            lh = _attach(step.lakehouse)
            context.log.info(f"{label}: reading {step.lakehouse}/{step.source_url}")
            lh.fs.get_file(lh.file_key(step.source_url.removeprefix("Files/")), local)
        known, new_stamp = None, ""
        if step.watermark and not from_files:
            known = _Copied(context, token, step, _table_scope(_attach(step.lakehouse), step))
        def download():                          # to disk (big files never sit in memory): (type, headers), None when unchanged
            context.log.info(f"{label}: downloading {step.source_url}")
            with requests.get(step.source_url, stream=True, timeout=(30, 120)) as r:
                r.raise_for_status()
                if known is not None and _stamp(r.headers) and known.seen.get(key) == _stamp(r.headers):
                    return None
                with open(local, "wb") as f:
                    for chunk in r.iter_content(4 * 1024 * 1024):
                        f.write(chunk)
                return r.headers.get("content-type", ""), dict(r.headers)
        key = step.source_url.split("?")[0]
        if not from_files:
            got = _fetch(context, label, download)
            if got is None:
                context.log.info(f"{label}: unchanged since the last copy")
                return {"rows": 0, "files": 0}
            ctype, head = got
        size = os.path.getsize(local)
        if known is not None:
            new_stamp = _stamp({k.title() if k.lower() != "etag" else "ETag": v for k, v in head.items()}, local)
            if known.seen.get(key) == new_stamp:
                context.log.info(f"{label}: unchanged since the last copy")
                return {"rows": 0, "files": 0}
        context.log.info(f"{label}: {size / 1e6:.1f} MB downloaded; loading in batches")

        def batches():
            # DuckDB streams with bounded memory even when a file has huge row groups
            # (WWI's fact_sale.parquet: 4 groups x 12.5M rows), where pyarrow loads a whole group.
            import duckdb
            con = duckdb.connect(config={"memory_limit": "400MB", "threads": 1,
                                         "preserve_insertion_order": False,
                                         "temp_directory": os.path.join(tmp, "duck")})
            con.execute("SET enable_progress_bar = false")
            if low.endswith(".xlsx") or "spreadsheetml" in ctype:          # Excel: its first sheet (excel_table)
                con.close()
                yield excel_table(local)
                return
            if low.endswith(".parquet") or "parquet" in ctype:
                rel = con.sql("SELECT * FROM read_parquet($p)", params={"p": local})
            elif low.endswith((".json", ".jsonl", ".ndjson")) or "json" in ctype:
                yield pjson.read_json(local)
                return
            else:
                prm = {"p": local, "d": "\t" if low.endswith(".tsv") else ","}
                read = "SELECT * FROM read_csv($p, delim = $d, header = true{})"
                rel = con.sql(read.format(""), params=prm)
                nums, sql = _padded_sql(rel.columns, rel.types, existing)
                found = []
                if nums:                        # a cursor of its own: DuckDB refuses other work on a
                    with con.cursor() as cur:   # connection whose result isn't read to the end
                        found = cur.execute(sql, prm).fetchall()[0]
                padded = [c for c, yes in zip(nums, found) if yes]
                if existing is None and step.leading_zeros == "number":
                    types = {c: "BIGINT" for c in padded}
                    if padded:
                        context.log.info(f"{label}: read as numbers, written with leading zeros: {', '.join(padded)}")
                elif existing is None:
                    types = {c: "VARCHAR" for c in padded}
                    if padded:
                        context.log.info(f"{label}: kept as text, values have leading zeros: {', '.join(padded)}")
                else:
                    types = _csv_types(rel.columns, existing)
                    lost = [c for c in padded if c not in types]
                    types |= {c: AS_NUMBER[existing[_col(c)]] for c in lost if existing.get(_col(c)) in AS_NUMBER}
                    if lost:
                        context.log.warning(f"{label}: leading zeros are lost in {', '.join(lost)}: the table's column is a number "
                                            "(drop the table, or make the column text, to keep them)")
                    if step.leading_zeros == "number" and (kept := [c for c in padded if c in types and existing.get(_col(c)) == "string"]):
                        context.log.warning(f"{label}: {', '.join(kept)} stay text: the table's column is text, from an earlier load "
                                            "(drop the table to read them as numbers)")
                if types:
                    rel = con.sql(read.format(", types = {" + ", ".join(
                        "'" + c.replace("'", "''") + f"': '{t}'" for c, t in types.items()) + "}"), params=prm)
            reader = rel.to_arrow_reader(100_000)
            for b in reader:
                yield pa.Table.from_batches([b])
            con.close()

        def logged(it):
            n = 0
            for i, b in enumerate(it, 1):
                n += b.num_rows
                if i % 50 == 0:
                    context.log.info(f"{label}: {n} rows written")
                yield b
        schema, table = step.target.split(".")
        if step.mode == "upsert":
            out = _upsert(context, token, step, label, logged(batches()))
        else:
            n = _write_batches(_attach(step.lakehouse), schema, table, logged(batches()),
                               overwrite=step.mode != "append")
            context.log.info(f"{label}: {n} rows -> {step.lakehouse}.{step.target} ({step.mode})")
            out = {"rows": n}
    _lineage(context, token, [("poldrix-files", f"{step.lakehouse}/{step.source_url}") if from_files else ("url", step.source_url.split("?")[0])],
             [("poldrix", f"{step.lakehouse}.{step.target}")])
    if step.watermark and not from_files:
        known.add({step.source_url.split("?")[0]: new_stamp}, _table_scope(_attach(step.lakehouse), step))
        out["files"] = 1
    return out

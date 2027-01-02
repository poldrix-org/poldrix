"""Data quality checks: rules a table's data must keep, checked on a schedule, in a pipeline or by hand.

What a check can say is in qualityrules.py: every check counts what's in scope and what passes, so each comes out as a
% correct, compared with its target. A table shows how many of its checks pass and a quality score (the checks' %
averaged, weighted by how much each matters), and so do its dimensions (completeness, validity, …); domains and data
products average their tables (qualityscores.py).

A check is serious ("fail": it alerts, opens an incident and fails a pipeline's quality step) or a warning ("warn":
shown only). Checks run as the workspace identity, which reads every row, or as the person when the workspace has none.
Expressions and queries are read-only SQL on this workspace's lakehouses (and tables shared with it), checked when saved
and again before each run, exactly as they run. When a table starts failing, or is fine again, its members in `emails`
and its webhook hear it once.

Each run keeps, per check: in scope, passed, the %, what was found, the table's snapshot then (so its failing rows can
be shown as they were, through the viewer's own row and column security), the % per slice, and for checks over other
datasets a sample of what differed (for the workspace's writers: viewers see the live failing rows, under their rules)."""
import asyncio
import datetime as dt
import json
import logging
import re
import statistics
import time
from zoneinfo import ZoneInfo

from . import config, db, lakefiles, mailer, nbstore, qualityrules as qr, schedules, services as svc
from .services import ApiError, Forbidden, _q

log = logging.getLogger("studio.quality")
MAX_CHECKS, KEEP_DAYS, KEEP_EACH, LIMIT, SLA_DAYS, LEARN_RUNS = 50, 400, 400, 900, 30, 5

SCHEMA = """
create table if not exists quality_tables (id integer primary key autoincrement, project_id text, catalog text, schema_name text, table_name text,
  schedule text default '', emails text default '', webhook text default '', failing integer, checked real, error text, changed_by text, changed real,
  unique (catalog, schema_name, table_name));
create table if not exists quality_checks (id integer primary key autoincrement, table_id integer, kind text, columns text, params text, severity text);
create table if not exists quality_results (id integer primary key autoincrement, table_id integer, check_id integer, run text, at real, ok integer, value real,
  text text, via text, who text);
create index if not exists ix_quality_checks on quality_checks(table_id);
create index if not exists ix_quality_results on quality_results(check_id, id);
"""
MIGRATIONS = {
    "quality_checks": [("dimension", "text"), ("weight", "integer"), ("name", "text"), ("template_id", "integer")],
    "quality_results": [("in_scope", "integer"), ("passed", "integer"), ("pct", "real"), ("snapshot", "text"), ("slices", "text"),
                        ("sample", "text"), ("extra", "text"), ("broken", "integer"), ("upto", "text")],      # (broken: the check couldn't run)
}
OLD_TEXT = re.compile(r"^(none|[\d,]+) of ([\d,]+) rows")
_running: dict[int, asyncio.Lock] = {}
_tasks: set = set()


def init():
    from . import qualityincidents
    qualityincidents.init()                              # (a table's checks going closes its incidents)
    with db.conn() as c:
        c.executescript(SCHEMA)
        for table, cols in MIGRATIONS.items():
            have = {r[1] for r in c.execute(f"pragma table_info({table})").fetchall()}
            for name, typ in cols:
                if name not in have:
                    c.execute(f"alter table {table} add column {name} {typ}")
                    if name == "broken" and "pct" in have:              # (results from before it: nothing counted, nothing measured)
                        c.execute("update quality_results set broken=1 where ok=0 and pct is null and value is null and in_scope is null")
        c.execute("delete from quality_results where at < ?", (time.time() - KEEP_DAYS * 86400,))
        # older results: their total was only in the sentence ("12 of 3,400 rows (0.35%)"): the % from it, for the trend
        for r in c.execute("select id, text from quality_results where pct is null and in_scope is null and (text like 'none of %' or text like '% of % rows%')").fetchall():
            m = OLD_TEXT.match(r[1] or "")
            if m:
                bad, total = (0 if m.group(1) == "none" else int(m.group(1).replace(",", ""))), int(m.group(2).replace(",", ""))
                if total:
                    c.execute("update quality_results set in_scope=?, passed=?, pct=? where id=?", (total, total - bad, round(100 * (total - bad) / total, 4), r[0]))
        # older checks: the % that may fail (max_bad) is now the % that must pass (target)
        for r in c.execute("select id, params from quality_checks where params like '%max_bad%'").fetchall():
            p = json.loads(r[1])
            p["target"] = round(100 - float(p.pop("max_bad")), 4)
            c.execute("update quality_checks set params=? where id=?", (json.dumps(p), r[0]))


def forget_lakehouse(catalog: str):
    for t in db.q("select id from quality_tables where catalog=?", catalog):
        _forget(t["id"])


def forget_workspace(pid: str):
    for t in db.q("select id from quality_tables where project_id=?", pid):
        _forget(t["id"])


def _forget(tid: int):
    from . import qualityincidents
    qualityincidents.forget_table(tid)
    for x in ("quality_results", "quality_checks"):
        db.x(f"delete from {x} where table_id=?", tid)
    db.x("delete from quality_tables where id=?", tid)


# ── the rules (qualityrules.py) ───────────────────────────────────────────
KINDS, DIMENSIONS, WEIGHTS = qr.KINDS, qr.DIMENSIONS, qr.WEIGHTS
clean, describe, problem = qr.clean, qr.describe, qr.problem


def check_columns(checks: list[dict], types: dict[str, str]):
    """The columns exist and have a type the check can read."""
    for c in checks:
        why = problem(c, types)
        if why:
            raise ApiError(f"{KINDS[c['kind']]}: {why}")


async def _checked(user, pid: str, query: str) -> str:
    """Read-only, and this workspace's lakehouses (or tables shared with it) only: as an app's query is checked."""
    from . import apps
    try:
        return await apps.checked(user, pid, query)
    except ApiError as e:
        raise ApiError(str(e).replace("An app reads", "A check reads").replace("Apps read", "Checks read")) from None


def probe(c: dict, ref: str, types: dict[str, str]) -> str:
    """The SQL a check runs on the lakehouses, to check before it's saved and before each run ("" for none of its own)."""
    if c["kind"] in qr.ROW_KINDS:
        return qr.scan([c], types, ref)
    if c["kind"] in ("fresh", "volume") or (c["kind"] in ("reconcile", "aggregate") and c["params"]["other"].get("connection")):
        return ""
    return qr.measure(c, ref)


def has_own_sql(c: dict) -> bool:
    p = c["params"]
    return bool(p.get("expression") or p.get("where") or p.get("condition") or p.get("sql") or p.get("table")
                or (p.get("other") or {}).get("table"))


# ── tables with checks ────────────────────────────────────────────────────
def _row(r: dict) -> dict:
    c = {**r, "columns": json.loads(r["columns"]), "params": json.loads(r["params"]),
         "dimension": r.get("dimension") or qr.DEFAULT_DIMENSION.get(r["kind"], "validity"), "weight": r.get("weight") or 2}
    if c["params"].get("target") == "learned" and r.get("id"):
        c["learned_target"] = learned(r["id"])
    return c


def usual(cid: int, runs: int = 30) -> dict | None:
    """What's usual for a check's %: {median, low, runs} from its last runs (median − 4 robust deviations, at least 0.5
    points under it); None with fewer than LEARN_RUNS runs."""
    vals = [r["pct"] for r in db.q("select pct from quality_results where check_id=? and pct is not null order by id desc limit ?", cid, runs)]
    if len(vals) < LEARN_RUNS:
        return None
    m = statistics.median(vals)
    mad = statistics.median(abs(v - m) for v in vals) * 1.4826
    return {"median": round(m, 4), "low": round(max(0.0, m - max(4 * mad, 0.5)), 4), "runs": len(vals)}


def learned(cid: int) -> float | None:
    u = usual(cid)
    return u["low"] if u else None


def unusual(pid: str, days: int = 7) -> list[dict]:
    """A workspace's checks whose last % fell below what's usual for them, whatever their target (an early warning: a check
    can still pass and be off), newest first: [{table, check, pct, median, low, at}]."""
    out = []
    for t in db.q("select * from quality_tables where project_id=?", pid):
        for c in _checks(t["id"]):
            last = db.q("select id, pct, at from quality_results where check_id=? and pct is not null order by id desc limit 1", c["id"])
            if not last or last[0]["at"] < time.time() - days * 86400:
                continue
            vals = [r["pct"] for r in db.q("select pct from quality_results where check_id=? and pct is not null and id < ? order by id desc limit 30",
                                            c["id"], last[0]["id"])]
            if len(vals) < LEARN_RUNS:
                continue
            m = statistics.median(vals)
            mad = statistics.median(abs(v - m) for v in vals) * 1.4826
            low = max(0.0, m - max(4 * mad, 0.5))
            if last[0]["pct"] < low:
                out.append({"table": f"{t['catalog']}.{t['schema_name']}.{t['table_name']}", "catalog": t["catalog"], "schema": t["schema_name"],
                            "name": t["table_name"], "check_id": c["id"], "check": describe(c), "pct": last[0]["pct"], "median": round(m, 4),
                            "low": round(low, 4), "at": last[0]["at"]})
    return sorted(out, key=lambda x: -x["at"])


def _checks(tid: int) -> list[dict]:
    return [_row(r) for r in db.q("select * from quality_checks where table_id=? order by id", tid)]


def check(cid: int) -> dict | None:
    r = db.q("select c.*, t.project_id, t.catalog, t.schema_name, t.table_name from quality_checks c join quality_tables t on t.id=c.table_id where c.id=?", cid)
    return _row(r[0]) if r else None


def find(pid: str, catalog: str, schema: str, table: str) -> dict | None:
    r = db.q("select * from quality_tables where project_id=? and catalog=? and schema_name=? and table_name=?", pid, catalog, schema, table)
    if not r:
        return None
    cs = with_results(r[0]["id"])
    return {**r[0], "checks": cs, "score": score(cs), "name": f"{catalog}.{schema}.{table}"}


def _result(h: dict) -> dict:
    h = dict(h)
    for k in ("slices", "extra"):
        h[k] = json.loads(h[k]) if h.get(k) else ([] if k == "slices" else {})
    if "known" in h["extra"]:                            # (a picklist check's memory: values, and only its own next run's)
        h["extra"] = {}
    h["has_sample"] = bool(h.pop("sample", None))
    return h


def with_results(tid: int, n: int = 30) -> list[dict]:
    """A table's checks with their last results, newest first (each with its %, target and sentence)."""
    out = _checks(tid)
    for c in out:
        c["text"], c["title"], c["own_sql"] = describe(c), qr.title(c), qr.own_sql(c)
        c["target"] = qr.target(c)
        c["history"] = [_result(h) for h in db.q(
            "select id, run, at, ok, value, text, via, who, in_scope, passed, pct, slices, extra, snapshot, broken, upto, sample is not null as sample "
            "from quality_results where check_id=? order by id desc limit ?", c["id"], n)]
        c["last"] = c["history"][0] if c["history"] else None
        c["pct"] = c["last"]["pct"] if c["last"] else None
        c["broken"] = qr.why_broken(c["last"]["text"]) if c["last"] and c["last"]["broken"] else ""     # (why it can't run)
        c["trend"] = [h["pct"] for h in reversed(c["history"]) if h["pct"] is not None]
    return out


def state(checks: list[dict]) -> str:
    """"failing" (the data breaks a serious check), "broken" (a check can't run: it says nothing of the data), "warning", "ok", "new" (not checked yet)."""
    if not checks:
        return ""
    ran = [c for c in checks if c["last"]]
    if not ran:
        return "new"
    bad = [c["severity"] for c in ran if not c["last"]["ok"] and not c["last"].get("broken")]
    return "failing" if "fail" in bad else "broken" if any(c["last"].get("broken") for c in ran) else "warning" if bad else "ok"


def cant_run(last: dict | None) -> bool:
    """A result that isn't about the data: the check itself couldn't run (its text says why)."""
    return bool(last) and bool(last.get("broken"))


def worst_first(checks: list[dict]) -> list[dict]:
    """Failing, warning, can't run, then passing, then not checked yet; within each as they were made."""
    def rank(c):
        last = c.get("last")
        return 4 if not last else 3 if last["ok"] else 2 if cant_run(last) else 0 if c["severity"] == "fail" else 1
    return sorted(checks, key=rank)


def briefs(pid: str, catalog: str, schema: str = "", table: str = "") -> dict[tuple, dict]:
    """How a lakehouse's checked tables (or one) stand, from each check's last result, in one question:
    {(schema, table): {checks, ran, failing, warning, broken, state, text, data_day}}. text: "2 of 8 checks fail"; data_day: the day
    its data runs to by its freshness checks on a column (the earliest of several, as dataline.of says it), None when that isn't known."""
    one = " and t.schema_name=? and t.table_name=?" if table else ""
    rows = db.q("select t.schema_name, t.table_name, c.severity, r.id as rid, r.ok, r.upto, r.broken from quality_tables t join quality_checks c on c.table_id=t.id "
                "left join quality_results r on r.id=(select max(id) from quality_results where check_id=c.id) "
                f"where t.project_id=? and t.catalog=?{one}", pid, catalog, *([schema, table] if table else []))
    out: dict[tuple, dict] = {}
    for r in rows:
        b = out.setdefault((r["schema_name"], r["table_name"]), {"checks": 0, "ran": 0, "failing": 0, "warning": 0, "broken": 0, "data_day": None})
        b["checks"] += 1
        if r["rid"] is None:
            continue
        b["ran"] += 1
        if not r["ok"]:
            b["broken" if r["broken"] else "failing" if r["severity"] == "fail" else "warning"] += 1
        if r["upto"]:
            b["data_day"] = min(b["data_day"] or r["upto"], r["upto"])
    for b in out.values():
        n, m = b["failing"] or b["broken"] or b["warning"], b["checks"]
        b["state"] = "failing" if b["failing"] else "broken" if b["broken"] else "warning" if b["warning"] else "ok" if b["ran"] else "new"
        b["text"] = "Not checked yet" if not b["ran"] else f"All {m} checks pass" if not n and m > 1 else "Its check passes" if not n else \
            f"{n} of {m} check{'' if m == 1 else 's'} " + ("fail" if b["failing"] else "can't run" if b["broken"] else "warn") + ("s" if m == 1 and not (b["broken"] and not b["failing"]) else "")
    return out


def score(checks: list[dict]) -> dict:
    """A table's headline: how many checks pass (n of m) and its quality score, the checks' last % averaged, weighted
    (1 low, 2 medium, 3 high); and the same per dimension. Rows of different checks are never pooled."""
    ran = [c for c in checks if c.get("last")]
    passing = sum(1 for c in ran if c["last"]["ok"])
    with_pct = [c for c in ran if c["last"]["pct"] is not None]
    w = sum(c["weight"] for c in with_pct)
    dims: dict[str, list] = {}
    for c in with_pct:
        dims.setdefault(c["dimension"], []).append(c)
    return {"checks": len(checks), "ran": len(ran), "passing": passing, "broken": sum(1 for c in ran if c["last"].get("broken")),      # (couldn't run)
            "score": round(sum(c["last"]["pct"] * c["weight"] for c in with_pct) / w, 2) if w else None,
            "dimensions": {d: round(sum(c["last"]["pct"] * c["weight"] for c in cs) / sum(c["weight"] for c in cs), 2)
                           for d, cs in sorted(dims.items(), key=lambda x: list(qr.DIMENSIONS).index(x[0]))}}


def list_for(pid: str, catalog: str = "") -> list[dict]:
    rows = db.q("select * from quality_tables where project_id=?" + (" and catalog=?" if catalog else "") + " order by catalog, schema_name, table_name",
                pid, *([catalog] if catalog else []))
    out = []
    for r in rows:
        cs = with_results(r["id"])
        out.append({**r, "checks": cs, "state": state(cs), "score": score(cs), "name": f"{r['catalog']}.{r['schema_name']}.{r['table_name']}"})
    return sorted(out, key=lambda t: ({"failing": 0, "broken": 1, "warning": 2, "new": 3, "ok": 4, "": 5}[t["state"]], t["name"]))


def portable(c: dict) -> dict:
    """A check as workspace definitions keep it (git, deployments): what it says, not what it found."""
    return {k: c[k] for k in ("kind", "columns", "params", "severity", "dimension", "weight", "name") if c.get(k) is not None}


def _key(c: dict) -> str:
    return json.dumps([c["kind"], c["columns"], c["params"]], sort_keys=True)


async def validate(user, pid: str, catalog: str, schema: str, table: str, want: list[dict]):
    """The columns are there and fit, the SQL of a check reads this workspace's lakehouses only, a connection is a database's."""
    from . import connections
    types = {c["name"]: c["type"] for c in await svc.describe(user, catalog, schema, table)}
    check_columns(want, types)
    ref = _q(catalog, schema, table)
    for x in want:
        o = x["params"].get("other") or {}
        if o.get("connection"):
            conn = connections.get(pid, o["connection"])
            if conn["kind"] not in connections.QUERY_KINDS:
                raise ApiError(f"{describe(x)}: {o['connection']} isn't a database connection (Postgres, MySQL, SQL Server).")
        if x["kind"] in ("reconcile", "aggregate") and o.get("connection") and x["params"].get("where"):
            await _checked(user, pid, f"SELECT count(*) FROM {ref} WHERE ({x['params']['where']})")
        if has_own_sql(x) and probe(x, ref, types):
            try:
                await _checked(user, pid, probe(x, ref, types))
            except ApiError as e:
                raise ApiError(f"{describe(x)}: {e}") from None
    return types


async def save(user, pid: str, catalog: str, schema: str, table: str, checks, schedule: str = "", emails="", webhook: str = "",
               keep_templates: bool = True) -> dict:
    """A table's checks, all of them (none: they're removed). Checks that stay the same keep their history.
    Checks that come from a template (qualitytemplates.py) stay unless keep_templates is off."""
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("You're a viewer in this workspace; ask an admin or contributor.")
    if lakefiles.project_of(catalog) != pid:
        raise ApiError("Not a lakehouse of this workspace.")
    if isinstance(checks, str):
        try:
            checks = json.loads(checks or "[]")
        except ValueError:
            raise ApiError("Checks as a list.") from None
    if not isinstance(checks, list) or len(checks) > MAX_CHECKS:
        raise ApiError(f"Checks as a list, {MAX_CHECKS} at most.")
    want = [clean(c) for c in checks if not (isinstance(c, dict) and c.get("template_id"))]
    keys = [_key(c) for c in want]
    if len(set(keys)) != len(keys):
        raise ApiError("The same check is there twice.")
    cron = schedules.validate(schedule)
    if cron:
        from . import pipelines as pl
        if pl.identity(pid) is None:
            raise ApiError("Scheduled checks run as the workspace identity: turn pipelines on first (a pipeline's page, or Settings).")
    to = mailer.addresses(emails)
    if to:
        if not mailer.enabled():
            raise ApiError("Email isn't set up on this platform.")
        await mailer.check(pid, to)
    webhook = (webhook or "").strip()
    if webhook and (not re.match(r"^https?://[^\s]+$", webhook) or len(webhook) > 1000):
        raise ApiError("Webhook: an http(s) address.")
    if want:
        await validate(user, pid, catalog, schema, table, want)
    with db.conn() as c:
        r = c.execute("select id from quality_tables where catalog=? and schema_name=? and table_name=?", (catalog, schema, table)).fetchone()
        templated = r and keep_templates and c.execute("select 1 from quality_checks where table_id=? and template_id is not null", (r[0],)).fetchone()
        if not want and not templated:
            if r:
                for x, k in (("quality_results", "table_id"), ("quality_checks", "table_id"), ("quality_tables", "id")):
                    c.execute(f"delete from {x} where {k}=?", (r[0],))
            return {"checks": []}
        if r:
            tid = r[0]
            c.execute("update quality_tables set project_id=?, schedule=?, emails=?, webhook=?, changed_by=?, changed=? where id=?",
                      (pid, cron, ", ".join(to), webhook, user.username, time.time(), tid))
        else:
            tid = c.execute("insert into quality_tables (project_id, catalog, schema_name, table_name, schedule, emails, webhook, changed_by, changed) values (?,?,?,?,?,?,?,?,?)",
                            (pid, catalog, schema, table, cron, ", ".join(to), webhook, user.username, time.time())).lastrowid
        have = {json.dumps([o[1], json.loads(o[2]), json.loads(o[3])], sort_keys=True): o[0]
                for o in c.execute("select id, kind, columns, params from quality_checks where table_id=?" + (" and template_id is null" if keep_templates else ""), (tid,)).fetchall()}
        for x, k in zip(want, keys):
            if k in have:
                c.execute("update quality_checks set severity=?, dimension=?, weight=?, name=? where id=?",
                          (x["severity"], x["dimension"], x["weight"], x.get("name"), have.pop(k)))
            else:
                c.execute("insert into quality_checks (table_id, kind, columns, params, severity, dimension, weight, name) values (?,?,?,?,?,?,?,?)",
                          (tid, x["kind"], json.dumps(x["columns"]), json.dumps(x["params"]), x["severity"], x["dimension"], x["weight"], x.get("name")))
        for old in have.values():
            c.execute("delete from quality_results where check_id=?", (old,))
            c.execute("delete from quality_checks where id=?", (old,))
    return find(pid, catalog, schema, table)


def remove(pid: str, catalog: str, schema: str, table: str, check: int):
    """One check less (also when the table itself is gone); the last one takes the table's settings along."""
    q = find(pid, catalog, schema, table)
    if not q or not any(c["id"] == check for c in q["checks"]):
        raise ApiError("That check isn't there any more.")
    if next(c for c in q["checks"] if c["id"] == check).get("template_id"):
        raise ApiError("A template's check: take the template off this table on Data Governance › Data quality.")
    if len(q["checks"]) == 1:
        return _forget(q["id"])
    db.x("delete from quality_results where check_id=?", check)
    db.x("delete from quality_checks where id=?", check)


async def repair(user, pid: str, cid: int, changes: dict) -> dict:
    """What a check has written in it (qualityrules.own_sql), corrected, e.g. after a schema was renamed: only this check is looked
    at again (another one of the table may be broken too), and it keeps its history."""
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("You're a viewer in this workspace; ask an admin or contributor.")
    c = check(cid)
    if not c or c["project_id"] != pid:
        raise ApiError("That check isn't there any more.")
    if c.get("template_id"):
        raise ApiError("A template's check: change the template on Data Governance › Data quality.")
    params = json.loads(json.dumps(c["params"]))
    for k, _ in qr.own_sql(c):
        if text := str(changes.get(k) or "").strip():
            if k == "other_table":
                params["other"]["table"] = text
            else:
                params[k] = text
    if params == c["params"]:
        raise ApiError("Nothing changed: correct what the check reads first.")
    want = clean({**portable(c), "params": params})
    await validate(user, pid, c["catalog"], c["schema_name"], c["table_name"], [want])
    if any(x["id"] != cid and _key(x) == _key(want) for x in _checks(c["table_id"])):
        raise ApiError("The same check is there already: remove this one instead.")
    db.x("update quality_checks set params=? where id=?", json.dumps(want["params"]), cid)
    return check(cid)


# ── checking ──────────────────────────────────────────────────────────────
async def _reader(pid: str, user):
    """Who reads the table: the workspace identity, else the person."""
    from . import pipelines as pl
    from .auth import User
    if pl.identity(pid) is None:
        if user is None:
            raise ApiError("The workspace has no identity to check as.")
        return user
    tok = (await pl.identity_token(pid))["access_token"]
    return User(sid="", sub="", username="workspace identity", name="", token=tok)


def _n(x) -> str:
    return f"{int(x):,}"


def outcome(c: dict, in_scope, passed, unit: str = "rows") -> dict:
    """The result of a check that counts: its %, whether it meets the target, and a sentence."""
    p = qr.pct(in_scope, passed)
    if p is None:
        return {"ok": True, "in_scope": in_scope or 0, "passed": passed or 0, "pct": None, "value": 0.0,
                "text": f"no {unit}" + (" to check" if unit != "rows" else "")}
    failed = int(in_scope) - int(passed)
    text = f"all {_n(in_scope)} {unit} pass" if not failed else f"{_n(failed)} of {_n(in_scope)} {unit} fail ({qr.fmt_pct(100 - p)})"
    return {"ok": p >= qr.target(c) - 1e-9, "in_scope": int(in_scope), "passed": int(passed), "pct": round(p, 4), "value": float(failed), "text": text}


def _sla(cid: int, ok_now: bool, now: float) -> tuple[int, int]:
    """Runs of a fresh or row-count check in the last SLA_DAYS (this one included), and how many were fine: its %."""
    rows = db.q("select ok from quality_results where check_id=? and at >= ?", cid, now - SLA_DAYS * 86400) if cid else []
    return len(rows) + 1, sum(1 for r in rows if r["ok"]) + (1 if ok_now else 0)


def band(values: list[float]) -> tuple[float, float] | None:
    """The usual range of a number from its earlier values: median ± 4 robust deviations (at least ± 20%)."""
    if len(values) < LEARN_RUNS:
        return None
    m = statistics.median(values)
    mad = statistics.median(abs(v - m) for v in values) * 1.4826
    spread = max(4 * mad, 0.2 * abs(m), 1)
    return max(0.0, m - spread), m + spread


async def _snapshot(user, names: tuple) -> str | None:
    try:
        _, rows = await svc.run_sql(user, f"SELECT snapshot_id FROM {_q(*names[:2], names[2] + '$snapshots')} ORDER BY committed_at DESC LIMIT 1",
                                    catalog=names[0], limit=1)
        return str(rows[0][0]) if rows else None
    except ApiError:                                    # (a view: no snapshots; its failing rows are shown as they are now)
        return None


async def _slices(user, c: dict, ref: str, types: dict, catalog: str) -> list[dict]:
    q = qr.slices(c, ref, types)
    if not q:
        return []
    try:
        _, rows = await svc.run_sql(user, q, catalog=catalog, limit=5000)
    except ApiError as e:
        log.info("slices of check %s: %s", c.get("id"), e)
        return []
    out = [{"slice": r[0] if r[0] is not None else "(empty)", "in_scope": int(r[1] or 0), "passed": int(r[2] or 0),
            "pct": qr.pct(r[1], r[2])} for r in rows if r[1]]
    return sorted(out, key=lambda s: (-(s["in_scope"] - s["passed"]), s["pct"] or 0))[:20]


async def _sample(user, c: dict, ref: str, types: dict, catalog: str) -> dict | None:
    """Up to 100 failing rows of a check over other datasets, kept with the run (for the workspace's writers)."""
    q = qr.failures(c, ref, types, 100)
    if not q:
        return None
    try:
        cols, rows = await svc.run_sql(user, q, catalog=catalog, limit=100)
    except ApiError:
        return None
    return {"columns": cols, "rows": [[None if v is None else str(v) for v in r] for r in rows]} if rows else None


async def measure_one(user, pid: str, t: dict, c: dict, types: dict, prior: dict | None = None) -> dict:
    """One check, now: {ok, in_scope, passed, pct, value, text, slices, extra, sample}. Raises ApiError when it can't run."""
    names = (t["catalog"], t["schema_name"], t["table_name"])
    ref, cat, kind, p = _q(*names), t["catalog"], c["kind"], c["params"]
    now = time.time()
    if has_own_sql(c) and probe(c, ref, types):
        await _checked(user, pid, probe(c, ref, types))
    if kind in qr.ROW_KINDS:
        _, rows = await svc.run_sql(user, qr.scan([c], types, ref), catalog=cat, limit=1)
        out = outcome(c, rows[0][1], rows[0][2])
    elif kind == "fresh":
        if c["columns"]:
            _, rows = await svc.run_sql(user, f"SELECT {_newest(c, types)} FROM {ref}", catalog=cat, limit=1)
        else:
            try:
                _, rows = await svc.run_sql(user, f"SELECT to_unixtime(max(committed_at) FILTER (WHERE operation <> 'replace')) FROM {_q(*names[:2], names[2] + '$snapshots')}",
                                            catalog=cat, limit=1)
            except ApiError as e:
                raise ApiError(("it's a view: freshness needs a column. " if "$snapshots" in str(e) else "") + str(e)[:300]) from None
        v = rows[0][0]
        if v is None:
            ok, text = False, "there's nothing in it" if c["columns"] else "it never changed"
        else:
            h = (now - float(v)) / 3600
            ok, text = h <= p["hours"], f"{_hours(max(h, 0))} old"
        n, good = _sla(c.get("id"), ok, now)
        out = {"ok": ok, "in_scope": n, "passed": good, "pct": round(100 * good / n, 4), "value": None if v is None else float(v),
               "text": text + f"; on time in {good} of {n} runs (last {SLA_DAYS} days)" if n > 1 else text}
        if c["columns"] and v is not None:
            out["upto"] = _day(float(v), types[c["columns"][0]])
    elif kind == "volume":
        if p["what"] == "added":
            since = (prior or {}).get("at") or (now - 86400)
            try:
                _, rows = await svc.run_sql(user, f"SELECT coalesce(sum(cast(summary['added-records'] AS bigint)), 0) FROM {_q(*names[:2], names[2] + '$snapshots')} "
                                                  f"WHERE committed_at > from_unixtime({float(since)}) AND operation <> 'replace'", catalog=cat, limit=1)
            except ApiError as e:
                raise ApiError(("it's a view: rows added need a table. " if "$snapshots" in str(e) else "") + str(e)[:300]) from None
        else:
            _, rows = await svc.run_sql(user, f"SELECT count(*) FROM {ref}" + (f" WHERE ({p['where']})" if p.get("where") else ""), catalog=cat, limit=1)
        v = int(rows[0][0] or 0)
        lo, hi = p.get("min"), p.get("max")
        learned = ""
        if p.get("learned") and lo is None and hi is None:
            past = [r["value"] for r in db.q("select value from quality_results where check_id=? and value is not null order by id desc limit 30", c.get("id") or 0)]
            b = band(past)
            if b is None:
                learned = f"; learning what's usual ({len(past)} of {LEARN_RUNS} runs)"
            else:
                lo, hi = b
                learned = f"; usual {int(lo):,} to {int(hi):,}"
        ok = (lo is None or v >= lo) and (hi is None or v <= hi)
        n, good = _sla(c.get("id"), ok, now)
        what = "rows added since the last run" if p["what"] == "added" else "rows"
        out = {"ok": ok, "in_scope": n, "passed": good, "pct": round(100 * good / n, 4), "value": float(v),
               "text": f"{v:,} {what}{learned}", "extra": {"value": v, "low": lo, "high": hi}}
    elif kind == "drift":
        _, rows = await svc.run_sql(user, qr.measure(c, ref), catalog=cat, limit=int(p.get("max_values") or 200) + 2)
        prev = db.q("select extra from quality_results where check_id=? and extra is not null order by id desc limit 1", c.get("id") or 0)
        out = evaluate_drift(c, [(str(r[0]), int(r[1] or 0)) for r in rows], json.loads(prev[0]["extra"]) if prev else None)
    elif kind in ("reconcile", "aggregate") and p["other"].get("connection"):
        from . import qualitycompare
        got = await qualitycompare.measure(user, pid, c, ref, cat)
        unit = "keys" if kind == "reconcile" else ("groups" if c["columns"] else "totals")
        out = outcome(c, got["in_scope"], got["passed"], unit)
        out["extra"] = {k: got[k] for k in ("only_here", "only_there", "different")}
        out["text"] += _breakdown(out["extra"])
        if got["sample"]:
            out["sample"] = {"columns": got["columns"], "rows": got["sample"]}
    else:
        cols, rows = await svc.run_sql(user, qr.measure(c, ref), catalog=cat, limit=10_000 if kind == "ratio" else 1)
        if kind == "ratio":
            out = _ratio(c, cols, rows)
        elif kind == "sql" and rows[0][0] is None:            # failures only: a count, no %
            n = int(rows[0][1] or 0)
            out = {"ok": not n, "in_scope": None, "passed": None, "pct": None, "value": float(n), "text": f"{n:,} row{'s' if n != 1 else ''}" if n else "no rows"}
        elif kind == "sql":
            out = outcome(c, rows[0][0], max(0, int(rows[0][0] or 0) - int(rows[0][1] or 0)))
        elif kind in ("reconcile", "aggregate"):
            unit = "keys" if kind == "reconcile" else ("groups" if c["columns"] else "totals")
            out = outcome(c, rows[0][0], rows[0][1], unit)
            out["extra"] = {"only_here": int(rows[0][2] or 0), "only_there": int(rows[0][3] or 0), "different": int(rows[0][4] or 0)}
            out["text"] += _breakdown(out["extra"])
        else:
            unit = {"group_rule": "groups", "unique": "rows", "reference": "rows", "query_rule": "rows"}[kind]
            out = outcome(c, rows[0][0], rows[0][1], unit)
            if kind == "unique" and out["value"]:
                out["text"] = out["text"].replace(" rows fail (", " rows are there again (", 1)
    if kind in qr.TABLE_KINDS + ("reference", "query_rule") and p.get("slice"):
        out["slices"] = await _slices(user, c, ref, types, cat)
    if not out.get("ok") and kind in ("query_rule", "reconcile", "aggregate", "sql") and "sample" not in out:
        s = await _sample(user, c, ref, types, cat)
        if s:
            out["sample"] = s
    return out


def evaluate_drift(c: dict, counts: list[tuple[str, int]], prior: dict | None = None) -> dict:
    """Evaluate categorical/picklist drift (CORE-04): values not seen before (e.g. renamed CRM stages) and unexpected share drops.
    What's usual goes along with each result ("known": every value seen in a run that passed; "base": the shares of the last
    one), so an empty or failing run doesn't change it; accept_values() does. prior: the last result's.
    The text says how many, never which: everyone in the workspace reads it (the values: "sample", its writers)."""
    p = c["params"]
    name = c["columns"][0]
    mv = int(p.get("max_values") or 200)
    if len(counts) > mv:
        raise ApiError(f"{name} has more than {mv} distinct values: picklist drift is for categorical columns (raise max_values or filter with where).")
    prior = prior or {}
    known, base = prior.get("known"), prior.get("base") or {}
    accepted = {"accepted": prior["accepted"]} if prior.get("accepted") else {}        # (beside the list somebody wrote, which everyone reads)
    total = sum(n for _, n in counts)
    if total == 0:
        return {"ok": True, "in_scope": 0, "passed": 0, "pct": None, "value": 0.0, "text": "no non-null values", "extra": {"known": known, "base": base, **accepted}}
    cur = dict(counts)
    shares = {v: round(100.0 * n / total, 2) for v, n in counts}
    if known is None and not p.get("expected"):
        return {"ok": True, "in_scope": total, "passed": total, "pct": 100.0, "value": 0.0,
                "text": f"{len(cur)} distinct value{'s' if len(cur) != 1 else ''} recorded as baseline", "extra": {"known": sorted(cur), "base": shares}}
    unseen = sorted(set(cur) - set([*p["expected"], *(prior.get("accepted") or [])] if p.get("expected") else known))
    unseen_rows = sum(cur[v] for v in unseen)
    passed = total - unseen_rows
    pct_val = round(100.0 * passed / total, 4)
    most = float(p.get("max_drop_pct") or 50.0)
    dropped = [v for v, was in sorted(base.items()) if was >= 1.0 and (was - shares.get(v, 0.0)) / was * 100.0 > most]
    ok = not unseen and not dropped and pct_val >= qr.target(c)
    parts = []
    if unseen:
        parts.append(f"{len(unseen)} unseen value{'s' if len(unseen) != 1 else ''} in {unseen_rows:,} row{'s' if unseen_rows != 1 else ''}")
    if dropped:
        parts.append(f"{len(dropped)} value{'s' if len(dropped) != 1 else ''} with a much smaller share than before")
    text = "; ".join(parts) or f"{len(cur)} expected value{'s' if len(cur) != 1 else ''}, no drift ({total:,} rows)"
    out = {"ok": ok, "in_scope": total, "passed": passed, "pct": pct_val, "value": float(len(unseen) + len(dropped)), "text": text,
           "extra": {"known": sorted({*(known or []), *cur}), "base": shares, **accepted} if ok else {"known": known, "base": base, **accepted}}
    if not ok:
        out["sample"] = {"columns": [name, "What", "Rows", "% before", "% now"],
                         "rows": [[v, "not seen before", str(cur[v]), "", f"{shares[v]:g}"] for v in unseen[:50]] +
                                 [[v, "dropped", str(cur.get(v, 0)), f"{base[v]:g}", f"{shares.get(v, 0.0):g}"] for v in dropped[:50]]}
    return out


async def accept_values(user, pid: str, cid: int) -> dict:
    """The values and shares a picklist check found last are fine: from now on they're what's usual. Runs the check's table again."""
    c = check(cid)
    if not c or c["project_id"] != pid or c["kind"] != "drift":
        raise ApiError("That picklist check isn't there any more.")
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("You're a viewer in this workspace; ask an admin or contributor.")
    names = (c["catalog"], c["schema_name"], c["table_name"])
    _, rows = await svc.run_sql(await _reader(pid, user), qr.measure(c, _q(*names)), catalog=c["catalog"], limit=int(c["params"].get("max_values") or 200) + 2)
    counts = {str(r[0]): int(r[1] or 0) for r in rows}
    total = sum(counts.values())
    if not total:
        raise ApiError("The column has no values now.")
    listed = c["params"].get("expected")
    if listed and c.get("template_id"):
        raise ApiError("This check's list comes from a template: add the values there.")
    last = db.q("select id, extra from quality_results where check_id=? and extra is not null order by id desc limit 1", cid)
    if last:
        was = json.loads(last[0]["extra"])
        known = was.get("known") or []
        # (not into the list, which everyone reads: the column may be masked for them, and it was read as the workspace)
        more = {"accepted": sorted({*(was.get("accepted") or []), *counts} - set(listed))} if listed else {}
        db.x("update quality_results set extra=? where id=?", json.dumps({"known": sorted({*known, *counts}), "base": {v: round(100.0 * n / total, 2) for v, n in counts.items()}, **more}), last[0]["id"])
    from . import audit
    audit.record(user.username, user.sub, "studio", "Accepted a picklist check's values", pid=pid, target=".".join(names), detail={"check": cid, "values": len(counts)})
    return await run(pid, c["table_id"], user, who=user.username)


def _breakdown(x: dict) -> str:
    parts = [f"{x[k]:,} {w}" for k, w in (("only_here", "only here"), ("only_there", "only there"), ("different", "different")) if x.get(k)]
    return f" ({', '.join(parts)})" if parts else ""


def _ratio(c: dict, cols: list[str], rows) -> dict:
    low = [x.lower() for x in cols]
    if "total" not in low or not ({"passed", "failed"} & set(low)):
        raise ApiError("The query returns the columns total and passed (or failed); a column slice for the % per slice.")
    ti = low.index("total")
    total = sum(int(r[ti] or 0) for r in rows)
    if "passed" in low:
        good = sum(int(r[low.index("passed")] or 0) for r in rows)
    else:
        good = total - sum(int(r[low.index("failed")] or 0) for r in rows)
    out = outcome(c, total, good)
    if "slice" in low and len(rows) > 1:
        si = low.index("slice")
        out["slices"] = sorted(({"slice": str(r[si]), "in_scope": int(r[ti] or 0),
                                 "passed": int(r[low.index("passed")] or 0) if "passed" in low else int(r[ti] or 0) - int(r[low.index("failed")] or 0)}
                                for r in rows if r[ti]), key=lambda s: -(s["in_scope"] - s["passed"]))[:20]
        for s in out["slices"]:
            s["pct"] = qr.pct(s["in_scope"], s["passed"])
    return out


def _day(newest: float, typ: str) -> str:
    """The day a freshness column's newest value is on (_newest: a date counts till its end, a time without a zone as UTC)."""
    import datetime as dt
    from zoneinfo import ZoneInfo
    from . import schedules
    t = typ.lower()
    return dt.datetime.fromtimestamp(newest - (86400 if t.startswith("date") else 0), ZoneInfo(schedules.TZ) if "with time zone" in t else dt.timezone.utc).date().isoformat()


def _newest(c: dict, types: dict) -> str:
    n = c["columns"][0]
    x, t = qr.col(n), types[n]
    if t.lower().startswith("date"):
        return f"to_unixtime(with_timezone(cast(date_add('day', 1, max({x})) AS timestamp(3)), 'UTC'))"
    return f"to_unixtime(max({x}))" if "with time zone" in t.lower() else f"to_unixtime(with_timezone(cast(max({x}) AS timestamp(3)), 'UTC'))"


def _hours(h: float) -> str:
    return qr.age(h)


def without_values(text: str) -> str:
    """The engine's message about a check, without the value it stumbled over: everybody in the workspace reads it."""
    if m := re.search(r"(?i)cannot cast '", text):
        ends = [x.start() for x in re.finditer(r"(?i)' to ", text[m.end():])]
        text = text[:m.start()] + "Cannot cast a value" + (text[m.end() + ends[-1] + 1:] if ends else ".")
    return re.sub(r"(?is)\b(value cannot be cast to \w+|invalid format|cannot be parsed(?: as \w+)?|invalid (?:json|date|timestamp|time)[^:]{0,40}):.*", r"\1", text)


async def _measure(user, t: dict, checks: list[dict]) -> list[dict]:
    """Each check's result; {"ok": None, "text": why} when it couldn't be checked. The row checks share one pass."""
    names = (t["catalog"], t["schema_name"], t["table_name"])
    ref, cat = _q(*names), t["catalog"]
    types = {c["name"]: c["type"] for c in await svc.describe(user, *names)}
    out: dict[int, dict] = {}
    rows_checks = []
    for i, c in enumerate(checks):
        why = problem(c, types)
        if why:
            out[i] = {"ok": None, "text": why}
        elif c["kind"] in qr.ROW_KINDS and not has_own_sql(c):
            rows_checks.append(i)
    if rows_checks:                                     # one pass over the table for the plain row checks
        try:
            _, rows = await svc.run_sql(user, qr.scan([checks[i] for i in rows_checks], types, ref), catalog=cat, limit=1)
            for k, i in enumerate(rows_checks):
                out[i] = outcome(checks[i], rows[0][1 + 2 * k], rows[0][2 + 2 * k])
                if checks[i]["params"].get("slice"):
                    out[i]["slices"] = await _slices(user, checks[i], ref, types, cat)
        except ApiError as e:
            for i in rows_checks:
                out[i] = {"ok": None, "text": without_values(str(e))[:300]}
    last = {r["check_id"]: r for r in db.q("select check_id, max(at) as at from quality_results where table_id=? group by check_id", t["id"])}
    for i, c in enumerate(checks):
        if i in out:
            continue
        try:
            out[i] = await measure_one(user, t["project_id"], t, c, types, last.get(c.get("id")))
        except ApiError as e:
            out[i] = {"ok": None, "text": without_values(str(e))[:300]}
    return [out[i] for i in range(len(checks))]


async def preview(user, pid: str, catalog: str, schema: str, table: str, raw: dict, leaving=None) -> dict:
    """A check as it would come out now, without saving it: its %, what it found, the % per slice and up to 20 failing
    rows (read as the person: their row and column security hold). leaving: as failing_rows' (the rows leave the platform:
    refused, failing_rows has none and says why in "withheld")."""
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("You're a viewer in this workspace; ask an admin or contributor.")
    if lakefiles.project_of(catalog) != pid:
        raise ApiError("Not a lakehouse of this workspace.")
    c = clean(raw)
    types = await validate(user, pid, catalog, schema, table, [c])
    t = {"id": 0, "project_id": pid, "catalog": catalog, "schema_name": schema, "table_name": table}
    try:
        got = await measure_one(user, pid, t, c, types)
    except ApiError:
        if leaving and not await _may_leave({}, leaving, c["params"].get("sql") or f"SELECT * FROM {_q(catalog, schema, table)}", catalog):
            raise ApiError("The check couldn't run. The engine's message may hold private values, which the private data policy keeps on the "
                           "platform: try it in Studio.") from None
        raise
    rows = {"columns": [], "rows": []}
    q = qr.failures(c, _q(catalog, schema, table), types, 20)
    held: dict = {}
    if leaving and (got.get("sample") or (q and got.get("pct") is not None and got["pct"] < 100)) and not await _may_leave(
            held, leaving, q or f"SELECT {', '.join(_q(x) for x in (c['columns'] if c['kind'] == 'drift' else got['sample']['columns']))} FROM {_q(catalog, schema, table)}", catalog):
        rows["withheld"] = held["rows_withheld"]
    elif q and not got.get("sample") and got.get("pct") is not None and got["pct"] < 100:
        try:
            cols, rs = await svc.run_sql(user, q, catalog=catalog, limit=20)
            rows = {"columns": cols, "rows": [[None if v is None else str(v) for v in r] for r in rs]}
        except ApiError as e:
            rows["error"] = str(e)[:300]
    elif got.get("sample"):
        rows = {"columns": got["sample"]["columns"], "rows": got["sample"]["rows"][:20]}
    slices = got.get("slices", [])[:10]
    if slices and leaving and not await _may_leave(other := {}, leaving, qr.measure(c, _q(catalog, schema, table)) if c["kind"] == "ratio"
                                                     else f"SELECT {_q(c['params']['slice'])} FROM {_q(catalog, schema, table)}", catalog):
        slices, held["slices_withheld"] = [], other["rows_withheld"].replace("The failing rows are", "The values it's sliced by are")
    return {"check": describe(c), "kind": c["kind"], "dimension": c["dimension"], "target": qr.target(c), "ok": got["ok"], "pct": got.get("pct"),
            "in_scope": got.get("in_scope"), "passed": got.get("passed"), "found": got["text"], "slices": slices, **({"slices_withheld": held["slices_withheld"]} if held.get("slices_withheld") else {}),
            "failing_rows": rows, "definition": c, **({"warning": held["warning"]} if held.get("warning") else {})}


async def run(pid: str, tid: int, user=None, via: str = "manual", who: str = "") -> dict:
    """Check one table now: {"state", "checks", "failed", "score"}."""
    lock = _running.setdefault(tid, asyncio.Lock())
    if lock.locked() and via != "pipeline":
        raise ApiError("This table is being checked already.")
    async with lock:
        r = db.q("select * from quality_tables where id=? and project_id=?", tid, pid)
        if not r:
            raise ApiError("This table has no checks any more.")
        t, checks = r[0], _checks(tid)
        snap = None
        from . import insights
        was_source = svc.SOURCE.set(insights.checks_source(".".join((t["catalog"], t["schema_name"], t["table_name"]))))    # (query insights: one line per table)
        try:
            reader = await _reader(pid, user)
            found, error = await asyncio.wait_for(_measure(reader, t, checks), LIMIT), ""
            snap = await _snapshot(reader, (t["catalog"], t["schema_name"], t["table_name"]))
        except (ApiError, asyncio.TimeoutError) as e:
            error = str(e)[:500] or f"it took longer than {LIMIT // 60} minutes"
            found = [{"ok": None, "text": error}] * len(checks)
        finally:
            svc.SOURCE.reset(was_source)
        now, rid = time.time(), f"{int(time.time() * 1000)}-{tid}"
        with db.conn() as c:
            for x, f in zip(checks, found):
                if not c.execute("select 1 from quality_checks where id=?", (x["id"],)).fetchone():
                    continue                             # (removed meanwhile)
                c.execute("insert into quality_results (table_id, check_id, run, at, ok, value, text, via, who, in_scope, passed, pct, snapshot, slices, sample, extra, broken, upto) "
                          "values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                          (tid, x["id"], rid, now, 1 if f["ok"] else 0, f.get("value"), f["text"][:500], via, who, f.get("in_scope"), f.get("passed"),
                           f.get("pct"), snap if x["kind"] in qr.TABLE_KINDS + ("reference",) else None,
                           json.dumps(f["slices"]) if f.get("slices") else None, json.dumps(f["sample"]) if f.get("sample") else None,
                           json.dumps(f["extra"]) if f.get("extra") else None, 1 if f["ok"] is None else 0, f.get("upto")))
                c.execute("delete from quality_results where check_id=? and id not in (select id from quality_results where check_id=? order by id desc limit ?)",
                          (x["id"], x["id"], KEEP_EACH))
            failing = any(not f["ok"] and x["severity"] == "fail" for x, f in zip(checks, found))
            was = c.execute("select failing from quality_tables where id=?", (tid,)).fetchone()
            c.execute("update quality_tables set failing=?, checked=?, error=? where id=?", (1 if failing else 0, now, error, tid))
        results = [{"id": x["id"], "check": describe(x), "severity": x["severity"], "dimension": x["dimension"], "ok": bool(f["ok"]),
                    "pct": f.get("pct"), "target": qr.target(x), "found": f["text"]} for x, f in zip(checks, found)]
        from . import qualityincidents
        try:
            qualityincidents.after_run(pid, t, checks, found, now)
            if state(with_results(tid)) in ("ok", "new", ""):              # (nothing wrong any more: nobody has it)
                from . import alerts
                alerts.unclaim("quality", tid)
        except Exception as e:                           # noqa: BLE001 — a run's results stand whatever the incidents do
            log.warning("quality incidents of table %s: %s", tid, e)
        if was and failing != bool(was[0]):
            job = asyncio.create_task(_tell(t, failing, [x for x in results if not x["ok"] and x["severity"] == "fail"]))
            _tasks.add(job)
            job.add_done_callback(_tasks.discard)
        cs = with_results(tid, 1)
        return {"table": f"{t['catalog']}.{t['schema_name']}.{t['table_name']}", "failing": failing,
                "state": state(cs), "score": score(cs), "checks": results}


async def quarantine(user, pid: str, catalog: str, target: str) -> dict:
    """A pipeline's quality step in quarantine mode: the rows failing a "fail" check on each row (not empty, range, pattern,
    one of, rule) move from the table to <table>_quarantine (with the check and when), so what flows on passes; then the
    checks run again. Checks over groups, other tables or time can't single out rows: they fail the step as before.
    {"moved": {check text: rows}, "table": "<lh>.<schema>.<table>_quarantine"}"""
    schema, _, table = target.partition(".")
    t = find(pid, catalog, schema, table)
    if not t:
        raise ApiError(f"{catalog}.{target} has no checks.")
    types = {x["name"]: x["type"] for x in await svc.describe(user, catalog, schema, table)}
    ref, qref = _q(catalog, schema, table), _q(catalog, schema, f"{table}_quarantine")
    moved = {}
    for c in t["checks"]:
        if c["kind"] not in qr.ROW_KINDS or c["severity"] != "fail" or not c["last"] or c["last"]["ok"]:
            continue
        if qr.problem(c, types):
            continue
        scope, test = qr.scope_and_test(c, types)
        bad = f"({scope}) AND NOT coalesce(({test}), FALSE)"
        await svc.run_sql(user, f'CREATE TABLE IF NOT EXISTS {qref} AS SELECT *, CAST(NULL AS varchar) AS "quality_check", '
                                f'CAST(NULL AS timestamp(6) with time zone) AS "quarantined_at" FROM {ref} WITH NO DATA', catalog=catalog)
        _, got = await svc.run_sql(user, f'INSERT INTO {qref} SELECT *, {qr.lit(describe(c))}, current_timestamp FROM {ref} WHERE {bad}', catalog=catalog)
        n = int(got[0][0]) if got and got[0] else 0
        if n:
            await svc.run_sql(user, f"DELETE FROM {ref} WHERE {bad}", catalog=catalog)
        moved[describe(c)] = n
    return {"moved": moved, "table": f"{catalog}.{schema}.{table}_quarantine"}


class NoChecks(ApiError):
    """Nothing to check: no table of the lakehouse (or not the one named) has checks."""


async def run_lakehouse(pid: str, catalog: str, target: str = "", user=None, via: str = "pipeline", who: str = "") -> list[dict]:
    """The tables of a lakehouse that have checks (or the one named schema.table)."""
    ts = [t for t in list_for(pid, catalog) if not target or f"{t['schema_name']}.{t['table_name']}" == target]
    if not ts:
        raise NoChecks(f"{catalog}.{target} has no quality checks." if target else f"No table of {catalog} has quality checks.")
    return [await run(pid, t["id"], user, via, who) for t in ts]


# ── failing rows ──────────────────────────────────────────────────────────
async def _may_leave(out: dict, leaving, sql: str, catalog: str) -> bool:
    """leaving (async (sql, catalog) -> warning; raises to refuse): may these rows leave the platform? A refusal is said in
    out["rows_withheld"], a warning in out["warning"]."""
    try:
        if warned := await leaving(sql, catalog):
            out["warning"] = warned
    except ApiError as e:
        out["rows_withheld"] = f"{e} The failing rows are left out; what the check found is above."
        return False
    return True


async def failing_rows(user, pid: str, cid: int, result_id: int | None = None, limit: int = 200, leaving=None) -> dict:
    """The rows a check found failing: on its own table as they were at that run (time travel to the run's snapshot), read
    as the person, so their row and column security hold; checks over other datasets show the sample kept with the run
    to the workspace's writers, and the rows failing now (read as the person) to everyone. leaving: the rows leave the
    platform (MCP, REST): the private data policy (dlp.check_download_now, as (sql, catalog)) on what they're read by,
    before they are; refused, none come (rows_withheld)."""
    c = check(cid)
    if not c or c["project_id"] != pid:
        raise ApiError("That check isn't there any more.")
    writer = (await nbstore.access(user, pid))[1]
    res = db.q("select * from quality_results where check_id=? and id=?", cid, result_id) if result_id else \
        db.q("select * from quality_results where check_id=? order by id desc limit 1", cid)
    r = res[0] if res else None
    names = (c["catalog"], c["schema_name"], c["table_name"])
    types = {x["name"]: x["type"] for x in await svc.describe(user, *names)}
    ref = _q(*names)
    out = {"check": describe(c), "at": r["at"] if r else None, "found": r["text"] if r else "", "pct": r["pct"] if r else None,
           "columns": [], "rows": [], "as_of": "now", "query": ""}
    if writer and c["kind"] == "drift" and c["params"].get("expected"):        # (values accepted beside its list don't fail)
        x = db.q("select extra from quality_results where check_id=? and extra is not null order by id desc limit 1", c["id"])
        more = json.loads(x[0]["extra"]).get("accepted") if x else None
        c = {**c, "params": {**c["params"], "expected": [*c["params"]["expected"], *(more or [])]}}
    if r and r["sample"] and writer:
        s = json.loads(r["sample"])
        if leaving and not await _may_leave(out, leaving, qr.failures(c, ref, types, limit) or
                                          f"SELECT {', '.join(_q(x) for x in (c['columns'] if c['kind'] == 'drift' else s['columns']))} FROM {ref}", c["catalog"]):
            return out
        out.update(columns=s["columns"], rows=s["rows"][:limit], as_of="run")
        return out
    if c["kind"] in ("reconcile", "aggregate") and c["params"]["other"].get("connection"):
        out["note"] = "Rows that differ from a connection's database are kept with each run for the workspace's writers."
        return out
    if r and r["snapshot"] and c["kind"] in qr.TABLE_KINDS + ("reference",):
        ref_then = f"{ref} FOR VERSION AS OF {int(r['snapshot'])}"
        q = qr.failures(c, ref_then, types, limit)
        out["as_of"] = "run"
    else:
        q = qr.failures(c, ref, types, limit)
    if not q:
        out["note"] = "The values it found are kept with the run for the workspace's writers." if c["kind"] == "drift" else \
            "This kind of check has no rows to show: its history is what it found."
        return out
    if has_own_sql(c):
        await _checked(user, pid, qr.failures(c, ref, types, limit))     # (as it reads now; time travel doesn't change what it reads)
    if leaving and not await _may_leave(out, leaving, qr.failures(c, ref, types, limit), c["catalog"]):   # (what it reads: as now)
        return out
    try:
        cols, rows = await svc.run_sql(user, q, catalog=c["catalog"], limit=limit)
    except ApiError as e:
        if out["as_of"] == "run":                       # (the snapshot was expired by maintenance: show them as they are now)
            cols, rows = await svc.run_sql(user, qr.failures(c, ref, types, limit), catalog=c["catalog"], limit=limit)
            out["as_of"], out["note"] = "now", "That run's snapshot is gone (table maintenance); these are the rows failing now."
        else:
            raise ApiError(str(e)[:300]) from None
    out.update(columns=cols, rows=[[None if v is None else str(v) for v in x] for x in rows], query=qr.failures(c, ref, types, 1000))
    return out


_LONG = re.compile(r"(?<!\d)-?\d+\.\d{5,}")


def failing_first(c: dict, found: dict, checks: list[dict]) -> dict:
    """Failing rows for reading: the table's key first (what a check says is unique, else a first column that is an id), then the
    check's own columns ("own": where they stand now), then what those are worked out from, then the rest. Other kinds of check
    show rows of their own making: as they came. Decimals go without the zeros at their end."""
    cols, kind, p = found.get("columns") or [], c["kind"], c["params"]
    if not found.get("rows"):
        return found
    names, own, key, near = [str(x).lower() for x in cols], [], [], []
    if kind in qr.ROW_KINDS + ("reference",):
        from . import columnlineage
        said = c["columns"] or [x.split(".")[-1] for x in sorted(columnlineage._expr_columns(p.get("expression") or p.get("condition") or ""))]
        own = [i for i, n in enumerate(names) if n in {x.lower() for x in said}]
        unique = min((x["columns"] for x in checks if x["kind"] == "unique" and x["columns"] and not x["params"].get("where")), key=len, default=[])
        key = [names.index(x.lower()) for x in unique if x.lower() in names] or [i for i, n in enumerate(names[:1]) if re.search(r"(^|_)(id|key)$", n)]
        near = [names.index(n) for i in own for n in columnlineage.beside(c["catalog"], c["schema_name"], c["table_name"], names[i]) if n in names]
    order = list(dict.fromkeys([*(i for i in key if i not in own), *own, *near, *range(len(cols))]))
    short = lambda v: v[:v.index(".") + 5] + v[v.index(".") + 5:].rstrip("0") if isinstance(v, str) and _LONG.fullmatch(v) else v
    return {**found, "columns": [cols[i] for i in order], "rows": [[short(r[i]) for i in order] for r in found["rows"]], "own": [order.index(i) for i in own]}


async def _tell(t: dict, failing: bool, bad: list[dict]):
    from . import notify
    name = f"{t['catalog']}.{t['schema_name']}.{t['table_name']}"
    link = f"{config.PUBLIC_URL}/w/{t['project_id']}/lh/{t['catalog']}?schema={t['schema_name']}&table={t['table_name']}#quality"
    title = f"{name}: data quality {'checks fail' if failing else 'is fine again'}"
    lines = [f"{x['check']}: {x['found']}" for x in bad[:20]] or ["All serious checks pass."]
    if t["emails"]:
        try:
            await mailer.send(t["project_id"], mailer.addresses(t["emails"]), title, title + "\n\n" + "\n".join(lines) + f"\n\n{link}\n", f"quality-{t['id']}-{int(time.time())}")
        except Exception as e:                           # noqa: BLE001 — the webhook still goes out
            log.warning("quality email for %s: %s", name, e)
    if t["webhook"]:
        try:
            msg = {"title": title, "text": "\n".join(lines), "link": link, "ok": not failing}
            await notify._post(t["webhook"], msg, {"table": name, "failing": failing, "checks": bad, "url": link})
        except Exception as e:                           # noqa: BLE001
            log.warning("quality webhook for %s: %s", name, notify.error_text(e, t["webhook"]))


# ── the schedule ──────────────────────────────────────────────────────────
def _field(f: str, v: int, lo: int, hi: int) -> bool:
    for part in f.split(","):
        base, _, step = part.partition("/")
        a, _, b = base.partition("-")
        first, last = (lo, hi) if base == "*" else (int(a), int(b or (hi if step else a)))
        if first <= v <= last and (v - first) % int(step or 1) == 0:
            return True
    return False


def due(cron: str, t: dt.datetime) -> bool:
    """Does a (valid) cron fall in this minute?"""
    mi, h, dom, mon, dow = cron.split()
    wd = (t.weekday() + 1) % 7
    day, week = _field(dom, t.day, 1, 31), _field(dow, wd, 0, 7) or (wd == 0 and _field(dow, 7, 0, 7))
    either = (day or week) if dom != "*" and dow != "*" else (day and week)
    return _field(mi, t.minute, 0, 59) and _field(h, t.hour, 0, 23) and _field(mon, t.month, 1, 12) and either


async def tick(since: float, now: float):
    """Check the tables whose schedule fell in the minutes after `since`, up to `now` (at most the last hour)."""
    minutes = range(max(int(since // 60) + 1, int(now // 60) - 59), int(now // 60) + 1)
    when = [dt.datetime.fromtimestamp(m * 60, ZoneInfo(schedules.TZ)) for m in minutes]
    from . import recycle
    gone = recycle.workspaces()
    for t in db.q("select id, project_id, schedule from quality_tables where schedule <> ''"):
        try:
            if t["project_id"] not in gone and any(due(t["schedule"], w) for w in when):
                await run(t["project_id"], t["id"], via="schedule")
        except Exception as e:                           # noqa: BLE001 — the other tables still get theirs
            log.warning("quality checks of table %s: %s", t["id"], e)


async def loop():
    last = time.time()
    while True:
        await asyncio.sleep(20)
        now = time.time()
        if int(now // 60) == int(last // 60):
            continue
        since, last = last, now
        try:
            await tick(since, now)
        except Exception as e:                           # noqa: BLE001
            log.warning("quality schedule: %s", e)

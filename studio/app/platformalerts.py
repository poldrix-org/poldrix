"""Platform alerts by email (Status): what the Status page calls a problem (status.live: disk, memory, load, the last backup,
services unhealthy, restarting, stopped or missing), mailed to the platform admins when it lasts.

- A problem counts once it has lasted: 5 minutes when it's bad, 15 when it's a warning (a deploy or a restart passes
  without mail). Then one email; while it lasts, a reminder every 6 hours (bad) or a day (warning); a warning that turns
  bad and stays so is mailed again at once; when it's gone (three checks in a row), one email saying so, sent until it
  has gone out.
- Everything a check finds goes in one email, at most one every 10 minutes (test emails don't count).
- When the status collector doesn't answer, nothing is called resolved: what it can't see isn't known to be fine.
- Streaming jobs that gave up (streamjobs.gave_up) are a warning until someone starts or stops the job again.
- Not alerts: people's notebook servers, pipeline runs, test fixtures (their state is theirs, shown on Monitor), and
  anything during the first minutes after Studio started.
"""
import asyncio
import logging
import re
import time

from . import db

log = logging.getLogger("studio.platformalerts")
SCHEMA = """
create table if not exists platform_alerts (key text primary key, level text, text text, first_seen real, last_seen real,
  notified_at real, gone_checks integer default 0, resolved_at real);
create table if not exists platform_alert_mail (id integer primary key autoincrement, at real, to_n integer, subject text, body text);
create table if not exists platform_admins (sub text primary key, email text, name text, seen real);
"""
EVERY, LASTS = 60, {"bad": 300, "warn": 900}
REMIND = {"bad": 6 * 3600, "warn": 86400}
GONE_CHECKS, MIN_GAP, QUIET_AFTER_START, TEST_GAP = 3, 600, 300, 60
ADMIN_DAYS = 30
SYNC_PROBLEMS: dict[str, str] = {}                         # (a sync with an outside system that keeps failing: directory/engine.py)
NO_MAIL = (".invalid", ".test", ".example", ".localhost", "@example.com", "@example.org", "@example.net")


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        have = {r[1] for r in c.execute("pragma table_info(platform_alerts)")}
        for col, typ in (("notified_level", "text"), ("bad_since", "real"), ("resolved_mailed", "integer default 0")):
            if col not in have:
                c.execute(f"alter table platform_alerts add column {col} {typ}")
        have = {r[1] for r in c.execute("pragma table_info(platform_alert_mail)")}
        for col, typ in (("kind", "text default 'alert'"), ("failed", "integer default 0")):
            if col not in have:
                c.execute(f"alter table platform_alert_mail add column {col} {typ}")
    prune()


def prune():
    db.x("delete from platform_alerts where resolved_at < ? and (resolved_mailed=1 or notified_at is null)", time.time() - 30 * 86400)
    db.x("delete from platform_alert_mail where at < ?", time.time() - 90 * 86400)
    db.x("delete from platform_admins where seen < ?", time.time() - ADMIN_DAYS * 86400)


def key_of(text: str) -> str:
    """The same problem keeps its key while its numbers change ("Disk / is 86% full" and "… 91% full")."""
    if m := re.match(r"Disk (.+?) is", text):
        return "disk:" + ",".join(sorted(p.strip() for p in m[1].split(",")))
    for k in ("Memory", "Load"):
        if text.startswith(k):
            return k.lower()
    if "backup" in text.lower():
        return "backup"
    if ": " in text:
        group, rest = text.split(": ", 1)
        return f"svc:{group}:{rest.split(' ', 1)[0]}"
    return "other:" + re.sub(r"\d+", "#", text)[:120]


SKIP_GROUPS = {"notebooks", "tests"}                       # (people's servers, test fixtures: theirs, not the platform's)


OLD_BACKUP = 86400                                         # (no backup at all: bad once that has lasted a day)


def found(live: dict, every: bool = False) -> list[tuple[str, str, str]]:
    """[(key, level, text)] of what's wrong in a status.live() answer, and what Studio's own watchers know. every: also what isn't
    alerted about (people's notebook servers, runs, access rules being written), for the Status page's own list."""
    from . import realtime, status, streamjobs
    out = []
    for lvl, t in status.host_problems(live["host"] or {}) if live["host"] is not None else []:
        k = key_of(t)
        if k == "backup" and lvl == "warn":
            r = db.q("select first_seen from platform_alerts where key='backup' and resolved_at is null")
            lvl = "bad" if r and time.time() - r[0]["first_seen"] > OLD_BACKUP else lvl
        out.append((k, lvl, t))
    for g in live["groups"]:
        if g["key"] in SKIP_GROUPS and not every:
            continue
        for r in g["rows"]:
            if r["level"] not in ("bad", "warn") or ((r.get("labels") or {}).get("poldrix.role") == "pipeline-run" and not every):
                continue                                   # (a run's container is the run's business: Monitor)
            out.append((f"svc:{g['key']}:{r['label']}", r["level"], f"{g['title']}: {r['label']} {r['note']}"))
    out += [("rules", lvl, t) for lvl, t in live.get("problems") or [] if every and t.startswith("Access rules:")]
    # (eventhouse sinks that stopped writing: realtime.maintain_sinks; keys a new broker doesn't know)
    out += [(f"sink:{k}", "bad", t) for k, t in sorted(realtime.STALLED.items())]
    out += [(f"kafkakey:{k}", "warn", t) for k, t in sorted(realtime.LOST_KEYS.items())]
    out += [(f"sync:{k}", "bad", t) for k, t in sorted(SYNC_PROBLEMS.items())]
    out += streamjobs.gave_up()                            # (streaming jobs that gave up: always on, so the platform's to know)
    return out


async def current() -> tuple[list[tuple[str, str, str]], bool]:
    """([(key, level, text)] of what's wrong now, whether the picture is whole). The collector being away is a problem,
    and then the rest isn't known."""
    from . import status
    try:
        live = await asyncio.wait_for(status.live(), 30)
    except Exception as e:                                 # noqa: BLE001
        return [("collector", "bad", f"The status collector (sysmon) doesn't answer: {type(e).__name__}")], False
    if live["errors"]:
        return [("collector", "bad", f"The status collector (sysmon) doesn't answer: {live['errors'][0][:200]}")], False
    return found(live), True


def step(now_problems: list[tuple[str, str, str]], now: float, whole: bool = True) -> tuple[list[dict], list[dict]]:
    """Update what's known; returns (to mail as new or worse, reminders). Resolutions are kept until mailed (pending())."""
    seen = {}
    for k, lvl, text in now_problems:                      # (several rows can share a key: the worst counts)
        if k not in seen or lvl == "bad":
            seen[k] = (lvl, text)
    have = {r["key"]: r for r in db.q("select * from platform_alerts where resolved_at is null")}
    new, remind = [], []
    for k, (lvl, text) in seen.items():
        r = have.get(k)
        if not r:
            db.x("insert or replace into platform_alerts (key, level, text, first_seen, last_seen, gone_checks, resolved_at, notified_at, "
                 "notified_level, bad_since, resolved_mailed) values (?,?,?,?,?,0,null,null,null,?,0)", k, lvl, text, now, now, now if lvl == "bad" else None)
            continue
        bad_since = (r["bad_since"] or now) if lvl == "bad" else None
        db.x("update platform_alerts set level=?, text=?, last_seen=?, gone_checks=0, bad_since=? where key=?", lvl, text, now, bad_since, k)
        r = {**r, "level": lvl, "text": text, "bad_since": bad_since}
        if not r["notified_at"]:
            if now - r["first_seen"] >= LASTS[lvl]:
                new.append(r)
        elif lvl == "bad" and r["notified_level"] == "warn" and now - bad_since >= LASTS["bad"]:
            new.append({**r, "worse": True})               # (a warning that turned bad, and stays so)
        elif now - r["notified_at"] >= REMIND[lvl]:
            remind.append(r)
    if whole:                                              # (the collector away: nothing is known to be fine)
        for k, r in have.items():
            if k in seen:
                continue
            gone = (r["gone_checks"] or 0) + 1
            if gone < GONE_CHECKS:
                db.x("update platform_alerts set gone_checks=? where key=?", gone, k)
            else:                                          # (mailed as resolved only if it was mailed as a problem)
                db.x("update platform_alerts set resolved_at=?, gone_checks=?, resolved_mailed=? where key=?", now, gone, 0 if r["notified_at"] else 1, k)
    return new, remind


def pending() -> list[dict]:
    """Resolved problems that were mailed, whose resolution hasn't gone out yet."""
    return db.q("select * from platform_alerts where resolved_at is not null and notified_at is not null and coalesce(resolved_mailed, 0)=0")


def message(new: list[dict], remind: list[dict], resolved: list[dict], now: float) -> tuple[str, str]:
    from . import config

    def ago(t):
        m = int((now - t) // 60)
        return f"{m} min" if m < 120 else f"{m // 60} h"
    bad = sum(r["level"] == "bad" for r in new + remind)
    if new or remind:
        subject = f"Poldrix: {len(new) + len(remind)} problem{'s' if len(new) + len(remind) != 1 else ''}" + (" (bad)" if bad else "")
    else:
        subject = f"Poldrix: resolved ({len(resolved)})"
    lines = []
    if new:
        lines += ["New:"] + [f"  [{r['level']}] {r['text']} ({'worse now; ' if r.get('worse') else ''}for {ago(r['first_seen'])})" for r in new] + [""]
    if remind:
        lines += ["Still going on:"] + [f"  [{r['level']}] {r['text']} (since {ago(r['first_seen'])} ago)" for r in remind] + [""]
    if resolved:
        lines += ["Resolved:"] + [f"  {r['text']} (lasted {ago(r['first_seen'])}, until {ago(r['resolved_at'])} ago)" for r in resolved] + [""]
    lines += [f"The Status page: https://{config.DOMAIN}/admin/status",
              "You get this as a platform admin of Poldrix. Problems are mailed once they've lasted 5 minutes (15 for warnings)."]
    return subject, "\n".join(lines)


# ── who gets them ───────────────────────────────────────────────────────────────────────────────────────────────────
def saw(sub: str, email: str, name: str, groups: set[str]):
    """A platform admin's address is kept (Studio's Keycloak account may not read the admins' group, on purpose);
    someone who isn't one any more is dropped."""
    if "poldrix-admins" in groups and email:
        db.x("insert into platform_admins (sub, email, name, seen) values (?,?,?,?) on conflict(sub) do update set "
             "email=excluded.email, name=excluded.name, seen=excluded.seen", sub, email.strip().lower(), name, time.time())
    else:
        db.x("delete from platform_admins where sub=?", sub)


_seen_at: dict[str, float] = {}


def seen(user):
    """Someone using Studio, its API or MCP: their admin status and address kept current (at most once an hour each)."""
    now = time.time()
    if now - _seen_at.get(user.sub, 0) < 3600:
        return
    if len(_seen_at) > 10_000:
        _seen_at.clear()
    _seen_at[user.sub] = now
    try:
        c = user.claims
        saw(user.sub, c.get("email") or "", user.name or user.username, set(c.get("groups") or []))
    except Exception:                                      # noqa: BLE001 — never in the way of a request
        log.debug("platform alerts: who's an admin", exc_info=True)


def admin_rows() -> list[dict]:
    return db.q("select email, name, seen from platform_admins where seen > ? order by name", time.time() - ADMIN_DAYS * 86400)


async def admins() -> list[str]:
    """The platform admins' addresses: who used Studio as one in the last 30 days (without test addresses)."""
    return sorted({r["email"] for r in admin_rows() if r["email"] and not r["email"].endswith(NO_MAIL)})


async def mail(subject: str, text: str, kind: str = "alert") -> int:
    """To every admin, one message each; returns how many went out. Every attempt is recorded (it starts the 10-minute
    gap), failures too, so a refused address never makes the others get it again and again."""
    from . import mailer
    if not mailer.enabled():
        return 0
    to = await admins()
    if not to:
        return 0
    ok = failed = 0
    async with mailer.session() as h:
        for a in to:
            try:
                await mailer._deliver(h, a, subject, text)
                ok += 1
            except Exception as e:                         # noqa: BLE001
                failed += 1
                log.warning("platform alert to one admin didn't go out: %s", str(e)[:200])
    db.x("insert into platform_alert_mail (at, to_n, subject, body, kind, failed) values (?,?,?,?,?,?)",
         time.time(), ok, subject, text[:20_000], kind, failed)
    return ok


def last_mail(kind: str = "alert") -> float:
    return db.q("select coalesce(max(at), 0) as at from platform_alert_mail where coalesce(kind, 'alert')=?", kind)[0]["at"]


async def check_once(now: float | None = None) -> dict:
    now = now or time.time()
    problems, whole = await current()
    new, remind = step(problems, now, whole)
    resolved = pending()
    out = {"new": len(new), "remind": len(remind), "resolved": len(resolved), "mailed": 0}
    if not (new or remind or resolved) or now - last_mail() < MIN_GAP:
        return out
    subject, text = message(new, remind, resolved, now)
    n = await mail(subject, text)
    if n:
        for r in new + remind:
            db.x("update platform_alerts set notified_at=?, notified_level=? where key=?", now, r["level"], r["key"])
        for r in resolved:
            db.x("update platform_alerts set resolved_mailed=1 where key=?", r["key"])
        from . import audit
        audit.record("platform", "", "studio", "Emailed a platform alert", detail={"subject": subject, "to": n})
    out["mailed"] = n
    return out


async def test(by: str) -> int:
    """A test email to the admins: at most one a minute; it doesn't hold back real alerts."""
    from .services import ApiError
    if time.time() - last_mail("test") < TEST_GAP:
        raise ApiError("A test went out less than a minute ago.")
    return await mail("Poldrix: a test alert", f"{by} sent this test from the Status page.\n\n"
                      "Real alerts look like it: what's wrong, for how long, and a link to the Status page.", kind="test")


async def loop():
    await asyncio.sleep(QUIET_AFTER_START)                # (a deploy just happened: its restarts aren't news)
    pruned = time.time()
    while True:
        try:
            await check_once()
        except Exception:                                  # noqa: BLE001 — never stop watching
            log.exception("platform alerts: a check failed")
        if time.time() - pruned > 86400:
            pruned = time.time()
            try:
                prune()
            except Exception:                              # noqa: BLE001
                log.exception("platform alerts: pruning failed")
        await asyncio.sleep(EVERY)


def recent(n: int = 20) -> dict:
    """For the Status page: what's open, what was resolved lately, the last emails, the admins."""
    return {"open": db.q("select * from platform_alerts where resolved_at is null order by first_seen"),
            "resolved": db.q("select * from platform_alerts where resolved_at is not null order by resolved_at desc limit ?", n),
            "mails": db.q("select at, to_n, subject, kind, failed from platform_alert_mail order by at desc limit 5"),
            "admins": admin_rows()}

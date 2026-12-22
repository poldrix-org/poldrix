"""Pipeline run notifications (Fabric: pipeline failure alerts / Outlook & Teams activities).

A pipeline's settings may name a webhook and when to call it ("failure", or "always": failures
and successes). Every run's end comes here (runs.finish: whatever ended it, the run itself, a
cancel or the reaper, so crashed runs too); the run is looked up in Studio's run table, sent
once per run, and formatted for the receiver its host name says it is (flavour()): ntfy
(plain text, title, priority, a click-through link), Slack, Discord, Microsoft Teams, or a JSON
body for anything else. Only public addresses are called, and private ones a platform admin
allowed (Configuration → Gateway), or any private one with POLDRIX_NOTIFY_ALLOW_PRIVATE set; never the platform's own
services (its Docker networks, loopback: docker-guard is one of them), whatever is set.
"""
import asyncio
import logging
import os
import time

import httpx

from . import config, db, netguard

log = logging.getLogger("studio.notify")
ALLOW_PRIVATE = os.environ.get("POLDRIX_NOTIFY_ALLOW_PRIVATE", "").lower() in ("1", "true", "yes")
WEBHOOK_DEADLINE = 30                                     # seconds for a whole webhook call


async def _run(run_id: str) -> dict | None:
    """{status, startTime, endTime, tags} of a run, or None."""
    from . import runs
    r = runs.get(run_id)
    return runs.summary(r) if r else None


def message(name: str, status: str, run: dict, errors: list[str], link: str) -> dict:
    ok = status == "SUCCESS"
    from .runs import seconds
    secs = seconds(run)
    took = f"{int(secs // 60)} min {int(secs % 60)} s" if secs >= 60 else f"{int(secs)} s"
    title = f"{name}: {'succeeded' if ok else 'failed'}"
    lines = [f"Pipeline {name} {'succeeded' if ok else 'failed'} after {took} "
             f"({run['tags'].get('poldrix/trigger', 'run')}{', by ' + run['tags']['poldrix/by'] if run['tags'].get('poldrix/by') not in (None, 'schedule') else ''})."]
    lines += [e[:400] for e in errors[:3]]
    return {"title": title, "text": "\n".join(lines), "link": link, "ok": ok}


def flavour(url: str) -> str:
    """The receiver a webhook is, by its host name (and Discord's path), never by words elsewhere in the URL: "ntfy" (a
    host name with a part starting "ntfy": ntfy.sh, ntfy.example.com), "slack", "discord", "teams" (Teams' and Power
    Automate's webhooks), or "json" for anything else."""
    from urllib.parse import urlparse
    try:
        u = urlparse(url)
        host, path = (u.hostname or "").lower().rstrip("."), u.path
    except ValueError:
        return "json"
    def at(*domains):
        return any(host == d or host.endswith("." + d) for d in domains)
    if any(part.startswith("ntfy") for part in host.split(".")):
        return "ntfy"
    if host == "hooks.slack.com":
        return "slack"
    if at("discord.com", "discordapp.com") and path.startswith("/api/webhooks/"):
        return "discord"
    if at("webhook.office.com", "logic.azure.com"):
        return "teams"
    return "json"


def _header(text: str) -> str:
    """A header value as ntfy reads it: plain ASCII as it is, anything else RFC 2047-encoded (HTTP headers are ASCII)."""
    import base64
    if text.isascii():
        return text
    return "=?UTF-8?B?" + base64.b64encode(text.encode()).decode() + "?="


async def _post(url: str, msg: dict, payload: dict):
    kind = flavour(url)
    if kind == "ntfy":
        kw = {"content": msg["text"].encode(), "headers": {"Title": _header(msg["title"]), "Click": _header(msg["link"]),
                                                          "Priority": "default" if msg["ok"] else "high",
                                                          "Tags": "white_check_mark" if msg["ok"] else "x"}}
    elif kind == "slack":
        kw = {"json": {"text": f"*{msg['title']}*\n{msg['text']}\n<{msg['link']}|Open the run>"}}
    elif kind == "discord":
        kw = {"json": {"content": f"**{msg['title']}**\n{msg['text']}\n{msg['link']}"}}
    elif kind == "teams":
        kw = {"json": {"text": f"**{msg['title']}**\n\n{msg['text']}\n\n[Open the run]({msg['link']})"}}
    else:
        kw = {"json": payload}
    target, headers, ext = await netguard.resolve(url, "not_ours" if ALLOW_PRIVATE else "gateway")
    kw["headers"] = {**kw.get("headers", {}), **headers, "Accept-Encoding": "identity"}

    async def send():
        # trust_env off: no proxy from the environment between Studio and the checked address. The answer is streamed and only
        # its first few KB read, as they came (nothing unpacked): a receiver answering without end, or a compression bomb,
        # can't fill Studio's memory; WEBHOOK_DEADLINE bounds the whole call, however slowly it trickles.
        async with httpx.AsyncClient(timeout=20, follow_redirects=False, trust_env=False) as h:
            async with h.stream("POST", target, extensions=ext, **kw) as r:
                got = 0
                async for chunk in r.aiter_raw():
                    got += len(chunk)
                    if got >= 4096:
                        break
                return r.status_code
    return await asyncio.wait_for(send(), WEBHOOK_DEADLINE)


def shown(url: str) -> str:
    """A webhook as logs show it: scheme, host and port only. Its path and query often are its credential (Slack, Discord,
    Teams, ntfy topics)."""
    from urllib.parse import urlparse
    try:
        u = urlparse(url)
        return f"{u.scheme}://{u.hostname or '?'}" + (f":{u.port}" if u.port else "")
    except ValueError:
        return "(a webhook)"


def error_text(e: Exception, url: str) -> str:
    """An error from calling a webhook, for logs and answers: without the URL's path or query."""
    from urllib.parse import urlparse
    t = str(e) or type(e).__name__
    try:
        u = urlparse(url or "")
        for part in sorted({url, u.path, u.query, u.path.lstrip("/")} - {"", "/"}, key=len, reverse=True):
            t = t.replace(part, "…")
    except ValueError:
        pass
    return t[:300]


async def run_finished(run_id: str):
    """A pipeline run ended (runs.finish): the workspace's events, monitoring, the Observatory; then triggers and the
    pipeline's notification, if it has one."""
    from . import monitor, pipelines as pl
    run = await _run(run_id)
    if run and run["status"] in ("SUCCESS", "FAILURE", "CANCELED"):    # (the workspace's eventstream: every end, once: wsevents.py)
        from . import wsevents
        wpid, wpl = run["tags"].get("poldrix/workspace"), run["tags"].get("poldrix/pipeline")
        wrows = db.q("select id, name from pipelines where id=? and project_id=?", int(wpl or 0), wpid or "") if wpid else []
        if wrows:
            wsevents.run_finished(wpid, wrows[0], run_id, run, f"{config.PUBLIC_URL}/w/{wpid}/pipelines/{wrows[0]['id']}/runs/{run_id}")
            from . import monitoring, observatory, runs         # (and its monitoring tables, when it has them; the Observatory)
            monitoring.run_finished(wpid, wrows[0], run_id, run)
            observatory.run_ended(wpid, wrows[0], run_id, run["status"], runs.seconds(run))
    if not run or run["status"] not in ("SUCCESS", "FAILURE"):
        return
    from . import approvals
    if approvals.waiting_runs([run_id]):                 # (it ended to wait for an answer: nothing failed; the answer continues it)
        return
    from . import mailer, triggers
    try:
        await triggers.run_finished(run_id, run)
    except Exception as e:                    # noqa: BLE001 — the notification still goes out
        log.warning("triggers after run %s: %s", run_id, e)
    if db.q("select 1 from run_notified where run_id=?", run_id):
        return
    pid, pipeline_id = run["tags"].get("poldrix/workspace"), run["tags"].get("poldrix/pipeline")
    rows = db.q("select * from pipelines where id=? and project_id=?", int(pipeline_id or 0), pid or "")
    if not rows:
        return
    p = rows[0]
    notify = pl._settings(p.get("settings"))["notify"]
    if not (notify.get("url") or notify.get("emails")) or (run["status"] == "SUCCESS" and notify.get("on") != "always"):
        return
    db.x("insert or ignore into run_notified (run_id, status, at) values (?,?,?)", run_id, run["status"], time.time())
    errors = []
    if run["status"] == "FAILURE":
        try:
            errors = await monitor.run_error(run_id)
        except Exception:
            errors = []
    link = f"{config.PUBLIC_URL}/w/{pid}/pipelines/{p['id']}/runs/{run_id}"
    msg = message(p["name"], run["status"], run, errors, link)
    payload = {"pipeline": p["name"], "pipeline_id": p["id"], "workspace": pid, "run_id": run_id,
               "status": run["status"].lower(), "trigger": run["tags"].get("poldrix/trigger"),
               "started": run.get("startTime"), "ended": run.get("endTime"), "errors": errors[:3],
               "url": link, "message": msg["text"]}
    quiet = notify.get("emails") and run["status"] == "FAILURE" and _failing_still(p["id"], run_id)
    if quiet:                                 # (kept as not emailed: the next day's failure is emailed again)
        db.x("update run_notified set status='FAILURE_QUIET' where run_id=?", run_id)
    if notify.get("emails") and not quiet:
        try:
            await mailer.send(pid, notify["emails"], msg["title"], f"{msg['text']}\n\n{link}\n")
        except Exception as e:                # noqa: BLE001
            log.warning("notification email for run %s failed: %s", run_id, e)
    if not notify.get("url"):
        return
    try:
        code = await _post(notify["url"], msg, payload)
        log.info("notified %s for run %s: %s", shown(notify["url"]), run_id, code)
    except Exception as e:                    # noqa: BLE001 — a dead webhook must not break anything
        log.warning("notification for run %s to %s failed: %s", run_id, shown(notify["url"]), error_text(e, notify["url"]))


QUIET_FAILURES = 24 * 3600      # a pipeline failing run after run (a schedule every minute) emails once a day, not every run


def _failing_still(pipeline_id: int, run_id: str) -> bool:
    """Did the run before this one fail too, and was a failure of the pipeline emailed within QUIET_FAILURES? (Then this
    one isn't emailed: the run list shows it. Its webhook still gets every run.)"""
    now = time.time()
    before = db.q("select id, status from runs where pipeline_id=? and id<>? and status in ('SUCCESS','FAILURE') "
                  "and ended is not null order by ended desc limit 1", int(pipeline_id), run_id)
    if not before or before[0]["status"] != "FAILURE":
        return False
    return bool(db.q("select 1 from run_notified n join runs r on r.id=n.run_id where r.pipeline_id=? and n.status='FAILURE' "
                     "and n.run_id<>? and n.at>?", int(pipeline_id), run_id, now - QUIET_FAILURES))


async def test(url: str, name: str, pid: str, pipeline_id: int) -> str:
    """The editor's "Send a test": a sample failure message to the webhook."""
    msg = {"title": f"{name}: test notification", "text": f"This is how a failed run of {name} will be reported.",
           "link": f"{config.PUBLIC_URL}/w/{pid}/pipelines/{pipeline_id}", "ok": False}
    code = await _post(url, msg, {"pipeline": name, "status": "test", "message": msg["text"], "url": msg["link"]})
    return f"The webhook answered {code}."

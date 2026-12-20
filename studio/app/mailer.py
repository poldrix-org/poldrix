"""Email from pipelines (Email steps, run notifications) and Studio's own notices: through the platform's SMTP server
(config.SMTP_*), the same server and sender Keycloak's invitations use. Only members of the pipeline's workspace can be mailed, plain
text, with limits per run and per workspace and day: a pipeline can't be used to send spam.
Test addresses (people.NO_MAIL) are accepted and not sent."""
import asyncio
import contextlib
import re
import smtplib
import ssl
import time
from email.message import EmailMessage
from email.utils import formataddr, make_msgid

from . import config, db, people, services as svc
from .services import ApiError

MAX_TO, PER_RUN, PER_DAY = 20, 20, 200
ADDRESS = re.compile(r"^[^@\s,;<>\"]+@[^@\s,;<>\"]+\.[^@\s,;<>\"]+$")
_members: dict[str, tuple[float, set[str]]] = {}

SCHEMA = "create table if not exists mail_sent (pid text, run_id text, n integer, at real);"


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        c.execute("delete from mail_sent where at < ?", (time.time() - 30 * 86400,))


def enabled() -> bool:
    return bool(config.SMTP_HOST) and not config.DRILL               # (a restore drill's copy mails nobody)


def addresses(text) -> list[str]:
    """Addresses from a list or a text separated by commas / semicolons / spaces; lowercase, unique."""
    parts = text if isinstance(text, list) else re.split(r"[,;\s]+", str(text or ""))
    out = list(dict.fromkeys(str(x).strip().lower() for x in parts if str(x).strip()))
    bad = [x for x in out if not ADDRESS.match(x)]
    if bad:
        raise ApiError(f"Not an email address: {bad[0][:100]}")
    if len(out) > MAX_TO:
        raise ApiError(f"At most {MAX_TO} addresses.")
    return out


async def member_emails(pid: str) -> set[str]:
    """The addresses of the workspace's members (people; looked up as the operator)."""
    hit = _members.get(pid)
    if hit and time.time() - hit[0] < 60:
        return hit[1]
    ops = await svc._ops()
    ids = {m["id"] for m in await svc.members(ops, pid)}
    out = {u["email"].strip().lower() for u in await svc.known_users(ops) if u.get("id") in ids and u.get("email")}
    _members[pid] = (time.time(), out)
    return out


_accounts: dict[str, tuple[float, dict]] = {}


async def member_accounts(pid: str) -> dict[str, tuple[str, str]]:
    """{address: (sub, workspace role)} of the workspace's people (services.roles; looked up as the operator): whose an
    address is, and what they may see. An address two accounts share is left out (whose it is can't be told)."""
    hit = _accounts.get(pid)
    if hit and time.time() - hit[0] < 30:
        return hit[1]
    ops = await svc._ops()
    roles = await svc.roles(ops, pid)
    out: dict[str, tuple[str, str]] = {}
    twice = set()
    for u in await svc.known_users(ops):
        a = str(u.get("email") or "").strip().lower()
        if not a or u.get("id") not in roles:
            continue
        if a in out:
            twice.add(a)
        out[a] = (str(u["id"]).split("~", 1)[-1], roles[u["id"]])
    for a in twice:
        out.pop(a, None)
    _accounts[pid] = (time.time(), out)
    return out


async def check(pid: str, to: list[str]):
    outside = set(to) - await member_emails(pid)
    if outside:
        raise ApiError(f"Only members of this workspace can be mailed; not {', '.join(sorted(outside))[:300]}.")


async def check_pipeline(pid: str, steps: list[dict], settings: dict | None):
    """On save: the addresses in Email steps and the notification belong to members."""
    from . import pipelines as pl
    to = [a for s in pl.all_steps(steps) if s.get("kind") in ("email", "approval") for a in addresses(s.get("to"))]
    to += addresses(((settings or {}).get("notify") or {}).get("emails"))
    if to:
        await check(pid, to)


async def send(pid: str, to: list[str], subject: str, text: str, run_id: str = "",
               file: tuple[str, bytes] | None = None) -> dict:
    """Send one email; {"sent": n, "skipped": n} (skipped: test addresses)."""
    if not enabled():
        raise ApiError("Email isn't set up on this platform (SMTP_HOST).")
    to = addresses(to)
    if not to:
        raise ApiError("No one to mail.")
    await check(pid, to)
    real = [a for a in to if people.mailable(a)]
    n = lambda sql, *a: db.q(f"select coalesce(sum(n), 0) n from mail_sent where {sql}", *a)[0]["n"]
    if run_id and n("run_id=?", run_id) + len(real) > PER_RUN:
        raise ApiError(f"A run can send at most {PER_RUN} emails.")
    if n("pid=? and at > ?", pid, time.time() - 86400) + len(real) > PER_DAY:
        raise ApiError(f"This workspace can send at most {PER_DAY} emails a day.")
    if real:
        # one message per person: recipients don't see each other's addresses
        subject = " ".join(str(subject).split())[:200] or "poldrix"
        db.x("insert into mail_sent values (?,?,?,?)", pid, run_id, len(real), time.time())
        async with session() as h:
            for a in real:
                await _deliver(h, a, subject, text, *([file] if file else []))
    return {"sent": len(real), "skipped": len(to) - len(real)}


class _Smtp:
    """One connection to the SMTP server for a batch of messages, opened at the first one (blocking calls run in a thread)."""

    def __init__(self):
        self.s: smtplib.SMTP | None = None

    def _open(self) -> smtplib.SMTP:
        ctx = ssl.create_default_context()
        if config.SMTP_SECURITY == "ssl":
            s = smtplib.SMTP_SSL(config.SMTP_HOST, config.SMTP_PORT, timeout=30, context=ctx)
        else:
            s = smtplib.SMTP(config.SMTP_HOST, config.SMTP_PORT, timeout=30)
            if config.SMTP_SECURITY == "starttls":
                s.starttls(context=ctx)
        if config.SMTP_USER:
            s.login(config.SMTP_USER, config.SMTP_PASSWORD)
        return s

    def _send(self, msg: EmailMessage):
        if self.s is None:
            self.s = self._open()
        self.s.send_message(msg)

    async def send(self, msg: EmailMessage):
        try:
            await asyncio.to_thread(self._send, msg)
        except (smtplib.SMTPException, OSError) as e:
            await self.close()                       # (a fresh connection for the next message)
            raise ApiError(f"The mail server refused it: {str(e)[:200]}") from e

    async def close(self):
        s, self.s = self.s, None
        if s is not None:
            with contextlib.suppress(Exception):
                await asyncio.to_thread(s.quit)


@contextlib.asynccontextmanager
async def session():
    """async with mailer.session() as h: await mailer._deliver(h, ...) for each message: one connection for them all."""
    h = _Smtp()
    try:
        yield h
    finally:
        await h.close()


def message(to: str, subject: str, text: str, file: tuple[str, bytes] | None = None) -> EmailMessage:
    """Plain text; a picture shows in the mail itself (with the text under it), a PDF is attached."""
    import html
    m = EmailMessage()
    m["From"] = formataddr(("Poldrix", config.MAIL_FROM))
    m["To"] = to
    m["Subject"] = " ".join(str(subject).split())[:200] or "poldrix"     # (one line: no headers smuggled in)
    m["Message-ID"] = make_msgid(domain=config.MAIL_FROM.rpartition("@")[2] or None)
    m.set_content(text[:100_000])
    if file and file[0].endswith(".png"):
        cid = make_msgid(domain="poldrix")
        m.add_alternative('<img src="cid:' + cid[1:-1] + '" alt="The report" style="max-width:100%;height:auto"><p style="font:14px sans-serif">'
                          + html.escape(text[:100_000]).replace("\n", "<br>") + "</p>", subtype="html")
        m.get_payload()[1].add_related(file[1], maintype="image", subtype="png", cid=cid, filename=file[0], disposition="inline")
    elif file:
        maintype, subtype = ("application", "pdf") if file[0].endswith(".pdf") else ("application", "octet-stream")
        m.add_attachment(file[1], maintype=maintype, subtype=subtype, filename=file[0])
    return m


async def _deliver(h: _Smtp, to: str, subject: str, text: str, file: tuple[str, bytes] | None = None):
    await h.send(message(to, subject, text, file))

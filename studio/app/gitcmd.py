"""Running git on bare repositories, shut off from everything but what's given: no configuration of the machine, no hooks, no
prompts, no other protocols than HTTPS (HTTP only for hosts an administrator allows), no redirects, the address that was
checked and no other. Nothing is ever checked out."""
import asyncio
import base64
import os
import re
import resource
import shutil
import socket
import urllib.parse

from . import config
from .services import ApiError

ROOT = os.environ.get("POLDRIX_GIT_DIR", "/data/git")
MAX_REPO, MAX_OUT = 400 * 1024 * 1024, 64 * 1024 * 1024
# (plain http to these names, past the gateway: POLDRIX_GIT_ALLOW_HOSTS, else the tests' git server on a test site only)
ALLOW = lambda: {h.strip() for h in os.environ.get("POLDRIX_GIT_ALLOW_HOSTS", "poldrix-test-git" if config.TEST_SITE else "").split(",")      # noqa: E731
                 if h.strip()}
PROTOCOLS = {"https"}                   # (tests add file)
BASE = [("core.hooksPath", "/dev/null"), ("protocol.allow", "never"), ("http.followRedirects", "false"), ("transfer.fsckObjects", "true"), ("gc.auto", "0"), ("gc.autoDetach", "false"),
        ("core.attributesFile", "/dev/null"), ("core.fsyncMethod", "batch"), ("safe.directory", "*"), ("http.lowSpeedLimit", "500"), ("http.lowSpeedTime", "30"), ("credential.helper", ""), ("receive.autogc", "false")]


class GitError(Exception):
    def __init__(self, text: str):
        super().__init__(text)


def _limits():
    resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_REPO, MAX_REPO))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


async def git(repo: str | None, *args: str, data: bytes | None = None, settings=(), env=None, timeout: float = 60, ok=(0,)) -> bytes:
    cfg = [*BASE, *((f"protocol.{p}.allow", "always") for p in PROTOCOLS), *settings]
    e = {"PATH": "/usr/bin:/bin:/usr/lib/git-core", "HOME": "/nonexistent", "LANG": "C.UTF-8", "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_TERMINAL_PROMPT": "0", "GIT_ASKPASS": "/bin/false",
         "GIT_CONFIG_COUNT": str(len(cfg)), **{f"GIT_CONFIG_KEY_{i}": k for i, (k, _) in enumerate(cfg)}, **{f"GIT_CONFIG_VALUE_{i}": v for i, (_, v) in enumerate(cfg)}, **(env or {})}
    cmd = ["git", *(["--git-dir", repo] if repo else []), *args]
    p = await asyncio.create_subprocess_exec(*cmd, stdin=asyncio.subprocess.PIPE if data is not None else asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                                             env=e, cwd="/", preexec_fn=_limits, start_new_session=True)
    try:
        out, err = await asyncio.wait_for(_talk(p, data), timeout)
    except asyncio.TimeoutError:
        raise GitError("it took too long") from None
    finally:
        if p.returncode is None:
            try:
                os.killpg(p.pid, 9)
            except (ProcessLookupError, PermissionError):
                pass
            await p.wait()
    if p.returncode not in ok:
        if repo and "fast-import" in args:                   # (its crash report holds what it was given)
            for f in os.listdir(repo):
                if f.startswith("fast_import_crash"):
                    os.unlink(os.path.join(repo, f))
        raise GitError(scrub(err.decode(errors="replace") + ("\n" + out[-2000:].decode(errors="replace") if "push" in args else "")))
    return out


async def _talk(p, data: bytes | None) -> tuple[bytes, bytes]:
    """(its output, the end of what it said about it); GitError as soon as the output is more than MAX_OUT."""
    async def give():
        try:
            p.stdin.write(data)
            await p.stdin.drain()
            p.stdin.close()
        except (BrokenPipeError, ConnectionResetError):      # (it ended before it had read all)
            pass

    async def said():
        last = b""
        while part := await p.stderr.read(65_536):
            last = (last + part)[-65_536:]
        return last

    async def took():
        parts, size = [], 0
        while part := await p.stdout.read(262_144):
            size += len(part)
            if size > MAX_OUT:
                raise GitError("too much output")
            parts.append(part)
        return b"".join(parts)
    jobs = [asyncio.ensure_future(x) for x in (took(), said(), *([give()] if data is not None else []))]
    try:
        out, err = (await asyncio.gather(*jobs))[:2]
    finally:
        for j in jobs:
            j.cancel()
    await p.wait()
    return out, err


def scrub(text: str) -> str:
    return re.sub(r"(https?://)[^/@\s]+@", r"\1", text).strip()[-1500:]


def path(name: str) -> str:
    return os.path.join(ROOT, name + ".git")


async def make(name: str) -> str:
    """A bare repository, made when it isn't there."""
    p = path(name)
    if not os.path.isdir(os.path.join(p, "objects")):
        os.makedirs(p, mode=0o700, exist_ok=True)
        await git(None, "init", "-q", "--bare", "--template=", "--initial-branch=main", p)
    return p


async def exists(name: str) -> bool:
    return os.path.isdir(os.path.join(path(name), "objects"))


def recover():
    """After a stop in the middle of `replace`: the new one goes in its place when nothing is there, and no leftovers stay
    (they hold what was to go)."""
    for f in os.listdir(ROOT) if os.path.isdir(ROOT) else []:
        if f.endswith(".new.git") and any(x == f[:-8] + ".git.old" for x in os.listdir(ROOT)):
            if not os.path.lexists(path(f[:-8])):
                os.rename(os.path.join(ROOT, f), path(f[:-8]))
    for f in os.listdir(ROOT) if os.path.isdir(ROOT) else []:
        if f.endswith((".new.git", ".git.old")):
            shutil.rmtree(os.path.join(ROOT, f), ignore_errors=True)


def replace(name: str, by: str):
    """Put a repository in another's place; the other is deleted."""
    old = path(name) + ".old"
    shutil.rmtree(old, ignore_errors=True)
    if os.path.lexists(path(name)):
        os.rename(path(name), old)
    try:
        os.rename(path(by), path(name))
    except OSError:
        if os.path.lexists(old):
            os.rename(old, path(name))
        raise
    shutil.rmtree(old, ignore_errors=True)
    if os.path.lexists(old):
        raise GitError("the old one couldn't be deleted completely: do it again")


def remove(name: str):
    shutil.rmtree(path(name), ignore_errors=True)


def size(p: str) -> int:
    return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(p) for f in fs if os.path.exists(os.path.join(d, f)))


async def tree(repo: str, commit: str, folder: str = "") -> dict[str, tuple[str, int]]:
    """{path in the folder: (blob, size)} of the plain files of a commit."""
    out = {}
    pre = folder + "/" if folder else ""
    for line in (await git(repo, "ls-tree", "-r", "-l", "-z", "--full-tree", commit)).decode(errors="replace").split("\0"):
        if line:
            meta, p = line.split("\t", 1)
            mode, typ, sha, n = meta.split()
            if typ == "blob" and mode in ("100644", "100755") and p.startswith(pre):
                out[p[len(pre):]] = (sha, int(n))
    return out


def ident(name: str, email: str) -> str:
    clean = lambda s: re.sub(r"[<>\x00-\x1f]", "", s).strip()[:120]           # noqa: E731
    return f"{clean(name) or 'Studio'} <{clean(email)}>"


ROBOT = ("poldrix", f"studio@users.noreply.{config.DOMAIN}")


async def commit(repo: str, ref: str, parent: str | None, message: str, author: tuple[str, str], put: dict[str, bytes], gone=(), at: int | None = None) -> str:
    """A commit on `ref` (made from `parent`) that changes these files; its id."""
    import time
    at = int(at or time.time())
    msg = message.encode()
    s = [b"feature done\n", *([b"reset " + ref.encode() + b"\nfrom " + parent.encode() + b"\n\n"] if parent else [b"reset " + ref.encode() + b"\n\n"]), b"commit " + ref.encode() + b"\n",
         f"author {ident(*author)} {at} +0000\ncommitter {ident(*ROBOT)} {at} +0000\n".encode(), b"data %d\n" % len(msg), msg, b"\n"]
    if parent:
        s.append(b"from " + parent.encode() + b"\n")
    for p in gone:
        s.append(b"D " + _p(p) + b"\n")
    for p, d in put.items():
        s += [b"M 100644 inline " + _p(p) + b"\n", b"data %d\n" % len(d), d, b"\n"]
    s.append(b"\ndone\n")
    await git(repo, "fast-import", "--quiet", "--force", "--date-format=raw", data=b"".join(s), timeout=120)
    return (await git(repo, "rev-parse", "--verify", ref)).decode().strip()


def _p(p: str) -> bytes:
    if not p or p.startswith(("/", '"')) or "\n" in p or "\0" in p or any(x in ("", ".", "..") for x in p.split("/")):
        raise ApiError(f"Not a path: {p[:100]!r}.")
    return p.encode()


# ── somebody else's server ────────────────────────────────────────────────
def _gateway(host: str, port: int) -> bool:
    from . import gateway
    return gateway.allowed(host, port)


def check_url(url: str) -> urllib.parse.SplitResult:
    u = urllib.parse.urlsplit(url)
    if u.scheme not in ("https", "http") or not u.hostname or u.username or u.password or u.query or u.fragment or not u.path.strip("/") or re.search(r"[\s\x00-\x1f\\]", url) or ".." in u.path.split("/"):
        raise ApiError("The repository's address, like https://gitlab.com/group/project.git (without a name or password in it).")
    if u.scheme == "http" and u.hostname not in ALLOW() and not _gateway(u.hostname, u.port or 80):
        raise ApiError("An https:// address (a server without HTTPS must be allowed by a platform admin: Configuration → Gateway).")
    return u


async def reach(url: str, username: str, token: str) -> list[tuple[str, str]]:
    """Settings for reaching a repository: only at the address that was just checked."""
    if "file" in PROTOCOLS and url.startswith("file://"):
        return []
    import ipaddress
    u = check_url(url)
    port = u.port or (443 if u.scheme == "https" else 80)
    try:
        infos = await asyncio.to_thread(socket.getaddrinfo, u.hostname, port, type=socket.SOCK_STREAM)
    except socket.gaierror:
        raise ApiError(f"{u.hostname} can't be found.") from None
    addrs = [ipaddress.ip_address(a[0]) for *_, a in infos]
    if u.hostname not in ALLOW():
        from . import gateway
        if not addrs:
            raise ApiError(f"{u.hostname} can't be found.")
        gateway.check(u.hostname, port, addrs, "a git server")
    a = f"[{addrs[0]}]" if addrs[0].version == 6 else str(addrs[0])
    basic = base64.b64encode(f"{username}:{token}".encode()).decode()
    return [("http.curloptResolve", f"{u.hostname}:{port}:{a}"), (f"http.{u.scheme}://{u.netloc}/.extraHeader", f"Authorization: Basic {basic}"), *([("protocol.http.allow", "always")] if u.scheme == "http" else [])]


def explain(e: GitError) -> ApiError:
    t = str(e)
    low = t.lower()
    for words, say in ((("authentication failed", "401", "invalid username", "could not read username"), "The server doesn't accept the name and token (expired or revoked?)."),
                       (("403", "denied", "forbidden", "not allowed to push"), "The token may not do that (it needs to read and write the repository's code)."),
                       (("not found", "404", "does not exist", "not appear to be a git"), "The server doesn't show this repository to the token (its address, or the token isn't for it)."),
                       (("non-fast-forward", "fetch first", "stale info", "cannot lock ref"), "Something was committed to the branch meanwhile: look at the changes again."),
                       (("protected branch", "pre-receive hook declined", "hook declined"), "The server refuses the push (a protected branch, or a rule of the repository)."),
                       (("could not resolve", "couldn't connect", "connection refused", "failed to connect", "timed out", "took too long", "ssl", "certificate"), "The server can't be reached, or its certificate isn't trusted."),
                       (("redirect", "301", "302"), "The address leads elsewhere: use the one the server shows for cloning (HTTPS).")):
        if any(w in low for w in words):
            return ApiError(say)
    line = next((ln for ln in t.splitlines() if ln.startswith(("fatal:", "error:", "remote:"))), t.splitlines()[-1] if t else "unknown error")
    return ApiError(f"Git: {line[:300]}")

"""`git clone` of a workspace's own history, read-only, with a personal access token as the password.

The token is the person's (tokens.py), so whoever can change the workspace can clone it (its history shows more than viewers read in Studio), as long as the token and the access last.
Nothing can be pushed: only git's reading side (upload-pack) is ever started, shut off as in gitcmd.py, with limits on time,
size and how many at once. Studio's copies of external repositories aren't served."""
import asyncio
import base64
import binascii
import logging
import os
import re
import zlib

from fastapi import APIRouter, Request
from fastapi.responses import Response, StreamingResponse

from . import audit, config, gitcmd as gc, localgit, nbstore, tokens
from .services import ApiError

router = APIRouter()
PID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
MAX_ASK, SECONDS, CHUNK = 1024 * 1024, 300, 64 * 1024
WAIT, PER_PERSON = 10, 2                             # seconds for a place, and places for one person
_gate = asyncio.Semaphore(4)
_mine: dict[str, int] = {}
log = logging.getLogger("studio.gitserve")
PLAIN = {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"}


def _no(status: int, text: str, **headers) -> Response:
    return Response(text + "\n", status, {**PLAIN, **headers}, media_type="text/plain")


def token_of(header: str) -> str:
    """The personal access token in a Basic (its password, or its name) or Bearer header."""
    kind, _, v = (header or "").partition(" ")
    if kind.lower() == "bearer":
        return v.strip()
    if kind.lower() != "basic":
        return ""
    try:
        name, _, pw = base64.b64decode(v.strip(), validate=True).decode().partition(":")
    except (binascii.Error, UnicodeDecodeError, ValueError):
        return ""
    return pw or name


async def _may(request: Request, pid: str):
    """(the person, nothing) or (None, the refusal)."""
    if not PID.match(pid):
        return None, _no(404, "No such workspace.")
    try:
        user = await tokens.user_for(token_of(request.headers.get("authorization", "")))
    except tokens.Invalid as e:
        return None, _no(401, f"Give a personal access token (Studio, your account) as the password: {e}", **{"WWW-Authenticate": 'Basic realm="poldrix"'})
    try:
        ok = (await nbstore.access(user, pid))[0]
    except ApiError:
        ok = False
    from . import recycle
    if not ok or pid in recycle.workspaces():
        return None, _no(404, "No such workspace.")          # (not told from one that isn't there)
    if not (await nbstore.access(user, pid))[1]:             # (it holds reports, webhooks and step headers as they are: definitions.for_viewer)
        return None, _no(403, "Contributors and up can clone a workspace's history: ask an admin for the role.")
    return user, None


def asked(body: bytes, encoding: str) -> bytes | None:
    """A request's body, unpacked; None: too large or broken."""
    if encoding not in ("", "identity", "gzip"):
        return None
    if encoding == "gzip":
        try:
            d = zlib.decompressobj(31)
            body = d.decompress(body, MAX_ASK + 1)
        except zlib.error:
            return None
    return body if len(body) <= MAX_ASK else None


def _env() -> dict:
    cfg = [*gc.BASE, ("uploadpack.allowAnySHA1InWant", "false"), ("uploadpack.allowFilter", "false"), ("pack.threads", "1"), ("pack.windowMemory", "64m")]
    return {"PATH": "/usr/bin:/bin:/usr/lib/git-core", "HOME": "/nonexistent", "LANG": "C.UTF-8", "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_TERMINAL_PROMPT": "0", "GIT_CONFIG_COUNT": str(len(cfg)),
            **{f"GIT_CONFIG_KEY_{i}": k for i, (k, _) in enumerate(cfg)}, **{f"GIT_CONFIG_VALUE_{i}": v for i, (_, v) in enumerate(cfg)}}


class Busy(Exception):
    pass


async def _run(who: str, repo: str, *args: str, data: bytes = b""):
    """git's answer, piece by piece. The process and its place end after SECONDS at the latest, also when the one who asks doesn't
    read: the place is given back by the clock then, not by them."""
    if _mine.get(who, 0) >= PER_PERSON:
        raise Busy
    _mine[who] = _mine.get(who, 0) + 1
    held = False
    try:
        try:
            await asyncio.wait_for(_gate.acquire(), WAIT)
        except asyncio.TimeoutError:
            raise Busy from None
        held = True
        p = await asyncio.create_subprocess_exec("git", "upload-pack", "--stateless-rpc", "--strict", "--timeout=60", *args, repo, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                                                 stderr=asyncio.subprocess.DEVNULL, env=_env(), cwd="/", preexec_fn=gc._limits, start_new_session=True)
    except BaseException:
        if held:
            _gate.release()
        _left(who)
        raise
    over, gone = False, False

    def end():
        nonlocal gone
        if not gone:
            gone = True
            _gate.release()
            _left(who)
            if p.returncode is None:
                try:
                    os.killpg(p.pid, 9)
                except (ProcessLookupError, PermissionError):
                    pass

    def late():
        nonlocal over
        over = True
        end()
    clock = asyncio.get_running_loop().call_later(SECONDS, late)

    async def feed():
        try:
            p.stdin.write(data)
            await p.stdin.drain()
            p.stdin.close()
        except (BrokenPipeError, ConnectionResetError):
            pass
    feeding = asyncio.create_task(feed())
    try:
        while not over and (piece := await p.stdout.read(CHUNK)) and not over:
            yield piece
    finally:
        clock.cancel()
        feeding.cancel()
        end()
        await p.wait()


def _left(who: str):
    n = _mine.get(who, 1) - 1
    if n > 0:
        _mine[who] = n
    else:
        _mine.pop(who, None)


async def _answer(kind: str, first: bytes, who: str, repo: str, *args: str, data: bytes = b"") -> Response:
    run = _run(who, repo, *args, data=data)
    try:
        piece = await anext(run, b"")                        # (too busy is said before anything is sent)
    except Busy:
        return _no(503, "Too many at once: try again in a moment.", **{"Retry-After": "30"})

    async def all_():
        try:
            yield first + piece
            async for x in run:
                yield x
        finally:
            await run.aclose()
    return StreamingResponse(all_(), headers=PLAIN, media_type=f"application/x-git-upload-pack-{kind}")


@router.get("/git/{pid}.git/info/refs")
async def refs(request: Request, pid: str, service: str = ""):
    user, no = await _may(request, pid)
    if no:
        return no
    if service != "git-upload-pack":
        return _no(403, "This repository is read-only: change things in Studio, or push to an external repository.")
    try:                                                     # what changed a moment ago is in it, if that can be told now
        await asyncio.wait_for(localgit.settle(pid, user), 20)
    except Exception as e:                                   # noqa: BLE001 — what's kept can be cloned all the same
        log.info("before a clone of %s: %s", pid, e)
    try:
        repo = await localgit._repo(pid)
    except (ApiError, gc.GitError) as e:
        return _no(404, str(e)[:200])

    return await _answer("advertisement", b"001e# service=git-upload-pack\n0000", user.sub, repo, "--advertise-refs")


@router.post("/git/{pid}.git/git-upload-pack")
async def upload_pack(request: Request, pid: str):
    user, no = await _may(request, pid)
    if no:
        return no
    body = bytearray()
    async for piece in request.stream():
        body += piece
        if len(body) > MAX_ASK:
            return _no(413, "Too large.")
    ask = asked(bytes(body), request.headers.get("content-encoding", "").strip().lower())
    if ask is None:
        return _no(400, "Not understood.")
    try:
        repo = await localgit._repo(pid)
    except (ApiError, gc.GitError) as e:
        return _no(404, str(e)[:200])
    audit.record(user.username, user.sub, "git", "Cloned the history", pid)
    return await _answer("result", b"", user.sub, repo, data=ask)


@router.post("/git/{pid}.git/git-receive-pack")
async def receive_pack(request: Request, pid: str):
    _, no = await _may(request, pid)
    return no or _no(403, "This repository is read-only.")


def url(pid: str) -> str:
    return f"{config.PUBLIC_URL}/git/{pid}.git"

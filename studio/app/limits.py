"""Request size limits. Uploads stream through Studio to the filer instead of being held in
memory, and every request body has a ceiling, so a few large (or endless) uploads can't exhaust
Studio's memory. Studio also runs with a container memory limit (compose.yaml).

Limits by path (bytes); anything else gets DEFAULT:
* lakehouse Files uploads and MLflow artifacts: 500 MB (+ multipart overhead)
* workspace import bundles: 100 MB
* workspace files (notebooks, scripts) and run outputs: 100 MB; a run's installed environment, kept ready: 2 GB
* SCIM pushes, events and a few small forms: 1 MB
"""
import re

MB = 1024 * 1024
DEFAULT = 32 * MB
LIMITS = [
    (re.compile(r"^/w/[^/]+/nb/[^/]+/complete$"), MB),
    (re.compile(r"^/git/"), MB + 4096),
    (re.compile(r"^/api/v1/events(/|$)"), MB),
    (re.compile(r"^/scim/v2(/|$)"), MB),           # (directory/scim.py MAX_BODY: cut off while it arrives, not after)
    (re.compile(r"^/w/[^/]+/lh/[^/]+/files/upload$"), 520 * MB),
    (re.compile(r"^/mlflow/"), 520 * MB),
    (re.compile(r"^/w/[^/]+/import$"), 110 * MB),
    (re.compile(r"^/api/v1/workspaces/[^/]+/files/"), 100 * MB),
    (re.compile(r"^/api/v1/pipelines/runs/[^/]+/outputs/"), 100 * MB),
    (re.compile(r"^/api/v1/pipelines/runs/[^/]+/environments/"), 2048 * MB),      # (an installed environment, kept ready)
]


def limit_for(path: str) -> int:
    for rx, n in LIMITS:
        if rx.match(path):
            return n
    return DEFAULT


PARTS = 1_000_000                     # lists and objects ([ and {) in a request that isn't a file


def light(data: bytes | str, most: int = 4_000_000) -> bytes | str:
    """JSON as it came, refused when reading it would take about 100 bytes x `most`: 32 MB of [[],[],… take a gigabyte once read."""
    if values(data) > most:
        raise ValueError("it holds too many values")
    return data


def values(data: bytes | str) -> int:
    """About how many hundred bytes JSON takes once read, its texts left out."""
    a, b, c = (b"[", b"{", b",") if isinstance(data, (bytes, bytearray)) else ("[", "{", ",")
    return data.count(a) + data.count(b) + data.count(c) * 45 // 100


class TooLarge(Exception):
    pass


class BodyLimit:
    """ASGI middleware: 413 when Content-Length is over the path's limit; for bodies without a
    length (chunked), the stream is cut off once it passes the limit."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        limit = limit_for(scope["path"])
        length = dict(scope.get("headers") or []).get(b"content-length")
        if length is not None and (not length.isdigit() or int(length) > limit):
            return await _reply_413(send, limit)
        seen = parts = 0
        started = False
        kind = dict(scope.get("headers") or []).get(b"content-type", b"")
        counts = limit == DEFAULT and not kind.startswith(b"multipart/")

        async def counted():
            nonlocal seen, parts
            message = await receive()
            if message["type"] == "http.request":
                seen += len(message.get("body", b""))
                if counts:
                    parts += message.get("body", b"").count(b"[") + message.get("body", b"").count(b"{")
                if seen > limit or parts > PARTS:
                    raise TooLarge()
            return message

        async def tracked_send(message):
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
            await send(message)

        try:
            await self.app(scope, counted, tracked_send)
        except TooLarge:
            if not started:
                await _reply_413(send, limit)


async def _reply_413(send, limit):
    body = f"Request too large (limit {limit // MB} MB).".encode()
    await send({"type": "http.response.start", "status": 413,
                "headers": [(b"content-type", b"text/plain; charset=utf-8"),
                            (b"content-length", str(len(body)).encode())]})
    await send({"type": "http.response.body", "body": body})


async def capped(chunks, limit: int, what: str = "file"):
    """Pass an async byte stream through, failing once it is over `limit`."""
    from .services import ApiError
    n = 0
    async for chunk in chunks:
        n += len(chunk)
        if n > limit:
            raise ApiError(f"{what} too large (max {limit // MB} MB)")
        yield chunk


async def upload_chunks(upload, size: int = MB):
    """A Starlette UploadFile (spooled to disk) as an async stream of chunks."""
    while chunk := await upload.read(size):
        yield chunk

"""Bytes between a listening socket and one fixed address, nothing else. Two of them give the query container,
which has no network, the S3 gateway's authenticated port and not its other ones:
 - `relay.py` (service filesql-s3): a Unix socket on a volume → seaweed-s3:8333
 - in runner.py: 127.0.0.1:8333 → that Unix socket."""
import asyncio
import os
import sys

SOCK = "/run/poldrix-s3/s3.sock"
PORT = 8333


async def _pipe(r, w):
    try:
        while data := await r.read(1 << 16):
            w.write(data)
            await w.drain()
        if w.can_write_eof():
            w.write_eof()
    except OSError:
        pass


async def splice(r, w, connect):
    other = None
    try:
        r2, other = await asyncio.wait_for(connect(), 10)
        a, b = asyncio.ensure_future(_pipe(r, other)), asyncio.ensure_future(_pipe(r2, w))
        await asyncio.wait([a, b])
    except (OSError, asyncio.TimeoutError) as e:
        print("relay:", repr(e)[:200], flush=True)
    finally:
        w.close()
        if other:
            other.close()


async def main():
    os.chmod(os.path.dirname(SOCK), 0o700)
    if os.path.exists(SOCK):
        os.unlink(SOCK)
    server = await asyncio.start_unix_server(lambda r, w: splice(r, w, lambda: asyncio.open_connection("seaweed-s3", PORT)), SOCK)
    os.chmod(SOCK, 0o600)
    print("relay: ready", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    if sys.argv[1:] == ["check"]:
        import socket
        s = socket.socket(socket.AF_UNIX)
        s.settimeout(5)
        s.connect(SOCK)
        s.sendall(b"GET /healthz HTTP/1.0\r\n\r\n")
        sys.exit(0 if b" 200 " in s.recv(100) else 1)
    asyncio.run(main())

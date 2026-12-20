"""Work that goes on after a request has answered. The event loop keeps only a weak reference to a task, so a task nobody
holds may be garbage-collected before it's done: start() keeps each one until it ends."""
import asyncio

_running: set[asyncio.Task] = set()


def start(coro) -> asyncio.Task:
    """Run `coro` in the background, on the running loop (RuntimeError without one, as create_task)."""
    t = asyncio.get_running_loop().create_task(coro)
    _running.add(t)
    t.add_done_callback(_running.discard)
    return t

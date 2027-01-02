"""Slow work in Python (a large notebook as a page, a long file read) beside the event loop, so others' requests go on; two at a
time, as threads share the processor's time with everything else Studio does."""
import asyncio
import weakref

AT_ONCE = 2
_turns: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore]" = weakref.WeakKeyDictionary()


async def aside(fn, *a, **k):
    loop = asyncio.get_running_loop()
    if loop not in _turns:
        _turns[loop] = asyncio.Semaphore(AT_ONCE)
    async with _turns[loop]:
        return await asyncio.to_thread(fn, *a, **k)

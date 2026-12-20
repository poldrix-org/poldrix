"""Work started in the background is held until it's done (the event loop only holds tasks weakly)."""
import ast
import asyncio

from app import background
from support import REPO


def test_a_started_task_is_held_until_it_ends():
    async def go():
        gate = asyncio.Event()

        async def work():
            await gate.wait()
        t = background.start(work())
        assert t in background._running
        gate.set()
        await t
        await asyncio.sleep(0)
        assert t not in background._running
    asyncio.run(go())


def test_studio_keeps_the_tasks_it_starts():
    """A bare create_task(...) or ensure_future(...) as a statement: nothing holds the task."""
    bare = []
    for f in sorted((REPO / "studio" / "app").rglob("*.py")):
        for n in ast.walk(ast.parse(f.read_text())):
            if isinstance(n, (ast.Expr, ast.Lambda)):
                call = n.value if isinstance(n, ast.Expr) else n.body
                if isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute) and call.func.attr in ("create_task", "ensure_future"):
                    bare.append(f"{f.relative_to(REPO)}:{n.lineno}")
                elif isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id in ("create_task", "ensure_future"):
                    bare.append(f"{f.relative_to(REPO)}:{n.lineno}")
    assert bare == []

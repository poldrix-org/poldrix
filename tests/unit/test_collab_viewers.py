"""A viewer of a co-edited notebook can't change it. The rule is one patch on the collaboration
socket (images/notebook-collab/collab_config.py): a Yjs sync message passes from a viewer only as a request for the
document. Here it's run on frames as the browser sends them: a viewer's step 2 and updates are dropped, their request for
the document and their cursor go through, a writer's everything goes through; and the pinned versions it was checked
against are named, so a dependency bump comes here first."""
import asyncio
import re
import sys
import types
from enum import IntEnum

import pytest
from support import repo_path

IMAGE = repo_path("images/notebook-collab")
# the stack the rule was checked against (pycrdt's enums, pycrdt-websocket's room dispatching on message[0] and message[1],
# jupyter-server-ydoc's handler): a bump re-checks the framing, then this list
CHECKED = {"pycrdt": "0.14.13", "pycrdt-websocket": "0.16.9", "jupyter-server-ydoc": "3.0.4", "jupyter-collaboration": "5.0.4"}


def _pycrdt():
    try:
        import pycrdt
        return pycrdt
    except ImportError:                                   # (the unit tests' image: pycrdt 0.14.13's numbers)
        class YMessageType(IntEnum):
            SYNC = 0
            AWARENESS = 1

        class YSyncMessageType(IntEnum):
            SYNC_STEP1 = 0
            SYNC_STEP2 = 1
            SYNC_UPDATE = 2
        return types.SimpleNamespace(YMessageType=YMessageType, YSyncMessageType=YSyncMessageType)


@pytest.fixture
def handler(monkeypatch):
    """The patched YDocWebSocketHandler.on_message: what reaches the room is kept."""
    got = []

    class YDocWebSocketHandler:
        def __init__(self, name):
            self.current_user = types.SimpleNamespace(username=name)

        async def on_message(self, message):
            got.append(bytes(message))
    handlers = types.ModuleType("jupyter_server_ydoc.handlers")
    handlers.YDocWebSocketHandler = YDocWebSocketHandler
    pkg = types.ModuleType("jupyter_server_ydoc")
    pkg.handlers = handlers
    auth = types.ModuleType("poldrix_authorizer")
    auth.may_write = lambda name: name == "wanda"
    monkeypatch.setitem(sys.modules, "jupyter_server_ydoc", pkg)
    monkeypatch.setitem(sys.modules, "jupyter_server_ydoc.handlers", handlers)
    monkeypatch.setitem(sys.modules, "poldrix_authorizer", auth)
    monkeypatch.setitem(sys.modules, "pycrdt", _pycrdt())
    exec(compile((IMAGE / "collab_config.py").read_text(), "collab_config.py", "exec"), {"c": types.SimpleNamespace(
        ServerApp=types.SimpleNamespace(), ServerProxy=types.SimpleNamespace(), FileIdExtension=types.SimpleNamespace())})
    return YDocWebSocketHandler, got


def test_a_viewer_asks_and_points_but_doesnt_write(handler):
    H, got = handler
    y = _pycrdt()
    sync, aware = int(y.YMessageType.SYNC), int(y.YMessageType.AWARENESS)
    step1, step2, update = (int(y.YSyncMessageType.SYNC_STEP1), int(y.YSyncMessageType.SYNC_STEP2), int(y.YSyncMessageType.SYNC_UPDATE))
    ask, answer, change, cursor, odd = (bytes([sync, step1, 1, 0]), bytes([sync, step2, 3, 1, 2, 3]), bytes([sync, update, 3, 1, 2, 3]),
                                        bytes([aware, 5, 1, 2, 3, 4, 5]), bytes([sync, 7, 1, 0]))
    vic, wanda = H("vic"), H("wanda")
    for m in (ask, answer, change, cursor, odd):
        asyncio.run(vic.on_message(m))
    assert got == [ask, cursor]                                   # (a sync kind pycrdt may add later: dropped too)
    got.clear()
    for m in (ask, answer, change, cursor):
        asyncio.run(wanda.on_message(m))
    assert got == [ask, answer, change, cursor]


def test_a_renumbered_protocol_stops_the_server(monkeypatch, handler):
    """If pycrdt ever numbers the messages differently, the server doesn't start (loudly), rather than letting viewers write."""
    H, _ = handler
    H._poldrix_ro = False

    class Moved(IntEnum):
        SYNC_STEP1 = 0
        SYNC_UPDATE = 1
        SYNC_STEP2 = 2
    monkeypatch.setitem(sys.modules, "pycrdt", types.SimpleNamespace(YMessageType=_pycrdt().YMessageType, YSyncMessageType=Moved))
    with pytest.raises(RuntimeError, match="message numbers changed"):
        exec(compile((IMAGE / "collab_config.py").read_text(), "collab_config.py", "exec"), {"c": types.SimpleNamespace(
            ServerApp=types.SimpleNamespace(), ServerProxy=types.SimpleNamespace(), FileIdExtension=types.SimpleNamespace())})


def test_the_pinned_stack_is_the_one_checked():
    pins = dict(re.findall(r"^([A-Za-z0-9_.-]+)==([^\s#]+)", (IMAGE / "constraints.txt").read_text(), re.M))
    norm = {k.lower().replace("_", "-"): v for k, v in pins.items()}
    for name, version in CHECKED.items():
        assert norm.get(name) == version, (f"{name} is pinned at {norm.get(name)} in images/notebook-collab/constraints.txt, the viewers' "
                                           f"read-only rule was checked against {version}: check the Yjs framing it relies on, then CHECKED")

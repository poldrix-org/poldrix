
# ── Poldrix: a workspace's co-editing server (images/notebook-collab) ──
c.ServerApp.authorizer_class = "poldrix_authorizer.WorkspaceAuthorizer"  # noqa: F821
# No proxied servers here: jupyter-server-proxy's handlers (VS Code, /proxy/<port>/) only check that someone signed in, not
# the authorizer, so a viewer would get a terminal as the workspace identity. People's own servers keep VS Code.
c.ServerProxy.servers = {}  # noqa: F821
c.ServerProxy.host_allowlist = lambda handler, host: False  # noqa: F821
# (shared/ comes from Studio, not the disk: file ids that don't need a file system)
c.FileIdExtension.file_id_manager_class = "jupyter_server_fileid.manager.ArbitraryFileIdManager"  # noqa: F821


def _poldrix_read_only_for_viewers():
    """The collaboration websocket checks only "read" when it opens, then applies whatever comes. For people who may not
    write (viewers), document changes are dropped: a Yjs sync message (YMessageType.SYNC) passes only as a request for
    the document (SYNC_STEP1); its step 2 and updates, and any kind a newer pycrdt adds, don't. Cursors (awareness) and the
    rest go through. A viewer's browser may show a keystroke of theirs; nobody else gets it, and it isn't saved.
    The message kinds are pycrdt's own enums (what pycrdt-websocket's room dispatches on), checked here so that a release
    that renumbers them stops the server instead of letting viewers write (tests/unit/test_collab_viewers.py)."""
    from jupyter_server_ydoc import handlers as h
    from pycrdt import YMessageType, YSyncMessageType
    import poldrix_authorizer
    if getattr(h.YDocWebSocketHandler, "_poldrix_ro", False):
        return
    if (int(YMessageType.SYNC), int(YSyncMessageType.SYNC_STEP1), int(YSyncMessageType.SYNC_STEP2), int(YSyncMessageType.SYNC_UPDATE)) != (0, 0, 1, 2):
        raise RuntimeError("pycrdt's Yjs message numbers changed: check the viewers' read-only rule (collab_config.py) first")
    sync, ask = int(YMessageType.SYNC), int(YSyncMessageType.SYNC_STEP1)
    plain = h.YDocWebSocketHandler.on_message

    async def on_message(self, message):
        if len(message) > 1 and message[0] == sync and message[1] != ask:
            u = self.current_user
            if not poldrix_authorizer.may_write(getattr(u, "username", None) or getattr(u, "name", "") or ""):
                return None
        return await plain(self, message)
    h.YDocWebSocketHandler.on_message = on_message
    h.YDocWebSocketHandler._poldrix_ro = True


_poldrix_read_only_for_viewers()

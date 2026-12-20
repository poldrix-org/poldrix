"""JupyterLab contents manager for Poldrix.

Everything under ``shared/`` comes from Studio: one folder per workspace you can see,
holding that workspace's notebooks and files (shared with all members). Studio checks
access as *you* (your Keycloak token), so viewers get read-only files. Everything
else is your private home folder, as usual.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import mimetypes
import os
import time
from datetime import datetime, timezone

import httpx
import nbformat
from jupyter_server.services.contents.largefilemanager import AsyncLargeFileManager
from tornado.web import HTTPError

import poldrix

SHARED = "shared"
API = os.environ.get("POLDRIX_STUDIO_API",
                     f"https://{os.environ['POLDRIX_DOMAIN']}/api/v1")
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _dt(s: str) -> datetime:
    return datetime.fromisoformat(s)


class PoldrixContentsManager(AsyncLargeFileManager):
    _ws_cache: tuple[float, list] = (0.0, [])
    # the newest content hash of each shared file this server has shown the browser (its content,
    # or the hash JupyterLab asks for right before saving to see whether the file changed): saves
    # go to Studio with If-Match on it, so a save never overwrites a version the browser hasn't
    # seen (JupyterLab's own check asks first; this closes the gap between its check and the save)
    _seen: dict[str, str] = {}

    # ── Studio API ──────────────────────────────────────────────────────
    async def _api(self, method, path, headers=None, **kw) -> httpx.Response:
        try:
            token = await asyncio.to_thread(poldrix.token)
        except RuntimeError as e:
            raise HTTPError(401, str(e))
        async with httpx.AsyncClient(timeout=60) as h:
            r = await h.request(method, f"{API}{path}",
                                headers={"Authorization": f"Bearer {token}", **(headers or {})}, **kw)
        if r.status_code == 401:
            raise HTTPError(401, "Your login has expired. Log in again: File > Log Out, then sign in.")
        if r.status_code == 403:
            raise HTTPError(403, "Read-only: you are a viewer in this workspace.")
        if r.status_code == 404:
            raise HTTPError(404, "Not found")
        if r.status_code >= 400:
            raise HTTPError(r.status_code, r.text[:300])
        return r

    async def _workspaces(self, fresh=False) -> list[dict]:
        ts, cached = PoldrixContentsManager._ws_cache
        if fresh or time.time() - ts > 20:
            cached = (await self._api("GET", "/workspaces")).json()
            PoldrixContentsManager._ws_cache = (time.time(), cached)
        return cached

    async def _ws(self, folder: str) -> dict:
        for w in await self._workspaces():
            if w["folder"] == folder:
                return w
        for w in await self._workspaces(fresh=True):
            if w["folder"] == folder:
                return w
        raise HTTPError(404, f"No workspace folder {folder!r}")

    async def _files(self, ws: dict) -> list[dict]:
        return (await self._api("GET", f"/workspaces/{ws['id']}/files")).json()["files"]

    # ── path helpers ────────────────────────────────────────────────────
    @staticmethod
    def _shared(path: str) -> list[str] | None:
        parts = [p for p in path.strip("/").split("/") if p]
        if not parts or parts[0] != SHARED:
            return None
        if len(parts) > 3:
            raise HTTPError(404, "Sub-folders are not supported in shared workspaces yet")
        return parts[1:]

    @staticmethod
    def _model(name, path, kind, writable=True, last_modified=EPOCH, created=EPOCH, size=None):
        return {"name": name, "path": path, "type": kind, "writable": writable,
                "created": created, "last_modified": last_modified, "content": None,
                "format": None, "mimetype": None, "size": size, "hash": None,
                "hash_algorithm": None}

    # ── reads ───────────────────────────────────────────────────────────
    async def get(self, path, content=True, type=None, format=None, require_hash=False):
        parts = self._shared(path)
        if parts is None:
            model = await super().get(path, content=content, type=type, format=format,
                                      require_hash=require_hash)
            if path.strip("/") == "" and content and model.get("content") is not None:
                model["content"] = [m for m in model["content"] if m["name"] != SHARED]
                model["content"].append(self._model(SHARED, SHARED, "directory", writable=False))
            return model

        path = "/".join([SHARED, *parts])
        if not parts:                                    # shared/
            m = self._model(SHARED, SHARED, "directory", writable=False)
            if content:
                m["format"] = "json"
                m["content"] = [self._model(w["folder"], f"{SHARED}/{w['folder']}", "directory",
                                            writable=w["writable"])
                                for w in await self._workspaces(fresh=True)]
            return m

        ws = await self._ws(parts[0])
        if len(parts) == 1:                              # shared/<workspace>/
            m = self._model(parts[0], path, "directory", writable=ws["writable"])
            if content:
                m["format"] = "json"
                m["content"] = [
                    self._model(f["name"], f"{path}/{f['name']}",
                                "notebook" if f["name"].endswith(".ipynb") else "file",
                                ws["writable"], _dt(f["last_modified"]), _dt(f["created"]),
                                f["size"])
                    for f in await self._files(ws)]
            return m

        name = parts[1]                                  # shared/<workspace>/<file>
        meta = next((f for f in await self._files(ws) if f["name"] == name), None)
        if meta is None:
            raise HTTPError(404, f"No such file: {path}")
        kind = "notebook" if name.endswith(".ipynb") and type != "file" else "file"
        m = self._model(name, path, kind, ws["writable"], _dt(meta["last_modified"]),
                        _dt(meta["created"]), meta["size"])
        if not content and not require_hash:
            return m
        data = (await self._api("GET", f"/workspaces/{ws['id']}/files/{name}")).content
        digest = hashlib.sha256(data).hexdigest()
        PoldrixContentsManager._seen[path] = digest
        if require_hash:      # JupyterLab 4 asks for it to notice files that changed underneath
            m.update(hash=digest, hash_algorithm="sha256")
        if not content:
            return m
        if kind == "notebook":
            nb = nbformat.reads(data.decode("utf-8"), as_version=4)
            self.mark_trusted_cells(nb, path)
            m.update(content=nb, format="json")
            self.validate_notebook_model(m)
        else:
            m["mimetype"] = mimetypes.guess_type(name)[0] or "text/plain"
            if format != "base64":
                try:
                    m.update(content=data.decode("utf-8"), format="text")
                    return m
                except UnicodeDecodeError:
                    if format == "text":
                        raise HTTPError(400, f"{path} is not UTF-8 text")
            m.update(content=base64.b64encode(data).decode("ascii"), format="base64",
                     mimetype=m["mimetype"] or "application/octet-stream")
        return m

    # ── writes ──────────────────────────────────────────────────────────
    async def save(self, model, path=""):
        parts = self._shared(path)
        if parts is None:
            return await super().save(model, path)
        if len(parts) != 2:
            raise HTTPError(400, "Create files inside a workspace folder; "
                                 "workspaces themselves are created in Studio")
        if model.get("chunk") not in (None, 1, -1):
            raise HTTPError(400, "Large (chunked) uploads aren't supported in shared folders yet")
        ws = await self._ws(parts[0])
        kind = model.get("type")
        if kind == "directory":
            raise HTTPError(400, "Sub-folders are not supported in shared workspaces yet")
        if kind == "notebook":
            nb = nbformat.from_dict(model["content"])
            self.check_and_sign(nb, path)
            data = nbformat.writes(nb).encode("utf-8")
        elif model.get("format") == "base64":
            data = base64.b64decode(model.get("content") or "")
        else:
            data = (model.get("content") or "").encode("utf-8")
        path = "/".join([SHARED, *parts])
        seen = PoldrixContentsManager._seen.get(path)
        try:
            await self._api("PUT", f"/workspaces/{ws['id']}/files/{parts[1]}", content=data,
                            headers={"If-Match": f'"{seen}"'} if seen else {})
        except HTTPError as e:
            if e.status_code == 412:
                raise HTTPError(409, "Not saved: this notebook was changed elsewhere (another tab, Studio or MCP) "
                                     "since you opened it. Copy your changes, reload it (File > Reload from Disk), "
                                     "then add them again. Versions keeps every saved copy.")
            raise
        return await self.get(path, content=False, require_hash=True)

    async def delete_file(self, path):
        parts = self._shared(path)
        if parts is None:
            return await super().delete_file(path)
        if len(parts) != 2:
            raise HTTPError(400, "Workspaces are deleted in Studio")
        ws = await self._ws(parts[0])
        await self._api("DELETE", f"/workspaces/{ws['id']}/files/{parts[1]}")
        PoldrixContentsManager._seen.pop("/".join([SHARED, *parts]), None)

    async def rename_file(self, old_path, new_path):
        old, new = self._shared(old_path), self._shared(new_path)
        if old is None and new is None:
            return await super().rename_file(old_path, new_path)
        if old is None or new is None or len(old) != 2 or len(new) != 2 or old[0] != new[0]:
            raise HTTPError(400, "Files can only be renamed within the same shared workspace; "
                                 "use copy/download to move between your home and a workspace")
        ws = await self._ws(old[0])
        await self._api("POST", f"/workspaces/{ws['id']}/files/{old[1]}/rename",
                        json={"to": new[1]})
        seen = PoldrixContentsManager._seen.pop("/".join([SHARED, *old]), None)
        if seen:
            PoldrixContentsManager._seen["/".join([SHARED, *new])] = seen

    # ── existence checks ────────────────────────────────────────────────
    async def file_exists(self, path=""):
        parts = self._shared(path)
        if parts is None:
            return await super().file_exists(path)
        if len(parts) != 2:
            return False
        try:
            ws = await self._ws(parts[0])
        except HTTPError:
            return False
        return any(f["name"] == parts[1] for f in await self._files(ws))

    async def dir_exists(self, path):
        parts = self._shared(path)
        if parts is None:
            return await super().dir_exists(path)
        if not parts:
            return True
        if len(parts) == 1:
            try:
                await self._ws(parts[0])
                return True
            except HTTPError:
                return False
        return False

    async def is_hidden(self, path):
        if self._shared(path) is not None:
            return False
        return await super().is_hidden(path)

    # ── checkpoints: none for shared files (the workspace copy is the truth) ──
    async def create_checkpoint(self, path):
        if self._shared(path) is not None:
            return {"id": "checkpoint", "last_modified": datetime.now(timezone.utc)}
        return await super().create_checkpoint(path)

    async def list_checkpoints(self, path):
        if self._shared(path) is not None:
            return []
        return await super().list_checkpoints(path)

    async def restore_checkpoint(self, checkpoint_id, path):
        if self._shared(path) is not None:
            raise HTTPError(400, "Shared files have no checkpoints")
        return await super().restore_checkpoint(checkpoint_id, path)

    async def delete_checkpoint(self, checkpoint_id, path):
        if self._shared(path) is not None:
            return
        return await super().delete_checkpoint(checkpoint_id, path)

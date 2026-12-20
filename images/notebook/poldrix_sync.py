"""The workspaces' notebooks and files as real files, for VS Code: work/.workspaces/<workspace>/<file>.

Studio keeps a workspace's notebooks in its own store (JupyterLab shows them through poldrix_contents.py); VS Code only
sees files on disk. This copies them there and keeps both sides in step, as you, every few seconds while VS Code runs
(poldrix-code-server.sh starts it; one at a time):
- changed in Studio (or JupyterLab, MCP, the co-editing server): the copy here is replaced, unless you changed it too;
- changed here: saved to Studio, but only over the version this copy came from (If-Match), never over someone else's;
- changed on both sides: Studio's version wins here, and yours is kept next to it as "<name> (conflict <time>).<ext>",
  a file only on this disk (copy what you need back, then delete it);
- a new file here: added to the workspace; deleted here: into the workspace's recycle bin (Studio); deleted in Studio:
  deleted here (kept as a conflict copy if you had changed it);
- a workspace where you're a viewer: read-only files, nothing goes back; one you no longer see: its folder goes.
Files whose names Studio doesn't take (sub-folders, hidden files) stay here only.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import time

ROOT = os.environ.get("POLDRIX_SYNC_ROOT", "/home/jovyan/work/.workspaces")
EVERY = 4                                                   # seconds between rounds
NAME = re.compile(r"^[^/\\\x00-\x1f]{1,200}$")              # (as nbstore takes them: no folders)
CONFLICT = " (conflict "


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class Sync:
    """One round at a time (run_once). api: an object with workspaces() -> [{id, folder}], files(pid) -> (writable,
    [{name, size, last_modified}]), read(pid, name) -> bytes, write(pid, name, data, if_match) -> None (raises
    Changed when If-Match doesn't hold), delete(pid, name)."""

    def __init__(self, api, root: str = ROOT, log=None):
        self.api, self.root = api, root
        self.log = log or (lambda msg: print(time.strftime("%H:%M:%S"), msg, flush=True))
        self.state_path = os.path.join(root, ".sync-state.json")
        try:
            with open(self.state_path) as f:
                self.state: dict[str, dict] = json.load(f)
        except (OSError, ValueError):
            self.state = {}

    # ── disk ──
    def _path(self, folder: str, name: str) -> str:
        return os.path.join(self.root, folder, name)

    def _local(self, folder: str, name: str) -> bytes | None:
        try:
            with open(self._path(folder, name), "rb") as f:
                return f.read()
        except FileNotFoundError:
            return None

    def _put_local(self, folder: str, name: str, data: bytes, writable: bool):
        d = os.path.join(self.root, folder)
        os.makedirs(d, exist_ok=True)
        p, tmp = self._path(folder, name), os.path.join(d, f".{name}.sync-tmp")
        with open(tmp, "wb") as f:
            f.write(data)
        os.chmod(tmp, 0o644 if writable else 0o444)
        os.replace(tmp, p)

    def _keep_conflict(self, folder: str, name: str):
        stem, ext = os.path.splitext(name)
        to = f"{stem}{CONFLICT}{time.strftime('%Y-%m-%d %H%M%S')}){ext}"
        os.replace(self._path(folder, name), self._path(folder, to))
        os.chmod(self._path(folder, to), 0o644)
        self.log(f"{folder}/{name}: changed here and in Studio; Studio's version is here now, yours is {to!r}")

    def _save_state(self):
        tmp = self.state_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(self.state, f)
        os.replace(tmp, self.state_path)

    # ── one round ──
    def run_once(self):
        os.makedirs(self.root, exist_ok=True)
        seen_folders = set()
        for ws in self.api.workspaces():
            folder = ws["folder"]
            if not NAME.match(folder) or folder.startswith("."):
                continue
            seen_folders.add(folder)
            try:
                writable, files = self.api.files(ws["id"])
            except Exception as e:                       # noqa: BLE001 — (that workspace this round: not the others)
                self.log(f"{folder}: {e}")
                continue
            self._workspace(ws["id"], folder, writable, {f["name"]: f for f in files})
        for key in [k for k in self.state if k.split("/", 1)[0] not in seen_folders]:
            del self.state[key]                          # (a workspace you no longer see: its folder goes too)
        for folder in os.listdir(self.root):
            p = os.path.join(self.root, folder)
            if os.path.isdir(p) and not folder.startswith(".") and folder not in seen_folders:
                self._remove_tree(p)
                self.log(f"{folder}: you no longer see this workspace; its copy here is gone")
        self._save_state()

    def _remove_tree(self, p: str):
        for dirpath, dirs, files in os.walk(p, topdown=False):
            for f in files:
                os.chmod(os.path.join(dirpath, f), 0o644)
                os.remove(os.path.join(dirpath, f))
            for d in dirs:
                os.rmdir(os.path.join(dirpath, d))
        os.rmdir(p)

    def _workspace(self, pid: str, folder: str, writable: bool, remote: dict[str, dict]):
        d = os.path.join(self.root, folder)
        os.makedirs(d, exist_ok=True)
        local_names = {n for n in os.listdir(d) if os.path.isfile(os.path.join(d, n)) and not n.startswith(".")}
        for name in sorted(set(remote) | local_names | {k.split("/", 1)[1] for k in self.state if k.startswith(folder + "/")}):
            if CONFLICT in name or not NAME.match(name) or name.startswith("."):
                continue
            try:
                self._file(pid, folder, name, writable, remote.get(name))
            except Exception as e:                       # noqa: BLE001 — (that file this round; the others go on)
                self.log(f"{folder}/{name}: {e}")

    def _file(self, pid, folder, name, writable, r):
        key = f"{folder}/{name}"
        st = self.state.get(key)
        mine = self._local(folder, name)
        if r is None:                                     # not (or no longer) in Studio
            if st is None:
                if mine is not None and writable:         # a new file here: into the workspace
                    self.api.write(pid, name, mine, None)
                    self.state[key] = {"sha": sha(mine), "mod": None, "size": len(mine)}
                    self.log(f"{key}: added to the workspace")
                return
            del self.state[key]                           # deleted in Studio
            if mine is not None:
                if sha(mine) == st["sha"]:
                    os.chmod(self._path(folder, name), 0o644)
                    os.remove(self._path(folder, name))
                else:
                    self._keep_conflict(folder, name)
            return
        mod = (r.get("last_modified"), r.get("size"))
        if st is None:                                    # first seen
            data = self.api.read(pid, name)
            if mine is not None and sha(mine) != sha(data):
                self._keep_conflict(folder, name)
            self._put_local(folder, name, data, writable)
            self.state[key] = {"sha": sha(data), "mod": mod[0], "size": mod[1]}
            return
        remote_changed = (st.get("mod"), st.get("size")) != mod
        if mine is None and remote_changed:               # (or only its time moved: our own save, not yet seen back)
            data = self.api.read(pid, name)
            if sha(data) == st["sha"]:
                st.update(mod=mod[0], size=mod[1])
                remote_changed = False
        if mine is None:                                  # deleted here
            if writable and not remote_changed:
                self.api.delete(pid, name)
                del self.state[key]
                self.log(f"{key}: deleted (it's in the workspace's recycle bin)")
            else:                                         # (a viewer's, or changed in Studio meanwhile: back)
                data = self.api.read(pid, name)
                self._put_local(folder, name, data, writable)
                self.state[key] = {"sha": sha(data), "mod": mod[0], "size": mod[1]}
            return
        local_changed = sha(mine) != st["sha"]
        if remote_changed:
            data = self.api.read(pid, name)
            if sha(data) == st["sha"]:                    # (only its time moved: our own save, say)
                st.update(mod=mod[0], size=mod[1])
                if not local_changed:
                    return
                remote_changed = False
            elif local_changed and sha(mine) != sha(data):
                self._keep_conflict(folder, name)
                self._put_local(folder, name, data, writable)
                self.state[key] = {"sha": sha(data), "mod": mod[0], "size": mod[1]}
                return
            else:
                self._put_local(folder, name, data, writable)
                self.state[key] = {"sha": sha(data), "mod": mod[0], "size": mod[1]}
                return
        if local_changed:
            if not writable:                              # (read-only: Studio's version back)
                self._put_local(folder, name, self.api.read(pid, name), False)
                self.log(f"{key}: you're a viewer in this workspace; your change wasn't saved")
                return
            try:
                self.api.write(pid, name, mine, st["sha"])
            except Changed:                               # (someone saved in between: next round sorts it out)
                st["mod"] = None
                return
            self.state[key] = {"sha": sha(mine), "mod": None, "size": len(mine)}
            self.log(f"{key}: saved to the workspace")


class Changed(Exception):
    """Studio has a newer version than the one a save started from (412)."""


class StudioApi:
    """Studio's /api/v1, as you (the token the hub gives this server: poldrix.token())."""

    def __init__(self):
        import httpx
        self.base = os.environ.get("POLDRIX_STUDIO_API", f"https://{os.environ['POLDRIX_DOMAIN']}/api/v1")
        self.h = httpx.Client(timeout=60)

    def _req(self, method, path, **kw):
        import poldrix
        r = self.h.request(method, self.base + path, headers={"Authorization": f"Bearer {poldrix.token()}", **kw.pop("headers", {})}, **kw)
        if r.status_code == 412:
            raise Changed()
        r.raise_for_status()
        return r

    def workspaces(self):
        return self._req("GET", "/workspaces").json()

    def files(self, pid):
        j = self._req("GET", f"/workspaces/{pid}/files").json()
        return bool(j.get("writable")), j.get("files") or []

    def read(self, pid, name):
        from urllib.parse import quote
        return self._req("GET", f"/workspaces/{pid}/files/{quote(name, safe='')}").content

    def write(self, pid, name, data, if_match):
        from urllib.parse import quote
        self._req("PUT", f"/workspaces/{pid}/files/{quote(name, safe='')}", content=data, headers={"If-Match": f'"{if_match}"'} if if_match else {})

    def delete(self, pid, name):
        from urllib.parse import quote
        self._req("DELETE", f"/workspaces/{pid}/files/{quote(name, safe='')}")


def main():
    import fcntl
    os.makedirs(ROOT, exist_ok=True)
    lock = open(os.path.join(ROOT, ".sync.lock"), "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)  # (one at a time: VS Code started again finds it running)
    except OSError:
        return
    s = Sync(StudioApi())
    while True:
        try:
            s.run_once()
        except Exception as e:                           # noqa: BLE001 — (Studio away, a token expiring: next round)
            s.log(f"round: {e}")
        time.sleep(EVERY)


if __name__ == "__main__":
    sys.exit(main())

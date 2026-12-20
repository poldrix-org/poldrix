"""notebookutils.fs: lakehouse Files (and local files) like Fabric's.

    ls(path) · exists(path) · head(path, max_bytes=65536) · put(path, content, overwrite=False)
    append(path, content, createFileIfNotExists=False) · mkdirs(path) · rm(path, recurse=False)
    cp(src, dest, recurse=False) · mv(src, dest, create_path=False, overwrite=False)

Paths: "Files/…" or "/lakehouse/default/Files/…" (the notebook's default lakehouse),
"<lakehouse>/Files/…", "abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<lakehouse>.Lakehouse/Files/…",
"file:/tmp/x" (this container). Tables aren't files here: use spark.read.table / lh.table.
"""
import os
import re
import shutil
from dataclasses import dataclass

import poldrix

_ABFSS = re.compile(r"^abfss://(?P<ws>[^@/]+)@[^/]+/(?P<lh>[^/]+?)(?:\.Lakehouse)?/(?P<rest>.*)$", re.I)


@dataclass
class FileInfo:
    path: str
    name: str
    size: int
    isDir: bool
    isFile: bool
    modifyTime: int = 0

    def __repr__(self):
        return f"FileInfo(path={self.path}, name={self.name}, size={self.size})"


class _Target:
    """Where a path points: a lakehouse's Files (fs + key) or a local path."""
    def __init__(self, path: str):
        p = str(path).strip()
        self.shown = p.rstrip("/")
        self.local = None
        lh_name, workspace, rest = None, None, None
        if p.startswith("file:"):
            self.local = re.sub(r"^file:(//)?", "", p) or "/"
            return
        m = _ABFSS.match(p)
        if m:
            lh_name, workspace, rest = m["lh"], m["ws"], m["rest"]
        elif p.startswith("/lakehouse/default/"):
            rest = p[len("/lakehouse/default/"):]
        elif p == "Files" or p.startswith(("Files/", "Tables/")) or p == "Tables":
            rest = p
        elif "/" in p and p.split("/", 2)[1] in ("Files", "Tables"):
            lh_name, rest = p.split("/", 1)
        else:
            raise ValueError(f"{path!r}: use Files/…, <lakehouse>/Files/…, abfss://… or file:/…")
        if rest.split("/", 1)[0] == "Tables":
            raise ValueError("Tables aren't files here (Iceberg): read them with spark.read.table(…) or lh.table(…)")
        if rest.split("/", 1)[0] != "Files":
            raise ValueError(f"{path!r}: only a lakehouse's Files/ can be used as files")
        self.rel = rest[len("Files"):].strip("/")
        if lh_name:
            try:
                self.lh = poldrix.lakehouse(lh_name, workspace=workspace)
            except LookupError:
                self.lh = poldrix.lakehouse(lh_name)          # a workspace id/name Fabric-style: by name
        else:
            self.lh = poldrix._resolved("lh")
        self.fs = self.lh.fs
        self.key = self.lh.file_key(self.rel).rstrip("/")

    def child(self, name: str) -> str:
        return f"{self.shown}/{name}"


def ls(path: str) -> list[FileInfo]:
    t = _Target(path)
    if t.local:
        return [FileInfo(t.child(e.name), e.name, e.stat().st_size if e.is_file() else 0, e.is_dir(), e.is_file(),
                         int(e.stat().st_mtime * 1000)) for e in os.scandir(t.local)]
    out = []
    for e in t.fs.ls(t.key, detail=True, refresh=True):
        name = e["name"].rstrip("/").rsplit("/", 1)[-1]
        d = e.get("type") == "directory"
        mt = e.get("LastModified")
        out.append(FileInfo(t.child(name), name, int(e.get("size") or 0), d, not d,
                            int(mt.timestamp() * 1000) if hasattr(mt, "timestamp") else 0))
    return sorted(out, key=lambda f: (not f.isDir, f.name.lower()))


def exists(path: str) -> bool:
    t = _Target(path)
    return os.path.exists(t.local) if t.local else t.fs.exists(t.key)


def head(path: str, max_bytes: int = 65536) -> str:
    t = _Target(path)
    with (open(t.local, "rb") if t.local else t.fs.open(t.key, "rb")) as f:
        return f.read(max_bytes).decode("utf-8", errors="replace")


def put(path: str, content: str, overwrite: bool = False) -> bool:
    t = _Target(path)
    if exists(path) and not overwrite:
        raise FileExistsError(f"{path} exists (overwrite=True replaces it)")
    data = content.encode() if isinstance(content, str) else bytes(content)
    if t.local:
        os.makedirs(os.path.dirname(t.local) or ".", exist_ok=True)
        with open(t.local, "wb") as f:
            f.write(data)
    else:
        with t.fs.open(t.key, "wb") as f:
            f.write(data)
    return True


def append(path: str, content: str, createFileIfNotExists: bool = False) -> bool:
    if not exists(path):
        if not createFileIfNotExists:
            raise FileNotFoundError(f"{path} doesn't exist (createFileIfNotExists=True makes it)")
        return put(path, content)
    old = _read_all(path)
    return put(path, old.decode("utf-8", errors="replace") + content, overwrite=True)


def mkdirs(path: str) -> bool:
    t = _Target(path)
    if t.local:
        os.makedirs(t.local, exist_ok=True)
    else:
        t.fs.makedirs(t.key, exist_ok=True)          # object storage: folders appear with their files
    return True


def rm(path: str, recurse: bool = False) -> bool:
    t = _Target(path)
    if t.local:
        if os.path.isdir(t.local):
            if not recurse:
                raise IsADirectoryError(f"{path} is a folder (recurse=True removes it)")
            shutil.rmtree(t.local)
        else:
            os.remove(t.local)
        return True
    if t.fs.isdir(t.key) and not recurse:
        raise IsADirectoryError(f"{path} is a folder (recurse=True removes it)")
    t.fs.rm(t.key, recursive=recurse)
    return True


def _read_all(path: str) -> bytes:
    t = _Target(path)
    with (open(t.local, "rb") if t.local else t.fs.open(t.key, "rb")) as f:
        return f.read()


def cp(src: str, dest: str, recurse: bool = False) -> bool:
    """Copy a file (or, with recurse, a folder) between any of the path forms."""
    s = _Target(src)
    is_dir = os.path.isdir(s.local) if s.local else s.fs.isdir(s.key)
    if is_dir:
        if not recurse:
            raise IsADirectoryError(f"{src} is a folder (recurse=True copies it)")
        for e in ls(src):
            cp(f"{src.rstrip('/')}/{e.name}", f"{dest.rstrip('/')}/{e.name}", recurse=True)
        return True
    d = _Target(dest)
    with (open(s.local, "rb") if s.local else s.fs.open(s.key, "rb")) as fin:
        if d.local:
            os.makedirs(os.path.dirname(d.local) or ".", exist_ok=True)
            fout = open(d.local, "wb")
        else:
            fout = d.fs.open(d.key, "wb")
        with fout:
            shutil.copyfileobj(fin, fout, 8 * 1024 * 1024)
    return True


def mv(src: str, dest: str, create_path: bool = False, overwrite: bool = False) -> bool:
    if exists(dest) and not overwrite:
        raise FileExistsError(f"{dest} exists (overwrite=True replaces it)")
    cp(src, dest, recurse=True)
    rm(src, recurse=True)
    return True


def mount(*_a, **_k):
    raise NotImplementedError("Mounts aren't available: use Files/… paths with notebookutils.fs, Spark or lh.fs")


unmount = getMountPath = mounts = mount

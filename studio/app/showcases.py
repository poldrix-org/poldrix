"""Showcases: finished examples on public data that anybody who may create workspaces imports with one click (Tours >
Showcases, MCP import_showcase).

Each is a folder of a workspace's own files (showcase_files/<slug>/, the format of definitions.py) and a showcase.json that
says what it is, where its data comes from and how heavy it is. An import makes a fresh workspace, gives the lakehouse a
name of its own (names are global), applies the files and starts the pipeline, which downloads the data, in full, from
its public source. Nothing about an import leaves the installation but those downloads; on a closed network
(POLDRIX_EXTERNAL_LINKS=off) there is no gallery."""
import functools
import json
from pathlib import Path

from . import db, helplinks
from .services import ApiError

HERE = Path(__file__).parent / "showcase_files"
ORDER = ("orbital-chokepoint", "solitude-shift", "resolution-half-life", "global-grid-rewiring", "book-the-6-am-flight", "ride-fare-split")
TOPS = ("files", "functions", "lakehouses", "notebooks", "pipelines", "queries", "reports", "semantic_models", "tables")


@functools.cache
def _all() -> dict[str, dict]:
    return {slug: json.loads((HERE / slug / "showcase.json").read_text()) for slug in ORDER}


def gallery() -> list[dict]:
    return list(_all().values()) if helplinks.external() else []


def one(slug: str) -> dict:
    if not helplinks.external():
        raise ApiError("Showcases load public data from the internet, and links outside this installation are off (POLDRIX_EXTERNAL_LINKS in .env).")
    if slug not in _all():
        raise ApiError(f"No showcase called {str(slug)[:60]!r}: {', '.join(_all())}.")
    return _all()[slug]


def files(slug: str) -> dict[str, bytes]:
    root = HERE / slug
    return {p.relative_to(root).as_posix(): p.read_bytes() for top in TOPS for p in sorted((root / top).rglob("*")) if p.is_file()}


async def server_memory() -> int | None:
    """The server's memory in bytes, or None when the collector doesn't say."""
    from . import status
    try:
        return (await status._cached("showcase-host", 300, lambda: status.collector("/v1/host")))["mem"]["total"]
    except (status.Unavailable, KeyError, TypeError):
        return None


def tight(s: dict, memory: int | None) -> str:
    """The warning for a showcase this server is small for, or ""."""
    if not memory or memory / 2**30 >= s["memory_gb"] * .9:               # (a 32 GB server has a little less than that to give)
        return ""
    return f"This server has {memory / 2**30:.1f} GB of memory. Importing works best from {s['memory_gb']} GB and can take long here."


async def start(user, slug: str) -> dict:
    """A fresh workspace for the showcase and the job that fills it: {pid, name, job}."""
    from . import jobs, services as svc
    s = one(slug)
    taken = {w["project-name"] for w in await svc.workspaces(user)}
    name, n = s["title"], 2
    while name in taken:
        name, n = f"{s['title']} ({n})", n + 1
    pid = await svc.create_workspace(user, name)
    jid = jobs.start(pid, "showcase", f"Import {s['title']}", f"/w/{pid}", user.username, lambda: fill(user, pid, name, slug))
    return {"pid": pid, "name": name, "job": jid}


async def fill(user, pid: str, name: str, slug: str) -> str:
    from . import branch, definitions as df, localgit, nativereports as nr, pipelines as pl, services as svc
    s = one(slug)
    lakehouse = f"{s['lakehouse']}_{pid.replace('-', '')[-6:]}"
    await svc.create_lakehouse(user, pid, lakehouse)
    user = await branch._fresh(user)
    mine = df.renamed(files(slug), {s["lakehouse"]: lakehouse})
    reports = {p: d for p, d in mine.items() if p.startswith("reports/")}
    log = await df.apply(user, pid, name, {p: d for p, d in mine.items() if p not in reports})
    for path, data in reports.items():                                     # (Studio's own reports, whichever engine new ones get here)
        try:
            nr.apply_definition(user, pid, df.split(path)[1], json.loads(data))
        except (ApiError, KeyError, ValueError, TypeError) as e:
            log.append({"path": path, "ok": False, "message": str(e) or type(e).__name__})
    bad = [x for x in log if not x["ok"]]
    if bad:
        raise ApiError("Some of it couldn't be made: " + "; ".join(f"{x['path']}: {x['message']}" for x in bad[:6]))
    localgit.touched(pid, user.username, user.sub)
    p = db.q("select id from pipelines where project_id=? and name=?", pid, s["pipeline"])
    await pl.launch(pl.get(pid, p[0]["id"]), user)
    return f"The workspace is ready. Its pipeline {s['pipeline']} now loads the data ({s['download']}); the report fills when it's done."

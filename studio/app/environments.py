"""Python environments of a workspace (Fabric: Environment items).

requirements.txt is the workspace's own: every notebook and script step without another choice gets it. Besides it a workspace
can have named ones, so one model's packages don't move another's: env-<name>.txt holds what somebody asked for, and
env-<name>.lock the exact versions that came of it, written by the first run or notebook that installed it. From then on
everybody gets those versions, until the requirements change or somebody asks for newer ones (relock). Both are workspace
files, so they travel with Git, exports and stages.

Kept ready: the first pipeline run that installs a locked environment stores the result (ARCHIVES), and later runs unpack it
instead of installing. The lock's format and its digest are images/notebook/poldrix_envs.py's; Studio only looks."""
import hashlib
import re

from . import nbstore, objstore
from .services import ApiError

NAME = re.compile(r"^[a-z][a-z0-9-]{0,39}$")
KEY = re.compile(r"^[0-9a-f]{16}$")
ARCHIVES = "_studio/environments"
OPTIONS = ("--index-url", "--extra-index-url")
DEFAULT = "requirements-txt"                               # (the workspace's requirements.txt, among the archives)
MAX = 200                                                  # (lines)


def named(name: str) -> str:
    name = (name or "").strip()
    if not NAME.match(name):
        raise ApiError("Environment name: lower-case letters, digits and -, starting with a letter (at most 40), such as churn-lgbm.")
    if name == DEFAULT:
        raise ApiError(f"{DEFAULT} is where the workspace's own requirements.txt is kept ready: pick another name.")
    return name


def files(name: str) -> tuple[str, str]:
    return f"env-{name}.txt", f"env-{name}.lock"


def clean(text: str) -> str:
    """Requirements as they're kept: packages and index addresses only (no -r, -e or other pip options)."""
    lines = [ln.strip() for ln in (text or "").splitlines()]
    for ln in lines:
        if ln.startswith("-") and not ln.startswith(OPTIONS):
            raise ApiError(f"Only package requirements (and index URLs) are allowed: {ln[:100]!r}")
    if len(lines) > MAX:
        raise ApiError(f"At most {MAX} lines.")
    return "\n".join(lines).strip() + "\n"


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:16]


async def _text(pid: str, file: str) -> str:
    try:
        return (await nbstore.read(pid, file))[0].decode()
    except FileNotFoundError:
        return ""


def locked(requirements: str, lock: str) -> list[str]:
    """The exact packages of a lock made for these requirements, [] when there's none (yet, or for an earlier text)."""
    first, _, rest = lock.partition("\n")
    if not first.startswith(f"# locked for {digest(requirements)} "):
        return []
    return [ln for ln in rest.splitlines() if ln.strip() and not ln.startswith(("#", "-"))]


async def listing(pid: str) -> list[dict]:
    """[{name, requirements, packages, locked}] of the named environments."""
    out = []
    for f in await nbstore.list_files(pid):
        m = re.fullmatch(r"env-([a-z][a-z0-9-]{0,39})\.txt", f["name"])
        if m:
            text = await _text(pid, f["name"])
            got = locked(text, await _text(pid, files(m[1])[1]))
            out.append({"name": m[1], "requirements": text.strip(), "packages": got, "locked": bool(got)})
    return out


async def save(pid: str, name: str, text: str, by: str = "", relock: bool = False) -> dict:
    """Make or change a named environment. relock: resolve the versions again, with the same requirements."""
    name, text = named(name), clean(text)
    if not any(ln and not ln.startswith(("#", "-")) for ln in text.splitlines()):
        raise ApiError("At least one package.")
    txt, lock = files(name)
    before = await _text(pid, txt)
    if text != before:
        await nbstore.write(pid, txt, text.encode(), by=by)
    if (relock or text != before) and await _text(pid, lock):
        await nbstore.write(pid, lock, b"", by=by)          # (empty: the next that needs it resolves and writes it)
    return next(e for e in await listing(pid) if e["name"] == name)


async def remove(user, pid: str, name: str):
    """Delete a named environment (to the recycle bin), unless a pipeline's step uses it."""
    from . import pipelines as pl, recycle
    name = named(name)
    have = {f["name"] for f in await nbstore.list_files(pid)}
    txt, lock = files(name)
    if txt not in have:
        raise ApiError(f"There's no environment called {name} in this workspace.")
    users = [p["name"] for p in pl.list_for(pid) if any(s.get("environment") == name for s in pl.all_steps(p["steps"]))]
    if users:
        raise ApiError(f"{name} is used by {', '.join(users[:5])}{' and more' if len(users) > 5 else ''}: pick another environment there first.")
    for f in (txt, lock):
        if f in have:
            await recycle.file(pid, f, user)
    await objstore.delete_prefix(f"{ARCHIVES}/{pid}/{name}/")


# ── kept ready ────────────────────────────────────────────────────────────────────────────────────────────────────────
def _archive(pid: str, name: str, key: str) -> str:
    if not KEY.match(key):
        raise ApiError("not an environment's key")
    return f"{ARCHIVES}/{pid}/{name if name == DEFAULT else named(name)}/{key}.tar.gz"


async def archive(pid: str, name: str, key: str):
    """The stored copy, as objstore.stream gives it (None: there's none)."""
    k = _archive(pid, name, key)
    return await objstore.stream(k) if await objstore.exists(k) else None


async def keep_archive(pid: str, name: str, key: str, chunks):
    """Store a copy; the ones of earlier locks go."""
    k = _archive(pid, name, key)
    await objstore.put_stream(k, chunks)
    for old in await objstore.keys_under(f"{ARCHIVES}/{pid}/{name}/"):
        if old != k:
            await objstore.delete(old)


async def forget_workspace(pid: str):
    await objstore.delete_prefix(f"{ARCHIVES}/{pid}/")


# ── what an ML run records (images/notebook/poldrix_runrecord.py) ─────────────────────────────────────────────────────
def run_facts(pid: str, notebook: str = "", sha: str = "", ai: bool = False) -> dict:
    """What Studio knows for a run's record: the notebook's version (that of `sha`, else the last saved) and Git commit, and the
    AI functions' model with its last check."""
    from . import aievals, db, gitsync, nbversions
    out: dict = {}
    if notebook:
        vs = nbversions.list_for(pid, notebook)
        hit = db.q("select id, at, by from nb_versions where project_id=? and name=? and hash=? order by id desc limit 1", pid, notebook, sha) if sha else []
        v = hit[0] if hit else vs[0] if vs and not sha else None
        out["notebook"] = {"version": v["id"], "saved_at": v["at"], "by": v["by"]} if v else {}
        x = gitsync.link(pid)
        if x and x.get("head"):
            out["git"] = {"commit": x["head"], "branch": x["branch"], "changed_since": bool(v and v["at"] > (x["synced"] or 0))}
    if ai:
        r = aievals.latest("functions")
        out["ai"] = {"model": aievals.model_name("functions"),
                     **({"eval": {"passed": r["passed"], "total": r["total"], "model": r["model"], "at": r["at"]}} if r and r["total"] else {})}
    return out

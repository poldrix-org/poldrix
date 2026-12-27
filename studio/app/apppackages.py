"""Approved packages for apps and for user data functions: what they may import beyond what their image has (apps:
Streamlit, pandas, numpy, Altair, Plotly, pyarrow; functions: pandas, numpy, python-dateutil, pydantic), each approved by a
platform admin. Each target ("apps" | "functions") has its own list, folder and volume, resolved against its own image.

- Apps and functions run without network, so a package is installed ahead: Studio runs pip (wheels only: nothing is
  built, no setup code runs) into a folder of its own on the app-packages volume (functions: fn-packages), which the apps
  (functions) service mounts read-only and adds to every app's (call's) sys.path AFTER its own packages: an approved
  package can't replace one the image has (pandas, numpy...). What the image has pins the versions (a package that needs
  another numpy is refused, saying so).
- Then it's tried: a small app (function) that imports it runs in that sandbox; only a package that imports there is
  approved.
- The image's packages and modules come from its service (base.json, written when it starts).
- The code is checked against what's there: an import of something not installed says so (appguides.problems,
  udf.problems).
"""
import asyncio
import json
import logging
import os
import re
import shutil
import sys
import time

from . import background, db
from .services import ApiError

log = logging.getLogger("studio.apppackages")
DIR, BASE = "/srv/app-packages", "/run/poldrix-apps/base.json"
FN_DIR, FN_BASE = "/srv/fn-packages", "/run/poldrix-fn/base.json"
TARGETS = ("apps", "functions")
SHOWN = ("streamlit", "pandas", "numpy", "altair", "plotly", "pyarrow")      # (what apps have by themselves, the ones people ask about)
SCHEMA = """
create table if not exists app_packages (name text primary key, version text, modules text, status text, error text,
  bytes integer, by text, at real);
create table if not exists function_packages (name text primary key, version text, modules text, status text, error text,
  bytes integer, by text, at real);
"""
NAME = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9._-]{0,98}[A-Za-z0-9])?$")
VERSION = re.compile(r"^[0-9][0-9A-Za-z.+!-]{0,40}$")
MAX_BYTES, PIP_SECONDS = 600 * 2**20, 600
_installing: set[tuple[str, str]] = set()             # (target, name)


def _t(target: str) -> dict:
    """Where a target's packages live (read when asked, so tests can point them elsewhere)."""
    if target == "apps":
        return {"dir": DIR, "base": BASE, "table": "app_packages", "what": "apps", "own": {"poldrix_app"}}
    if target == "functions":
        return {"dir": FN_DIR, "base": FN_BASE, "table": "function_packages", "what": "functions", "own": {"fabric"}}
    raise ApiError("Packages are for apps or functions.")


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        for t in TARGETS:
            c.execute(f"update {_t(t)['table']} set status='failed', error='Studio restarted while installing it: approve it again.' where status='installing'")


def norm(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def base(target: str = "apps") -> dict:
    """{"packages": {name: version}, "modules": [...], "stdlib": [...]} of the target's image ({} until its service wrote it)."""
    try:
        with open(_t(target)["base"]) as f:
            b = json.load(f)
        return b if isinstance(b, dict) else {}
    except (OSError, ValueError):
        return {}


def approved(target: str = "apps") -> list[dict]:
    return [{**r, "modules": json.loads(r["modules"] or "[]")} for r in db.q(f"select * from {_t(target)['table']} order by name collate nocase")]


def modules(target: str = "apps") -> set[str] | None:
    """Every top-level module an app (a function) may import, or None when it isn't known (its service hasn't said)."""
    b = base(target)
    if not b.get("modules"):
        return None
    out = set(b["modules"]) | set(b.get("stdlib") or []) | _t(target)["own"]
    for p in approved(target):
        if p["status"] == "ok":
            out |= set(p["modules"])
    return out


def for_prompt(target: str = "apps") -> str:
    """For the app builder (an author of functions): what's approved beyond the image."""
    ok = [p for p in approved(target) if p["status"] == "ok"]
    return (f"Also approved for {_t(target)['what']} (import them as usual): " + ", ".join(f"{p['name']} {p['version']} (import {', '.join(p['modules'][:3])})" for p in ok) + ".") if ok else ""


def approve(name: str, version: str, who: str, target: str = "apps") -> dict:
    """Start installing name==version (latest when no version): installed, tried, then approved (or failed, saying why)."""
    t = _t(target)
    name, version = (name or "").strip(), (version or "").strip()
    if not NAME.match(name):
        raise ApiError("A package's name as on PyPI, e.g. scikit-learn.")
    if version and not VERSION.match(version):
        raise ApiError("A version like 1.5.2 (or nothing: the latest).")
    have = {norm(k): v for k, v in (base(target).get("packages") or {}).items()}
    if norm(name) in have:
        raise ApiError(f"{name} {have[norm(name)]} is in the {t['what']} image already: nothing to approve.")
    if not base(target):
        raise ApiError(f"The {t['what']} service hasn't said what it has yet: try again in a minute.")
    if (target, norm(name)) in _installing:
        raise ApiError(f"{name} is being installed already.")
    was = db.q(f"select version, modules, bytes, by, at from {t['table']} where name=? and status='ok'", norm(name))
    db.x(f"insert or replace into {t['table']} (name, version, modules, status, error, bytes, by, at) values (?,?,?,?,?,?,?,?)",
         norm(name), version, "[]", "installing", "", 0, who, time.time())
    _installing.add((target, norm(name)))
    background.start(_install(norm(name), version, target, was[0] if was else None))
    return next(p for p in approved(target) if p["name"] == norm(name))


def remove(name: str, target: str = "apps"):
    t, n = _t(target), norm(name)
    if (target, n) in _installing:
        raise ApiError(f"{name} is being installed: wait until it's done.")
    if not NAME.match(n):
        raise ApiError("No such package.")
    shutil.rmtree(os.path.join(t["dir"], n), ignore_errors=True)
    db.x(f"delete from {t['table']} where name=?", n)


def _size(d: str) -> int:
    return sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(d) for f in fs if not os.path.islink(os.path.join(r, f)))


def _drop_base(target: str, have: dict[str, str]):
    """What pip put in the folder that the image has already (its dependencies): removed, so the image's copy is the one used."""
    for di in [x for x in os.listdir(target) if x.endswith(".dist-info")]:
        dist = norm(di[:-len(".dist-info")].rsplit("-", 1)[0])
        if dist not in have:
            continue
        try:
            with open(os.path.join(target, di, "RECORD")) as f:
                files = [line.split(",", 1)[0] for line in f if line.strip()]
        except OSError:
            files = []
        for rel in files:
            p = os.path.normpath(os.path.join(target, rel))
            if p.startswith(target + os.sep) and os.path.isfile(p):
                os.unlink(p)
        shutil.rmtree(os.path.join(target, di), ignore_errors=True)
    for root, dirs, files in os.walk(target, topdown=False):               # (folders left empty)
        if root != target and not os.listdir(root) and not root.endswith(".dist-info"):
            os.rmdir(root)


def _top_modules(target: str) -> list[str]:
    out = set()
    for x in os.listdir(target):
        if x.endswith((".dist-info", ".data")) or x in ("bin", "__pycache__") or x.startswith("."):
            continue
        if os.path.isdir(os.path.join(target, x)) and re.match(r"^[A-Za-z_]\w*$", x):
            out.add(x)
        elif re.match(r"^[A-Za-z_]\w*(\.cpython-[^.]+)?\.(py|so)$", x):
            out.add(x.split(".", 1)[0])
    return sorted(out)


async def _trial(target: str, mods: list[str]) -> str:
    """Imports the modules in the target's sandbox: "" when they import, else why not."""
    if target == "apps":
        from . import apps
        code = "import streamlit as st\n" + "".join(f"import {m}\n" for m in mods) + "st.write('ok')\n"
        t = await apps.trial(code)
        return t["exceptions"][0]["message"][:400] if t.get("exceptions") else ""
    from . import udf
    t = await udf.trial(mods)
    return str(t["error"])[:400] if "error" in t else ""


async def _install(name: str, version: str, target: str = "apps", was: dict | None = None):
    """was: the version installed before (an upgrade). One that fails before replacing it leaves it installed, and the list
    says so (that version, ok, with why the upgrade failed), so what's listed is what apps can import."""
    t = _t(target)
    stage, final = os.path.join(t["dir"], f".staging-{name}"), os.path.join(t["dir"], name)
    err, mods, size, got = "", [], 0, version
    try:
        os.makedirs(t["dir"], exist_ok=True)
        shutil.rmtree(stage, ignore_errors=True)
        b = base(target)
        have = {norm(k): v for k, v in (b.get("packages") or {}).items()}
        pins = os.path.join(t["dir"], ".pins.txt")
        with open(pins, "w") as f:
            f.write("".join(f"{k}=={v}\n" for k, v in sorted(have.items())))
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "pip", "install", "--target", stage, "--only-binary=:all:", "--no-cache-dir", "--disable-pip-version-check",
            "--no-input", "--progress-bar", "off", "-c", pins, f"{name}=={version}" if version else name,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT, env={**os.environ, "PIP_NO_COLOR": "1"})
        try:
            out, _ = await asyncio.wait_for(proc.communicate(), PIP_SECONDS)
        except asyncio.TimeoutError:
            proc.kill()
            raise ApiError("pip took longer than 10 minutes.") from None
        if proc.returncode != 0:
            lines = [ln for ln in out.decode(errors="replace").splitlines() if ln.startswith("ERROR") or "conflict" in ln.lower() or "requires" in ln.lower()]
            raise ApiError("pip couldn't install it: " + (" ".join(lines)[-600:] or "no wheel for this platform, or no such version") + ".")
        di = next((x for x in os.listdir(stage) if x.endswith(".dist-info") and norm(x[:-10].rsplit("-", 1)[0]) == name), None)
        got = di[:-10].rsplit("-", 1)[1] if di else version
        _drop_base(stage, have)
        mods, size = _top_modules(stage), _size(stage)
        if size > MAX_BYTES:
            raise ApiError(f"It's {size // 2**20} MB with what it needs: more than {MAX_BYTES // 2**20} MB.")
        theirs = set(b.get("modules") or []) | t["own"]          # (a module the image has comes first on sys.path: this one would never load)
        if not [m for m in mods if m not in theirs]:
            raise ApiError("It has no module to import" + (f" of its own ({', '.join(mods)[:200]}: the {t['what']} image's own come first)." if mods else "."))
        mods = [m for m in mods if m not in theirs]
        shutil.rmtree(final, ignore_errors=True)
        os.rename(stage, final)
        for root, dirs, files in os.walk(final):        # (readable by the apps' (calls') users, changeable by none)
            os.chmod(root, 0o755)
            for f in files:
                os.chmod(os.path.join(root, f), 0o644)
        why = await _trial(target, mods[:6])
        if why:
            shutil.rmtree(final, ignore_errors=True)
            raise ApiError(f"It installed, but doesn't import in the {t['what']} sandbox: {why}")
    except ApiError as e:
        err = str(e)
    except Exception as e:                                 # noqa: BLE001
        err = f"Installing failed: {e!r}"[:600]
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        _installing.discard((target, name))
    if err and was and os.path.isdir(final):              # (the upgrade failed; the version before is still there, and used)
        err = f"Upgrading to {version or 'the latest version'} failed, so {was['version']} is still installed: {err}"[:900]
        db.x(f"update {t['table']} set version=?, modules=?, status='ok', error=?, bytes=?, by=?, at=? where name=?",
             was["version"], was["modules"], err, was["bytes"], was["by"], was["at"], name)
        log.info("%s package %s: %s", target, name, err)
        return
    if err:
        shutil.rmtree(final, ignore_errors=True)            # (a failed one isn't importable: the list and the folder agree)
    db.x(f"update {t['table']} set version=?, modules=?, status=?, error=?, bytes=?, at=? where name=?",
         got or "", json.dumps(mods), "failed" if err else "ok", err, size, time.time(), name)
    log.info("%s package %s %s: %s", target, name, got, err or "ok")

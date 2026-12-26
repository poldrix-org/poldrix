"""Named Python environments, installed: shared by poldrix.environment(name=…) in notebooks and by pipeline runs
(poldrix_pipelines), so both lock and install them the same way. Studio's side: studio/app/environments.py. Standard library only."""
import ast
import hashlib
import json
import platform
import re

PYTHON = ".".join(platform.python_version_tuple()[:2])


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def files(name: str) -> tuple[str, str]:
    return f"env-{name}.txt", f"env-{name}.lock"


def _options(requirements: str) -> list[str]:
    return [ln for ln in requirements.splitlines() if ln.startswith("-")]


def lock_text(requirements: str, frozen: str) -> str:
    """The lock: which requirements and Python it's for, their index addresses, and `pip freeze` of what was installed."""
    got = sorted({ln.strip() for ln in frozen.splitlines() if ln.strip() and not ln.startswith(("#", "-"))}, key=str.lower)
    return "\n".join([f"# locked for {digest(requirements)} · python {PYTHON}", *_options(requirements), *got]) + "\n"


def usable(requirements: str, lock: str) -> bool:
    """Is this lock for these requirements and this Python?"""
    lines = lock.splitlines()
    return bool(lines) and lines[0] == f"# locked for {digest(requirements)} · python {PYTHON}" and any(ln and not ln.startswith(("#", "-")) for ln in lines)


def key(lock: str) -> str:
    """What an installed copy is of: the lock, on this kind of machine."""
    return digest(f"{lock}\n{platform.machine()}")


def pip_install(python: str, target: str, file: str, locked: bool) -> list[str]:
    """The pip command that installs a requirements or lock file into `target` (a lock lists everything: nothing is resolved)."""
    return [python, "-m", "pip", "install", "--quiet", "--disable-pip-version-check", "--no-cache-dir", "--target", target,
            *(["--no-deps"] if locked else []), "-r", file]


def pip_freeze(python: str, target: str) -> list[str]:
    return [python, "-m", "pip", "freeze", "--disable-pip-version-check", "--path", target]


def asked_for(content: bytes, notebook: bool = True) -> str:
    """The environment a notebook (or script) picks itself: the first poldrix.environment(name="…") in its code, or ""."""
    if b"environment(" not in content:
        return ""
    try:
        text = content.decode()
        cells = [text] if not notebook else [
            "".join(c["source"]) if isinstance(c.get("source"), list) else c.get("source") or ""
            for c in json.loads(text).get("cells", []) if c.get("cell_type") == "code"]
    except (ValueError, AttributeError, KeyError):
        return ""
    for cell in cells:
        try:                                               # (IPython's own lines aren't Python)
            tree = ast.parse("\n".join("" if re.match(r"\s*[%!]", ln) else ln for ln in cell.splitlines()))
        except (SyntaxError, ValueError):
            continue
        for n in ast.walk(tree):
            if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "environment" \
                    and isinstance(n.func.value, ast.Name) and n.func.value.id == "poldrix":
                for k in n.keywords:
                    if k.arg == "name" and isinstance(k.value, ast.Constant) and isinstance(k.value.value, str):
                        return k.value.value
    return ""

"""Helpers for the unit tests: where the repository is, and its files.

The tests run in two layouts, and the same rule finds the repository in both: it is two folders above this file.
- A checkout: this file is <repo>/tests/unit/support.py, Studio is <repo>/studio, the stack is <repo>/deploy, ...
- scripts/check.sh's container: the repository's folders are mounted under /srv (tests/unit at /srv/studio/tests,
  studio/app at /srv/studio/app, deploy/ at /srv/deploy, images/ at /srv/images, ...), so /srv takes the repo's place.
  The one difference: tests/fixtures is mounted at /srv/test-fixtures, which repo_path() knows.
POLDRIX_REPO overrides it, for a layout of your own.

A file a test is about that isn't there fails the test (it doesn't skip): a skip would be a test that never ran."""
import os
from pathlib import Path

import pytest

REPO = Path(os.environ.get("POLDRIX_REPO") or Path(__file__).resolve().parents[2])

# (the container mounts a few things at a place of their own; the checkout's path first)
_MOUNTED_ELSEWHERE = {"tests/fixtures": "test-fixtures"}


def repo_path(rel: str, *, must_exist: bool = True) -> Path:
    """The repository's file or folder `rel` ("deploy/init.sh", "images/notebook"). Fails the calling test (or, at a
    module's top level, the module's collection) when it isn't there, saying what's missing, unless must_exist=False."""
    rel = rel.strip("/")
    candidates = [REPO / rel]
    for prefix, mounted in _MOUNTED_ELSEWHERE.items():
        if rel == prefix or rel.startswith(prefix + "/"):
            candidates.append(REPO / (mounted + rel[len(prefix):]))
    for p in candidates:
        if p.exists():
            return p
    if must_exist:
        pytest.fail(f"{rel} isn't in the repository at {REPO}: the unit tests need the whole repository "
                    f"(scripts/check.sh mounts it; POLDRIX_REPO points elsewhere)", pytrace=False)
    return candidates[0]


RUNNER = "images/pipelines/poldrix_pipelines/__init__.py"


def runner_functions(names, ns: dict | None = None, path: str = RUNNER) -> dict:
    """The named top-level functions of a module the tests can't import (the pipeline runner reads its settings from the
    environment at import), compiled
    into `ns` (the globals they need: json, re, constants) and returned. A name that isn't there fails the test."""
    import ast
    ns = {} if ns is None else ns
    body = [n for n in ast.parse(repo_path(path).read_text()).body if isinstance(n, ast.FunctionDef) and n.name in names]
    missing = set(names) - {n.name for n in body}
    if missing:
        pytest.fail(f"{path} has no {', '.join(sorted(missing))}", pytrace=False)
    exec(compile(ast.Module(body=body, type_ignores=[]), path, "exec"), ns)
    return ns

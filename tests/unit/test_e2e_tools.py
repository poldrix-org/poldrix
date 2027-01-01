# SPDX-License-Identifier: AGPL-3.0-only
"""The tools around the end-to-end suite: what counts as a new failure, and what may be released."""
import importlib.util
import time
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
if not (SCRIPTS / "nightly-e2e.py").exists():
    pytest.skip("only in a checkout", allow_module_level=True)


def load(name):
    spec = importlib.util.spec_from_file_location(name.replace("-", "_"), SCRIPTS / f"{name}.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def r(result, first="", ms=None):
    return {"result": result, "first": first, "passed": 3, "minutes": 1, **({"ms": ms} if ms else {})}


def test_compare_names_only_what_changed():
    n = load("nightly-e2e")
    before = {"sections": {"a": r("passed"), "b": r("failed", "✗ x"), "c": r("failed", "✗ y"), "p": r("passed", ms={"home": 200, "table": 100})}}
    now = {"sections": {"a": r("failed", "✗ new"), "b": r("failed", "✗ x"), "c": r("flaky"), "u": r("untested"), "p": r("passed", ms={"home": 600, "table": 190, "other": 900})}}
    d = n.compare(now, before)
    assert d == {"new": ["a: ✗ new"], "still": ["b: ✗ x"], "fixed": ["c"], "slower": ["home: 200 → 600 ms"]}
    subject, text = n.report({**now, "commit": "f" * 40, "same_studio": True, "minutes": 46}, d, "test")
    assert subject == "Poldrix tests: 1 new failure" and "2 failed, 1 not tested" in text and "u: " in text


def test_every_section_is_found_without_running_the_suite(tmp_path):
    m = load("e2e-parallel")
    (tmp_path / "tests").mkdir()
    (tmp_path / "tests/studio_e2e.py").write_text('import nothing_like_this\nSECTIONS = ["a", "b"]\nEXTRA = ["long_run", "c",  # why\n "a"]\n')
    m.ROOT = str(tmp_path)
    assert m.every_section() == ["a", "b", "c"]


def test_only_a_full_pass_of_this_very_commit_may_be_released():
    p = load("release-check").problems
    good = {"commit": "a" * 40, "changed": False, "complete": True, "same_studio": True, "started": time.time(), "sections": {"x": r("passed"), "y": r("flaky")}}
    assert p(good, "a" * 40, set()) == []
    assert p(good, "b" * 40, set()) and p({**good, "changed": True}, "a" * 40, set()) and p({**good, "complete": False}, "a" * 40, set())
    assert p({**good, "same_studio": False}, "a" * 40, set()) and p({**good, "started": time.time() - 9 * 86400}, "a" * 40, set()) and p({**good, "sections": {}}, "a" * 40, set())
    assert p({**good, "sections": {"x": r("failed")}}, "a" * 40, {"x"})
    late = {**good, "sections": {"x": r("untested")}}
    assert p(late, "a" * 40, set()) and not p(late, "a" * 40, {"x"})


def test_a_second_run_s_sections_replace_the_first_s():
    """SQL Server's sections run last, on their own: "can't be tested" in the first part gives way to their result."""
    now = load("nightly-e2e").merged({"commit": "f", "complete": True, "minutes": 50, "sections": {"a": r("passed"), "sql_server": r("untested")}},
                                     {"complete": False, "minutes": 3.5, "sections": {"sql_server": r("passed")}})
    assert now["complete"] and now["minutes"] == 53.5 and [x["result"] for x in now["sections"].values()] == ["passed", "passed"]

"""Unit tests for scripts/diff_cover.py (diff parsing and changed-line coverage gating)."""
import importlib.util
import sys
from pathlib import Path

import pytest


def _load_diff_cover():
    for base in (Path("/srv/scripts"), Path(__file__).resolve().parents[2] / "scripts"):
        if (base / "diff_cover.py").exists():
            spec = importlib.util.spec_from_file_location("poldrix_diff_cover", base / "diff_cover.py")
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            return mod
    pytest.skip("scripts/diff_cover.py not mounted")


def test_parse_diff_added_lines():
    dc = _load_diff_cover()
    sample = "\n".join([
        "diff --git a/studio/app/gateway.py b/studio/app/gateway.py",
        "--- a/studio/app/gateway.py",
        "+++ b/studio/app/gateway.py",
        "@@ -10,0 +11,3 @@ def foo():",
        "+a = 1",
        "+b = 2",
        "+c = 3",
        "@@ -40,2 +43,0 @@ def old():",
        "-deleted",
        "-lines",
        "@@ -50 +51 @@ def single():",
        "+x = 9",
    ])
    got = dc.parse_diff_added_lines(sample)
    assert got == {"studio/app/gateway.py": {11, 12, 13, 51}}


def test_evaluate_diff_coverage_normalizes_paths_and_thresholds():
    dc = _load_diff_cover()
    cov = {
        "files": {
            "/srv/studio/app/gateway.py": {"executed_lines": [11, 12, 51], "missing_lines": [13]},
            "/srv/scripts/deploy.py": {"executed_lines": [5], "missing_lines": []},
            "/srv/tests/unit/test_x.py": {"executed_lines": [1], "missing_lines": [2]},
        }
    }
    changed = {
        "studio/app/gateway.py": {11, 12, 13, 14, 51},  # line 14 is blank/comment (non-executable)
        "scripts/deploy.py": {5},
        "tests/unit/test_x.py": {1, 2},                # outside tracked prefixes
    }
    covered, total, details = dc.evaluate_diff_coverage(cov, changed)
    assert covered == 4 and total == 5
    assert details["studio/app/gateway.py"] == (3, 4, [13])
    assert details["scripts/deploy.py"] == (1, 1, [])
    assert "tests/unit/test_x.py" not in details

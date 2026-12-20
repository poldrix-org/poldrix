"""No function is defined twice at the top of a module of Studio's: a later one silently replaces the first (a sync helper
replaced by an async one of the same name makes its callers fail with an empty error)."""
import ast
from collections import Counter
from support import repo_path

ROOT = repo_path("studio/app")


def test_no_duplicate_top_level_functions():
    files = sorted(ROOT.rglob("*.py"))
    assert any(f.name == "mcp_server.py" for f in files) and any(f.name == "main.py" for f in files)
    twice = []
    for f in files:
        names = Counter(n.name for n in ast.parse(f.read_text()).body
                        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)))
        twice += [f"{f.relative_to(ROOT)}: {n}" for n, k in names.items() if k > 1]
    assert twice == []

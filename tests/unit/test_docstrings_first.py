"""A function's description is its first statement, so Python keeps it as the docstring (help(), editors, tools): a text
written after an import or an assignment is a string that's thrown away."""
import ast

from support import REPO


def test_no_docstring_comes_after_a_statement():
    late = []
    for f in sorted((REPO / "studio" / "app").rglob("*.py")):
        for n in ast.walk(ast.parse(f.read_text())):
            if not isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) or ast.get_docstring(n) is not None:
                continue
            for s in n.body[1:4]:
                if isinstance(s, ast.Expr) and isinstance(s.value, ast.Constant) and isinstance(s.value.value, str):
                    late.append(f"{f.relative_to(REPO)}:{s.lineno} {n.name}")
                    break
    assert late == []

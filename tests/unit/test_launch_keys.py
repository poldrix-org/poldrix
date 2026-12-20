"""Every setting a step can hold reaches the run: a field of the runner's StepConfig that Studio stores but never sends is
silently ignored (as a mirror's table list and the Copy step's leading_zeros once were)."""
import ast

from app import pipelines as pl
from support import repo_path

RUNNER = repo_path("images/pipelines/poldrix_pipelines/__init__.py")


def _runner_fields() -> set[str]:
    tree = ast.parse(RUNNER.read_text())
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "StepConfig")
    return {n.target.id for n in cls.body if isinstance(n, ast.AnnAssign) and isinstance(n.target, ast.Name)}


def test_every_stored_step_setting_is_launched():
    sent = {"kind", "name", "inner", "after", "idempotent", *pl.LAUNCH_KEYS, *pl.LAUNCH_IF_SET, *pl.STEP_INTS}
    stored = set(pl.STEP_KEYS)
    missing = (stored & _runner_fields()) - sent
    assert not missing, f"stored and known to the runner, but never sent to a run: {sorted(missing)}"


def test_set_values_are_sent():
    st = pl._launch_step({"kind": "mirror", "connection": "erp", "tables": "a,b"}, "m")
    assert st["tables"] == "a,b"
    st = pl._launch_step({"kind": "copy", "source_url": "Files/x.csv", "leading_zeros": "number"}, "c")
    assert st["leading_zeros"] == "number"
    assert "tables" not in pl._launch_step({"kind": "copy"}, "c")

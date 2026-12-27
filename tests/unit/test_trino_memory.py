"""Trino reads a few files at once, by its memory (scripts/sizes.py), whatever the number of CPU cores: its default (4 per core) filled a query's memory on a wide table."""
from support import repo_path


def test_files_read_at_once_dont_grow_with_the_cores():
    conf = dict(ln.split("=", 1) for ln in repo_path("deploy/trino-config.properties").read_text().splitlines() if "=" in ln)
    assert conf["task.min-drivers"] == "${TRINO_MIN_DRIVERS:-8}" and conf["task.min-drivers-per-task"] == "1"
    import sys
    sys.path.insert(0, str(repo_path("scripts/sizes.py").parent))
    import sizes
    assert {sizes.defaults(16, cores)["TRINO_MIN_DRIVERS"] for cores in (4, 12, 64)} == {"8"}

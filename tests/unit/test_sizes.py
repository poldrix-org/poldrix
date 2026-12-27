"""The memory and CPU settings that follow the server (scripts/sizes.py) and how they reach the stack: a 16 GB server keeps
the values it always had, a bigger one gets more, .env wins, and the sum never promises more than the server has."""
import sys
from pathlib import Path

import pytest
import yaml

SCRIPTS, COMPOSE = Path("/srv/scripts"), Path("/srv/compose.yaml")
pytestmark = pytest.mark.skipif(not (SCRIPTS / "sizes.py").exists(), reason="scripts not mounted")
ENV = {"TLS_MODE": "http", "NOTEBOOKS_USER_SUBDOMAINS": "false"}


@pytest.fixture
def sz():
    sys.path.insert(0, str(SCRIPTS))
    import sizes
    return sizes


def test_16_gb_keeps_what_compose_says(sz):
    text = COMPOSE.read_text() + (COMPOSE.parent / "deploy/trino-config.properties").read_text()
    for cores in (4, 8):
        for k, v in sz.defaults(15.6, cores).items():
            assert f"${{{k}:-{v}}}" in text, (k, v)
    assert sz.defaults(7.7, 4) == sz.defaults(15.6, 4)            # (smaller: the least that works)


def test_a_bigger_server_gets_more_as_it_was_sold(sz):
    a, b, c = (sz.defaults(*x) for x in ((15.6, 4), (31.2, 8), (62.8, 16)))
    assert [x["NOTEBOOK_MEM_LIMIT"] for x in (a, b, c)] == ["2G", "4G", "8G"]
    assert [x["TRINO_MEM_LIMIT"] for x in (a, b, c)] == ["3g", "6g", "12g"]
    assert [x["PIPELINES_RUN_MEMORY_MAX_MB"] for x in (a, b, c)] == ["7168", "8192", "16384"]
    assert sz.defaults(62.8, 16) == sz.defaults(64, 16) and sz.defaults(20, 8)["TRINO_MEM_LIMIT"] == "3g"


@pytest.mark.parametrize("gb", [16, 20, 24, 32, 48, 64, 96, 128, 256, 512])
@pytest.mark.parametrize("cores", [4, 6, 12, 32, 96])
def test_the_sizes_hold_together(sz, gb, cores):
    d = sz.defaults(gb, cores)
    run, budget, trino = int(d["PIPELINES_RUN_MEMORY_MB"]), int(d["POLDRIX_RUNS_MEMORY_MB"]), int(d["TRINO_MEM_LIMIT"][:-1])
    assert run <= int(d["PIPELINES_RUN_MEMORY_MAX_MB"]) <= budget       # (what a pipeline may ask for can start)
    assert run * int(d["POLDRIX_BATCH_RUNS"]) <= budget
    assert int(d["POLDRIX_RUNS_AT_ONCE"]) == int(d["POLDRIX_BATCH_RUNS"]) + int(d["POLDRIX_STREAMING_JOBS"])
    assert int(d["NOTEBOOK_CPU_LIMIT"]) <= cores and int(d["PIPELINES_RUN_CPUS"]) <= cores    # (Docker refuses more)
    if gb >= 24:
        assert budget / 1024 + trino + sz.PLATFORM <= gb


def test_the_stack_gets_them_and_env_still_wins(sz):
    import render_compose as rc
    out = yaml.safe_load(rc.render(COMPOSE.read_text(), root=COMPOSE.parent, env=ENV, tag="x", cpus=range(16), memory=62.8))
    s = out["services"]
    assert s["trino"]["mem_limit"] == "${TRINO_MEM_LIMIT:-12g}" and s["filesql"]["memswap_limit"] == "${FILESQL_MEM_LIMIT:-4g}"
    assert s["studio"]["environment"]["PIPELINES_RUN_MEMORY_MAX_MB"] == "${PIPELINES_RUN_MEMORY_MAX_MB:-16384}"
    assert s["jupyterhub"]["environment"]["NOTEBOOK_MEM_LIMIT"] == s["studio"]["environment"]["NOTEBOOK_MEM_LIMIT"] == "${NOTEBOOK_MEM_LIMIT:-8G}"
    assert any("task.min-drivers=${TRINO_MIN_DRIVERS:-19}" in str(c.get("content")) for c in out["configs"].values())
    plain = rc.render(COMPOSE.read_text(), root=COMPOSE.parent, env=ENV, tag="x", cpus=range(16))        # (memory unknown)
    assert "${TRINO_MEM_LIMIT:-3g}" in plain and "task.min-drivers=${TRINO_MIN_DRIVERS:-8}" in plain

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
    text = COMPOSE.read_text() + "".join((COMPOSE.parent / "deploy" / f).read_text() for f in ("trino-config.properties", "trino-jvm.config"))
    for cores in (4, 8):
        for k, v in sz.defaults(15.6, cores).items():
            assert f"${{{k}:-{v}}}" in text, (k, v)
    assert sz.defaults(7.7, 4) == sz.defaults(15.6, 4)            # (smaller: the least that works)


def test_a_bigger_server_gets_more_as_it_was_sold(sz):
    a, b, c = (sz.defaults(*x) for x in ((15.6, 4), (31.2, 8), (62.8, 16)))
    assert [x["NOTEBOOK_MEM_LIMIT"] for x in (a, b, c)] == ["2G", "4G", "8G"]
    assert [x["TRINO_MEM_LIMIT"] for x in (a, b, c)] == ["3g", "8g", "16g"]
    assert [x["PIPELINES_RUN_MEMORY_MB"] for x in (a, b, c)] == ["3584", "5120", "8192"]
    assert [x["POLDRIX_RUNS_MEMORY_MB"] for x in (a, b, c)] == ["10752", "20480", str(41 * 1024)]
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
    # (the runs' budget may go past what's left, as measured on 16 and 32 GB; never by more than the compressed swap holds)
    assert budget / 1024 + trino + sz.PLATFORM <= gb + 5
    heap = trino * int(d["TRINO_HEAP_PERCENT"]) / 100
    assert trino - heap >= 1.1 and heap * int(d["TRINO_HEADROOM_PERCENT"]) / 100 >= 0.5      # (with less Trino crashed)
    assert int(d["TRINO_QUERY_PERCENT"]) + int(d["TRINO_HEADROOM_PERCENT"]) < 100


def test_trinos_own_settings_follow_the_limit_it_really_gets(sz):
    """.env's TRINO_MEM_LIMIT wins over the server's: a 3 GB engine on a big server must not get a big one's heap."""
    big, small = sz.defaults(31.2, 8), sz.defaults(31.2, 8, "3g")
    assert (big["TRINO_HEAP_PERCENT"], big["TRINO_SPILL"]) == ("78", "true")
    assert (small["TRINO_HEAP_PERCENT"], small["TRINO_HEADROOM_PERCENT"], small["TRINO_SPILL"]) == ("62", "30", "false")
    assert sz.defaults(15.6, 4, "8192m")["TRINO_HEAP_PERCENT"] == "78" and sz.defaults(31.2, 8, "") == big
    assert [sz.in_gb(x) for x in ("3g", "3072m", "3GB", str(3 * 2**30), "", "x")] == [3, 3, 3, 3, 0, 0]
    import render_compose as rc
    out = rc.render(COMPOSE.read_text(), root=COMPOSE.parent, env={**ENV, "TRINO_MEM_LIMIT": "3g"}, tag="x", cpus=range(8), memory=31.2)
    assert "MaxRAMPercentage=${TRINO_HEAP_PERCENT:-62}" in out and "spill-enabled=${TRINO_SPILL:-false}" in out


def test_what_people_wait_for_never_goes_to_swap():
    s = yaml.safe_load(COMPOSE.read_text())["services"]
    for name in ("traefik", "keycloak", "openfga", "lakekeeper", "opa", "trino", "studio", "filesql"):
        assert s[name]["memswap_limit"] == s[name]["mem_limit"], name


def test_the_compressed_swap_leaves_an_existing_one_alone(tmp_path):
    import subprocess
    script = COMPOSE.parent / "deploy/host/poldrix-zram.sh"
    swaps = tmp_path / "swaps"
    run = lambda what: subprocess.run(["sh", str(script), what], capture_output=True, text=True, env={
        "PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "POLDRIX_ZRAM_SWAPS": str(swaps), "POLDRIX_ZRAM_STATE": str(tmp_path / "state")})
    swaps.write_text("Filename Type Size Used Priority\n/swap.img file 4194300 0 -2\n")
    assert run("status").returncode == 1                         # (a swap file isn't it)
    swaps.write_text("Filename Type Size Used Priority\n/dev/zram0 partition 8388604 0 100\n")
    assert run("status").returncode == 0
    r = run("start")
    assert r.returncode == 0 and "already" in r.stdout and not (tmp_path / "state").exists()
    assert "not started by this script" in run("stop").stdout


def test_the_stack_gets_them_and_env_still_wins(sz):
    import render_compose as rc
    out = yaml.safe_load(rc.render(COMPOSE.read_text(), root=COMPOSE.parent, env=ENV, tag="x", cpus=range(16), memory=62.8))
    s = out["services"]
    assert s["trino"]["mem_limit"] == "${TRINO_MEM_LIMIT:-16g}" and s["filesql"]["memswap_limit"] == "${FILESQL_MEM_LIMIT:-4g}"
    assert s["studio"]["environment"]["PIPELINES_RUN_MEMORY_MAX_MB"] == "${PIPELINES_RUN_MEMORY_MAX_MB:-16384}"
    assert s["jupyterhub"]["environment"]["NOTEBOOK_MEM_LIMIT"] == s["studio"]["environment"]["NOTEBOOK_MEM_LIMIT"] == "${NOTEBOOK_MEM_LIMIT:-8G}"
    assert any("task.min-drivers=${TRINO_MIN_DRIVERS:-19}" in str(c.get("content")) for c in out["configs"].values())
    plain = rc.render(COMPOSE.read_text(), root=COMPOSE.parent, env=ENV, tag="x", cpus=range(16))        # (memory unknown)
    assert "${TRINO_MEM_LIMIT:-3g}" in plain and "task.min-drivers=${TRINO_MIN_DRIVERS:-8}" in plain


def test_the_compressed_swap_waits_while_the_device_is_busy(tmp_path):
    """At boot udev still looks at the new device: the first tries find it busy, and one failure left the server without."""
    import subprocess
    script, bin_ = COMPOSE.parent / "deploy/host/poldrix-zram.sh", tmp_path / "bin"
    bin_.mkdir()
    (tmp_path / "swaps").write_text("Filename Type Size Used Priority\n")
    (tmp_path / "meminfo").write_text("MemTotal:       16372000 kB\n")
    for name, body in {"modprobe": "", "udevadm": "", "sleep": "", "mkswap": "", "swapon": f'echo "$@" > {tmp_path}/on',
                       "sysctl": 'case "$1" in -n) echo 60;; esac',
                       "zramctl": f'echo x >> {tmp_path}/tries; [ $(wc -l < {tmp_path}/tries) -ge 4 ] || exit 1; echo "$@" > {tmp_path}/args; echo /dev/zram0'}.items():
        (bin_ / name).write_text("#!/bin/sh\n" + body + "\n")
        (bin_ / name).chmod(0o755)
    r = subprocess.run(["sh", str(script), "start"], capture_output=True, text=True, env={
        "PATH": f"{bin_}:/usr/bin:/bin", "POLDRIX_ZRAM_SWAPS": str(tmp_path / "swaps"), "POLDRIX_ZRAM_STATE": str(tmp_path / "state"),
        "POLDRIX_ZRAM_MEMINFO": str(tmp_path / "meminfo")})
    assert r.returncode == 0, r.stderr
    assert "--size 7994M" in (tmp_path / "args").read_text() and "/dev/zram0" in (tmp_path / "on").read_text()
    assert "sysctl vm.swappiness=60" in (tmp_path / "state").read_text()          # (what stop puts back)

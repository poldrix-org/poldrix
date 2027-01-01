"""upgrades/*.sh: each says by itself whether an installation needs it; compressed swap never stops an upgrade."""
import os
import shutil
import subprocess

import pytest
from support import repo_path

ZRAM = "upgrades/2027-01-compressed-swap.sh"


@pytest.fixture
def home(tmp_path):
    step = repo_path(ZRAM)
    (tmp_path / "upgrades").mkdir()
    (tmp_path / "scripts").mkdir()
    shutil.copy(step, tmp_path / ZRAM)
    b = tmp_path / "bin"
    b.mkdir()
    for name, body in {"systemctl": "exit 0", "systemd-detect-virt": "exit ${IN_CONTAINER:-1}"}.items():
        (b / name).write_text("#!/bin/sh\n" + body + "\n")
        (b / name).chmod(0o755)
    (tmp_path / "swaps").write_text("Filename Type Size Used Priority\n")
    return tmp_path


def step(home, arg, install="exit 0", **env):
    (home / "scripts/install-zram.sh").write_text("#!/bin/sh\n" + install + "\n")
    (home / "scripts/install-zram.sh").chmod(0o755)
    return subprocess.run(["bash", str(home / ZRAM), arg], capture_output=True, text=True, timeout=20,
                          env={"PATH": f"{home}/bin:{os.environ['PATH']}", "POLDRIX_ZRAM_SWAPS": str(home / "swaps"), **env})


def test_who_needs_it(home):
    assert step(home, "needed").returncode == 0
    assert step(home, "needed", IN_CONTAINER="0").returncode == 1
    (home / ".poldrix").mkdir()
    (home / ".poldrix/no-zram").touch()                # (taken out on purpose)
    assert step(home, "needed").returncode == 1
    (home / ".poldrix/no-zram").unlink()
    (home / "swaps").write_text("/dev/zram0 partition 8388604 0 100\n")
    assert step(home, "needed").returncode == 1


def test_a_server_that_cannot_have_it_goes_on(home):
    assert step(home, "before", "echo in place").stdout == "in place\n"
    r = step(home, "before", "exit 1")
    assert r.returncode == 0 and "goes on without it" in r.stdout
    assert step(home, "after").returncode == 0

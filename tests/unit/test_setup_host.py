"""scripts/setup-host.sh changes nothing about how the server updates and reboots unless asked (--auto-updates), and
installs the QEMU guest agent only on a KVM virtual machine. Run with its commands replaced by stubs that log."""
import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path("/srv/scripts/setup-host.sh")
pytestmark = pytest.mark.skipif(not SCRIPT.exists(), reason="scripts not mounted")


def run(tmp_path, *args, virt="none"):
    bin_, log = tmp_path / "bin", tmp_path / "log"
    bin_.mkdir(exist_ok=True)
    stubs = {
        "sudo": f'echo "sudo $*" >> {log}; [ "$1" = tee ] && cat > /dev/null; case "$*" in *"docker version"*) echo 27;; esac; exit 0',
        "docker": "exit 0",
        "systemd-detect-virt": f"echo {virt}",
    }
    for name, body in stubs.items():
        (bin_ / name).write_text("#!/bin/bash\n" + body + "\n")
        (bin_ / name).chmod(0o755)
    env = {"PATH": f"{bin_}:{os.environ['PATH']}", "USER": "admin", "HOME": str(tmp_path), "POLDRIX_SITE": "",
           "POLDRIX_HOST": ""}
    p = subprocess.run(["bash", str(SCRIPT), *args], env=env, capture_output=True, text=True, timeout=60)
    assert p.returncode == 0, p.stdout + p.stderr
    return log.read_text()


def test_by_default_no_nightly_updates_reboots_or_guest_agent(tmp_path):
    log = run(tmp_path)
    assert "unattended-upgrade" not in log and "Automatic-Reboot" not in log and "qemu-guest-agent" not in log
    assert "docker" in log                                   # (the rest still happens)


def test_asked_for_and_on_a_vm(tmp_path):
    log = run(tmp_path, "--auto-updates", virt="kvm")
    assert "unattended-upgrades" in log and "qemu-guest-agent" in log

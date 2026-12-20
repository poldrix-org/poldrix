"""scripts/install-host-backup.sh hands the backup server's SSH key to the host's shell: one key on one line only (it
becomes a line of authorized_keys), and passed as a word, so no character in its comment runs as a command."""
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path("/srv/scripts/install-host-backup.sh")
pytestmark = pytest.mark.skipif(not SCRIPT.exists(), reason="scripts not mounted")


def lines(start, count):
    text = SCRIPT.read_text().splitlines()
    i = next(n for n, l in enumerate(text) if l.startswith(start))
    return "\n".join(text[i:i + count])


def check(key):
    return subprocess.run(["bash", "-c", lines("[ -z \"$KEY\" ]", 2), "x"], env={"KEY": key},
                          capture_output=True, text=True).returncode


def test_only_one_public_key_on_one_line():
    assert check("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAI+/= backup@nas.example.org") == 0
    assert check("ssh-ed25519 AAAA one\nssh-rsa BBBB another") != 0
    assert check('command="sh" ssh-ed25519 AAAA') != 0


def test_the_key_reaches_the_host_as_a_value(tmp_path):
    key = "ssh-ed25519 AAAA it's; touch " + str(tmp_path / "ran") + " $(id)"
    stub = "on_host() { bash -c \"$1\" <<< 'printf %s \"$KEY\"'; }\n" + lines("on_host \"$(printf", 1).replace("<<'REMOTE'", "")
    out = subprocess.run(["bash", "-c", stub], env={"KEY": key, "NAS_IP": "192.0.2.7"}, capture_output=True, text=True)
    assert out.stdout == key and not (tmp_path / "ran").exists()

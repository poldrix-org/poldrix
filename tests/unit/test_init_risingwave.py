"""deploy/init.sh gives RisingWave's root its password through stdin (never on psql's command line), and stops when it
can't set it: going on without one would leave a passwordless root open to the realtime network."""
import os
import subprocess

from support import repo_path

INIT = repo_path("deploy/init.sh")


def _run(tmp_path, psql):
    text = INIT.read_text()
    block = text[text.index("# ── RisingWave"):text.index("# ── bucket")]
    b = tmp_path / "bin"
    b.mkdir()
    for name, body in {"psql": psql, "sleep": "exit 0"}.items():
        (b / name).write_text("#!/bin/sh\n" + body + "\n")
        (b / name).chmod(0o755)
    script = 'set -eu\nsay() { echo "[poldrix-init] $*"; }\n' + block + 'echo "went on"\n'
    env = {**os.environ, "PATH": f"{b}:{os.environ['PATH']}", "RISINGWAVE_ROOT_PASSWORD": "s3cr'et", "LOG": str(tmp_path / "log")}
    return subprocess.run(["sh", "-c", script], env=env, capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL)


def test_init_stops_when_risingwaves_root_has_no_password(tmp_path):
    p = _run(tmp_path, "exit 2")
    assert p.returncode != 0 and "went on" not in p.stdout and "risingwave FAILED" in p.stdout


def test_the_password_goes_through_stdin(tmp_path):
    p = _run(tmp_path, 'echo "ARGS $*" >> "$LOG"; cat >> "$LOG"; exit 0')
    assert p.returncode == 0 and "went on" in p.stdout, p.stdout + p.stderr
    log = (tmp_path / "log").read_text()
    assert "ALTER USER root WITH PASSWORD 's3cr''et';" in log             # (quoted as SQL)
    args = [ln for ln in log.splitlines() if ln.startswith("ARGS")]
    assert args and "s3cr" not in args[0] and "ALTER" not in args[0]   # (nothing of it on psql's command line)

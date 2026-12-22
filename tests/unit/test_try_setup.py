# SPDX-License-Identifier: AGPL-3.0-only
"""./poldrix setup --try run for real in a copy of the checkout, with stand-ins for docker and the network: it refuses an
installation with a domain of its own before it writes anything, and a second run keeps the answers .env has."""
import os
import shutil
import subprocess

import pytest

from support import REPO

STUBS = {"docker": "exit 0", "ip": 'echo "1.1.1.1 via 192.0.2.1 dev eth0 src 192.0.2.7 uid 0"', "getent": 'echo "192.0.2.7 STREAM x"',
         "sudo": "exit 1", "iptables": "exit 1"}


@pytest.fixture
def install(tmp_path):
    """run(*flags) -> (exit code, output); env() -> .env as a dict; put(**values) sets lines of .env."""
    d = tmp_path / "poldrix"
    d.mkdir()
    for n in ("poldrix", ".env.example", "compose.yaml"):
        shutil.copy(REPO / n, d / n)
    shutil.copytree(REPO / "scripts", d / "scripts", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(REPO / "deploy", d / "deploy", ignore=shutil.ignore_patterns("sites"))
    bin_ = tmp_path / "bin"
    bin_.mkdir()
    for n, body in STUBS.items():
        (bin_ / n).write_text(f"#!/bin/sh\n{body}\n")
        (bin_ / n).chmod(0o755)
    e = {**os.environ, "PATH": f"{bin_}:{os.environ['PATH']}", "HOME": str(tmp_path)}

    class I:
        path = d

        @staticmethod
        def run(*flags):
            r = subprocess.run(["bash", "poldrix", "setup", "--yes", "--no-start", *flags], cwd=d, env=e, capture_output=True, text=True,
                               timeout=120, stdin=subprocess.DEVNULL)
            return r.returncode, r.stdout + r.stderr

        @staticmethod
        def env():
            return dict(x.split("=", 1) for x in (d / ".env").read_text().splitlines() if "=" in x and not x.startswith("#"))

        @staticmethod
        def put(**kv):
            f = d / ".env"
            lines = [x for x in (f.read_text() if f.exists() else "").splitlines() if x.split("=", 1)[0] not in kv]
            f.write_text("\n".join([*lines, *(f"{k}={v}" for k, v in kv.items())]) + "\n")
    return I


@pytest.mark.parametrize("flags", [("--try",), ("--tls", "local"), ("--try", "--domain", "192-0-2-7.sslip.io")])
def test_an_installation_with_a_domain_of_its_own_is_refused_untouched(install, flags):
    install.put(DOMAIN="data.acme.test", TLS_MODE="dns:cloudflare", CF_DNS_API_TOKEN="t", POLDRIX_ADMIN_EMAIL="ann@acme.test", SMTP_HOST="mail.acme.test")
    before = (install.path / ".env").read_bytes()
    code, out = install.run(*flags)
    assert code != 0 and "data.acme.test" in out and "Nothing was changed" in out, out
    assert (install.path / ".env").read_bytes() == before
    assert not (install.path / ".poldrix-local-ca").exists()


def test_a_new_evaluation_and_a_second_run_that_keeps_its_answers(install):
    _, out = install.run("--try")
    e = install.env()
    assert e["DOMAIN"] == "192-0-2-7.sslip.io" and e["TLS_MODE"] == "local", out
    assert e["POLDRIX_ADMIN_USER"] == "admin" and e["POLDRIX_ADMIN_EMAIL"] == "admin@poldrix.local"
    install.put(POLDRIX_ADMIN_USER="ann", POLDRIX_ADMIN_EMAIL="ann@acme.test", SMTP_HOST="mail.acme.test", SMTP_PORT="587", MAIL_FROM="data@acme.test")
    _, out = install.run("--try")
    e = install.env()
    assert (e["POLDRIX_ADMIN_USER"], e["POLDRIX_ADMIN_EMAIL"], e["SMTP_HOST"]) == ("ann", "ann@acme.test", "mail.acme.test"), out
    assert e["DOMAIN"] == "192-0-2-7.sslip.io" and e["TLS_MODE"] == "local"

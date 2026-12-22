# SPDX-License-Identifier: AGPL-3.0-only
"""The bug report's diagnostic (.github/ISSUE_TEMPLATE/bug_report.md): people paste its output in public, so what it
hides is checked with the template's own sed command."""
import re
import subprocess

import pytest

from support import repo_path

TEXT = repo_path(".github/ISSUE_TEMPLATE/bug_report.md").read_text()
SCRIPT = re.search(r"```bash\n(.*?)```", TEXT, re.S)[1]
SED = SCRIPT[SCRIPT.index("| sed -E") + 2:]
JWT = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhbm4ifQ.c2lnbmF0dXJl-_x"


def hide(s: str) -> str:
    return subprocess.run(["bash", "-c", SED], input=s + "\n", capture_output=True, text=True, check=True).stdout


@pytest.mark.parametrize("line, secret", [
    ("KEYCLOAK_ADMIN_PASSWORD=hunter2", "hunter2"),
    ('{"user": "ann", "password": "hunter2", "n": 1}', "hunter2"),
    ('{"password":"hun\\"ter2"}', "ter2"),
    ('"client_secret" : "two words"', "words"),
    ("{'token': 'hunter2'}", "hunter2"),
    ("postgresql://studio:hunter2@poldrix-db:5432/studio", "hunter2"),
    ("fetching https://ann:p%40ss@git.example.test/x.git", "p%40ss"),
    (f"token rejected {JWT} (expired)", "eyJ"),
    (f"Authorization: Bearer {JWT}", "eyJ"),
    ("authorization: basic YW5uOmh1bnRlcjI=", "YW5u"),
    ("using sk-abc123DEF", "abc123"),
    ("mail to ann@example.test", "ann@"),
])
def test_secrets_are_hidden(line, secret):
    out = hide(line)
    assert secret not in out and "[REDACTED" in out


def test_ordinary_lines_stay_readable():
    for line in ("Error: relation dbo.sales does not exist", "GET https://auth.example.test:8443/realms/poldrix 502", "poldrix-studio-1\tUp 3 hours (healthy)"):
        assert hide(line).strip() == line


def test_failed_containers_are_found_whether_unhealthy_or_stopped(tmp_path):
    """docker ps ANDs different filters: one call with both finds neither a stopped nor an unhealthy container."""
    loop = re.search(r"for c in \$\((.*)\); do", SCRIPT)[1]
    d = tmp_path / "docker"
    d.write_text('#!/bin/sh\ncase "$*" in *unhealthy*exited*|*exited*unhealthy*) ;; *unhealthy*) echo sick;; '
                 '*exited*) printf "init Exited (0) 2 hours ago\\ndead Exited (1) 2 hours ago\\n";; esac\n')
    d.chmod(0o755)
    r = subprocess.run(["bash", "-c", loop], capture_output=True, text=True, env={"PATH": f"{tmp_path}:/usr/bin:/bin"})
    assert r.stdout.split() == ["dead", "sick"]

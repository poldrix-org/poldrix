"""The tests' own scaffolding exists on test sites only (POLDRIX_TEST_SITE=1, ./poldrix setup --test-site): the smoke test's
service account with warehouse write, the group poldrix-test whose accounts skip the second factor, the test hub token
and other test secrets, and the test fixtures' host names that skip Studio's address checks. A default install has none of
them, and an install from before loses them at its next deploy. (init.sh's parts run under sh with stand-ins for
Keycloak's and Lakekeeper's APIs, as in test_init_directory_2fa.py.)"""
import json
import os
import re
import subprocess
from pathlib import Path

import pytest

from app import config, connections as cn, gitcmd

ROOT = next((p for p in (Path("/srv"), Path(__file__).resolve().parents[2]) if (p / "deploy/init.sh").exists()), None)
needs_deploy = pytest.mark.skipif(ROOT is None, reason="deploy/ not mounted")

STUBS = r'''
say() { echo "say $*" >> "$LOG"; }
curl() {
  echo "curl $*" >> "$LOG"; cat >/dev/null 2>&1 || true
  case "$*" in
    *"clients?clientId=smoke"*) [ -n "$SMOKE_THERE" ] && echo '[{"id": "smoke-cid"}]' ;;
    *service-account-user*) echo '{"id": "sa-smoke"}' ;;
    *"/roles/poldrix-2fa-exempt/users"*) [ -n "$EXEMPT_USER" ] && echo '[{"id": "u-exempt"}]' ;;
    *"/roles/poldrix-2fa-exempt"*) echo '{"id": "role-id", "name": "poldrix-2fa-exempt"}' ;;
  esac
  return 0
}
api() { echo "api $*" >> "$LOG"; case "$*" in GET*) echo '{"assignments": [{"type": "create", "user": "oidc~old-smoke"}, {"type": "write", "user": "oidc~old-smoke"}]}' ;; esac; }
grant() { echo "grant $*" >> "$LOG"; }
ensure_client() { echo "ensure_client $1 $(cat "$2")" >> "$LOG"; }
aud() { printf '{"name": "aud-%s"}' "$1"; }
# jq, as far as these parts use it
jq() {
  case "$*" in
    "-n "*) cat >/dev/null 2>&1; echo '{"clientId": "smoke"}' ;;
    "-e "*) python3 -c 'import json, sys; t, u = sys.argv[1:3]; d = json.load(sys.stdin)
sys.exit(0 if any(a["type"] == t and a["user"] == u for a in d["assignments"]) else 1)' "$4" "$7" ;;
    *".[0].id // empty"*) python3 -c 'import json, sys; d = sys.stdin.read().strip(); d = json.loads(d) if d else []
print(d[0]["id"] if d else "")' ;;
    *".id // empty"*) python3 -c 'import json, sys; d = sys.stdin.read().strip(); print(json.loads(d).get("id", "") if d else "")' ;;
    *"[.]"*) python3 -c 'import json, sys; print(json.dumps([json.load(sys.stdin)]))' ;;
    *".[].id"*) python3 -c 'import json, sys; d = sys.stdin.read().strip(); [print(x["id"]) for x in (json.loads(d) if d else [])]' ;;
    *) cat >/dev/null 2>&1 ;;
  esac
}
KC=http://kc; KH="Authorization: Bearer t"; WH_ID=wh; SMOKE_ID=old-smoke
'''


def _part(start: str, end: str) -> str:
    lines = (ROOT / "deploy/init.sh").read_text().splitlines()
    a = next(i for i, l in enumerate(lines) if l.startswith(start))
    b = next(i for i, l in enumerate(lines) if i > a and l.startswith(end))
    return "\n".join(lines[a:b])


def _run(tmp_path, part: str, **env) -> str:
    log = tmp_path / "log"
    log.write_text("")
    script = tmp_path / "part.sh"
    script.write_text(STUBS + part + "\n")
    subprocess.run(["sh", str(script)], check=True, env={"PATH": os.environ["PATH"], "LOG": str(log), "SMOKE_THERE": "",
                                                        "EXEMPT_USER": "", "TEST_SITE": "", "SMOKE_CLIENT_SECRET": "", **env})
    return log.read_text()


@needs_deploy
def test_the_smoke_account_on_test_sites_only(tmp_path):
    smoke = _part("revoke() {", 'say "done"')
    log = _run(tmp_path, smoke, TEST_SITE="1", SMOKE_CLIENT_SECRET="s3cret", SMOKE_THERE="1")
    assert "ensure_client smoke" in log and "grant warehouse/wh create sa-smoke" in log and "grant warehouse/wh write sa-smoke" in log
    assert "DELETE" not in log and "deletes" not in log
    log = _run(tmp_path, smoke, SMOKE_THERE="1")                 # (not a test site, an install from before: it goes)
    assert "ensure_client" not in log and "grant " not in log
    assert "curl -sf -X DELETE http://kc/admin/realms/poldrix/clients/smoke-cid" in log
    assert '"deletes":[{"type":"create","user":"oidc~sa-smoke"}]' not in log    # (only grants that exist are revoked)
    log = _run(tmp_path, smoke)                                  # (the realm import's account, as on installs from before)
    assert '"deletes":[{"type":"create","user":"oidc~old-smoke"}]' in log and '"deletes":[{"type":"write","user":"oidc~old-smoke"}]' in log
    assert "ensure_client" not in log and "grant " not in log and "-X DELETE" not in log     # (nothing made)


@needs_deploy
def test_nobody_skips_the_second_factor_outside_test_sites(tmp_path):
    part = _part("exempt_role=", "cfg() {")
    log = _run(tmp_path, "test_gid=g-test\n" + part, TEST_SITE="1")
    assert "-X POST http://kc/admin/realms/poldrix/groups/g-test/role-mappings/realm" in log
    log = _run(tmp_path, "test_gid=g-test\n" + part, EXEMPT_USER="1")
    assert "-X POST" not in log
    assert "-X DELETE http://kc/admin/realms/poldrix/groups/g-test/role-mappings/realm" in log
    assert "-X DELETE http://kc/admin/realms/poldrix/users/u-exempt/role-mappings/realm" in log
    init = (ROOT / "deploy/init.sh").read_text()
    assert "${TEST_SITE:+poldrix-test}" in init and not re.search(r"for g in [^\n]* poldrix-test ", init)


@needs_deploy
def test_a_default_install_gets_no_test_secrets_or_accounts():
    realm = json.loads((ROOT / "deploy/keycloak-realm.json").read_text())
    assert "smoke" not in [c["clientId"] for c in realm["clients"]]
    assert not [u for u in realm["users"] if "smoke" in u["username"]]
    example = (ROOT / ".env.example").read_text() if (ROOT / ".env.example").exists() else None
    if example is not None:                                     # (the repository's root: not mounted in the test container)
        for k in ("SMOKE_CLIENT_SECRET", "E2E_DEV_PASSWORD", "POLDRIX_TEST_PG_ADMIN_PASSWORD", "POLDRIX_TEST_HUB_TOKEN"):
            assert not re.search(rf"^{k}=", example, re.M), k


def test_studio_lets_test_hosts_past_its_checks_on_test_sites_only(monkeypatch):
    monkeypatch.delenv("POLDRIX_CONNECTION_ALLOW_HOSTS", raising=False)
    monkeypatch.delenv("POLDRIX_GIT_ALLOW_HOSTS", raising=False)
    monkeypatch.setattr(cn, "_local_networks", lambda: [__import__("ipaddress").ip_network("172.20.0.0/16")])
    monkeypatch.setattr("socket.getaddrinfo", lambda h, *a, **k: [(2, 1, 6, "", ("172.20.0.9", 0))])
    monkeypatch.setattr(config, "TEST_SITE", False)
    assert cn.allow_hosts() == [] and not cn.is_test_host("poldrix-test-pg") and gitcmd.ALLOW() == set()
    monkeypatch.setattr(config, "TEST_SITE", True)
    assert cn.is_test_host("poldrix-test-pg") and "poldrix-test-git" in gitcmd.ALLOW()


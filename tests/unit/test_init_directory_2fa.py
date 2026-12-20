"""deploy/init.sh, the sign-in at a directory that pushes by SCIM (scim) or the test directory (sim): Poldrix's own second
factor after the provider's sign-in (Keycloak's post-broker flow), for both, and the refusal of who has none yet by every
app but Studio. The directory's part of init.sh runs under sh with stand-ins for Keycloak's API (curl, jq and the
helpers): what it asks Keycloak to make, and which post-broker flow the identity provider gets. (The flow itself was
checked by hand against Keycloak 26.8: a factor asked for Studio and the notebooks; none yet: Studio only.)"""
import os
import subprocess
from pathlib import Path

import pytest
from support import repo_path

INIT = repo_path("deploy/init.sh")

# Keycloak, as far as this part asks it: nothing is there yet (every lookup finds nothing), every change succeeds
STUBS = r'''
say() { echo "say $*" >> "$LOG"; }
curl() { echo "curl $*" >> "$LOG"; cat >/dev/null 2>&1 || true; return 0; }
jq() {
  cat >/dev/null 2>&1 || true
  case "$*" in
    *" -e "*|"-e "*) return 1 ;;                                     # (looked for: not there)
    *poldrix-studio-signin*) [ -e "$LOG.scope" ] && echo scope-id; : > "$LOG.scope" ;;   # (there once it's made)
    *".[0].id // empty"*) echo studio-id ;;
  esac
  return 0
}
exe_of() { return 0; }
req() { echo "req $*" >> "$LOG"; }
add() { echo "add $*" >> "$LOG"; }
sub() { echo "sub $*" >> "$LOG"; }
cfg() { echo "cfg $*" >> "$LOG"; }
codes_in() { echo "codes_in $*" >> "$LOG"; }
refuse_flow() { echo "refuse_flow $1" >> "$LOG"; }
KF=http://kc/admin/realms/poldrix/authentication; KH="Authorization: Bearer t"; R=http://kc/admin/realms/poldrix
DOMAIN=poldrix.test
'''


def _directory_part() -> str:
    """init.sh from the directory's refusal flow to its identity provider (exclusive): where the post-broker flow is made."""
    lines = INIT.read_text().splitlines()
    start = next(i for i, l in enumerate(lines) if l.strip().startswith("refuse_flow directory "))
    end = next(i for i, l in enumerate(lines) if l.strip().startswith("put_idp directory "))
    return "\n".join(lines[start:end])


def _run(tmp_path, source: str) -> tuple[str, str]:
    log = tmp_path / f"log-{source}"
    script = STUBS + f'DIR_SOURCE={source}\n' + _directory_part() + '\nprintf "%s" "$post" > "$LOG.post"\n'
    (tmp_path / "part.sh").write_text(script)
    p = subprocess.run(["sh", str(tmp_path / "part.sh")], env={**os.environ, "LOG": str(log)}, capture_output=True, text=True,
                       stdin=subprocess.DEVNULL, timeout=60)
    assert p.returncode == 0, p.stderr
    return Path(f"{log}.post").read_text(), log.read_text()


@pytest.mark.parametrize("source", ["scim", "sim"])
def test_every_pushing_directory_gets_poldrixs_second_factor(tmp_path, source):
    post, log = _run(tmp_path, source)
    assert post == "directory second factor"                    # (before: only the test directory had one)
    # the factor someone has, asked; recovery codes in its place
    assert "add directory 2fa conditional-user-configured" in log and "add directory 2fa webauthn-authenticator" in log
    assert "add directory 2fa auth-otp-form" in log and "codes_in directory second factor" in log
    # who has none (and isn't exempt): refused unless it's Studio (its client scope), which asks them to choose one
    assert "cfg directory no 2fa conditional-user-role dir-not-exempt" in log and '"negate": "true"' in log
    assert 'cfg directory no 2fa conditional-sub-flow-executed dir-no-2fa {"flow_to_check": "directory 2fa", "check_result": "not-executed"}' in log
    assert 'cfg directory no 2fa conditional-client-scope dir-not-studio {"client_scope": "poldrix-studio-signin", "negate": "true"}' in log
    assert "add directory no 2fa deny-access-authenticator" in log
    assert "add directory second factor allow-access-authenticator" in log
    # Studio's client scope: made, and given to the studio client as a default scope
    assert '"name": "poldrix-studio-signin"' in log and "/default-client-scopes/" in log

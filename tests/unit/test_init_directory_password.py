"""deploy/init.sh: an account from a directory (sign_in: directory) can't sign in with a password in the other
apps' or the admin console's forms.
The block runs under sh with stand-ins for Keycloak's helpers."""
import os
import subprocess

from support import repo_path

INIT = repo_path("deploy/init.sh")


def _block(name: str) -> str:
    s = INIT.read_text()
    return s[s.index(f"# >>> {name}\n"):s.index(f"# <<< {name}\n")]


# $HAVE: the steps' names Keycloak has already (a deploy after this one); every helper logs what it was asked
STUBS = r'''
say() { echo "say $*" >> "$LOG"; }
exe_of() { printf '['; first=1; for n in $HAVE; do [ -n "$first" ] || printf ','; first=; printf '{"displayName": "%s"}' "$(echo "$n" | tr _ ' ')"; done; printf ']\n'; }
jq() {   # only "is a step by this name there" (--arg n <name> ... select): answered from $HAVE's JSON
  want=""; p1=""; p2=""
  for a in "$@"; do [ "$p2" = --arg ] && [ "$p1" = n ] && want=$a; p2=$p1; p1=$a; done
  if [ -n "$want" ]; then
    python3 -c 'import json,sys; a=json.load(sys.stdin); sys.exit(0 if any(x.get("displayName")==sys.argv[1] for x in a) else 1)' "$want"
  else cat >/dev/null; fi
}
sub() { echo "sub $1 > $2" >> "$LOG"; }
add() { echo "add $1 > $2" >> "$LOG"; }
req() { echo "req $1 > $2 = $3" >> "$LOG"; }
cfg() { echo "cfg $1 > $2 $3 $4" >> "$LOG"; }
prio_in() { echo "prio $*" >> "$LOG"; }
'''


def _run(tmp_path, block, have=""):
    log = tmp_path / "log"
    log.write_text("")
    script = STUBS + 'DOMAIN=poldrix.test\n' + block
    p = subprocess.run(["sh", "-c", script], env={**os.environ, "LOG": str(log), "HAVE": have}, capture_output=True, text=True,
                       timeout=60, stdin=subprocess.DEVNULL)
    assert p.returncode == 0, p.stderr
    return log.read_text().splitlines()


def test_the_apps_and_the_admin_console_refuse_a_directory_accounts_password(tmp_path):
    log = _run(tmp_path, _block("directory-no-password"))
    for flow, refusal in (("browser-apps forms", "browser-apps forms directory account"),
                          ("browser-admin password", "browser-admin directory account")):
        assert f"sub {flow} > {refusal}" in log and f"req {flow} > {refusal} = CONDITIONAL" in log
        cond = next(x for x in log if x.startswith(f"cfg {refusal} > conditional-user-attribute"))
        assert '"attribute_name": "sign_in"' in cond and '"attribute_expected_value": "directory"' in cond and '"not": "false"' in cond
        assert f"add {refusal} > deny-access-authenticator" in log and f"req {refusal} > deny-access-authenticator = REQUIRED" in log
    # right after the password, before a second factor is asked
    assert any(x.startswith("prio browser-apps forms auth-username-password-form:10 browser-apps forms directory account:15 "
                            "browser-apps 2fa:20") for x in log)
    assert not any(x.startswith("sub forms ") for x in log)               # (Studio's built-in flow takes no step more)


def test_the_block_changes_nothing_once_made(tmp_path):
    have = "browser-apps_forms_directory_account browser-admin_directory_account"
    log = _run(tmp_path, _block("directory-no-password"), have)
    assert not any(x.startswith(("sub ", "add ", "cfg ")) for x in log), log


def test_the_apps_own_redirector_is_the_one_at_the_top():
    """The cookie step's redirector comes first in the flow's list: the directory's provider goes on the top one."""
    s = INIT.read_text()
    assert '[.[] | select(.level == 0 and .providerId == "identity-provider-redirector")][0] | .authenticationConfig' in s
    assert 'cfg browser-apps identity-provider-redirector' not in s

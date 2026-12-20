"""deploy/init.sh, the other apps' sign-in (flow browser-apps) for a browser that is signed in already (Keycloak's cookie,
from Studio): someone without a second factor (not exempt) is refused as on the forms, someone with
one goes straight in. That part of init.sh runs under sh with stand-ins for Keycloak's API (curl, jq and the helpers):
what it asks Keycloak to make, in which order, and that a plain cookie step (which would let anybody in) goes. (The flow
itself was checked by hand against Keycloak 26.8, fresh and upgraded: signed in to Studio first, then the notebooks:
without a factor refused, local or from the directory; with one admitted without a second prompt; exempt
admitted.)"""
import os
import subprocess

from support import repo_path

INIT = repo_path("deploy/init.sh")

# Keycloak, as far as this part asks it: an installation from before (browser-apps with the cookie at its top, no cookie
# sub-flow yet); every change succeeds, and the sub-flow is complete once made
STUBS = r'''
say() { echo "say $*" >> "$LOG"; }
curl() { echo "curl $*" >> "$LOG"; cat >/dev/null 2>&1 || true; return 0; }
jq() {
  case "$*" in
    *@uri*) sed 's/ /%20/g'; return 0 ;;
  esac
  cat >/dev/null 2>&1 || true
  case "$*" in
    *deny-access-authenticator*) return 0 ;;                                  # (the cookie's sub-flow: complete)
    *'"browser-apps cookie"'*) return 1 ;;                                    # (not there yet)
    *'.providerId == "auth-cookie"'*) echo old-cookie-step ;;                 # (the cookie at the top, from before)
    *" -e "*) return 1 ;;
  esac
  return 0
}
exe_of() { echo "[]"; }
req() { echo "req $*" >> "$LOG"; }
add() { echo "add $*" >> "$LOG"; }
sub() { echo "sub $*" >> "$LOG"; }
cfg() { echo "cfg $*" >> "$LOG"; }
codes_in() { echo "codes_in $*" >> "$LOG"; }
KF=http://kc/admin/realms/poldrix/authentication; KC=http://kc; KH="Authorization: Bearer t"; R=http://kc/admin/realms/poldrix
DOMAIN=poldrix.test
'''


def _part(first: str, last: str) -> str:
    """init.sh from the line starting with `first` to the one before the line starting with `last`."""
    lines = INIT.read_text().splitlines()
    start = next(i for i, l in enumerate(lines) if l.startswith(first))
    end = next(i for i, l in enumerate(lines) if i > start and l.startswith(last))
    return "\n".join(lines[start:end])


def _run(tmp_path, part: str) -> str:
    log = tmp_path / "log"
    (tmp_path / "part.sh").write_text(STUBS + part + "\n")
    p = subprocess.run(["sh", str(tmp_path / "part.sh")], env={**os.environ, "LOG": str(log)}, capture_output=True, text=True,
                       stdin=subprocess.DEVNULL, timeout=60)
    assert p.returncode == 0, p.stderr
    return log.read_text() if log.exists() else ""


def test_a_signed_in_browser_gets_into_the_other_apps_only_with_a_second_factor(tmp_path):
    log = _run(tmp_path, _part("for f in browser browser-apps browser-admin; do codes_in", "# A passkey, where there is one"))
    # the cookie in a sub-flow of its own, an alternative (without a cookie: the directory or the forms come next)
    assert "sub browser-apps browser-apps cookie" in log and "req browser-apps browser-apps cookie ALTERNATIVE" in log
    assert "add browser-apps cookie auth-cookie" in log and "req browser-apps cookie auth-cookie REQUIRED" in log
    # "has a second factor", told without asking for it: the passkey and app steps beside the condition, and a required
    # step beside them (so Keycloak skips them) that lets the person through
    assert "req browser-apps cookie browser-apps cookie 2fa CONDITIONAL" in log
    assert "add browser-apps cookie 2fa conditional-user-configured" in log
    assert "req browser-apps cookie 2fa webauthn-authenticator ALTERNATIVE" in log and "req browser-apps cookie 2fa auth-otp-form ALTERNATIVE" in log
    assert "req browser-apps cookie 2fa browser-apps cookie 2fa set REQUIRED" in log
    assert "add browser-apps cookie 2fa set allow-access-authenticator" in log
    # without one (and not exempt): refused, as on the forms
    assert "req browser-apps cookie browser-apps cookie no 2fa CONDITIONAL" in log
    assert 'cfg browser-apps cookie no 2fa conditional-user-role apps-cookie-not-exempt {"condUserRole": "poldrix-2fa-exempt", "negate": "true"}' in log
    assert ('cfg browser-apps cookie no 2fa conditional-sub-flow-executed apps-cookie-no-2fa {"flow_to_check": "browser-apps cookie 2fa", '
            '"check_result": "not-executed"}') in log
    assert "add browser-apps cookie no 2fa deny-access-authenticator" in log and "Set up a passkey or an authenticator app in Studio first" in log
    # the cookie at the top, which let anybody in, goes; the steps get their order
    assert "curl -sf -X DELETE http://kc/admin/realms/poldrix/authentication/executions/old-cookie-step" in log
    assert "/flows/browser-apps%20cookie/executions" in log and "/flows/browser-apps/executions" in log


def test_a_new_browser_apps_flow_has_no_cookie_at_its_top():
    made = _part('if ! curl -sf "$KF/flows" -H "$KH" | jq -e \'.[] | select(.alias == "browser-apps")\'', 'appsflow=')
    assert "identity-provider-redirector" in made and "auth-cookie" not in made
    # and the cookie's sub-flow comes first, before an identity provider and the forms
    assert 'prio_in browser-apps "browser-apps cookie:10" identity-provider-redirector:20 "browser-apps forms:30"' in INIT.read_text()
    # (and the directory's own ordering, in its section)
    assert 'for step in "browser-apps cookie:10" identity-provider-redirector:20 "browser-apps forms:30"; do' in INIT.read_text()

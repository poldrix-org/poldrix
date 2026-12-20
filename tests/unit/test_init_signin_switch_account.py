"""Keycloak's sign-in pages offer "Sign out and sign in as someone else" while a directory is connected
(deploy/keycloak-theme/login/footer.ftl). A directory remembers who signed in in a browser, so someone asked for
another person's passkey (or told that person has no account here) had no way out but clearing cookies. deploy/init.sh
gives the theme the directory's sign-out address as the realm's message poldrixSignOutUrl, and takes it away when no
directory is connected: the part of init.sh that does it runs under sh with real jq and stand-ins for Keycloak's API.
(The theme itself was checked by hand against Keycloak 26.8: the link on the code, passkey and access-denied pages; none
on the first page or on an error without an app.)"""
import os
import re
import shutil
import subprocess
import urllib.parse

import pytest
from support import repo_path

INIT = repo_path("deploy/init.sh")
THEME = repo_path("deploy/keycloak-theme")
needs_jq = pytest.mark.skipif(shutil.which("jq") is None, reason="no jq (the part of init.sh runs with the real one)")

STUBS = r'''
say() { echo "say $*" >> "$LOG"; }
curl() { echo "curl $*" >> "$LOG"; case "$*" in *" -X PUT "*) echo "body $(cat)" >> "$LOG" ;; esac; return 0; }
R=http://kc/admin/realms/poldrix; KH="Authorization: Bearer t"
DOMAIN=poldrix.test; DIRECTORY_OIDC_CLIENT_ID='poldrix studio'
'''


def _part() -> str:
    lines = INIT.read_text().splitlines()
    start = next(i for i, l in enumerate(lines) if l.startswith("signout_="))
    end = next(i for i in range(start, len(lines)) if lines[i] == "fi" and "poldrixSignOutUrl" in lines[i - 1])
    return "\n".join(lines[start:end + 1])


def _run(tmp_path, apps_idp: str, eps: str) -> str:
    log = tmp_path / "log"
    script = STUBS + f"APPS_IDP={apps_idp}\neps='{eps}'\n" + _part() + "\n"
    (tmp_path / "part.sh").write_text(script)
    p = subprocess.run(["sh", str(tmp_path / "part.sh")], env={**os.environ, "LOG": str(log)}, capture_output=True, text=True,
                       stdin=subprocess.DEVNULL, timeout=60)
    assert p.returncode == 0, p.stderr
    return log.read_text()


@needs_jq
def test_a_directory_gets_its_sign_out_on_the_sign_in_pages(tmp_path):
    log = _run(tmp_path, "directory", '{"logoutUrl": "https://directory.poldrix.test/logout"}')
    assert "-X PUT http://kc/admin/realms/poldrix/localization/en/poldrixSignOutUrl" in log
    body = re.search(r"^body (.*)$", log, re.M).group(1)
    url = urllib.parse.urlsplit(body)
    assert (url.scheme, url.netloc, url.path) == ("https", "directory.poldrix.test", "/logout")
    assert urllib.parse.parse_qs(url.query) == {"post_logout_redirect_uri": ["https://poldrix.test/"], "client_id": ["poldrix studio"]}
    assert "WARNING" not in log


@needs_jq
def test_a_sign_out_address_with_a_query_keeps_it(tmp_path):
    log = _run(tmp_path, "directory", '{"logoutUrl": "https://idp.example/oidc/logout?tenant=x"}')
    body = re.search(r"^body (.*)$", log, re.M).group(1)
    assert body.startswith("https://idp.example/oidc/logout?tenant=x&post_logout_redirect_uri=")


@needs_jq
@pytest.mark.parametrize("apps_idp,eps", [("", ""), ("directory", '{"logoutUrl": ""}'),
                                          ("directory", '{"logoutUrl": "http://plain.example/logout"}')])
def test_without_a_directorys_https_sign_out_the_message_goes(tmp_path, apps_idp, eps):
    log = _run(tmp_path, apps_idp, eps)
    assert "-X DELETE http://kc/admin/realms/poldrix/localization/en/poldrixSignOutUrl" in log
    assert " -X PUT " not in log


def test_the_theme_is_mounted_and_the_realm_uses_it():
    compose = repo_path("compose.yaml").read_text()
    for f in ("theme.properties", "footer.ftl", "messages/messages_en.properties"):
        assert f"target: /opt/keycloak/themes/poldrix/login/{f}" in compose
        assert f"file: deploy/keycloak-theme/login/{f}" in compose
    assert 'loginTheme: "poldrix"' in INIT.read_text()
    footer = (THEME / "login/footer.ftl").read_text()
    assert 'msg("poldrixSignOutUrl")' in footer and '?starts_with("https://")' in footer
    messages = (THEME / "login/messages/messages_en.properties").read_text()
    for key in ("poldrixNotYou=", "poldrixNotYouAnon=", "poldrixSignOut="):
        assert key in messages

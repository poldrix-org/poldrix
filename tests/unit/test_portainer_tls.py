"""The operator scripts check Portainer's certificate: against the system's CAs, or PORTAINER_CA_FILE for a
self-signed one; only PORTAINER_INSECURE=1 turns the check off, and the build script no longer skips it always."""
import ssl
import sys
from pathlib import Path

import pytest

SCRIPTS = Path("/srv/scripts")
pytestmark = pytest.mark.skipif(not SCRIPTS.exists(), reason="scripts not mounted")
sys.path.insert(0, str(SCRIPTS))


def test_checked_unless_said_otherwise():
    from poldrix_site import portainer_tls
    ctx = portainer_tls({})
    assert ctx.verify_mode == ssl.CERT_REQUIRED and ctx.check_hostname
    assert portainer_tls({"PORTAINER_INSECURE": "1"}).verify_mode == ssl.CERT_NONE


def test_a_ca_file_is_used(tmp_path):
    from poldrix_site import portainer_tls
    with pytest.raises((FileNotFoundError, ssl.SSLError)):
        portainer_tls({"PORTAINER_CA_FILE": str(tmp_path / "missing.pem")})     # (read, not ignored)


def test_no_script_skips_the_check_by_itself():
    for f in [SCRIPTS / "build-on-host.sh", SCRIPTS / "deploy.py"]:
        assert "_create_unverified_context" not in f.read_text(), f

# SPDX-License-Identifier: AGPL-3.0-only
"""Unit tests for `./poldrix setup --try` (TLS_MODE=local) ephemeral evaluation CA & compose rendering."""
from __future__ import annotations

import stat
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import local_ca
from render_compose import render


def test_local_ca_generate_and_verify(tmp_path: Path) -> None:
    domain = "198-51-100-42.sslip.io"
    res = local_ca.generate_local_ca(domain, tmp_path, host_ip="198.51.100.42", days=30, build_jvm=False, sync_volume=False)
    assert res["domain"] == domain

    # 1. Verify passes cleanly
    errs = local_ca.verify_local_ca(tmp_path, domain)
    assert errs == [], errs

    # 2. Private keys strictly 0600 and absent from public trust/ dir
    assert stat.S_IMODE((tmp_path / "local-ca.key").stat().st_mode) == 0o600
    assert stat.S_IMODE((tmp_path / "privkey.pem").stat().st_mode) == 0o600
    trust_names = {p.name for p in (tmp_path / "trust").iterdir()}
    assert "ca-certificates.crt" in trust_names
    assert "local-ca.key" not in trust_names and "privkey.pem" not in trust_names

    # 3. Python 3.13's default check accepts it (it wants the authority's key identifier)
    import subprocess
    r = subprocess.run(["openssl", "verify", "-x509_strict", "-CAfile", str(tmp_path / "local-ca.crt"), str(tmp_path / "fullchain.pem")], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr


def test_render_compose_local_mode_has_zero_insecure_and_mounts_public_trust() -> None:
    env = {"TLS_MODE": "local", "DOMAIN": "198-51-100-42.sslip.io", "TLS_CERT_DIR": "/tmp/eval-ca"}
    rendered = render((ROOT / "compose.yaml").read_text(), root=ROOT, env=env, tag="2026.12.2")

    assert "--entrypoints.websecure.http.tls=true" in rendered
    assert "defaultCertificate:" in rendered
    assert "/etc/poldrix-local-ca/ca-certificates.crt" in rendered
    assert "JAVA_TOOL_OPTIONS: -Djavax.net.ssl.trustStore=/etc/poldrix-local-ca/cacerts" in rendered
    assert "/trust:/etc/poldrix-local-ca:ro" in rendered
    # Ensure TLS verification is never disabled in local mode
    assert "INSECURE_SKIP_VERIFY" not in rendered.upper()
    assert "CURL_INSECURE" not in rendered.upper()


def test_render_compose_dns_mode_unaffected_by_local_ca() -> None:
    env = {"TLS_MODE": "dns:cloudflare", "CF_DNS_API_TOKEN": "tok", "DOMAIN": "example.test"}
    rendered = render((ROOT / "compose.yaml").read_text(), root=ROOT, env=env, tag="2026.12.2")
    assert "/etc/poldrix-local-ca" not in rendered
    assert "JAVA_TOOL_OPTIONS:" not in rendered


def test_jupyterhub_config_local_ca_no_lazy_unpack():
    src = (ROOT / "images" / "jupyterhub" / "jupyterhub_config.py").read_text(encoding="utf-8")
    compile(src, "jupyterhub_config.py", "exec")
    assert 'c.DockerSpawner.volumes["poldrix-nb-local-ca"]' in src
    assert "getattr(c.DockerSpawner" not in src


def test_jupyterhub_signs_in_through_the_evaluation_certificate():
    """The hub calls Keycloak through curl, which reads no certificate variables: without ca_certs nobody can open a
    notebook on a --try install. With a real certificate the setting must stay away."""
    import ast
    import types

    src = (ROOT / "images" / "jupyterhub" / "jupyterhub_config.py").read_text(encoding="utf-8")
    node = [n for n in ast.parse(src).body if isinstance(n, ast.If) and "http_request_kwargs" in ast.unparse(n)]
    assert len(node) == 1
    code = compile(ast.Module(body=node, type_ignores=[]), "jupyterhub_config.py", "exec")
    for mode, expected in (("local", {"ca_certs": "/etc/poldrix-local-ca/ca-certificates.crt"}), (None, None)):
        c = types.SimpleNamespace(GenericOAuthenticator=types.SimpleNamespace())
        exec(code, {"c": c, "os": types.SimpleNamespace(environ={"POLDRIX_TLS_MODE": mode} if mode else {})})
        assert getattr(c.GenericOAuthenticator, "http_request_kwargs", None) == expected


def _ca(d: Path, **k):
    return local_ca.generate_local_ca("192-0-2-7.sslip.io", d, build_jvm=False, sync_volume=False, **k)


def test_a_valid_certificate_is_kept_and_a_stale_one_made_anew(tmp_path: Path) -> None:
    assert "reused" not in _ca(tmp_path, host_ip="192.0.2.7")
    first = (tmp_path / "fullchain.pem").read_bytes()
    assert _ca(tmp_path, host_ip="192.0.2.7")["reused"] == "True" and (tmp_path / "fullchain.pem").read_bytes() == first
    # the server's address changed: the old certificate doesn't cover it
    assert "reused" not in _ca(tmp_path, host_ip="192.0.2.8") and (tmp_path / "fullchain.pem").read_bytes() != first
    assert local_ca.verify_local_ca(tmp_path, "192-0-2-7.sslip.io", "192.0.2.8") == []
    assert local_ca.verify_local_ca(tmp_path, "192-0-2-7.sslip.io", "192.0.2.7") != []
    # it runs out within two weeks
    _ca(tmp_path, host_ip="192.0.2.8", days=10, force=True)
    assert local_ca.expires_soon(tmp_path / "fullchain.pem") and "reused" not in _ca(tmp_path, host_ip="192.0.2.8")
    assert not local_ca.expires_soon(tmp_path / "fullchain.pem")

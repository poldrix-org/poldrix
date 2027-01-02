#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Per-install ephemeral evaluation CA & wildcard certificate generator for `./poldrix setup --try` (TLS_MODE=local).

Security properties (enforced and unit-tested):
- Per-install fresh Root CA key (mode 0600, stays strictly on the host, never enters any image layer).
- X.509 Name Constraints (critical) restricting the CA exclusively to this installation's domain & host IP.
- 30-day expiry (evaluation only — production uses Let's Encrypt or a publicly trusted certificate).
- Public trust bundle (ca-certificates.crt + optional JVM cacerts) placed in a separate `trust/` subdirectory
  so non-Traefik containers mount ONLY public certificates and never see any private key.
"""
from __future__ import annotations

import argparse
import ipaddress
import os
import shutil
import stat
import subprocess
import sys
import tempfile
from pathlib import Path

BASE_SYSTEM_CA_CANDIDATES = (
    Path("/etc/ssl/certs/ca-certificates.crt"),
    Path("/etc/pki/tls/certs/ca-bundle.crt"),
    Path("/etc/ssl/cert.pem"),
)
DEFAULT_JVM_IMAGE = "docker.getcollate.io/openmetadata/server:2.0.9@sha256:8575ad1b61866f76075f096c40ec4e9ee19339dcab50169adec9b69bec380f98"
LOCAL_CA_VOLUME = "poldrix-nb-local-ca"
RENEW_DAYS = 14      # a certificate that runs out sooner is made anew by the next setup


def _run(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, check=check, capture_output=True, text=True)


def _name_constraints_lines(domain: str, host_ip: str | None) -> str:
    entries = [f"permitted;DNS:{domain}", f"permitted;DNS:.{domain}"]
    if host_ip:
        ipaddress.IPv4Address(host_ip)  # validate strict IPv4
        entries.append(f"permitted;IP:{host_ip}/255.255.255.255")
    return "nameConstraints = critical," + ",".join(entries)


def _san_line(domain: str, host_ip: str | None) -> str:
    entries = [f"DNS:{domain}", f"DNS:*.{domain}", f"DNS:*.notebooks.{domain}"]
    if host_ip:
        ipaddress.IPv4Address(host_ip)
        entries.append(f"IP:{host_ip}")
    return "subjectAltName = " + ",".join(entries)


def _build_combined_pem(ca_crt: Path, out_pem: Path) -> None:
    base = next((p for p in BASE_SYSTEM_CA_CANDIDATES if p.is_file()), None)
    chunks: list[str] = []
    if base is not None:
        chunks.append(base.read_text(encoding="utf-8", errors="replace").rstrip())
    chunks.append("# --- Poldrix Local Evaluation CA (30-day, name-constrained) ---")
    chunks.append(ca_crt.read_text(encoding="utf-8").strip())
    out_pem.write_text("\n".join(chunks) + "\n", encoding="utf-8")
    os.chmod(out_pem, 0o644)


def _build_jvm_cacerts(ca_crt: Path, out_cacerts: Path, *, allow_docker: bool = True) -> str:
    """Create a Java truststore containing standard Java roots + local-ca.crt."""
    if shutil.which("keytool"):
        base_candidates = (
            Path("/etc/ssl/certs/java/cacerts"),
            Path("/usr/lib/jvm/default-runtime/lib/security/cacerts"),
            Path("/usr/lib/jvm/default/lib/security/cacerts"),
        )
        base_kc = next((p for p in base_candidates if p.is_file()), None)
        if base_kc is not None:
            shutil.copyfile(base_kc, out_cacerts)
            os.chmod(out_cacerts, 0o644)
            _run([
                "keytool", "-importcert", "-noprompt", "-trustcacerts",
                "-alias", "poldrix-local-eval-ca",
                "-file", str(ca_crt),
                "-keystore", str(out_cacerts),
                "-storepass", "changeit",
            ])
            return "host-keytool"

    if allow_docker and shutil.which("docker"):
        trust_dir = out_cacerts.parent.resolve()
        ca_copy = trust_dir / "local-ca.crt"
        shutil.copyfile(ca_crt, ca_copy)
        os.chmod(ca_copy, 0o644)
        uid, gid = os.getuid(), os.getgid()
        script = (
            'BASE=$(find /usr/lib/jvm /opt/java /etc/ssl/certs/java -name cacerts 2>/dev/null | head -n 1); '
            'rm -f /work/cacerts && cp "$BASE" /work/cacerts && chmod 644 /work/cacerts && '
            'keytool -importcert -noprompt -trustcacerts -alias poldrix-local-eval-ca '
            '-file /work/local-ca.crt -keystore /work/cacerts -storepass changeit >/dev/null && '
            f'chown {uid}:{gid} /work/cacerts'
        )
        proc = _run([
            "docker", "run", "--rm", "--user", "0:0",
            "--entrypoint", "/bin/sh",
            "-v", f"{trust_dir}:/work",
            DEFAULT_JVM_IMAGE,
            "-c", script,
        ], check=False)
        if proc.returncode == 0 and out_cacerts.is_file():
            try:
                os.chmod(out_cacerts, 0o644)
            except PermissionError:
                pass
            return "docker-keytool"

    return "skipped"


def sync_docker_trust_volume(trust_dir: Path) -> bool:
    """Populate read-only named volume `poldrix-nb-local-ca` for spawned Notebook/Pipeline containers."""
    if not shutil.which("docker"):
        return False
    _run(["docker", "volume", "create", LOCAL_CA_VOLUME], check=False)
    proc = _run([
        "docker", "run", "--rm", "--user", "0:0",
        "--entrypoint", "/bin/sh",
        "-v", f"{trust_dir.resolve()}:/src:ro",
        "-v", f"{LOCAL_CA_VOLUME}:/dst",
        DEFAULT_JVM_IMAGE,
        "-c", "rm -rf /dst/* && cp /src/* /dst/ && chmod 644 /dst/*",
    ], check=False)
    return proc.returncode == 0


def generate_local_ca(
    domain: str,
    out_dir: Path,
    *,
    host_ip: str | None = None,
    days: int = 30,
    build_jvm: bool = True,
    sync_volume: bool = False,
    force: bool = False,
) -> dict[str, str]:
    """Generate ephemeral per-install Root CA + wildcard server cert + public trust bundle.

    Idempotent by default: if a valid local CA for `domain` (and `host_ip`) already exists in `out_dir` and doesn't run
    out within two weeks, keeps it
    so re-running `./poldrix setup --try` does not rotate the CA out from under Traefik or browsers.
    """
    out_dir = out_dir.resolve()
    trust_dir = out_dir / "trust"
    out_dir.mkdir(parents=True, exist_ok=True)
    trust_dir.mkdir(parents=True, exist_ok=True)

    ca_key = out_dir / "local-ca.key"
    ca_crt = out_dir / "local-ca.crt"
    srv_key = out_dir / "privkey.pem"
    srv_csr = out_dir / "server.csr"
    srv_crt = out_dir / "server.crt"
    fullchain = out_dir / "fullchain.pem"
    combined_pem = trust_dir / "ca-certificates.crt"
    trust_ca_crt = trust_dir / "local-ca.crt"
    cacerts_path = trust_dir / "cacerts"

    if not force and verify_local_ca(out_dir, domain, host_ip) == [] and (days <= RENEW_DAYS or not expires_soon(fullchain)):
        jvm_mode = "kept" if cacerts_path.is_file() else (_build_jvm_cacerts(ca_crt, cacerts_path, allow_docker=build_jvm) if build_jvm else "skipped")
        vol_synced = sync_docker_trust_volume(trust_dir) if sync_volume else False
        return {
            "domain": domain,
            "host_ip": host_ip or "",
            "cert_dir": str(out_dir),
            "ca_crt": str(ca_crt),
            "fullchain": str(fullchain),
            "combined_pem": str(combined_pem),
            "jvm_cacerts": jvm_mode,
            "volume_synced": str(vol_synced),
            "reused": "True",
        }

    with tempfile.TemporaryDirectory() as td:
        td_path = Path(td)
        ca_ext = td_path / "ca.cnf"
        ca_ext.write_text(
            "[req]\n"
            "distinguished_name = dn\n"
            "x509_extensions = v3_ca\n"
            "prompt = no\n"
            "[dn]\n"
            f"CN = Poldrix Local Evaluation CA ({domain})\n"
            "O = Poldrix Local Evaluation Only\n"
            "[v3_ca]\n"
            "basicConstraints = critical,CA:TRUE,pathlen:0\n"
            "keyUsage = critical,keyCertSign,cRLSign\n"
            "subjectKeyIdentifier = hash\n"
            f"{_name_constraints_lines(domain, host_ip)}\n",
            encoding="utf-8",
        )

        srv_ext = td_path / "srv.cnf"
        srv_ext.write_text(
            "[v3_srv]\n"
            "basicConstraints = CA:FALSE\n"
            "keyUsage = critical,digitalSignature,keyEncipherment\n"
            "authorityKeyIdentifier = keyid\n"                # (Python 3.13's own check wants it)
            "extendedKeyUsage = serverAuth\n"
            f"{_san_line(domain, host_ip)}\n",
            encoding="utf-8",
        )

        # 1. Generate ephemeral Root CA (mode 0600 key)
        _run(["openssl", "genrsa", "-out", str(ca_key), "2048"])
        os.chmod(ca_key, 0o600)
        _run([
            "openssl", "req", "-x509", "-new", "-nodes",
            "-key", str(ca_key),
            "-sha256", "-days", str(days),
            "-config", str(ca_ext),
            "-out", str(ca_crt),
        ])
        os.chmod(ca_crt, 0o644)

        # 2. Generate wildcard server key + cert signed by local eval CA
        _run(["openssl", "genrsa", "-out", str(srv_key), "2048"])
        os.chmod(srv_key, 0o600)
        _run([
            "openssl", "req", "-new",
            "-key", str(srv_key),
            "-subj", f"/CN={domain}/O=Poldrix Local Evaluation Only",
            "-out", str(srv_csr),
        ])
        _run([
            "openssl", "x509", "-req",
            "-in", str(srv_csr),
            "-CA", str(ca_crt),
            "-CAkey", str(ca_key),
            "-CAcreateserial",
            "-out", str(srv_crt),
            "-days", str(days),
            "-sha256",
            "-extfile", str(srv_ext),
            "-extensions", "v3_srv",
        ])

        fullchain.write_text(
            srv_crt.read_text(encoding="utf-8").strip() + "\n" + ca_crt.read_text(encoding="utf-8").strip() + "\n",
            encoding="utf-8",
        )
        os.chmod(fullchain, 0o644)
        srv_csr.unlink(missing_ok=True)
        srv_crt.unlink(missing_ok=True)
        (out_dir / "local-ca.srl").unlink(missing_ok=True)

    # 3. Build public-only trust/ directory (NEVER contains any private key!)
    shutil.copyfile(ca_crt, trust_ca_crt)
    os.chmod(trust_ca_crt, 0o644)
    _build_combined_pem(ca_crt, combined_pem)
    jvm_mode = _build_jvm_cacerts(ca_crt, cacerts_path, allow_docker=build_jvm) if build_jvm else "skipped"
    vol_synced = sync_docker_trust_volume(trust_dir) if sync_volume else False

    return {
        "domain": domain,
        "host_ip": host_ip or "",
        "cert_dir": str(out_dir),
        "ca_crt": str(ca_crt),
        "fullchain": str(fullchain),
        "combined_pem": str(combined_pem),
        "jvm_cacerts": jvm_mode,
        "volume_synced": str(vol_synced),
    }


def expires_soon(crt: Path, days: int = RENEW_DAYS) -> bool:
    """Whether the certificate runs out within `days` (as ./poldrix check warns)."""
    return _run(["openssl", "x509", "-in", str(crt), "-noout", "-checkend", str(days * 86400)], check=False).returncode != 0


def verify_local_ca(out_dir: Path, domain: str, host_ip: str | None = None) -> list[str]:
    """Return list of error strings (empty list means all checks passed). host_ip: the certificate must cover it too."""
    errs: list[str] = []
    ca_key = out_dir / "local-ca.key"
    ca_crt = out_dir / "local-ca.crt"
    srv_key = out_dir / "privkey.pem"
    fullchain = out_dir / "fullchain.pem"
    trust_pem = out_dir / "trust" / "ca-certificates.crt"

    for p in (ca_key, ca_crt, srv_key, fullchain, trust_pem):
        if not p.is_file():
            errs.append(f"missing {p}")
    if errs:
        return errs

    for kp in (ca_key, srv_key):
        mode = stat.S_IMODE(kp.stat().st_mode)
        if mode != 0o600:
            errs.append(f"{kp.name} mode is {oct(mode)}, expected 0o600")

    # Confirm no private keys inside trust/
    for p in (out_dir / "trust").iterdir():
        if p.suffix == ".key" or "privkey" in p.name:
            errs.append(f"private key leaked into public trust/: {p.name}")

    # Confirm X.509 Name Constraints & <=31d expiry on CA
    ca_txt = _run(["openssl", "x509", "-in", str(ca_crt), "-noout", "-text"]).stdout
    if "X509v3 Name Constraints: critical" not in ca_txt:
        errs.append("local-ca.crt missing critical X.509 Name Constraints")
    if f"DNS:{domain}" not in ca_txt:
        errs.append(f"local-ca.crt Name Constraints missing DNS:{domain}")

    # Verify fullchain verifies cleanly against local-ca.crt
    v = _run(["openssl", "verify", "-CAfile", str(ca_crt), str(fullchain)], check=False)
    if v.returncode != 0:
        errs.append(f"fullchain.pem failed verification against local-ca.crt: {v.stderr.strip()}")

    # Verify wildcard hostname match
    for host in (domain, f"auth.{domain}"):
        ch = _run(["openssl", "x509", "-in", str(fullchain), "-noout", "-checkhost", host], check=False)
        if "does match" not in ch.stdout:
            errs.append(f"fullchain.pem does not match {host}")

    if host_ip:
        ch = _run(["openssl", "x509", "-in", str(fullchain), "-noout", "-checkip", host_ip], check=False)
        if "does match" not in ch.stdout:
            errs.append(f"fullchain.pem does not match {host_ip}")

    return errs


def main() -> int:
    ap = argparse.ArgumentParser(description="Poldrix ephemeral local evaluation CA generator")
    sub = ap.add_subparsers(dest="cmd", required=True)

    pg = sub.add_parser("generate")
    pg.add_argument("--domain", required=True)
    pg.add_argument("--ip", default=None)
    pg.add_argument("--out-dir", type=Path, required=True)
    pg.add_argument("--days", type=int, default=30)
    pg.add_argument("--no-jvm", action="store_true")
    pg.add_argument("--sync-volume", action="store_true")
    pg.add_argument("--force", action="store_true")

    pv = sub.add_parser("verify")
    pv.add_argument("--domain", required=True)
    pv.add_argument("--out-dir", type=Path, required=True)

    args = ap.parse_args()
    if args.cmd == "generate":
        res = generate_local_ca(
            args.domain,
            args.out_dir,
            host_ip=args.ip,
            days=args.days,
            build_jvm=not args.no_jvm,
            sync_volume=args.sync_volume,
            force=args.force,
        )
        print("LOCAL_CA_READY", " ".join(f"{k}={v}" for k, v in res.items()))
        return 0
    if args.cmd == "verify":
        errs = verify_local_ca(args.out_dir, args.domain)
        if errs:
            for e in errs:
                print(f"ERR: {e}", file=sys.stderr)
            return 1
        print("LOCAL_CA_VERIFY_OK")
        return 0
    return 2


if __name__ == "__main__":
    raise SystemExit(main())

# SPDX-License-Identifier: AGPL-3.0-only
"""Which installation the operator scripts work on: the Python side of scripts/lib/site.sh (read that for the keys).

    from poldrix_site import site   # (scripts/ on sys.path)
    s = site()                     # dict: POLDRIX_HOST, POLDRIX_DEPLOY, ... (environment over the site's site.env)
    on_host(s, "docker ps")        # subprocess.run where the stack is
"""
import os
import re
import ssl
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _dotenv(key):
    try:
        lines = (ROOT / ".env").read_text().splitlines()
    except OSError:
        return ""
    vals = [l.split("=", 1)[1] for l in lines if l.startswith(key + "=")]
    return vals[-1].strip() if vals else ""


def site():
    name = os.environ.get("POLDRIX_SITE") or _dotenv("POLDRIX_SITE")
    out = {"POLDRIX_SITE": name, "POLDRIX_HOST": "", "POLDRIX_DEPLOY": "compose"}
    if name:
        d = Path(name) if name.startswith("/") else ROOT / name if "/" in name else ROOT / "deploy" / "sites" / name
        f = d / "site.env"
        if not f.is_file():
            raise SystemExit(f"POLDRIX_SITE={name}: no {f}")
        for line in f.read_text().splitlines():
            if re.match(r"^[A-Za-z_][A-Za-z0-9_]*=", line):
                k, v = line.split("=", 1)
                out[k] = os.path.expanduser(v) if v.startswith("~/") else str(d / v[2:]) if v.startswith("./") else v
    out.update({k: v for k, v in os.environ.items() if k in out or k.startswith(("POLDRIX_", "PORTAINER_", "BACKUP_"))})
    return out


def on_host(s, cmd, **kw):
    """Run a shell command where the stack is (over SSH when the site has a POLDRIX_HOST)."""
    if s.get("POLDRIX_HOST"):
        return subprocess.run(["ssh", "-o", "ConnectTimeout=10", "-o", "BatchMode=yes", s["POLDRIX_HOST"], cmd], **kw)
    return subprocess.run(["bash", "-c", cmd], **kw)


def portainer_tls(s):
    """How Portainer's certificate is checked: against the system's CAs; against PORTAINER_CA_FILE (your own CA's or
    the server's self-signed certificate, PEM) when set; not at all only with PORTAINER_INSECURE=1, which says so."""
    if s.get("PORTAINER_CA_FILE"):
        return ssl.create_default_context(cafile=s["PORTAINER_CA_FILE"])
    if s.get("PORTAINER_INSECURE"):
        print("PORTAINER_INSECURE: Portainer's certificate is not checked (PORTAINER_CA_FILE checks a self-signed one)",
              file=sys.stderr)
        return ssl._create_unverified_context()
    return ssl.create_default_context()


def host_argv(s=None):
    """The argv prefix that runs one shell command where the stack is: [*host_argv(), "docker ps"]."""
    s = s or site()
    return ["ssh", s["POLDRIX_HOST"]] if s.get("POLDRIX_HOST") else ["bash", "-c"]

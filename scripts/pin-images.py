#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Pin third-party images to digests: `image:` lines in compose.yaml and `FROM` lines in the
Dockerfiles become `repo:tag@sha256:...`, so a redeploy or rebuild can't pick up an image nobody
tested (a moved tag, a compromised registry account). Our own ghcr.io/poldrix-org images stay on
their tags: they're built from this repository.

    scripts/pin-images.py              # pin what isn't pinned yet: compose images to the digest
                                       # the stack's host runs now, Dockerfile bases to the registry's
    scripts/pin-images.py --refresh    # re-resolve every tag at the registry (an update: review
                                       # the diff, deploy, run the tests, commit)
    scripts/pin-images.py --check      # exit 1 if anything is unpinned (for CI / check.sh)

To move to a new version, edit the tag and run with --refresh (the old digest is replaced).
Digests are looked up on the stack's host (scripts/lib/site.sh), which has registry access and the images.
"""
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from poldrix_site import host_argv, site  # noqa: E402
ON_HOST = host_argv()
HOST = site().get("POLDRIX_HOST") or "this host"
OWN = "ghcr.io/poldrix-org/"
# image: [&anchor ]ref        FROM ref [AS x]
COMPOSE_RE = re.compile(r"^(?P<pre>\s+image:\s+(?:&\w+\s+)?)(?P<ref>[^\s#*][^\s#]*)", re.M)
FROM_RE = re.compile(r"^(?P<pre>FROM\s+)(?P<ref>[^\s$][^\s]*)", re.M)
DEFAULT_VAR = re.compile(r"\$\{[A-Z0-9_]+:-([^}]+)\}")


def remote(cmd: str) -> str:
    return subprocess.run([*ON_HOST, cmd], capture_output=True, text=True, timeout=120).stdout.strip()


def split(ref: str):
    name, _, digest = ref.partition("@")
    return DEFAULT_VAR.sub(r"\1", name), digest


def local_digest(name: str) -> str:
    repo = name.rsplit(":", 1)[0]
    out = remote(f"docker image inspect -f '{{{{range .RepoDigests}}}}{{{{.}}}} {{{{end}}}}' {name} 2>/dev/null")
    for d in out.split():
        if d.split("@")[0] == repo:
            return d.split("@")[1]
    return ""


def registry_digest(name: str) -> str:
    out = remote(f"timeout 60 docker buildx imagetools inspect --format '{{{{.Manifest.Digest}}}}' {name}")
    return out if out.startswith("sha256:") else ""


def pin(path: Path, rx, prefer_local: bool, refresh: bool, check: bool) -> list[str]:
    text = path.read_text()
    problems = []

    def sub(m):
        ref = m.group("ref")
        if ref.startswith(OWN):
            return m.group(0)
        name, digest = split(ref)
        if digest and not refresh:
            return m.group(0)
        if check:
            problems.append(f"{path.relative_to(ROOT)}: {ref} is not pinned")
            return m.group(0)
        new = (local_digest(name) if prefer_local and not refresh else "") or registry_digest(name)
        if not new:
            sys.exit(f"no digest for {name} (is it pulled on {HOST} / does the tag exist?)")
        if new != digest:
            print(f"{path.relative_to(ROOT)}: {name} -> {new[:19]}…")
        return f"{m.group('pre')}{name}@{new}"

    out = rx.sub(sub, text)
    if out != text:
        path.write_text(out)
    return problems


def main():
    refresh, check = "--refresh" in sys.argv, "--check" in sys.argv
    problems = pin(ROOT / "compose.yaml", COMPOSE_RE, True, refresh, check)
    for df in sorted([ROOT / "studio/Dockerfile", *ROOT.glob("images/*/Dockerfile")]):
        problems += pin(df, FROM_RE, False, refresh, check)
    if problems:
        print("\n".join(problems))
        sys.exit(1)


if __name__ == "__main__":
    main()

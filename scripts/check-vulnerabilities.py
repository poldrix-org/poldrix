#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Known vulnerabilities in the Python packages the images pin (every constraints.txt), from the OSV database (osv.dev).

    scripts/check-vulnerabilities.py

Sends package names and versions only. Exits 1 when a pinned version has an advisory that isn't in
scripts/vulnerabilities-accepted.txt, and names the lowest version that fixes it; 2 when the database can't be asked.
A match says that the version is affected, not that Poldrix uses the vulnerable part. Runs every week
(.github/workflows/vulnerabilities.yml); not part of check.sh, whose result must not change from one day to the next.
"""
import json
import re
import sys
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ACCEPTED = ROOT / "scripts" / "vulnerabilities-accepted.txt"
API = "https://api.osv.dev/v1"


def norm(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def pins(root: Path = ROOT) -> dict[tuple[str, str], list[str]]:
    """(package, version) -> the images that pin it."""
    out: dict[tuple[str, str], list[str]] = {}
    for f in sorted([*root.glob("images/*/constraints.txt"), root / "studio" / "constraints.txt"]):
        for line in f.read_text().splitlines():
            m = re.match(r"([A-Za-z0-9._-]+)==([^\s;#]+)", line)
            if m:
                out.setdefault((norm(m[1]), m[2]), []).append(f.parent.name)
    return out


def accepted(text: str) -> dict[tuple[str, str], str]:
    """(package, advisory) -> why; lines of `package advisory reason`."""
    out = {}
    for line in text.splitlines():
        if line.strip() and not line.startswith("#"):
            pkg, adv, why = line.split(None, 2)
            out[(norm(pkg), adv)] = why
    return out


def ask(path: str, body: dict | None = None) -> dict:
    req = urllib.request.Request(API + path, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def key(v: str) -> tuple:
    return tuple(int(x) for x in re.findall(r"\d+", v))


def fixed_in(vuln: dict, pkg: str, version: str) -> str:
    """The lowest fixed version above this one, or ''."""
    got = [e["fixed"] for a in vuln.get("affected", []) if norm(a.get("package", {}).get("name", "")) == pkg
           for r in a.get("ranges", []) if r.get("type") != "GIT" for e in r.get("events", []) if "fixed" in e]
    return min((v for v in got if key(v) > key(version)), key=key, default="")


def main() -> int:
    have, ok = pins(), accepted(ACCEPTED.read_text())
    todo, found, used = list(have), [], set()
    try:
        ids: dict[tuple[str, str], list[str]] = {}
        for i in range(0, len(todo), 500):
            part = todo[i:i + 500]
            res = ask("/querybatch", {"queries": [{"package": {"name": n, "ecosystem": "PyPI"}, "version": v} for n, v in part]})
            for p, r in zip(part, res["results"], strict=True):
                ids[p] = [x["id"] for x in r.get("vulns") or []]
        details = {i: ask("/vulns/" + i) for i in sorted({x for l in ids.values() for x in l})}
    except (urllib.error.URLError, TimeoutError, ValueError, KeyError) as e:
        print(f"The vulnerability database (osv.dev) can't be asked: {e}", file=sys.stderr)
        return 2
    for (name, version), l in sorted(ids.items()):
        done: set[str] = set()                                   # (one advisory can have several ids: named once)
        for i in l:
            v = details[i]
            same = {i, *v.get("aliases", [])}
            if v.get("withdrawn") or same & done:
                continue
            done |= same
            hit = {(name, x) for x in same} & set(ok)
            used |= hit
            if not hit:
                found.append(f"{name}=={version}  {i}  fixed in: {fixed_in(v, name, version) or 'no version yet'}  ({', '.join(have[(name, version)])})")
    for pkg, adv in sorted(set(ok) - used):
        print(f"· {pkg} {adv}: accepted, no longer found: take it out of {ACCEPTED.relative_to(ROOT)}")
    print("\n".join(found))
    print(f"{len(have)} pinned packages, {len(found)} advisories not accepted, {len(used)} accepted")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())

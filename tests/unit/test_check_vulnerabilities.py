# SPDX-License-Identifier: AGPL-3.0-only
"""scripts/check-vulnerabilities.py: what it reads from the repository, and what it says about an advisory (no network)."""
import importlib.util

from support import REPO

spec = importlib.util.spec_from_file_location("check_vulnerabilities", REPO / "scripts" / "check-vulnerabilities.py")
cv = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cv)

VULN = {"id": "GHSA-x", "aliases": ["CVE-1"], "affected": [{"package": {"name": "My_Pkg"}, "ranges": [
    {"type": "ECOSYSTEM", "events": [{"introduced": "0"}, {"fixed": "1.9.10"}]}, {"type": "ECOSYSTEM", "events": [{"introduced": "2"}, {"fixed": "2.1"}]}]}]}


def run(monkeypatch, tmp_path, accepted, version="1.9.9"):
    f = tmp_path / "accepted.txt"
    f.write_text(accepted)
    monkeypatch.setattr(cv, "ROOT", tmp_path)
    monkeypatch.setattr(cv, "ACCEPTED", f)
    monkeypatch.setattr(cv, "pins", lambda: {("my-pkg", version): ["apps"]})
    monkeypatch.setattr(cv, "ask", lambda path, body=None: {"results": [{"vulns": [{"id": "GHSA-x"}]}]} if body else VULN)
    return cv.main()


def test_an_advisory_fails_with_its_fix_unless_accepted(monkeypatch, tmp_path, capsys):
    assert run(monkeypatch, tmp_path, "") == 1
    assert "my-pkg==1.9.9  GHSA-x  fixed in: 1.9.10  (apps)" in capsys.readouterr().out
    assert run(monkeypatch, tmp_path, "# why\nmy_pkg CVE-1 not used\n") == 0              # (by any of its ids)
    assert run(monkeypatch, tmp_path, "my-pkg CVE-1 not used\nother CVE-2 gone\n") == 0
    assert "other CVE-2: accepted, no longer found" in capsys.readouterr().out


def test_an_unreachable_database_is_not_a_clean_result(monkeypatch, tmp_path):
    def down(*a, **k):
        raise cv.urllib.error.URLError("down")
    monkeypatch.setattr(cv, "ask", down)
    monkeypatch.setattr(cv, "pins", lambda: {("a", "1"): ["apps"]})
    assert cv.main() == 2


def test_the_accepted_list_has_reasons_for_packages_that_are_pinned():
    acc = cv.accepted(cv.ACCEPTED.read_text())
    names = {cv.norm(x.split("==")[0]) for f in REPO.glob("images/*/constraints.txt") for x in f.read_text().splitlines() if "==" in x}
    assert acc and all(n in names and len(why) > 10 for (n, _), why in acc.items())

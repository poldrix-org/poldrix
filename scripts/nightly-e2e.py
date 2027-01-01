#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""The whole end-to-end suite, on the test server itself: every night (scripts/install-nightly-e2e.sh), or by hand before a release.

    scripts/nightly-e2e.py                      # every section; results and report in ~/.local/state/poldrix-e2e/
    scripts/nightly-e2e.py --only pages,excel_odata --no-mail

Runs the suite of this checkout against the Studio that runs here, and notes whether they're the same version. Mails a report
(to BACKUP_ALERT_EMAIL, through the stack's mail settings) only when something changed since the last run: a new failure, a page
that got slower, something that works again, or a run that didn't finish. For a test site only (POLDRIX_TEST_SITE=1): it restarts
Studio and switches features off and on. A file ~/.no-nightly-e2e skips it (a recording, a demo)."""
import argparse
import datetime as dt
import email.message
import fcntl
import hashlib
import json
import os
import smtplib
import ssl
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
STATE = Path(os.environ.get("E2E_STATE") or Path.home() / ".local/state/poldrix-e2e")
LOCAL_CA = ROOT / ".poldrix-local-ca/local-ca.crt"
MSSQL, MSSQL_ACCEPTED = ("sql_server", "mssql_cdc"), Path.home() / ".poldrix-mssql-licence-accepted"     # (made by hand: docs/development.md)
SLOWER, SLOWER_MS = 1.5, 150            # a page is slower when it takes half as long again, and 150 ms more


def dotenv() -> dict:
    return dict(ln.split("=", 1) for ln in (ROOT / ".env").read_text().splitlines() if "=" in ln and not ln.startswith("#"))


def sh(*a: str, timeout: int = 120, **k) -> subprocess.CompletedProcess:
    return subprocess.run(list(a), capture_output=True, text=True, timeout=timeout, **k)


def same_studio() -> bool:
    """Is the Studio running here this checkout's? Its Python, templates and scripts, file by file."""
    kinds = (".py", ".html", ".js", ".css")
    ours = {str(p.relative_to(ROOT / "studio")): p.read_bytes() for p in (ROOT / "studio/app").rglob("*") if p.suffix in kinds and p.is_file()}
    code = ("import hashlib,json,pathlib\nr=pathlib.Path('/srv/studio')\n"
            f"print(json.dumps({{str(p.relative_to(r)):hashlib.sha256(p.read_bytes()).hexdigest() for p in (r/'app').rglob('*') if p.suffix in {kinds!r} and p.is_file()}}))")
    r = sh("docker", "exec", "poldrix-studio-1", "python3", "-c", code)
    return r.returncode == 0 and json.loads(r.stdout) == {k: hashlib.sha256(v).hexdigest() for k, v in ours.items()}


def browser() -> str:
    """A headless Chromium from the pipelines image, which has one with every library it needs (nothing to install here)."""
    image = sh("docker", "inspect", "-f", "{{.Image}}", "poldrix-pipelines-1").stdout.strip()
    if not image:
        image = sh("sh", "-c", "docker images --format '{{.Repository}}:{{.Tag}} {{.ID}}' | grep '/poldrix-pipelines:' | head -1 | cut -d' ' -f2").stdout.strip()
    d = STATE / "browser"
    run = d / "chromium"
    if (d / "fonts.conf").exists() and (d / "image").exists() and (d / "image").read_text() == image:
        return str(run)
    subprocess.run(["rm", "-rf", str(d)], check=True)
    (d / "lib").mkdir(parents=True)
    take = ("b=$(find / -type f \\( -name chrome-headless-shell -o -name headless_shell \\) 2>/dev/null | head -1); [ -n \"$b\" ] || exit 3; cp -r \"$(dirname \"$b\")\" /tmp/b; "
            "mkdir -p /tmp/b/lib; ldd \"$b\" | sed -n 's/.*=> \\(\\/[^ ]*\\).*/\\1/p' | grep -v -E '/(libc|libm|libdl|libpthread|librt|ld-linux[^/]*)\\.so' | xargs -I{} cp -L {} /tmp/b/lib/; "
            "for l in libsoftokn3 libfreebl3 libfreeblpriv3 libnssckbi libnssutil3; do f=$(find /usr/lib -name $l.so | head -1); [ -n \"$f\" ] && cp -L \"$f\" /tmp/b/lib/; done; "
            "mkdir -p /tmp/b/fonts; find /usr/share/fonts -name '*.ttf' -size -3000k | head -60 | xargs -I{} cp {} /tmp/b/fonts/; "
            "basename \"$b\" > /tmp/b/name; tar cf - -C /tmp/b .")
    p = subprocess.run(["docker", "run", "--rm", "--user", "0", "--network", "none", "--entrypoint", "sh", image, "-c", take], capture_output=True, timeout=300)
    if p.returncode:
        raise SystemExit("no headless browser in the pipelines image: " + p.stderr.decode()[-300:])
    subprocess.run(["tar", "xf", "-", "-C", str(d)], input=p.stdout, check=True)
    (d / "fonts.conf").write_text('<?xml version="1.0"?><!DOCTYPE fontconfig SYSTEM "fonts.dtd">'          # (a bare server has none: it crashes)
                                  f"<fontconfig><dir>{d}/fonts</dir><dir>/usr/share/fonts</dir><cachedir>{d}/fc</cachedir></fontconfig>")
    trust = "--ignore-certificate-errors " if LOCAL_CA.exists() else ""      # (an evaluation's own certificate)
    run.write_text(f'#!/bin/sh\nexport LD_LIBRARY_PATH="{d}/lib" FONTCONFIG_FILE="{d}/fonts.conf"\nexec "{d}/{(d / "name").read_text().strip()}" {trust}"$@"\n')
    run.chmod(0o755)
    (d / "image").write_text(image)
    return str(run)


def compare(now: dict, before: dict | None) -> dict[str, list[str]]:
    """What changed since the last run: {"new": failures, "slower": pages, "fixed": ..., "still": failures it had already}."""
    a, b = now.get("sections", {}), (before or {}).get("sections", {})
    bad = lambda r: r.get("result") == "failed"                   # noqa: E731
    out = {"new": [f"{k}: {r['first']}" for k, r in a.items() if bad(r) and not bad(b.get(k, {}))],
           "still": [f"{k}: {r['first']}" for k, r in a.items() if bad(r) and bad(b.get(k, {}))],
           "fixed": [k for k, r in b.items() if bad(r) and a.get(k, {}).get("result") in ("passed", "flaky")],
           "slower": []}
    for k, r in a.items():
        was = b.get(k, {}).get("ms", {})
        out["slower"] += [f"{page}: {was[page]} → {ms} ms" for page, ms in r.get("ms", {}).items()
                          if page in was and ms > was[page] * SLOWER and ms - was[page] > SLOWER_MS]
    return {k: sorted(v) for k, v in out.items()}


def report(now: dict, diff: dict[str, list[str]], host: str) -> tuple[str, str]:
    """(subject, text)"""
    parts = now.get("sections", {})
    n = {k: sorted(s for s, r in parts.items() if r["result"] == k) for k in ("passed", "flaky", "untested", "failed")}
    head = (f"{len(diff['new'])} new failure{'s' if len(diff['new']) != 1 else ''}" if diff["new"] else
            f"{len(diff['slower'])} page{'s' if len(diff['slower']) != 1 else ''} slower" if diff["slower"] else
            "works again" if diff["fixed"] and not n["failed"] else f"{len(n['failed'])} still failing" if n["failed"] else "all passed")
    out = [f"{len(parts)} sections in {now.get('minutes', 0):g} minutes on {host}: {len(n['passed']) + len(n['flaky'])} passed, {len(n['failed'])} failed, {len(n['untested'])} not tested.",
           f"Version {now.get('commit', '')[:8]}" + ("" if now.get("same_studio") else " (the Studio running here is another version)") + (", with uncommitted changes" if now.get("changed") else "") + "."]
    for title, items in (("New failures", diff["new"]), ("Slower pages", diff["slower"]), ("Works again", diff["fixed"]), ("Failing since earlier", diff["still"]),
                         ("Passed only the second time", [f"{k}: {parts[k]['first']}" for k in n["flaky"]]), ("Not tested here", [f"{k}: {parts[k]['first']}" for k in n["untested"]])):
        if items:
            out += ["", title + ":"] + [f"- {x}" for x in items]
    return f"Poldrix tests: {head}", "\n".join(out) + "\n"


def send(env: dict, subject: str, text: str) -> str:
    v = lambda k: env.get(k, "").strip()                          # noqa: E731
    to, host, port, user, pw = v("BACKUP_ALERT_EMAIL"), v("SMTP_HOST"), v("SMTP_PORT"), v("SMTP_USER"), v("SMTP_PASSWORD")
    if not host and v("RESEND_API_KEY"):
        host, port, user, pw = "smtp.resend.com", port or "465", user or "resend", pw or v("RESEND_API_KEY")
    if not host or not to:
        return "no mail configured"
    port = port or "587"
    sec = v("SMTP_SECURITY") or ("ssl" if port == "465" else "starttls")
    m = email.message.EmailMessage()
    m["From"], m["To"], m["Subject"] = f"Poldrix tests <{v('MAIL_FROM') or 'noreply@' + (v('MAIL_DOMAIN') or v('DOMAIN'))}>", to, subject
    m.set_content(text)
    tls = ssl.create_default_context()
    with (smtplib.SMTP_SSL(host, int(port), timeout=30, context=tls) if sec == "ssl" else smtplib.SMTP(host, int(port), timeout=30)) as s:
        if sec == "starttls":
            s.starttls(context=tls)
        if user:
            s.login(user, pw)
        s.send_message(m)
    return "sent"


def merged(now: dict, more: dict) -> dict:
    """A run with the sections of a second one in it."""
    return {**now, "sections": {**now["sections"], **more["sections"]}, "minutes": round(now["minutes"] + more["minutes"], 1)}


def wait_for_quiet(minutes: int = 30) -> None:
    """Not during a backup."""
    end = time.time() + minutes * 60
    while time.time() < end and sh("systemctl", "show", "-p", "ActiveState", "--value", "poldrix-backup.service").stdout.strip() in ("active", "activating"):
        time.sleep(20)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--only", default="", help="these sections (not kept as the last run)")
    ap.add_argument("-j", type=int, default=3)
    ap.add_argument("--no-mail", action="store_true")
    a = ap.parse_args()
    env = dotenv()
    if env.get("POLDRIX_TEST_SITE", "").strip() != "1":
        raise SystemExit("this isn't a test site (POLDRIX_TEST_SITE=1 in .env): the suite restarts Studio and switches features off")
    if (Path.home() / ".no-nightly-e2e").exists() and not a.only:
        print("skipped: ~/.no-nightly-e2e")
        return 0
    STATE.mkdir(parents=True, exist_ok=True)
    lock = open(STATE / "lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise SystemExit("another run is going on") from None
    wait_for_quiet()
    day = dt.datetime.now().strftime("%Y-%m-%d-%H%M")
    d = STATE / "runs" / day
    d.mkdir(parents=True)
    host = os.uname().nodename
    ip = sh("docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", "poldrix-keycloak-1").stdout.split()
    run_env = {**os.environ, "POLDRIX_SITE": "", "E2E_GO_ON": "1", "E2E_KC_ADMIN_URL": f"http://{ip[0]}:8080" if ip else "",
               "PATH": f"{Path.home()}/.local/bin:{os.environ.get('PATH', '/usr/bin:/bin')}"}
    if LOCAL_CA.exists():
        both = STATE / "ca.pem"
        both.write_text(Path("/etc/ssl/certs/ca-certificates.crt").read_text() + LOCAL_CA.read_text())
        run_env |= {"REQUESTS_CA_BUNDLE": str(both), "SSL_CERT_FILE": str(both)}
    last = STATE / "latest.json"
    before = json.loads(last.read_text()) if last.exists() else None
    cdc = False
    try:
        run_env["E2E_CHROMIUM"] = browser()
        r = sh("scripts/test-fixtures.sh", cwd=ROOT, env=run_env, timeout=900)
        print((r.stdout + r.stderr).strip()[-600:])
        if not sh("docker", "ps", "-q", "--filter", "name=poldrix-test-mysql").stdout.strip():
            cdc = sh("scripts/test-cdc.sh", "start", cwd=ROOT, env=run_env, timeout=900).returncode == 0
        which = a.only.split(",") if a.only else ["--all"]
        subprocess.run(["python3", "-u", "scripts/e2e-parallel.py", *which, "-j", str(a.j), "--retry", "--log-dir", str(d), "--json", str(d / "results.json")],
                       cwd=ROOT, env=run_env, timeout=4 * 3600)
        now = json.loads((d / "results.json").read_text())
        if not a.only and MSSQL_ACCEPTED.exists():               # (last and alone: it takes up to 2 GB)
            if cdc:
                sh("scripts/test-cdc.sh", "stop", cwd=ROOT, env=run_env)
                cdc = False
            try:
                r = sh("scripts/test-mssql.sh", "start", cwd=ROOT, env=run_env, timeout=900)
                print("sample SQL Server:", (r.stdout + r.stderr).strip()[-200:])
                more = d / "mssql.json"
                subprocess.run(["python3", "-u", "scripts/e2e-parallel.py", *MSSQL, "-j", "1", "--retry", "--log-dir", str(d), "--json", str(more)],
                               cwd=ROOT, env=run_env, timeout=3600)
                now = merged(now, json.loads(more.read_text()))
            finally:
                sh("scripts/test-mssql.sh", "stop", cwd=ROOT, env=run_env)
        now["same_studio"] = same_studio()
        (d / "results.json").write_text(json.dumps(now, indent=1, ensure_ascii=False))
        diff = compare(now, before)
        subject, text = report(now, diff, host)
        tell = before is None or diff["new"] or diff["slower"] or diff["fixed"]
    except Exception as e:                                        # noqa: BLE001
        now, subject, text, tell = None, "Poldrix tests: the run didn't finish", f"{type(e).__name__}: {e}\nLogs on {host}: {d}\n", True
    finally:
        if cdc:
            sh("scripts/test-cdc.sh", "stop", cwd=ROOT, env=run_env)
    text += f"\nLogs on {host}: {d}\n"
    (d / "report.txt").write_text(subject + "\n\n" + text)
    if now and not a.only:
        last.write_text((d / "results.json").read_text())
    (STATE / "report.txt").write_text(subject + "\n\n" + text)
    print("\n" + subject + "\n\n" + text)
    if tell and not a.no_mail:
        try:
            print("mail:", send(env, subject, text))
        except Exception as e:                                    # noqa: BLE001
            print("mail failed:", type(e).__name__)
    for old in sorted((STATE / "runs").iterdir())[:-14]:          # two weeks of logs
        subprocess.run(["rm", "-rf", str(old)])
    return 0 if now and not any(r["result"] == "failed" for r in now["sections"].values()) else 1


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""./poldrix doctor: what a bug report needs to know about this installation, as Markdown that's safe to post in public.

Allowlist first: nothing is copied through and then cleaned. Every value here is a number, a word from a fixed list or a
version that matches a version's pattern; anything else is left out ("other"). So no log lines, domain, addresses, server
or people's names, container names of people's notebooks, SQL or settings' values can be in it, whatever they look like.
Nothing is sent anywhere: it prints, and the person decides."""
import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RELEASE = re.compile(r"\d{4}\.\d{2}\.\d{1,3}(-\d{1,5}-g[0-9a-f]{7,40})?|[0-9a-f]{7,40}")
VERSION = re.compile(r"\d{1,4}(\.\d{1,5}){1,3}")
CHOICES = {"TLS_MODE": ("http", "manual", "local"), "DIRECTORY_SOURCE": ("poldrix", "scim", "sim"),
           "REPORTS_ENGINE": ("native", "superset")}
OSES = ("Ubuntu", "Debian GNU/Linux", "Fedora Linux", "Rocky Linux", "AlmaLinux", "Red Hat Enterprise Linux", "Arch Linux", "openSUSE Leap",
        "CentOS Stream", "Amazon Linux", "Omarchy")
# what the logs are searched for: only how often each was seen is told, never a line
SIGNS = {"out of memory": r"OutOfMemoryError|Cannot allocate memory|\boom[- ]?kill", "disk full": r"no space left on device",
         "connection refused": r"connection refused", "name not found": r"name or service not known|no such host|UnknownHostException",
         "certificate problem": r"certificate verify failed|x509:|PKIX path", "timeout": r"timed? ?out",
         "permission denied": r"permission denied", "Python error": r"^Traceback \(most recent call last\)"}


def run(*cmd: str, timeout: int = 20) -> str:
    try:
        r = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, errors="replace", timeout=timeout)
        return (r.stdout + r.stderr) if cmd[:2] == ("docker", "logs") else r.stdout if r.returncode == 0 else ""
    except (OSError, subprocess.TimeoutExpired):
        return ""


def only(pattern: re.Pattern, text: str, other: str = "other") -> str:
    """The text when it is exactly what the pattern allows."""
    text = (text or "").strip()
    return text if pattern.fullmatch(text) else (other if text else "unknown")


def env() -> dict:
    try:
        lines = (ROOT / ".env").read_text().splitlines()
    except OSError:
        return {}
    return dict(x.split("=", 1) for x in lines if re.match(r"[A-Z_]+=", x))


def services() -> list[str]:
    """The names of the product's own services, from its compose file: the only container names a report can hold."""
    text = (ROOT / "compose.yaml").read_text()
    part = re.split(r"(?m)^services:\s*$", text, maxsplit=1)[-1]
    part = re.split(r"(?m)^\S", part, maxsplit=1)[0]
    return re.findall(r"(?m)^  ([a-z0-9][a-z0-9-]*):", part)


def machine() -> list[tuple[str, str]]:
    release = dict(re.findall(r'(?m)^([A-Z_]+)="?([^"\n]*)"?$', Path("/etc/os-release").read_text())) if os.path.exists("/etc/os-release") else {}
    name = release.get("NAME", "")
    system = (name if name in OSES else "other Linux") + (f" {release['VERSION_ID']}" if re.fullmatch(r"\d{1,8}(\.\d{1,4})?", release.get("VERSION_ID", "")) else "")
    mem = {k: int(v) for k, v in re.findall(r"(?m)^(\w+):\s+(\d+) kB", Path("/proc/meminfo").read_text())}
    gb = lambda k: f"{mem.get(k, 0) / 1048576:.1f} GB"                                      # noqa: E731
    kernel = re.match(r"\d+\.\d+(\.\d+)?", os.uname().release)
    docker_root = run("docker", "info", "--format", "{{.DockerRootDir}}").strip() or "/"
    try:
        d = os.statvfs(docker_root if os.path.exists(docker_root) else "/")
        disk = f"{d.f_bavail * d.f_frsize / 2**30:.0f} GB free of {d.f_blocks * d.f_frsize / 2**30:.0f} GB"
    except OSError:
        disk = "unknown"
    zram = "yes" if re.search(r"(?m)^/dev/zram", Path("/proc/swaps").read_text() if os.path.exists("/proc/swaps") else "") else "no"
    return [("System", f"{system}, kernel {kernel.group(0) if kernel else 'unknown'}, {os.uname().machine if os.uname().machine in ('x86_64', 'aarch64') else 'other'}"),
            ("CPU cores", str(len(os.sched_getaffinity(0)))), ("Memory", f"{gb('MemTotal')}, {gb('MemAvailable')} available"),
            ("Swap", f"{gb('SwapTotal')}, {gb('SwapFree')} free, compressed in memory: {zram}"), ("Disk for Docker", disk),
            ("Docker", only(VERSION, run("docker", "version", "--format", "{{.Server.Version}}"))),
            ("Compose", only(VERSION, run("docker", "compose", "version", "--short").strip().lstrip("v")))]


def settings(e: dict) -> list[tuple[str, str]]:
    def choice(k, default):
        v = e.get(k) or default
        return v if v in CHOICES[k] else "dns (a provider)" if k == "TLS_MODE" and v.startswith("dns:") else "other"
    yes = lambda on: "yes" if on else "no"                                                     # noqa: E731
    firewall = run("systemctl", "is-enabled", "poldrix-egress.service").strip() == "enabled"
    version = run("git", "describe", "--tags", "--always", "--match", "[0-9]*").strip()
    return [("Poldrix", only(RELEASE, version, "a version of its own") + (", with local changes" if run("git", "status", "--porcelain", "--untracked-files=no").strip() else "")),
            ("Certificates", choice("TLS_MODE", "http")), ("Sign-in", choice("DIRECTORY_SOURCE", "poldrix")),
            ("Reports", choice("REPORTS_ENGINE", "native")),
            ("Mail", "resend" if e.get("RESEND_API_KEY") else "smtp" if e.get("SMTP_HOST") else "none"),
            ("AI server set", yes(e.get("POLDRIX_AI_URL"))), ("Backups set", yes(e.get("BACKUP_TARGET"))), ("User-code firewall", yes(firewall))]


def containers(known: list[str]) -> tuple[list[dict], dict]:
    """The product's own containers, and how many others there are (people's notebooks: a count, never a name)."""
    ids = run("docker", "ps", "-aq", "--no-trunc").split()
    ours, other = [], {"notebook servers": 0, "other containers": 0}
    got = json.loads(run("docker", "inspect", *ids, timeout=40) or "[]") if ids else []
    for c in got:
        labels, state = c.get("Config", {}).get("Labels") or {}, c.get("State") or {}
        service = labels.get("com.docker.compose.service", "")
        if labels.get("com.docker.compose.project") == "poldrix" and service in known:
            ours.append({"id": c["Id"], "service": service, "status": state.get("Status") if state.get("Status") in ("running", "exited", "restarting", "created", "paused", "dead") else "other",
                         "health": h if (h := (state.get("Health") or {}).get("Status")) in ("healthy", "unhealthy", "starting") else "",
                         "exit": int(state.get("ExitCode") or 0), "restarts": int(c.get("RestartCount") or 0), "oom": bool(state.get("OOMKilled"))})
        else:
            other["notebook servers" if c.get("Name", "").startswith("/poldrix-nb-") else "other containers"] += 1
    return sorted(ours, key=lambda x: x["service"]), other


def troubled(c: dict) -> bool:
    return (c["health"] == "unhealthy" and c["status"] == "running") or c["oom"] or c["restarts"] > 0 or c["status"] in ("restarting", "dead", "paused") or (c["status"] == "exited" and c["exit"] != 0)


def signs(cid: str) -> dict[str, int]:
    text = run("docker", "logs", "--tail", "400", cid)
    found = {name: len(re.findall(p, text, re.I | re.M)) for name, p in SIGNS.items()}
    return {k: n for k, n in found.items() if n}


def report() -> str:
    e, known = env(), services()
    ours, other = containers(known)
    rows = lambda pairs: [f"| {k} | {v} |" for k, v in pairs]                                 # noqa: E731
    out = ["### Poldrix doctor", "", "| | |", "|---|---|", *rows(settings(e)), *rows(machine())]
    if not ours:
        out += ["", "**Containers:** none of Poldrix's are here (not started yet, or Docker doesn't answer this user)."]
    else:
        fine = [c for c in ours if not troubled(c)]
        up = sum(c["status"] == "running" for c in fine)
        out += ["", f"**Containers:** {len(ours)} of Poldrix's: {up} running without problems, {len(fine) - up} finished or not started, {len(ours) - len(fine)} to look at; "
                f"{other['notebook servers']} notebook servers, {other['other containers']} others."]
        bad = [c for c in ours if troubled(c)]
        if bad:
            out += ["", "| Service | State | Restarts | Seen in its last 400 log lines |", "|---|---|---|---|"]
            for c in bad:
                state = c["status"] + (f", {c['health']}" if c["health"] and c["status"] == "running" else "") + (f", code {c['exit']}" if c["status"] == "exited" else "") + (", out of memory" if c["oom"] else "")
                out.append(f"| {c['service']} | {state} | {c['restarts']} | {', '.join(f'{k} ({n}×)' for k, n in signs(c['id']).items()) or 'nothing known'} |")
    missing = [s for s in known if s not in {c["service"] for c in ours}] if ours else []
    if missing:
        out += ["", f"**Not here:** {', '.join(missing)} (some are optional)."]
    return "\n".join(out) + "\n"


if __name__ == "__main__":
    sys.stdout.write(report())

"""The host firewall script (deploy/host/poldrix-egress.sh) with stand-ins for iptables and ip: what it opens for the gateway,
and its --check. And what asks that check before people's code starts (scripts/lib/egress.sh, scripts/restore.sh)."""
import re
import os
import subprocess

import pytest
from support import repo_path

SCRIPT = repo_path("deploy/host/poldrix-egress.sh")

# iptables and ip6tables keep their chains as files in $STATE/<tool>/<chain>, one rule per line, so order counts as on a host
TABLES = r"""t=${0##*/}; echo "$t $*" >> "$LOG"
[ -z "${FAIL:-}" ] || case "$*" in *-I*) exit 1;; esac
[ "$1" = -w ] && shift 2
S="$STATE/$t"; mkdir -p "$S"
case "$1" in
  -S) [ -f "$S/$2" ] || exit 1; echo "-N $2"; sed "s/^/-A $2 /" "$S/$2";;
  -C) c=$2; shift 2; grep -qxF -- "$*" "$S/$c" 2>/dev/null;;
  -I) c=$2; shift 3; { echo "$*"; cat "$S/$c" 2>/dev/null; } > "$S/$c.new"; mv "$S/$c.new" "$S/$c";;
  -D) sed -i "${3}d" "$S/$2";;
  -N) [ ! -f "$S/$2" ] || exit 1; : > "$S/$2";;
esac"""
STUBS = {
    "iptables": TABLES,
    "ip6tables": TABLES,
    "iptables-restore": '[ -z "${FAIL_RESTORE:-}" ] || exit 1; cat > "$LOG.restore"; mkdir -p "$STATE/iptables"; '
                        'for c in POLDRIX-EGRESS POLDRIX-HOST; do : > "$STATE/iptables/$c"; done; '
                        'grep "^-A " "$LOG.restore" | while read -r a c rest; do echo "$rest" >> "$STATE/iptables/$c"; done',
    "flock": "exit 0",
    "ip": 'case "$*" in *addr*) echo "2: eth0 inet 192.168.1.5/24 brd 192.168.1.255 scope global eth0";; '
          '*route*) printf "172.18.0.0/16 dev br-abc proto kernel scope link src 172.18.0.1\\n192.168.1.0/24 dev eth0 proto kernel scope link src 192.168.1.5\\n";; esac',
}


def _run(tmp_path, allow: str | None, *args, **env):
    b = tmp_path / "bin"
    b.mkdir(exist_ok=True)
    for name, body in STUBS.items():
        (b / name).write_text("#!/bin/sh\n" + body + "\n")
        (b / name).chmod(0o755)
    gw = tmp_path / "gw"
    gw.mkdir(exist_ok=True)
    if allow is not None:
        (gw / "allow.txt").write_text(allow)
    e = {**os.environ, "PATH": f"{b}:{os.environ['PATH']}", "LOG": str(tmp_path / "log"), "POLDRIX_GATEWAY_DIR": str(gw),
         "STATE": str(tmp_path / "state"),
         "POLDRIX_EGRESS_LOCK": str(tmp_path / "lock"), **env}
    p = subprocess.run(["sh", str(SCRIPT), *args], env=e, capture_output=True, text=True, timeout=60)
    rules = (tmp_path / "log.restore").read_text() if (tmp_path / "log.restore").exists() else ""
    applied = (gw / "applied.txt").read_text() if (gw / "applied.txt").exists() else None
    return p, rules, applied


def test_only_the_allowed_pairs_open(tmp_path):
    p, rules, applied = _run(tmp_path, "192.168.1.20 9000\n10.0.0.7 5432\n127.0.0.1 22\n172.18.0.5 80\n192.168.1.5 22\n"
                                       "010.0.0.1 80\n192.0.2.4 99999\n256.1.1.1 80\n; rm -rf /\n10.0.0.8 22 extra\n")
    assert p.returncode == 0, p.stderr
    opened = [ln for ln in rules.splitlines() if "-p tcp --dport" in ln and "--dport 53" not in ln]
    assert opened == ["-A POLDRIX-EGRESS -d 192.168.1.20/32 -p tcp --dport 9000 -j RETURN", "-A POLDRIX-EGRESS -d 10.0.0.7/32 -p tcp --dport 5432 -j RETURN"]
    assert rules.index("--dport 9000") < rules.index("-d 192.168.0.0/16 -j REJECT")      # before the blocks
    assert rules.startswith("*filter") and rules.rstrip().endswith("COMMIT")
    assert applied.splitlines() == ["192.168.1.20 9000 open", "10.0.0.7 5432 open", "127.0.0.1 22 loopback, link-local or multicast",
                                    "172.18.0.5 80 the platform's own network", "192.168.1.5 22 the host itself"]


def test_no_list_still_blocks(tmp_path):
    p, rules, applied = _run(tmp_path, None)
    assert p.returncode == 0 and "-d 10.0.0.0/8 -j REJECT" in rules and applied == ""


def test_links_are_not_followed(tmp_path):
    secret = tmp_path / "secret"
    secret.write_text("192.168.9.9 22\n")
    (tmp_path / "gw").mkdir()
    (tmp_path / "gw" / "allow.txt").symlink_to(secret)
    target = tmp_path / "victim"
    target.write_text("keep")
    (tmp_path / "gw" / "applied.txt").symlink_to(target)
    p, rules, applied = _run(tmp_path, None)
    assert p.returncode == 0 and "192.168.9.9" not in rules
    assert target.read_text() == "keep" and not (tmp_path / "gw" / "applied.txt").is_symlink()


def test_a_failed_commit_changes_nothing(tmp_path):
    p, rules, _ = _run(tmp_path, "192.168.1.20 9000\n", FAIL_RESTORE="1")
    assert p.returncode != 0 and rules == ""
    assert "-I DOCKER-USER" not in (tmp_path / "log").read_text()        # (the old rules stay as they were)


def _chain(tmp_path, chain, tool="iptables"):
    f = tmp_path / "state" / tool / chain
    return f.read_text().splitlines() if f.exists() else []


def _set_chain(tmp_path, chain, rules, tool="iptables"):
    (tmp_path / "state" / tool / chain).write_text("".join(r + "\n" for r in rules))


def _check(tmp_path):
    return _run(tmp_path, None, "--check")[0]


def test_check_says_whether_the_rules_are_in_place_and_changes_nothing(tmp_path):
    p = _check(tmp_path)
    assert p.returncode == 1 and "not in place" in p.stdout                     # (nothing applied yet)
    assert _run(tmp_path, "192.168.1.20 9000\n")[0].returncode == 0
    before = {f.name: f.read_text() for f in (tmp_path / "state").rglob("*") if f.is_file()}
    (tmp_path / "log").write_text("")
    p = _check(tmp_path)
    assert p.returncode == 0 and "in place" in p.stdout, p.stdout
    log = (tmp_path / "log").read_text()
    assert " -I " not in log and " -D " not in log and " -N " not in log           # (nothing changed)
    assert {f.name: f.read_text() for f in (tmp_path / "state").rglob("*") if f.is_file()} == before


@pytest.mark.parametrize("change, says", [
    (lambda c: c("DOCKER-USER", [r for r in c("DOCKER-USER") if "poldrix-pl" not in r]), "sent first through POLDRIX-EGRESS"),
    (lambda c: c("DOCKER-USER", ["-j ufw-user-forward"] + c("DOCKER-USER")), "sent first through POLDRIX-EGRESS"),
    (lambda c: c("INPUT", ["-j ACCEPT"] + c("INPUT")), "sent first through POLDRIX-HOST"),
    (lambda c: c("POLDRIX-EGRESS", [r for r in c("POLDRIX-EGRESS") if "192.168.0.0/16" not in r]), "doesn't refuse 192.168.0.0/16"),
    (lambda c: c("POLDRIX-EGRESS", c("POLDRIX-EGRESS")[:1] + ["-j ACCEPT"] + c("POLDRIX-EGRESS")[1:]), "ahead of the refusals: -j ACCEPT"),
    (lambda c: c("POLDRIX-EGRESS", c("POLDRIX-EGRESS")[:1] + ["-j RETURN"] + c("POLDRIX-EGRESS")[1:]), "ahead of the refusals: -j RETURN"),
    (lambda c: c("POLDRIX-EGRESS", c("POLDRIX-EGRESS")[:1] + ["-d 8.8.8.8/32 -j RETURN"] + c("POLDRIX-EGRESS")[1:]), "ahead of the refusals"),
    (lambda c: c("POLDRIX-EGRESS", c("POLDRIX-EGRESS")[:-1]), "ends with"),
    (lambda c: c("POLDRIX-HOST", ["-j ACCEPT"] + c("POLDRIX-HOST")), "POLDRIX-HOST doesn't refuse"),
    (lambda c: c("POLDRIX-HOST", []), "POLDRIX-HOST doesn't refuse"),
    (lambda c: c("INPUT6", []), "IPv6 from the bridges isn't refused first"),
    (lambda c: c("DOCKER-USER6", ["-j ACCEPT"] + c("DOCKER-USER6")), "IPv6 from the bridges isn't refused first"),
])
def test_check_finds_rules_missing_in_the_wrong_order_or_with_others_ahead(tmp_path, change, says):
    assert _run(tmp_path, None)[0].returncode == 0
    assert _check(tmp_path).returncode == 0

    def c(chain, rules=None):
        tool = "ip6tables" if chain.endswith("6") else "iptables"
        chain = chain.rstrip("6")
        if rules is None:
            return _chain(tmp_path, chain, tool)
        _set_chain(tmp_path, chain, rules, tool)
    change(c)
    p = _check(tmp_path)
    assert p.returncode == 1 and says in p.stdout, p.stdout


def test_applying_again_puts_the_jumps_back_on_top_once(tmp_path):
    """Another tool's rule put ahead of ours (ufw, a firewall reload) would be seen first: the next run puts the bridges'
    jumps on top again, without duplicates, and the check passes."""
    assert _run(tmp_path, None)[0].returncode == 0
    for chain, tool in (("DOCKER-USER", "iptables"), ("INPUT", "iptables"), ("DOCKER-USER", "ip6tables"), ("INPUT", "ip6tables")):
        _set_chain(tmp_path, chain, ["-j ufw-user"] + _chain(tmp_path, chain, tool), tool)
    assert _check(tmp_path).returncode == 1
    assert _run(tmp_path, None)[0].returncode == 0
    for chain, tool, target in (("DOCKER-USER", "iptables", "POLDRIX-EGRESS"), ("INPUT", "iptables", "POLDRIX-HOST"),
                                ("DOCKER-USER", "ip6tables", "REJECT"), ("INPUT", "ip6tables", "REJECT")):
        rules = _chain(tmp_path, chain, tool)
        assert sorted(rules[:2]) == [f"-i poldrix-nb -j {target}", f"-i poldrix-pl -j {target}"], (chain, tool, rules)
        assert rules[2:] == ["-j ufw-user"], (chain, tool, rules)
    assert _check(tmp_path).returncode == 0
    assert _run(tmp_path, None)[0].returncode == 0                               # (a third run changes nothing)
    assert len(_chain(tmp_path, "DOCKER-USER")) == 3


# ── before people's code starts: scripts/lib/egress.sh, and scripts/restore.sh asking it ──

SCRIPTS = repo_path("scripts")


def _repo(tmp_path, installs: bool):
    """A repository with restore.sh and the egress library, stand-ins for the host's tools: systemctl says the unit is
    enabled once the (stand-in) installer ran, and the installed script's --check passes then; installs=False: the
    installer fails."""
    import shutil
    repo, b = tmp_path / "repo", tmp_path / "bin"
    (repo / "scripts/lib").mkdir(parents=True)
    b.mkdir()
    shutil.copy(SCRIPTS / "restore.sh", repo / "scripts/restore.sh")
    shutil.copy(SCRIPTS / "lib/egress.sh", repo / "scripts/lib/egress.sh")
    stubs = {
        repo / "poldrix": "exit 0",
        repo / "scripts/install-host-firewall.sh": ('echo install >> "$LOG"; touch "$T/installed"' if installs else 'echo install >> "$LOG"; exit 1'),
        tmp_path / "poldrix-egress.sh": '# --check\n[ -e "$T/installed" ]',
        b / "systemctl": '[ -e "$T/installed" ]',
        b / "sudo": '"$@"',
        b / "docker": 'echo "docker $*" >> "$LOG"; case "$*" in "volume inspect"*) exit 1;; esac; exit 0',
    }
    for name in ("rsync", "du", "find", "mkdir", "chown", "cp", "install", "age"):
        stubs[b / name] = 'echo "$0 $*" >> "$LOG"'
    for f, body in stubs.items():
        f.write_text("#!/bin/sh\n" + body + "\n")
        f.chmod(0o755)
    snap = tmp_path / "snap"
    for d in ("stage/volumes/poldrix_studio-data", "stage/db", "config", "seaweed"):
        (snap / d).mkdir(parents=True)
    (snap / "stage/BACKUP_INFO").write_text("snapshot\n")
    (snap / "config/env").write_text("DOMAIN=x\n")
    (snap / "config/compose.yaml").write_text("image: chrislusf/seaweedfs:4\n")
    env = {**os.environ, "PATH": f"{b}:{os.environ['PATH']}", "LOG": str(tmp_path / "log"), "T": str(tmp_path),
           "POLDRIX_EGRESS_SH": str(tmp_path / "poldrix-egress.sh")}
    return repo, snap, env


def _restore(tmp_path, installs=True, **env):
    repo, snap, e = _repo(tmp_path, installs)
    p = subprocess.run(["bash", str(repo / "scripts/restore.sh"), str(snap)], env={**e, **env}, capture_output=True, text=True, timeout=60)
    log = (tmp_path / "log").read_text() if (tmp_path / "log").exists() else ""
    return p, log



def test_restore_puts_the_firewall_in_place_before_anything_starts(tmp_path):
    p, log = _restore(tmp_path)
    assert p.returncode == 0, p.stdout + p.stderr
    lines = log.splitlines()
    first_docker_change = next(i for i, ln in enumerate(lines) if ln.startswith(("docker volume create", "docker compose")))
    assert lines.index("install") < first_docker_change and "in place" in p.stdout
    assert any(ln.endswith(" up -d") for ln in lines)                                   # (and then the stack starts)



def test_restore_refuses_to_start_peoples_code_without_it(tmp_path):
    p, log = _restore(tmp_path, installs=False)
    assert p.returncode == 1 and "isn't in place here, so nothing was restored" in p.stdout and "NO_FIREWALL=1" in p.stdout
    assert not any(ln.startswith(("docker volume create", "docker compose")) for ln in log.splitlines())   # (nothing changed, nothing started)



def test_restore_without_the_firewall_only_when_told(tmp_path):
    p, log = _restore(tmp_path, installs=False, NO_FIREWALL="1")
    assert p.returncode == 0 and "not checked (NO_FIREWALL=1)" in p.stdout and "install" not in log.splitlines()
    assert any(ln.endswith(" up -d") for ln in log.splitlines())



def test_restore_of_the_data_alone_needs_no_firewall(tmp_path):
    p, log = _restore(tmp_path, installs=False, NO_START="1")
    assert p.returncode == 0 and "user-code firewall" not in p.stdout and not any(ln.endswith(" up -d") for ln in log.splitlines())



def test_an_installed_copy_without_check_counts_as_not_in_place(tmp_path):
    repo, _, e = _repo(tmp_path, installs=True)
    (tmp_path / "installed").touch()
    (tmp_path / "poldrix-egress.sh").write_text("#!/bin/sh\nexit 0\n")                # (from before --check: it would apply, not check)
    lib = repo / "scripts/lib/egress.sh"
    p = subprocess.run(["bash", "-c", f". {lib}; egress_in_place && echo yes || echo no"], env=e, capture_output=True, text=True, timeout=60)
    assert p.stdout.strip() == "no"
    (tmp_path / "poldrix-egress.sh").write_text('#!/bin/sh\n# --check\n[ "$1" = --check ]\n')
    p = subprocess.run(["bash", "-c", f". {lib}; egress_in_place && echo yes || echo no"], env=e, capture_output=True, text=True, timeout=60)
    assert p.stdout.strip() == "yes"


def test_check_refuses_exceptions_the_configuration_doesnt_make(tmp_path):
    """Only the DNS and gateway exceptions the configuration makes pass the check: an added one, or one whose gateway
    entry was removed without the chain being made again, doesn't."""
    assert _run(tmp_path, "192.168.1.20 9000\n")[0].returncode == 0
    assert _check(tmp_path).returncode == 0
    made = _chain(tmp_path, "POLDRIX-EGRESS")
    # as iptables -S writes them (with -m tcp/udp and /32): still the same exceptions
    _set_chain(tmp_path, "POLDRIX-EGRESS", [re.sub(r"-p (tcp|udp) --dport", r"-p \1 -m \1 --dport", r) for r in made])
    p = _check(tmp_path)
    assert p.returncode == 0, p.stdout
    # an exception nobody configured, ahead of the refusals
    _set_chain(tmp_path, "POLDRIX-EGRESS", made[:1] + ["-d 192.168.7.7/32 -p tcp -m tcp --dport 22 -j RETURN"] + made[1:])
    p = _check(tmp_path)
    assert p.returncode == 1 and "192.168.7.7/32 tcp 22" in p.stdout and "isn't configured" in p.stdout, p.stdout
    # the gateway entry removed, the chain not made again: its exception is stale
    _set_chain(tmp_path, "POLDRIX-EGRESS", made)
    (tmp_path / "gw" / "allow.txt").write_text("")
    p = _check(tmp_path)
    assert p.returncode == 1 and "192.168.1.20/32 tcp 9000" in p.stdout, p.stdout
    assert _run(tmp_path, None)[0].returncode == 0 and _check(tmp_path).returncode == 0      # (made again: in place)
    # a UDP exception to a configured address on another port is another exception
    made = _chain(tmp_path, "POLDRIX-EGRESS")
    _set_chain(tmp_path, "POLDRIX-EGRESS", made[:1] + ["-d 10.0.0.0/8 -p udp --dport 123 -j RETURN"] + made[1:])
    p = _check(tmp_path)
    assert p.returncode == 1 and "10.0.0.0/8 udp 123" in p.stdout, p.stdout


def test_applied_txt_never_goes_through_a_link_studio_planted(tmp_path):
    """Studio, root in its container, can swap any name in the gateway volume for a link: a plain `mv -f` would move the
    file into a folder a link named applied.txt points at (anywhere on the host), and a swap between mktemp and
    `> "$out"` / `chmod 644` would write, or open up, a host file. So the script does one rename in a folder opened once."""
    outside = tmp_path / "host-dir"
    outside.mkdir()
    gw = tmp_path / "gw"
    gw.mkdir()
    os.symlink(outside, gw / "applied.txt")
    p, _, applied = _run(tmp_path, "10.0.0.7 5432\n")
    assert p.returncode == 0, p.stderr
    assert os.listdir(outside) == []
    assert not (gw / "applied.txt").is_symlink() and applied == "10.0.0.7 5432 open\n"
    assert (gw / "applied.txt").stat().st_mode & 0o777 == 0o644
    assert [n for n in os.listdir(gw) if n.startswith(".applied")] == []


def test_the_hosts_own_addresses_go_to_studio(tmp_path):
    """host.txt: the host's addresses (its public one too, on a server with one on an interface), for Studio's own checks."""
    p, rules, applied = _run(tmp_path, "")
    assert p.returncode == 0, p.stderr
    assert (tmp_path / "gw" / "host.txt").read_text() == "192.168.1.5\n"
    assert not [f for f in (tmp_path / "gw").iterdir() if f.name.startswith(".host.")]


def test_narrow_private_cidr_and_dns_proxy_lockdown(tmp_path):
    """CORE-02: /24../32 CIDRs accepted with overlap checks; broader CIDRs ignored; POLDRIX_DNS_PROXY_IP locks port 53."""
    p, rules, applied = _run(
        tmp_path,
        "10.20.4.0/28 5432\n"
        "10.20.0.0/23 5432\n"          # too broad -> ignored by regex
        "172.18.0.0/24 5432\n"         # overlaps Docker bridge 172.18.0.0/16 -> refused
        "192.168.1.0/28 5432\n"        # contains host IP 192.168.1.5 -> refused
        "169.254.1.0/28 80\n",         # link-local -> refused
        POLDRIX_DNS_PROXY_IP="172.30.0.53",
    )
    assert p.returncode == 0, p.stderr
    assert "-A POLDRIX-EGRESS -d 10.20.4.0/28 -p tcp --dport 5432 -j RETURN" in rules
    assert "10.20.0.0/23" not in rules
    assert "172.18.0.0/24" not in rules
    assert "192.168.1.0/28" not in rules
    assert "169.254.1.0/28" not in rules
    # DNS port 53 locked strictly to POLDRIX_DNS_PROXY_IP
    dns_rules = [ln for ln in rules.splitlines() if "--dport 53 " in ln]
    assert dns_rules == [
        "-A POLDRIX-EGRESS -d 172.30.0.53 -p udp --dport 53 -j RETURN",
        "-A POLDRIX-EGRESS -d 172.30.0.53 -p tcp --dport 53 -j RETURN",
    ]
    assert applied.splitlines() == [
        "10.20.4.0/28 5432 open",
        "172.18.0.0/24 5432 the platform's own network",
        "192.168.1.0/28 5432 the host itself",
        "169.254.1.0/28 80 loopback, link-local or multicast",
    ]
    assert _run(tmp_path, None, "--check", POLDRIX_DNS_PROXY_IP="172.30.0.53")[0].returncode == 0

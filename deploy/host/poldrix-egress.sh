#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
# Host firewall for user code (notebooks and pipeline runs), installed on the stack's host by
# scripts/install-host-firewall.sh and applied at boot / docker (re)start by poldrix-egress.service.
#
# Containers on the bridges poldrix-nb (poldrix_nb) and poldrix-pl (poldrix_pipelines) may:
#   * talk to their own network (Traefik's public names, the hub, the SQL databases, test sources),
#   * reach the internet,
#   * use the LAN's DNS resolver (Docker's embedded DNS forwards from the container).
# They may not reach private / link-local / CGNAT (Tailscale) addresses, or the host itself,
# except the address:port pairs a platform admin allowed (Studio: Configuration → Gateway), which Studio
# writes to the gateway volume's allow.txt; poldrix-egress.path re-runs this script when it changes.
# What was applied (or refused, and why) goes back into applied.txt for Studio to show.
#
# The chain is replaced in one iptables-restore commit: it is either the old rules or the new ones,
# never half (a failure halfway would otherwise leave the LAN open). One run at a time (flock).
# The gateway volume is writable from Studio's container: nothing there is followed as a link,
# and nothing is written there except through a fresh file of our own.
#
#   poldrix-egress.sh --check   are the rules in place now (./poldrix setup and scripts/restore.sh ask before they start
#                               people's code)? Changes nothing; exit 1, saying what's missing, when they aren't.
set -eu
BRIDGES="poldrix-nb poldrix-pl"
BLOCK="10.0.0.0/8 172.16.0.0/12 192.168.0.0/16 100.64.0.0/10 169.254.0.0/16 224.0.0.0/4"
GATEWAY=${POLDRIX_GATEWAY_DIR:-/var/lib/docker/volumes/poldrix_gateway/_data}
LOCK=${POLDRIX_EGRESS_LOCK:-/run/poldrix-egress.lock}
ipt="iptables -w 10"

rules_of() {   # rules_of <iptables|ip6tables> <chain>: the chain's rules in order, without "-A <chain> "
  $1 -w 10 -S "$2" 2>/dev/null | sed -n "s/^-A $2 //p"
}
lead() {       # lead <iptables|ip6tables> <chain> <target>: the bridges whose jump to target comes before any other rule
  rules_of "$1" "$2" | while IFS= read -r r; do
    m=""
    for b in $BRIDGES; do
      if printf '%s\n' "$r" | grep -Eqx -- "-i $b -j $3( .*)?"; then m=$b; fi
    done
    if [ -z "$m" ]; then break; fi
    echo "$m"
  done
}
at_top() {     # at_top <iptables|ip6tables> <chain> <target>: every bridge's jump to target ahead of any other rule
  l=$(lead "$1" "$2" "$3")
  for b in $BRIDGES; do
    if ! printf '%s\n' "$l" | grep -qx -- "$b"; then return 1; fi
  done
}
egress_ordered() {   # POLDRIX-EGRESS: only the allowed returns ahead of the refusals, every refusal there, a bare RETURN last
  ok=$(rules_of iptables POLDRIX-EGRESS | {
    left=$BLOCK; last=""; why=""; ret=""
    while IFS= read -r r; do
      last=$r
      if [ -n "$why" ]; then continue; fi
      if [ -n "$ret" ] && [ -n "$left" ]; then why="ahead of the refusals: -j RETURN"; continue; fi
      if [ "$r" = "-j RETURN" ]; then ret=1; continue; fi
      if [ -z "$left" ]; then continue; fi
      hit=""
      for n in $left; do
        if [ "$r" = "-d $n -j REJECT --reject-with icmp-admin-prohibited" ]; then hit=$n; fi
      done
      if [ -n "$hit" ]; then
        rest=""; for n in $left; do if [ "$n" != "$hit" ]; then rest="$rest $n"; fi; done; left=${rest# }
      elif printf '%s\n' "$r" | grep -Eqx -- '-m conntrack --ctstate (RELATED,ESTABLISHED|ESTABLISHED,RELATED) -j RETURN'; then :
      elif printf '%s\n' "$r" | grep -Eqx -- '-d [0-9.]+(/[0-9]+)? -p (udp|tcp)( -m (udp|tcp))? --dport [0-9]+ -j RETURN'; then :
      else
        own=""; for b in $BRIDGES; do if [ "$r" = "-i $b -o $b -j RETURN" ]; then own=1; fi; done
        if [ -z "$own" ]; then why="ahead of the refusals: $r"; fi
      fi
    done
    if [ -n "$why" ]; then echo "$why"
    elif [ -n "$left" ]; then echo "doesn't refuse $left"
    elif [ "$last" != "-j RETURN" ]; then echo "ends with: ${last:-nothing}"
    else echo ok; fi; })
  if [ "$ok" != ok ]; then echo "poldrix-egress: not in place: POLDRIX-EGRESS isn't as made ($ok)"; return 1; fi
}
host_ordered() {     # POLDRIX-HOST: answers to its own connections, then refuses everything else
  r=$(rules_of iptables POLDRIX-HOST)
  [ "$(printf '%s\n' "$r" | tail -n 1)" = "-j REJECT --reject-with icmp-admin-prohibited" ] || return 1
  if printf '%s\n' "$r" | sed '$d' | grep -Evx -- '-m conntrack --ctstate (RELATED,ESTABLISHED|ESTABLISHED,RELATED) -j RETURN' | grep -q .; then
    return 1
  fi
}

if [ -n "${POLDRIX_DNS_PROXY_IP:-}" ]; then
  # When Poldrix DNS-intercepting proxy is enabled, allow UDP/TCP 53 ONLY to the proxy (closes port-53 exfiltration).
  DNS="$POLDRIX_DNS_PROXY_IP"
else
  DNS=$(awk '/^nameserver/ && $2 ~ /^[0-9.]+$/ {print $2}' /run/systemd/resolve/resolv.conf 2>/dev/null || true)
  # Early in boot the resolver may not be known yet: then allow DNS (only) to private addresses.
  [ -n "$DNS" ] || DNS="10.0.0.0/8 172.16.0.0/12 192.168.0.0/16"
fi

ip2int() { IFS=. read -r a b c d <<EOF
$1
EOF
  echo $(( (a << 24) + (b << 16) + (c << 8) + d )); }
in_net() {   # in_net <address> <a.b.c.d/len>
  n=${2%/*}; l=${2#*/}
  [ "$l" -eq 0 ] && return 0
  m=$(( (0xFFFFFFFF << (32 - l)) & 0xFFFFFFFF ))
  [ $(( $(ip2int "$1") & m )) -eq $(( $(ip2int "$n") & m )) ]
}
nets_overlap() {   # nets_overlap <a.b.c.d/len1> <a.b.c.d/len2>
  n1=${1%/*}; l1=${1#*/}; n2=${2%/*}; l2=${2#*/}
  l=$l1; [ "$l2" -lt "$l" ] && l=$l2
  [ "$l" -eq 0 ] && return 0
  m=$(( (0xFFFFFFFF << (32 - l)) & 0xFFFFFFFF ))
  [ $(( $(ip2int "$n1") & m )) -eq $(( $(ip2int "$n2") & m )) ]
}

# The host's own addresses, and the networks of its Docker bridges (the platform's own services).
OWN=$(ip -o -4 addr show 2>/dev/null | awk '{split($4, a, "/"); print a[1]}')
NETS=$(ip -o -4 route show proto kernel 2>/dev/null | awk '$3 ~ /^(docker|br-|poldrix-|veth)/ && $1 ~ /\// {print $1}')

exceptions() {   # what POLDRIX-EGRESS lets through ahead of its refusals: "<destination> <udp|tcp> <port>" per line (DNS,
                 # then the gateway's entries), with "#applied <address> <port> <open, or why not>" lines for Studio
  for d in $DNS; do echo "$d udp 53"; echo "$d tcp 53"; done
  # Gateway entries: "a.b.c.d port" or narrow CIDR "a.b.c.d/24..32 port" per line (no leading zeros);
  # anything else is ignored. Never the host itself, its Docker networks, loopback, link-local, multicast or 0/8.
  if [ -f "$GATEWAY/allow.txt" ] && [ ! -L "$GATEWAY/allow.txt" ]; then
    O='(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])'
    P='(/(2[4-9]|3[0-2]))?'
    grep -E "^$O\\.$O\\.$O\\.$O$P [1-9][0-9]{0,4}\$" "$GATEWAY/allow.txt" | head -n 1000 | while read -r spec port; do
      why=""
      [ "$port" -le 65535 ] || continue
      cidr=$spec
      case "$spec" in */*) ;; *) cidr="$spec/32" ;; esac
      for x in "0.0.0.0/8" "127.0.0.0/8" "169.254.0.0/16" "224.0.0.0/3"; do nets_overlap "$cidr" "$x" && why="loopback, link-local or multicast"; done
      for n in $NETS; do nets_overlap "$cidr" "$n" && why="the platform's own network"; done
      for a in $OWN; do in_net "$a" "$cidr" && why="the host itself"; done
      if [ -z "$why" ]; then
        echo "$cidr tcp $port"
        why=open
      fi
      echo "#applied $spec $port $why"
    done
  fi
}
norm() {   # "<destination> <proto> <port>" lines with /32 on a bare address, sorted (iptables -S writes /32, we may not)
  awk 'NF == 3 {d = $1; if (d !~ /\//) d = d "/32"; print d, $2, $3}' | sort -u
}
unasked() {   # the exceptions in POLDRIX-EGRESS that the configuration doesn't make (a stale or added one), at most 3
  want=$(exceptions | grep -v '^#' | norm)
  rules_of iptables POLDRIX-EGRESS |
    sed -nE 's/^-d ([0-9.]+(\/[0-9]+)?) -p (udp|tcp)( -m (udp|tcp))? --dport ([0-9]+) -j RETURN$/\1 \3 \6/p' | norm |
    while IFS= read -r l; do
      if ! printf '%s\n' "$want" | grep -qxF -- "$l"; then echo "$l"; fi
    done | head -n 3 | paste -sd ';' -
}

if [ "${1:-}" = --check ]; then     # each bridge sent first through both chains, and the chains refusing what they're for
  at_top iptables DOCKER-USER POLDRIX-EGRESS || { echo "poldrix-egress: not in place: the bridges' traffic isn't sent first through POLDRIX-EGRESS (DOCKER-USER)"; exit 1; }
  at_top iptables INPUT POLDRIX-HOST || { echo "poldrix-egress: not in place: the bridges' traffic to the host isn't sent first through POLDRIX-HOST (INPUT)"; exit 1; }
  egress_ordered || exit 1
  x=$(unasked)
  [ -z "$x" ] || { echo "poldrix-egress: not in place: POLDRIX-EGRESS lets through what isn't configured ($x): run systemctl restart poldrix-egress.service"; exit 1; }
  host_ordered || { echo "poldrix-egress: not in place: POLDRIX-HOST doesn't refuse (or has other rules ahead of its refusal)"; exit 1; }
  # IPv6: refused first in both chains; without ip6tables, the bridges must have no IPv6 address to route
  if command -v ip6tables >/dev/null; then
    at_top ip6tables DOCKER-USER REJECT && at_top ip6tables INPUT REJECT ||
      { echo "poldrix-egress: not in place: IPv6 from the bridges isn't refused first (ip6tables DOCKER-USER, INPUT)"; exit 1; }
  else
    for b in $BRIDGES; do
      [ -z "$(ip -6 -o addr show dev "$b" scope global 2>/dev/null)" ] ||
        { echo "poldrix-egress: not in place: $b has an IPv6 address and there's no ip6tables to refuse it"; exit 1; }
    done
  fi
  echo "poldrix-egress: in place for $BRIDGES"
  exit 0
fi

exec 9>"$LOCK"
flock -w 60 9

rules=$(mktemp); trap 'rm -f "$rules"' EXIT
applied=""
{
  echo "*filter"
  echo ":POLDRIX-EGRESS - [0:0]"
  echo ":POLDRIX-HOST - [0:0]"
  echo "-A POLDRIX-EGRESS -m conntrack --ctstate ESTABLISHED,RELATED -j RETURN"
  for b in $BRIDGES; do echo "-A POLDRIX-EGRESS -i $b -o $b -j RETURN"; done
  exceptions | awk '/^#applied /{print; next} {print "-A POLDRIX-EGRESS -d " $1 " -p " $2 " --dport " $3 " -j RETURN"}'
  for n in $BLOCK; do echo "-A POLDRIX-EGRESS -d $n -j REJECT --reject-with icmp-admin-prohibited"; done
  echo "-A POLDRIX-EGRESS -j RETURN"
  echo "-A POLDRIX-HOST -m conntrack --ctstate ESTABLISHED,RELATED -j RETURN"
  echo "-A POLDRIX-HOST -j REJECT --reject-with icmp-admin-prohibited"
  echo "COMMIT"
} > "$rules"
applied=$(sed -n 's/^#applied //p' "$rules")

# Docker creates DOCKER-USER on start; before that (early boot) make it ourselves.
$ipt -N DOCKER-USER 2>/dev/null || true
grep -v '^#applied ' "$rules" | iptables-restore -w 10 --noflush      # (declared chains are emptied and refilled in one commit)

jump() {   # jump <iptables|ip6tables> <parent> <bridge> <target>: ahead of any other rule of the parent chain. A rule
           # another tool put on top later (ufw, a reload) would be seen first: then it goes to the top again (inserted
           # first, the old one deleted after, so the bridge is never unfiltered in between).
  if lead "$1" "$2" "$4" | grep -qx -- "$3"; then return 0; fi
  $1 -w 10 -I "$2" 1 -i "$3" -j "$4"
  for k in $(rules_of "$1" "$2" | grep -Enx -- "-i $3 -j $4( .*)?" | cut -d: -f1 | sort -rn); do
    if [ "$k" -gt 1 ]; then $1 -w 10 -D "$2" "$k"; fi
  done
}
for b in $BRIDGES; do
  jump iptables DOCKER-USER "$b" POLDRIX-EGRESS
  jump iptables INPUT "$b" POLDRIX-HOST
done

# No IPv6 on these networks, but if Docker ever gives them some: no forwarding, no host access.
if command -v ip6tables >/dev/null; then
  for b in $BRIDGES; do
    ip6tables -w 10 -N DOCKER-USER 2>/dev/null || true
    jump ip6tables DOCKER-USER "$b" REJECT
    jump ip6tables INPUT "$b" REJECT
  done
fi

# What was applied, for Studio: a fresh file of our own, renamed into place. Studio (root in its container) can swap any
# name in the volume for a link at any moment, so nothing here goes by a name twice: the folder is opened once without
# following a link, the file created there with O_EXCL|O_NOFOLLOW (never an existing name or link), its mode set through
# its descriptor, and renamed (a rename moves a link, never follows one; onto a folder it fails).
if [ -d "$GATEWAY" ] && [ ! -L "$GATEWAY" ]; then
  # applied.txt and host.txt, each written in one rename in the gateway folder opened once (no link Studio planted there
  # is followed). host.txt: the host's own addresses (its public one too, on a server that has one on an interface): what
  # Studio calls for people (connections, downloads, webhooks, buckets) never goes to the host itself (gateway.py _platform_own)
  put_gateway_file() {
    python3 -c '
import os, sys
d = os.open(sys.argv[1], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
name = sys.argv[2]
tmp = ".%s.%d" % (name, os.getpid())
try:
    os.unlink(tmp, dir_fd=d)
except FileNotFoundError:
    pass
f = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=d)
os.write(f, sys.stdin.buffer.read())
os.fchmod(f, 0o644)
os.close(f)
os.rename(tmp, name, src_dir_fd=d, dst_dir_fd=d)
' "$GATEWAY" "$1"
  }
  printf '%s\n' "$applied" | sed '/^$/d' | put_gateway_file applied.txt || echo "poldrix-egress: couldn't write applied.txt for Studio" >&2
  for a in $OWN; do echo "$a"; done | put_gateway_file host.txt || echo "poldrix-egress: couldn't write host.txt for Studio" >&2
fi
echo "poldrix-egress: applied for $BRIDGES (DNS: ${DNS:-none}; gateway: $(printf '%s\n' "$applied" | grep -c ' open$' || true) open)"

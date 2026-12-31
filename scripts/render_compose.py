#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Render compose.yaml for deploying (scripts/deploy.py): inline every `configs.<name>.file: deploy/...` as
`content:`, because a stack deployed from a string has no files next to it.

* `*.sh` files are plain shell: every `$` is escaped to `$$`, so compose leaves them alone.
* All other files are templates: `${VAR}` is interpolated by compose from the stack env
  (no other `$` in them, except `$$` for a literal `$`).
* Lines ending in `# tls:<modes>` (compose.yaml and the deploy/ files) are kept only for the edge's certificate mode,
  TLS_MODE in .env (docs/install.md, Certificates), without the marker:
    dns:<provider>  a Let's Encrypt wildcard through the DNS provider's API (any of Traefik's / lego's providers); the
                    provider's credentials are .env variables, named by TLS_DNS_VARS (comma-separated, a trailing `?`
                    for an optional one) or known here for a few providers (DNS_VARS)
    http            Let's Encrypt per address (HTTP challenge on port 80): no wildcard, so no per-person notebook
                    addresses; the apps' addresses get routes of their own from Studio (studio/app/edge.py)
    manual          a certificate you bring: fullchain.pem and privkey.pem in TLS_CERT_DIR (default /etc/poldrix/tls)
                    on the host, covering <DOMAIN> and *.<DOMAIN>, publicly trusted (the platform's own containers
                    check it too). Renewing it is yours; Traefik picks up a replaced file.
  A `# tls:dns-env` line becomes the provider's variables; @TLS_DNS_PROVIDER@ the provider's name.
* The edge's address rules (docs/install-your-way.md): "@ADMIN_SOURCES@" becomes the list of addresses that reach Keycloak's
  administration (ADMIN_SOURCES in .env, comma-separated; empty or none: the server itself only, through an SSH tunnel;
  private: every private range, as installs from before had it), and a line with @EDGE_PROXY_IPS@
  (the proxy in front, which sends the PROXY protocol) is kept only when EDGE_PROXY_IPS is set.
* NOTEBOOKS_USER_SUBDOMAINS=true needs a NOTEBOOKS_HOST outside DOMAIN: the platform admins' sign-in cookie for the
  admin pages (oauth2-proxy) covers every address under DOMAIN, and a person's server runs code its writers choose.
* Two defaults are the deploying checkout's and host's own:
    ${STUDIO_TAG:-...}         Poldrix's own images: a checkout of a release (a git tag like 2026.12.0) runs that
                               release's images, any other checkout :latest (main's newest). STUDIO_TAG in .env wins.
    ${RISINGWAVE_CPUSET:-...}  the CPUs RisingWave is pinned to: the first four the host lets Docker use (scripts/deploy.py
                               asks the host), so it stays within its licence's 4 cores and starts on a host whose
                               CPUs 0-3 aren't all available. RISINGWAVE_CPUSET in .env wins.
* Each config's name gets a hash of its content (`trino_config` -> `trino_config_1a2b3c4d`):
  compose doesn't recreate a service when only a config's content changes, but it does when
  the config it uses is a different one, so a changed file reaches its services on deploy.

    scripts/render_compose.py              # rendered compose on stdout
    scripts/render_compose.py -o out.yaml
    scripts/render_compose.py --env-file FILE -o out.yaml     # with another env file than .env (scripts/check.sh)
    scripts/render_compose.py --release    # the tag of Poldrix's images this checkout runs
"""
import hashlib
import ipaddress
import os
import re
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import sizes  # noqa: E402  (what follows the server's memory and CPUs)

ROOT = Path(__file__).resolve().parent.parent
FILE_RE = re.compile(r"^(?P<ind>\s+)file:\s+(?P<path>deploy/\S+)\s*$")
MARK_RE = re.compile(r"\s+# tls:(?P<modes>[a-z,]+)\s*$")
ENV_RE = re.compile(r"^(?P<ind>\s*)# tls:dns-env\s*$")
MODES = ("dns", "http", "manual", "local")
# the credentials of a few DNS providers (lego's names: https://go-acme.github.io/lego/dns/); others: TLS_DNS_VARS
DNS_VARS = {
    "cloudflare": ["CF_DNS_API_TOKEN"],
    "route53": ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION", "AWS_HOSTED_ZONE_ID?"],
    "digitalocean": ["DO_AUTH_TOKEN"],
    "porkbun": ["PORKBUN_API_KEY", "PORKBUN_SECRET_API_KEY"],
}


# Keycloak's administration (deploy/traefik-dynamic.yml, lan-only). By default only the server itself (an SSH tunnel): behind
# a cloud load balancer or a proxy without the PROXY protocol every visitor arrives from a private address.
ADMIN_SOURCES = ["127.0.0.1/32", "::1/128"]
# ADMIN_SOURCES=private: every private range (no Docker network), what installs from before had when it was empty
PRIVATE_SOURCES = ["127.0.0.1/32", "10.0.0.0/8", "192.168.0.0/16", "100.64.0.0/10", "::1/128", "fc00::/7", "fe80::/10"]


def _nets(name: str, raw: str) -> list[str]:
    out = []
    for v in (x.strip() for x in raw.split(",")):
        if not v:
            continue
        try:
            out.append(str(ipaddress.ip_network(v, strict=False)))
        except ValueError:
            raise SystemExit(f"{name}: {v} isn't an address or a network (10.0.0.5, 10.0.0.0/8)")
    return out


def edge(text: str, env: dict) -> str:
    """The edge's address settings (see above) and the notebooks' host check."""
    dom = (env.get("DOMAIN") or "").strip().lower().rstrip(".")
    if (env.get("NOTEBOOKS_USER_SUBDOMAINS") or "").strip().lower() == "true":
        nb = (env.get("NOTEBOOKS_HOST") or "").strip().lower().rstrip(".")
        if not nb or (dom and (nb == dom or nb.endswith("." + dom))):
            raise SystemExit(f"NOTEBOOKS_USER_SUBDOMAINS=true needs NOTEBOOKS_HOST outside {dom or 'DOMAIN'} (now: {nb or 'notebooks.' + (dom or 'DOMAIN')}): "
                             "the admin pages' sign-in cookie covers every address under it, and a person's notebook server runs "
                             "code. Pick another name (DNS for it and *.it), or set NOTEBOOKS_USER_SUBDOMAINS=false")
    if "@ADMIN_SOURCES@" not in text and "@EDGE_PROXY_IPS@" not in text:
        return text
    raw = (env.get("ADMIN_SOURCES") or "").strip()
    if raw.lower() in ("", "none"):
        sources = ADMIN_SOURCES                              # (nobody from outside: an SSH tunnel to the server)
    elif raw.lower() == "private":
        sources = PRIVATE_SOURCES
    else:
        sources = _nets("ADMIN_SOURCES", raw)
    proxies = ",".join(_nets("EDGE_PROXY_IPS", env.get("EDGE_PROXY_IPS") or ""))
    out = []
    for line in text.split("\n"):
        if "@EDGE_PROXY_IPS@" in line:
            if not proxies:
                continue
            line = line.replace("@EDGE_PROXY_IPS@", proxies)
        out.append(line.replace('"@ADMIN_SOURCES@"', ", ".join(f'"{n}"' for n in sources)))
    return "\n".join(out)


RELEASE_RE = re.compile(r"\d{4}\.\d{1,2}\.\d+")


def release(root: Path = ROOT) -> str:
    """The release this checkout is (its commit carries a tag like 2026.12.0), else "latest"."""
    try:
        out = subprocess.run(["git", "-C", str(root), "tag", "--points-at", "HEAD"], capture_output=True, text=True,
                             timeout=10).stdout.split()
    except (OSError, subprocess.SubprocessError):
        return "latest"
    tags = sorted((t for t in out if RELEASE_RE.fullmatch(t)), key=lambda t: [int(x) for x in t.split(".")])
    return tags[-1] if tags else "latest"


def cpuset(cpus) -> str:
    """RisingWave's CPUs: the first four of the host's (a docker --cpuset-cpus list, ranges where they're consecutive)."""
    ids = sorted(int(c) for c in cpus)[:4]
    if not ids:
        raise SystemExit("no CPUs to pin RisingWave to")
    parts, start = [], ids[0]
    for a, b in zip(ids, ids[1:] + [None]):
        if b != a + 1:
            parts.append(str(start) if start == a else f"{start}-{a}")
            start = b
    return ",".join(parts)


def defaults(text: str, values: dict) -> str:
    """${NAME:-...} becomes ${NAME:-value} for each NAME given (the variable itself, set in .env, still wins)."""
    for name, value in values.items():
        text = re.sub(rf"\$\{{{name}:-[^}}]*\}}", lambda _m: f"${{{name}:-{value}}}", text)
    return text


def dotenv(root: Path = ROOT, path: Path | None = None) -> dict:
    try:
        lines = (path or root / ".env").read_text().splitlines()
    except OSError:
        return {}
    return {k.strip(): v.strip() for k, v in (l.split("=", 1) for l in lines if "=" in l and not l.lstrip().startswith("#"))}


def tls_mode(env: dict) -> tuple[str, str, list[str]]:
    """(mode, DNS provider, its variables) from TLS_MODE, checked."""
    raw = (env.get("TLS_MODE") or "").strip().lower()
    if not raw:
        raise SystemExit("TLS_MODE is not set in .env: dns:<provider>, http, manual or local (scripts/render_compose.py)")
    mode, _, provider = raw.partition(":")
    if mode not in MODES:
        raise SystemExit(f"TLS_MODE={raw}: dns:<provider>, http, manual or local")
    if mode != "dns":
        if provider:
            raise SystemExit(f"TLS_MODE={raw}: only dns takes a provider")
        if mode == "http" and (env.get("NOTEBOOKS_USER_SUBDOMAINS") or "").lower() == "true":
            raise SystemExit("TLS_MODE=http has no wildcard certificate: NOTEBOOKS_USER_SUBDOMAINS=true needs dns:<provider> or manual")
        return mode, "", []
    if not re.fullmatch(r"[a-z0-9]+", provider or ""):
        raise SystemExit(f"TLS_MODE={raw}: dns:<provider>, a name from https://doc.traefik.io/traefik/https/acme/#providers")
    names = [v.strip() for v in (env.get("TLS_DNS_VARS") or "").split(",") if v.strip()] or DNS_VARS.get(provider)
    if not names:
        raise SystemExit(f"TLS_MODE=dns:{provider}: name its credentials in TLS_DNS_VARS (comma-separated; "
                         "the provider's variables: https://go-acme.github.io/lego/dns/)")
    for n in names:
        if not re.fullmatch(r"[A-Z][A-Z0-9_]*\??", n):
            raise SystemExit(f"TLS_DNS_VARS: {n} isn't a variable name")
        if not n.endswith("?") and not env.get(n):
            raise SystemExit(f"TLS_MODE=dns:{provider} needs {n} in .env")
    return mode, provider, names


def tls(text: str, env: dict | None) -> str:
    """Keep the lines of the certificate mode (see above); text without markers comes back as it is."""
    if "# tls:" not in text:
        return text
    mode, provider, names = tls_mode(env or {})
    out = []
    for line in text.split("\n"):
        if e := ENV_RE.match(line):
            out += [f"{e['ind']}{n.rstrip('?')}: ${{{n.rstrip('?')}:-}}" if n.endswith("?") else
                    f"{e['ind']}{n}: ${{{n}:?set {n} (TLS_MODE=dns:{provider})}}" for n in names] if mode == "dns" else []
            continue
        if m := MARK_RE.search(line):
            modes = m["modes"].split(",")
            if set(modes) - set(MODES):
                raise SystemExit(f"unknown mode in: {line.strip()}")
            if mode not in modes:
                continue
            line = line[:m.start()]
        out.append(line.replace("@TLS_DNS_PROVIDER@", provider))
    return "\n".join(out)


LOCAL_CA_SERVICES = frozenset({
    "tls-gate", "oauth2-proxy", "keycloak", "lakekeeper-migrate", "lakekeeper",
    "poldrix-init", "opa", "trino", "studio", "jupyterhub", "superset",
    "mlflow", "risingwave", "openmetadata-migrate", "openmetadata-server", "metadata-sync",
})
LOCAL_CA_JVM_SERVICES = frozenset({"keycloak", "trino", "openmetadata-migrate", "openmetadata-server"})


def local_ca_trust(text: str, env: dict | None) -> str:
    """When TLS_MODE=local, mount public-only evaluation CA trust bundle (never private keys) into HTTPS-calling services."""
    if not env:
        return text
    mode, _, _ = tls_mode(env)
    if mode != "local":
        return text
    lines = text.split("\n")
    out: list[str] = []
    in_services = False
    cur_svc: str | None = None
    svc_lines: list[str] = []

    def flush_service(name: str, block: list[str]) -> list[str]:
        if name not in LOCAL_CA_SERVICES:
            return block
        env_adds = [
            "      SSL_CERT_FILE: /etc/poldrix-local-ca/ca-certificates.crt",
            "      REQUESTS_CA_BUNDLE: /etc/poldrix-local-ca/ca-certificates.crt",
            "      CURL_CA_BUNDLE: /etc/poldrix-local-ca/ca-certificates.crt",
            "      NODE_EXTRA_CA_CERTS: /etc/poldrix-local-ca/ca-certificates.crt",
        ]
        if name == "jupyterhub":
            env_adds.append("      POLDRIX_TLS_MODE: local")
        if name in LOCAL_CA_JVM_SERVICES:
            env_adds.append(
                "      JAVA_TOOL_OPTIONS: -Djavax.net.ssl.trustStore=/etc/poldrix-local-ca/cacerts -Djavax.net.ssl.trustStorePassword=changeit"
            )
        vol_line = "      - ${TLS_CERT_DIR:-/etc/poldrix/tls}/trust:/etc/poldrix-local-ca:ro"

        env_hdr_re = re.compile(r"^    environment:(?:\s+&[A-Za-z0-9_-]+)?\s*$")
        env_alias_re = re.compile(r"^    environment:\s+(\*[A-Za-z0-9_-]+)\s*$")
        vol_hdr_re = re.compile(r"^    volumes:(?:\s+&[A-Za-z0-9_-]+)?\s*$")
        vol_inline_re = re.compile(r"^    volumes:\s*\[(?P<inner>[^\]]*)\](?P<rest>.*)$")
        vol_spec = '"${TLS_CERT_DIR:-/etc/poldrix/tls}/trust:/etc/poldrix-local-ca:ro"'

        has_env = any(env_hdr_re.match(l) or env_alias_re.match(l) for l in block)
        has_vols = any(vol_hdr_re.match(l) or vol_inline_re.match(l) for l in block)
        res: list[str] = []
        for l in block:
            if am := env_alias_re.match(l):
                res.append("    environment:")
                res.append(f"      <<: {am.group(1)}")
                res.extend(env_adds)
                continue
            if vm := vol_inline_re.match(l):
                inner = vm.group("inner").strip()
                joined = f"{inner}, {vol_spec}" if inner else vol_spec
                res.append(f"    volumes: [{joined}]{vm.group('rest')}")
                continue
            res.append(l)
            if env_hdr_re.match(l):
                res.extend(env_adds)
            if vol_hdr_re.match(l):
                res.append(vol_line)
        if not has_env:
            res.append("    environment:")
            res.extend(env_adds)
        if not has_vols:
            res.append("    volumes:")
            res.append(vol_line)
        return res

    for line in lines:
        if re.match(r"^\S", line):
            if cur_svc is not None:
                out.extend(flush_service(cur_svc, svc_lines))
                cur_svc, svc_lines = None, []
            in_services = line.startswith("services:")
            out.append(line)
            continue
        if in_services:
            m = re.match(r"^  ([a-z0-9-]+):\s*$", line)
            if m:
                if cur_svc is not None:
                    out.extend(flush_service(cur_svc, svc_lines))
                cur_svc, svc_lines = m.group(1), [line]
                continue
            if cur_svc is not None:
                svc_lines.append(line)
                continue
        out.append(line)

    if cur_svc is not None:
        out.extend(flush_service(cur_svc, svc_lines))
    return "\n".join(out)


def render(text: str, root: Path = ROOT, env: dict | None = None, cpus=None, tag: str | None = None,
           memory: float | None = None) -> str:
    """cpus: the CPU ids of the host the stack runs on (None: leave RisingWave's default); tag: the default tag of
    Poldrix's images (None: the release this checkout is); memory: the host's, in GB (with cpus: the sizes that follow
    the server, scripts/sizes.py; None: compose.yaml's own, a 16 GB server's)."""
    env = dotenv(root) if env is None else env
    vals = {"STUDIO_TAG": tag or release(root)}
    if cpus is not None:
        vals["RISINGWAVE_CPUSET"] = cpuset(cpus)
        if memory:
            vals.update(sizes.defaults(memory, len(list(cpus)), env.get("TRINO_MEM_LIMIT", "")))
    text = local_ca_trust(edge(tls(defaults(text, vals), env), env), env)
    out, in_configs, names, current = [], False, {}, None
    for line in text.split("\n"):
        if re.match(r"^\S", line):
            in_configs = line.startswith("configs:")
        key = re.match(r"^  ([A-Za-z0-9_]+):\s*$", line) if in_configs else None
        if key:
            current = key.group(1)
        m = FILE_RE.match(line) if in_configs else None
        if not m:
            out.append(line)
            continue
        ind, path = m.group("ind"), m.group("path")
        body = edge(tls(defaults((root / path).read_text(), vals), env), env)
        if path.endswith(".sh"):
            body = body.replace("$", "$$")
        elif re.search(r"(?<!\$)\$(?![{$])", body.replace("$$", "")):
            raise SystemExit(f"{path}: stray '$' in a template (only ${{VAR}}, or $$ for a literal $)")
        if body[:1].isspace():
            raise SystemExit(f"{path}: must not start with whitespace")
        out.append(f"{ind}content: |")
        out.extend((f"{ind}  {l}" if l else "") for l in body.rstrip("\n").split("\n"))
        if current:
            names[current] = f"{current}_{hashlib.sha256(body.encode()).hexdigest()[:8]}"
    rendered = "\n".join(out)
    for old, new in names.items():       # the config's key and every `source:` that uses it
        rendered = re.sub(rf"(?m)^  {old}:(\s*)$", rf"  {new}:\1", rendered)
        rendered = re.sub(rf"(?m)^(\s+(?:-\s+)?source:\s+){old}\s*$", rf"\g<1>{new}", rendered)
    return rendered


if __name__ == "__main__":
    args = sys.argv[1:]
    if args == ["--release"]:
        print(release())
        sys.exit()
    env = None
    if args[:1] == ["--env-file"] and len(args) >= 2:
        env, args = dotenv(path=Path(args[1])), args[2:]
    rendered = render((ROOT / "compose.yaml").read_text(), env=env, cpus=os.sched_getaffinity(0), memory=sizes.host()[0])
    if len(args) == 2 and args[0] == "-o":
        Path(args[1]).write_text(rendered)
    else:
        sys.stdout.write(rendered)

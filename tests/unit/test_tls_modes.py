"""The edge's certificate modes (TLS_MODE, scripts/render_compose.py) and the apps' own routes for http (edge.py)."""
import sys

import pytest
import yaml
from support import repo_path


SNIPPET = """      - --certificatesresolvers.le.acme.dnschallenge.provider=@TLS_DNS_PROVIDER@     # tls:dns
      - --certificatesresolvers.le.acme.httpchallenge.entrypoint=web           # tls:http
      - --entrypoints.websecure.http.tls=true                                  # tls:manual
      - --entrypoints.websecure.http.tls.certresolver=le                       # tls:dns,http
    environment:
      # tls:dns-env
      TZ: UTC"""


def rc():
    if str(repo_path("scripts")) not in sys.path:
        sys.path.insert(0, str(repo_path("scripts")))
    import render_compose
    return render_compose


def test_each_mode_keeps_its_lines():
    tls = rc().tls
    dns = tls(SNIPPET, {"TLS_MODE": "dns:cloudflare", "CF_DNS_API_TOKEN": "t"})
    assert "provider=cloudflare" in dns and "httpchallenge" not in dns and "http.tls=true" not in dns and "certresolver=le" in dns
    assert "      CF_DNS_API_TOKEN: ${CF_DNS_API_TOKEN:?set CF_DNS_API_TOKEN (TLS_MODE=dns:cloudflare)}" in dns and "# tls" not in dns
    http = tls(SNIPPET, {"TLS_MODE": "http"})
    assert "httpchallenge.entrypoint=web" in http and "dnschallenge" not in http and "CF_" not in http and "certresolver=le" in http
    manual = tls(SNIPPET, {"TLS_MODE": "manual"})
    assert "http.tls=true" in manual and "certresolver" not in manual and "acme" not in manual
    assert tls("no markers here", {}) == "no markers here"


def test_providers_and_their_variables():
    tls = rc().tls
    out = tls(SNIPPET, {"TLS_MODE": "dns:hetzner", "TLS_DNS_VARS": "HETZNER_API_KEY, HETZNER_TTL?", "HETZNER_API_KEY": "k"})
    assert "provider=hetzner" in out and "HETZNER_API_KEY: ${HETZNER_API_KEY:?" in out and "HETZNER_TTL: ${HETZNER_TTL:-}" in out
    out = tls(SNIPPET, {"TLS_MODE": "dns:route53", "AWS_ACCESS_KEY_ID": "a", "AWS_SECRET_ACCESS_KEY": "s", "AWS_REGION": "eu-west-1"})
    assert "AWS_HOSTED_ZONE_ID: ${AWS_HOSTED_ZONE_ID:-}" in out           # (optional for route53)
    porkbun = tls(SNIPPET, {"TLS_MODE": "dns:porkbun", "PORKBUN_API_KEY": "p", "PORKBUN_SECRET_API_KEY": "s"})
    assert "provider=porkbun" in porkbun and "PORKBUN_SECRET_API_KEY: ${PORKBUN_SECRET_API_KEY:?" in porkbun
    with pytest.raises(SystemExit, match="TLS_MODE is not set"):      # (one provider among others: never picked by itself)
        tls(SNIPPET, {"PORKBUN_API_KEY": "p", "PORKBUN_SECRET_API_KEY": "s"})


@pytest.mark.parametrize("env, says", [
    ({}, "TLS_MODE is not set"),
    ({"TLS_MODE": "ftp"}, "dns:<provider>, http, manual or local"),
    ({"TLS_MODE": "dns:"}, "dns:<provider>"),
    ({"TLS_MODE": "dns:Cloud flare"}, "dns:<provider>"),
    ({"TLS_MODE": "http:x"}, "only dns takes a provider"),
    ({"TLS_MODE": "dns:cloudflare"}, "needs CF_DNS_API_TOKEN"),
    ({"TLS_MODE": "dns:hetzner"}, "TLS_DNS_VARS"),
    ({"TLS_MODE": "dns:hetzner", "TLS_DNS_VARS": "lower_case"}, "isn't a variable name"),
    ({"TLS_MODE": "http", "NOTEBOOKS_USER_SUBDOMAINS": "true"}, "no wildcard"),
])
def test_refused(env, says):
    with pytest.raises(SystemExit, match=says.replace("(", r"\(").replace(")", r"\)")):
        rc().tls(SNIPPET, env)


def test_the_edge_routing_file_in_every_mode():
    """deploy/traefik-dynamic.yml, rendered per mode: valid YAML, one tls per router, the manual certificate only there."""
    text = repo_path("deploy/traefik-dynamic.yml").read_text()
    envs = {"dns": {"TLS_MODE": "dns:cloudflare", "CF_DNS_API_TOKEN": "t"}, "http": {"TLS_MODE": "http"}, "manual": {"TLS_MODE": "manual"}}
    for mode, env in envs.items():
        out = rc().tls(text, env)
        assert "# tls:" not in out, mode
        doc = yaml.safe_load(out)
        kafka = doc["tcp"]["routers"]["kafka"]["tls"]
        nb = doc["http"]["routers"]["notebooks"]["tls"]
        if mode == "dns":
            assert kafka["domains"][0]["sans"] == ["*.${DOMAIN}"] and nb["domains"][0]["sans"] and "tls" not in doc
        elif mode == "http":
            assert kafka == {"certResolver": "le", "domains": [{"main": "kafka.${DOMAIN}"}]} and "sans" not in nb["domains"][0]
        else:
            assert kafka == {} and nb == {} and doc["tls"]["stores"]["default"]["defaultCertificate"]["certFile"] == "/certs/fullchain.pem"
        for line in out.splitlines():                      # (each router keeps exactly one tls: line)
            assert line.count("tls:") <= 1


def test_apps_get_routes_of_their_own_only_with_http(tmp_path, monkeypatch):
    from app import apps, config, db, edge
    monkeypatch.setattr(edge, "DIR", str(tmp_path))
    monkeypatch.setattr(edge, "_last", None)
    apps.init()
    db.x("delete from apps")
    pid = "0f3c2a1b-1111-2222-3333-abcdef123456"
    aid = db.x("insert into apps (project_id, name, code, draft, updated_by, updated_at) values (?,?,?,?,?,?)", pid, "Sales", "", "", "me", 0)
    monkeypatch.setattr(config, "TLS_MODE", "dns")
    assert edge.sync() and "no routes needed" in (tmp_path / "apps.yml").read_text()
    monkeypatch.setattr(config, "TLS_MODE", "http")
    assert edge.sync()
    doc = yaml.safe_load((tmp_path / "apps.yml").read_text())
    routers = doc["http"]["routers"]
    host = apps.host_of(pid, aid)
    assert routers[host.split(".")[0]]["rule"] == f"Host(`{host}`)" and routers[host.split(".")[0]]["service"] == "studio"
    assert apps.host_of(pid, aid, True).split(".")[0] in routers                     # (its draft too)
    assert all(r["tls"] == {"certResolver": "le"} and r["entryPoints"] == ["websecure"] for r in routers.values())
    assert not edge.sync()                                                           # (unchanged: not written again)
    assert not [p for p in tmp_path.iterdir() if p.name.startswith(".apps-")]       # (no temporary files left)
    db.x("delete from apps where id=?", aid)
    assert edge.sync() and "no apps yet" in (tmp_path / "apps.yml").read_text()


def test_dns_mode_can_read_credential_files_and_ask_its_own_resolvers():
    """Off the happy path: a DNS provider whose credential is a file (Google Cloud DNS's service account, via lego's
    *_FILE variables) reads it from the certificate folder, mounted in dns mode too; a zone only on internal DNS is
    checked through the resolvers TLS_DNS_RESOLVERS names (default: public ones). The lines as compose.yaml has them."""
    tls = rc().tls
    lines = """      - --certificatesresolvers.le.acme.dnschallenge.resolvers=${TLS_DNS_RESOLVERS:-1.1.1.1:53,8.8.8.8:53}  # tls:dns
      - ${TLS_CERT_DIR:-/etc/poldrix/tls}:/certs:ro                           # tls:manual,dns"""
    dns = tls(lines, {"TLS_MODE": "dns:cloudflare", "CF_DNS_API_TOKEN": "t"})
    assert "/certs:ro" in dns and "resolvers=${TLS_DNS_RESOLVERS:-1.1.1.1:53,8.8.8.8:53}" in dns
    assert "/certs:ro" in tls(lines, {"TLS_MODE": "manual"}) and "/certs" not in tls(lines, {"TLS_MODE": "http"})

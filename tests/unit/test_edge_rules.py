"""The edge's routing (deploy/traefik-dynamic.yml, rendered by scripts/render_compose.py):
- SeaweedFS's admin pages sit behind the SSO cookie (SameSite=Lax), so a link could make a GET there: only the master's
  status pages are routed (/col/delete on a GET would delete a lakehouse's bucket); the filer writes only from its own page.
- Keycloak's administration is open only to ADMIN_SOURCES, and behind a TCP pass-through proxy the client's address comes
  from the PROXY protocol (EDGE_PROXY_IPS), not from the proxy's own private address.
- Per-person notebook addresses under DOMAIN never get the admins' SSO cookie.
(The rendered routing behaves the same in Traefik v3.7 itself: these answers, 404 where no router matches.)"""
import re
import sys

import pytest
import yaml
from support import repo_path


ENV = {"TLS_MODE": "manual", "DOMAIN": "example.test"}


def rc():
    if str(repo_path("scripts")) not in sys.path:
        sys.path.insert(0, str(repo_path("scripts")))
    import render_compose
    return render_compose


def routers(env=ENV):
    r = rc()
    text = r.edge(r.tls(repo_path("deploy/traefik-dynamic.yml").read_text(), env), env)
    text = re.sub(r"\$\{NOTEBOOKS_HOST:-notebooks\.\$\{DOMAIN\}\}", "notebooks.example.test", text).replace("${DOMAIN}", "example.test")
    return yaml.safe_load(text)


def matches(rule, req):
    """Traefik's rule language, the part the file uses: Host, Path, PathPrefix, Method, Header, HeaderRegexp, !, &&, ||."""
    toks = re.findall(r"&&|\|\||!|\(|\)|[A-Za-z]+\((?:`[^`]*`(?:,\s*)?)+\)", rule)
    pos = 0

    def atom():
        nonlocal pos
        t = toks[pos]
        pos += 1
        if t == "!":
            return not atom()
        if t == "(":
            v = alt()
            pos += 1
            return v
        name, args = t.split("(", 1)[0], re.findall(r"`([^`]*)`", t)
        h = {k.lower(): v for k, v in req.get("headers", {}).items()}
        return {"Host": lambda: req["host"] == args[0], "Path": lambda: req["path"] == args[0],
                "PathPrefix": lambda: req["path"].startswith(args[0]), "Method": lambda: req.get("method", "GET") == args[0],
                "Header": lambda: h.get(args[0].lower()) == args[1],
                "HeaderRegexp": lambda: re.search(args[1], h.get(args[0].lower(), "")) is not None if args[0].lower() in h else False,
                "HostRegexp": lambda: re.search(args[0].replace("\\z", "$"), req["host"]) is not None}[name]()

    def seq():
        nonlocal pos
        v = atom()
        while pos < len(toks) and toks[pos] == "&&":
            pos += 1
            v = atom() and v
        return v

    def alt():
        nonlocal pos
        v = seq()
        while pos < len(toks) and toks[pos] == "||":
            pos += 1
            v = seq() or v
        return v
    return alt()


def routed(host, path, method="GET", site=None, doc=None):
    req = {"host": host, "path": path, "method": method, "headers": {"Sec-Fetch-Site": site} if site else {}}
    return [n for n, r in (doc or routers())["http"]["routers"].items() if matches(r["rule"], req)]


@pytest.mark.parametrize("path", ["/col/delete", "/vol/grow", "/vol/vacuum", "/submit", "/dir/assign", "/cluster/raft/remove"])
def test_seaweeds_master_changes_nothing_through_the_edge(path):
    assert routed("seaweed.example.test", path) == []
    assert routed("seaweed.example.test", path, site="same-origin") == []


def test_seaweeds_status_pages_still_open():
    for path in ("/", "/cluster/status", "/dir/status", "/ui/index.html"):
        assert routed("seaweed.example.test", path) == ["seaweed"]
    assert routed("seaweed.example.test", "/", method="POST") == []


@pytest.mark.parametrize("method, site, ok", [
    ("GET", None, True), ("GET", "none", True), ("GET", "same-origin", True),
    ("GET", "cross-site", False), ("GET", "same-site", False),      # (a link from elsewhere; an app's <img>)
    ("POST", None, False), ("POST", "same-site", False), ("DELETE", "same-site", False), ("PUT", "cross-site", False),
    ("POST", "same-origin", True), ("DELETE", "same-origin", True),  # (the filer's own page)
])
def test_the_filer_writes_only_from_its_own_page(method, site, ok):
    assert (routed("storage.example.test", "/buckets/lakehouse/x", method, site) == ["storage"]) is ok


def test_the_filers_front_page_opens_from_a_link():
    assert routed("storage.example.test", "/", site="cross-site") == ["storage"]


def _allow(env):
    return routers(env)["http"]["middlewares"]["lan-only"]["ipAllowList"]["sourceRange"]


def test_who_reaches_keycloaks_administration():
    # by default only the server itself (an SSH tunnel): behind a load balancer every visitor has a private address
    assert _allow(ENV) == ["127.0.0.1/32", "::1/128"] == _allow({**ENV, "ADMIN_SOURCES": "none"})
    private = _allow({**ENV, "ADMIN_SOURCES": "private"})                    # (what installs from before had, said so)
    assert "10.0.0.0/8" in private and "172.16.0.0/12" not in private
    assert _allow({**ENV, "ADMIN_SOURCES": "203.0.113.7, 198.51.100.0/24"}) == ["203.0.113.7/32", "198.51.100.0/24"]
    with pytest.raises(SystemExit, match="isn't an address"):
        _allow({**ENV, "ADMIN_SOURCES": "10.0.0.0/8; rm"})
    assert "lan-only" in routers()["http"]["routers"]["keycloak-admin"]["middlewares"]


def test_the_proxy_protocol_only_when_a_proxy_is_named():
    text = "      - --entrypoints.websecure.proxyProtocol.trustedIPs=@EDGE_PROXY_IPS@\n      - --x"
    assert rc().edge(text, ENV) == "      - --x"
    assert rc().edge(text, {**ENV, "EDGE_PROXY_IPS": "10.0.0.5,10.1.0.0/16"}).startswith(
        "      - --entrypoints.websecure.proxyProtocol.trustedIPs=10.0.0.5/32,10.1.0.0/16")
    assert repo_path("compose.yaml").read_text().count("proxyProtocol.trustedIPs=@EDGE_PROXY_IPS@") == 3


@pytest.mark.parametrize("env, ok", [
    ({"NOTEBOOKS_USER_SUBDOMAINS": "true"}, False),
    ({"NOTEBOOKS_USER_SUBDOMAINS": "true", "NOTEBOOKS_HOST": "nb.example.test"}, False),
    ({"NOTEBOOKS_USER_SUBDOMAINS": "true", "NOTEBOOKS_HOST": "example.test"}, False),
    ({"NOTEBOOKS_USER_SUBDOMAINS": "true", "NOTEBOOKS_HOST": "notebooks.example.org"}, True),
    ({"NOTEBOOKS_USER_SUBDOMAINS": "true", "NOTEBOOKS_HOST": "notexample.test"}, True),
    ({"NOTEBOOKS_USER_SUBDOMAINS": "false"}, True),
])
def test_per_person_notebook_addresses_live_outside_the_domain(env, ok):
    e = {**ENV, **env}
    if ok:
        rc().edge("x", e)
    else:
        with pytest.raises(SystemExit, match="outside example.test"):
            rc().edge("x", e)

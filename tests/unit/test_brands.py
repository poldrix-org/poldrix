"""Brands (brands.py): one look per company or brand, given to domains; carried by their workspaces' apps and reports."""
import asyncio
import base64
import importlib.util
import json
import os
from pathlib import Path

import pytest

from app import appguides, apps, audit, brands, datagov, db
from app.auth import User
from app.services import ApiError
from support import repo_path

run = asyncio.run
LOGO = """<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" viewBox="0 0 120 30">
  <defs><linearGradient id="g"><stop offset="0" stop-color="#1f4e79"/><stop offset="1" stop-color="#2e86c1"/></linearGradient></defs>
  <title>ALD</title><rect width="30" height="30" rx="4" fill="url(#g)"/>
  <text x="36" y="21" font-family="sans-serif" font-size="16" style="fill: url(#g); font-weight: 700">ALD</text>
</svg>"""
ICON = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 16 16"><circle cx="8" cy="8" r="7" fill="#1f4e79"/></svg>'
PALETTE = ["#1F4E79", "#2e86c1", "#f39c12", "#27ae60", "#c0392b"]


def token(groups):
    return "x." + base64.urlsafe_b64encode(json.dumps({"groups": groups}).encode()).decode().rstrip("=") + ".y"


ADMIN = User(sid="", sub="adm", username="root", name="Root", token=token(["poldrix-admins"]))
ANN = User(sid="", sub="a", username="ann", name="Ann", token=token(["poldrix-creators"]))


@pytest.fixture(autouse=True)
def fresh():
    db.init(); appguides.init(); brands.init(); datagov.init(); apps.init(); audit.init()
    for t in ("brands", "domain_brands", "domains", "domain_people", "workspace_domains", "app_guides"):
        db.x(f"delete from {t}")
    yield
    for t in ("brands", "domain_brands", "domains", "domain_people", "workspace_domains"):
        db.x(f"delete from {t}")


def make(name="Alder Trading", **kw) -> int:
    args = {"base": "light", "font": "serif", "background": "#ffffff", "text": "#1a1a1a", "palette": PALETTE, "logo": LOGO, "icon": ICON,
            "rules": "- Money in USD, no cents.\n- Fiscal year starts 1 July."} | kw
    return brands.save(None, name, "#1F4E79", "root", **args)


def branded_workspace(pid="w1") -> dict:
    did = datagov.save_domain(None, "Alder Sales", "", "root")
    bid = make()
    brands.set_domain(did, bid, "root")
    db.x("insert or replace into workspace_domains values (?,?,?,?)", pid, did, "root", 0)
    return brands.brand(bid)


# ── the store ──
def test_a_brand_is_kept_with_everything_it_is():
    b = brands.brand(make())
    assert (b["name"], b["primary"], b["base"], b["font"], b["background"], b["text"], b["secondary_background"]) == \
        ("Alder Trading", "#1f4e79", "light", "serif", "#ffffff", "#1a1a1a", "")
    assert b["palette"][0] == "#1f4e79" and len(b["palette"]) == 5 and b["logo"] == LOGO.strip() and b["icon"] == ICON
    assert brands.named("alder trading")["id"] == b["id"] and brands.named(str(b["id"]))["name"] == b["name"]
    brands.save(b["id"], "Alder", "#000000", "root", palette="#111111, #222222 #333333")       # (the whole brand each time)
    b = brands.brand(b["id"])
    assert (b["name"], b["primary"], b["palette"], b["logo"], b["rules"]) == ("Alder", "#000000", ["#111111", "#222222", "#333333"], "", "")
    assert [x["name"] for x in brands.brands()] == ["Alder"]


@pytest.mark.parametrize("kw, says", [
    ({"name": ""}, "1 to 60"), ({"primary": "teal"}, "#RRGGBB"), ({"palette": ["#111111", "#222222"]}, "3 to 10"),
    ({"palette": ["#111111"] * 11}, "3 to 10"), ({"palette": ["#111111", "#222222", "red"]}, "isn't"), ({"base": "pink"}, "Light, dark"),
    ({"font": "Comic Sans"}, "sans serif"), ({"background": "#fff"}, "background"), ({"rules": "x" * 5001}, "5,000"),
    ({"logo": "<svg" + " " * 60_000 + "/>"}, "too big"),
])
def test_what_a_brand_may_not_be(kw, says):
    args = {"name": "B", "primary": "#112233", "palette": PALETTE} | kw
    with pytest.raises(ApiError, match=says):
        brands.save(None, args.pop("name"), args.pop("primary"), "root", **args)


def test_names_are_unique_and_deleting_unbrands_its_domains():
    bid = make("Other")
    with pytest.raises(ApiError, match="already"):
        make("OTHER")
    b = branded_workspace()
    assert brands.of_workspace("w1")["id"] == b["id"] and brands.workspaces_with(b["id"]) == ["w1"]
    out = brands.delete(b["id"])
    assert out["name"] == "Alder Trading" and len(out["domains"]) == 1
    assert brands.of_workspace("w1") is None and brands.of_domain(out["domains"][0]) is None
    assert brands.brand(bid)                                     # (the other one)
    with pytest.raises(ApiError, match="No brand"):
        brands.named("nope")


def test_a_workspace_has_its_domains_brand_or_none():
    assert brands.of_workspace("w1") is None
    b = branded_workspace()
    assert brands.of_workspace("w1")["name"] == b["name"] and brands.of_workspace("w2") is None
    did = brands.brands()[0]["domains"][0]
    brands.set_domain(did, None, "root")
    assert brands.of_workspace("w1") is None


# ── SVG ──
def test_a_plain_logo_passes_as_it_is():
    assert brands.sanitize_svg(LOGO) == LOGO.strip()
    assert brands.sanitize_svg('<?xml version="1.0"?>\n' + ICON).endswith(ICON)
    assert brands.sanitize_svg("  ") == ""
    assert round(brands.svg_ratio(LOGO), 1) == 4.0 and brands.svg_ratio(ICON) == 1.0


@pytest.mark.parametrize("svg, says", [
    ('<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>', "<script>"),
    ('<svg xmlns="http://www.w3.org/2000/svg" onload="alert(1)"><rect width="1" height="1"/></svg>', "event handlers"),
    ('<svg xmlns="http://www.w3.org/2000/svg"><rect onclick="x()" width="1" height="1"/></svg>', "event handlers"),
    ('<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink"><linearGradient id="a" xlink:href="https://evil.example/x.svg#g"/></svg>', "links"),
    ('<svg xmlns="http://www.w3.org/2000/svg"><linearGradient id="a" href="javascript:alert(1)"/></svg>', "links"),
    ('<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink"><use xlink:href="#a"/></svg>', "<use>"),
    ('<svg xmlns="http://www.w3.org/2000/svg"><image href="https://evil.example/p.png"/></svg>', "<image>"),
    ('<svg xmlns="http://www.w3.org/2000/svg"><foreignObject><div xmlns="http://www.w3.org/1999/xhtml">x</div></foreignObject></svg>', "<foreignObject>"),
    ('<svg xmlns="http://www.w3.org/2000/svg"><style>rect { fill: red }</style></svg>', "<style>"),
    ('<svg xmlns="http://www.w3.org/2000/svg"><rect style="fill: url(https://evil.example/a)" width="1" height="1"/></svg>', "url"),
    ('<svg xmlns="http://www.w3.org/2000/svg"><rect fill="url(http://evil.example/#a)" width="1" height="1"/></svg>', "url"),
    ('<svg xmlns="http://www.w3.org/2000/svg"><rect style="background: \\75 rl(x)" width="1" height="1"/></svg>', "isn't allowed"),
    ('<!DOCTYPE svg [<!ENTITY x "boom">]><svg xmlns="http://www.w3.org/2000/svg"><text>&x;</text></svg>', "DOCTYPE"),
    ('<?xml-stylesheet href="https://evil.example/a.css"?><svg xmlns="http://www.w3.org/2000/svg"/>', "processing instructions"),
    ('<svg xmlns="http://www.w3.org/2000/svg"><a href="#x"><rect width="1" height="1"/></a></svg>', "<a>"),
    ('<svg xmlns="http://www.w3.org/2000/svg" data-x="1"/>', "data-x"),
    ('<svg><rect/></svg>', "xmlns"),
    ('<html xmlns="http://www.w3.org/1999/xhtml"/>', "<svg>"),
    ('<svg xmlns="http://www.w3.org/2000/svg"><rect', "valid SVG"),
])
def test_anything_but_drawing_is_refused_and_said(svg, says):
    with pytest.raises(ApiError, match=says):
        brands.sanitize_svg(svg)
    with pytest.raises(ApiError):                               # (and a brand isn't saved with it)
        make(logo=svg)
    assert brands.brands() == []


# ── apps ──
def test_config_toml_is_the_company_theme_without_a_brand():
    before = appguides.config_toml()
    assert appguides.config_toml("w1") == before == '[theme]\nprimaryColor = "#0f7b6c"\nfont = "sans serif"\n'
    branded_workspace()
    assert appguides.config_toml("w2") == before and appguides.config_toml() == before
    t = appguides.config_toml("w1")
    assert t.startswith("[theme]\n") and 'primaryColor = "#1f4e79"' in t and 'font = "serif"' in t and 'backgroundColor = "#ffffff"' in t
    assert 'textColor = "#1a1a1a"' in t and 'base = "light"' in t and "secondaryBackgroundColor" not in t
    import tomllib
    assert tomllib.loads(t)["theme"]["primaryColor"] == "#1f4e79"


def _poldrix_app():
    here = repo_path("images/apps/poldrix_app.py")
    spec = importlib.util.spec_from_file_location("poldrix_app_under_test", here)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def test_poldrix_app_brand_reads_what_studio_writes_next_to_app_py(tmp_path, monkeypatch):
    ca = _poldrix_app()
    monkeypatch.chdir(tmp_path)
    assert ca.brand() is None                                   # (no brand: as before)
    assert brands.app_files(None) == {}
    b = branded_workspace()
    apps._write_files(str(tmp_path), brands.app_files(brands.of_workspace("w1")))
    got = ca.brand()
    assert got == {"name": b["name"], "primary": "#1f4e79", "palette": b["palette"], "logo": str(tmp_path / "brand/logo.svg"),
                   "icon": str(tmp_path / "brand/icon.svg"), "rules": b["rules"]}
    assert open(got["logo"]).read() == b["logo"]
    os.remove(tmp_path / "brand/icon.svg")
    assert ca.brand()["icon"] is None


def test_the_builders_prompt_and_app_guidelines_carry_the_brand(monkeypatch):
    plain = appguides.for_prompt("w1")
    assert "BRAND" not in plain and "primary colour #0f7b6c" in plain and plain == appguides.for_prompt()
    branded_workspace()
    p = appguides.for_prompt("w1")
    assert "THE WORKSPACE'S BRAND: Alder Trading" in p and "primary colour #1f4e79" in p and "#1f4e79, #2e86c1, #f39c12" in p
    assert "Fiscal year starts 1 July" in p and "poldrix_app.brand()" in p and "st.logo" in p
    assert p.index("APP SAFETY") < p.index("THE WORKSPACE'S BRAND") < p.index("END OF THE COMPANY'S RULES")
    from app import mcp_server as m

    async def ws(name):
        return {"project-id": "w1", "project-name": "Sales"}
    monkeypatch.setattr(m, "_ws", ws)
    with m.acting_as(ANN):
        g = run(m.app_guidelines("Sales"))
        assert g["brand"]["name"] == "Alder Trading" and g["brand"]["palette"][0] == "#1f4e79" and g["brand"]["has_logo"]
        assert "logo" not in g["brand"] and g["brand_theme"]["primaryColor"] == "#1f4e79"
        assert run(m.app_guidelines())["brand"] is None


def test_a_brand_change_is_a_new_app_process(monkeypatch, tmp_path):
    started = []

    async def ask(req, timeout=60):
        started.append(req)
        return {"sock": f"/tmp/s{len(started)}"}
    monkeypatch.setattr(apps, "_ask", ask)
    monkeypatch.setattr(apps, "DIR", str(tmp_path))
    apps._socks.clear()
    x = {"project_id": "w1", "id": 1, "code": "import streamlit as st\n"}
    run(apps.running(x, "ann"))
    assert not (Path(started[0]["dir"]) / "brand").exists()
    b = branded_workspace()
    run(apps.running(x, "ann"))
    first = [r for r in started if "start" in r][-1]
    assert (Path(first["dir"]) / "brand/logo.svg").read_text() == b["logo"]
    assert 'primaryColor = "#1f4e79"' in (Path(first["dir"]) / ".streamlit/config.toml").read_text()
    brands.save(b["id"], b["name"], b["primary"], "root", palette=["#000000", "#111111", "#222222"], logo=b["logo"])
    run(apps.running(x, "ann"))
    keys = [r["start"] for r in started if "start" in r]
    assert len(set(keys)) == 3                                   # (no brand, the brand, the changed brand)


# ── reports ──
def test_dashboard_metadata_takes_the_palette_and_gives_it_back():
    b = branded_workspace()
    meta = {"refresh_frequency": 30, "color_scheme": "supersetColors", "label_colors": {"East": "#ff0000"}, "map_label_colors": {"a": "#1"}}
    m = brands.dashboard_metadata(meta, b)
    assert m["color_scheme"] == f"poldrix_brand_{b['id']}" and m["color_scheme_domain"] == b["palette"] and m["map_label_colors"] == {}
    assert m["label_colors"] == {"East": "#ff0000"} and m["refresh_frequency"] == 30 and meta["color_scheme"] == "supersetColors"
    off = brands.dashboard_metadata(m, None)
    assert "color_scheme" not in off and "color_scheme_domain" not in off and off["label_colors"] == {"East": "#ff0000"}
    assert brands.dashboard_metadata(meta, None) == meta            # (never branded: as it is)
    s = brands.scheme(b)
    assert s["id"] == f"poldrix_brand_{b['id']}" and s["colors"] == b["palette"] and s["label"] == b["name"]


def test_dashboard_css_has_one_brand_part_and_keeps_the_reports_own():
    b = branded_workspace()
    own = ".chart-header { font-size: 12px; }"
    css = brands.dashboard_css(own, b)
    assert css.startswith(own) and css.count(brands.CSS_START) == 1 and "#1f4e79" in css and "data:image/svg+xml;base64," in css
    assert base64.b64encode(b["logo"].encode()).decode() in css and "width: 128px" in css and "Georgia" in css and "#1a1a1a" in css
    again = brands.dashboard_css(css, b)
    assert again == css                                             # (applied twice: the same)
    assert brands.dashboard_css(css, None) == own + "\n\n" + brands.KPI_CSS             # (the brand off: its part goes; big numbers' stays)
    assert brands.dashboard_css(own, None) == own + "\n\n" + brands.KPI_CSS and brands.dashboard_css("", None) == brands.KPI_CSS
    t = brands.superset_theme(b)
    assert t["json"]["token"]["colorPrimary"] == "#1f4e79" and t["json"]["algorithm"] == "default" and t["name"].endswith(t["key"])
    assert t["json"]["token"]["colorBgBase"] == "#ffffff" and "Georgia" in t["json"]["token"]["fontFamily"]


def test_apply_reports_sends_the_brand_to_superset(monkeypatch):
    from app import reports as rpt
    sent = []
    have = {"7": {"metadata": json.dumps({"refresh_frequency": 10}), "css": ""}, "8": {"metadata": "", "css": ".x{}"}}

    async def answer(payload):
        sent.append(payload)
        if "report_export" in payload:
            return {"reports": {k: v for k, v in have.items() if int(k) in payload["report_export"]}}
        return {"branded": len(payload["brand_apply"]["dashboards"])}
    monkeypatch.setattr(rpt, "_sync_answer", answer)
    monkeypatch.setattr(rpt, "linked", lambda pid: [{"dashboard_id": 7}, {"dashboard_id": 8}] if pid == "w1" else [])
    assert run(brands.apply_reports("w1")) == {"brand": None, "reports": 2}       # (unbranded: only the big numbers' CSS, once)
    assert all(d["css"].endswith(brands.KPI_CSS) for d in sent[-1]["brand_apply"]["dashboards"]) and sent[-1]["brand_apply"]["theme"] is None
    for d in sent[-1]["brand_apply"]["dashboards"]:
        have[str(d["id"])] = {"metadata": json.dumps(d["metadata"]), "css": d["css"]}
    sent.clear()
    assert run(brands.apply_reports("w1")) == {"brand": None, "reports": 0}       # (again: nothing to send)
    assert [list(p) for p in sent] == [["report_export"]]
    b = branded_workspace()
    assert run(brands.apply_reports("w1")) == {"brand": b["name"], "reports": 2}
    ba = sent[-1]["brand_apply"]
    assert ba["theme"]["key"] == f"[poldrix brand {b['id']}]" and [d["id"] for d in ba["dashboards"]] == [7, 8]
    assert ba["dashboards"][0]["metadata"]["color_scheme"] == f"poldrix_brand_{b['id']}" and ba["dashboards"][0]["metadata"]["refresh_frequency"] == 10
    assert ba["dashboards"][1]["css"].startswith(".x{}") and brands.CSS_START in ba["dashboards"][1]["css"]
    for d in ba["dashboards"]:                                       # (as Superset now has them)
        have[str(d["id"])] = {"metadata": json.dumps(d["metadata"]), "css": d["css"]}
    brands.set_domain(brands.brands()[0]["domains"][0], None, "root")
    assert run(brands.apply_reports("w1"))["reports"] == 2           # (the brand's look comes off again)
    ba = sent[-1]["brand_apply"]
    assert ba["theme"] is None and "color_scheme" not in ba["dashboards"][0]["metadata"] and ba["dashboards"][1]["css"] == ".x{}\n\n" + brands.KPI_CSS
    assert run(brands.apply_reports("w2")) == {"brand": None, "reports": 0}


def test_report_definitions_leave_the_brand_out():
    from app import reportdefs
    b = branded_workspace()
    d = {"metadata": json.dumps(brands.dashboard_metadata({"refresh_frequency": 5}, b)), "css": brands.dashboard_css(".own{}", b),
         "charts": [], "datasets": [], "position": ""}
    s = reportdefs.text_of(d)["settings"]
    assert "color_scheme" not in s and s.get("css", "").strip() == ".own{}"


# ── MCP ──
def test_mcp_brand_tools_and_who_may_use_them(monkeypatch):
    from app import mcp_server as m, services as svc
    from app import reports as rpt
    monkeypatch.setattr(rpt, "_soon", lambda coro: coro.close())
    with m.acting_as(ANN):
        with pytest.raises(Exception, match="platform admins"):
            run(m.save_brand("B", "#112233", PALETTE))
    with m.acting_as(ADMIN):
        got = run(m.save_brand("Brand test", "#112233", PALETTE, logo=ICON, rules="Totals first."))["brand"]
        assert got["name"] == "Brand test" and got["has_logo"] and got["palette"][0] == "#1f4e79"
        with pytest.raises(Exception, match="script"):
            run(m.save_brand("Bad", "#112233", PALETTE, logo='<svg xmlns="http://www.w3.org/2000/svg"><script>x</script></svg>'))
        assert [b["name"] for b in run(m.list_brands())["brands"]] == ["Brand test"]
        assert run(m.list_brands(svg=True))["brands"][0]["logo"] == ICON
        did = datagov.save_domain(None, "Sales", "", "root")
    with m.acting_as(ANN):
        with pytest.raises(Exception, match="owners and platform admins"):
            run(m.set_domain_brand("Sales", "Brand test"))
    datagov.set_person(did, {"sub": "a", "name": "Ann", "username": "ann"}, "owner", True, "root")
    with m.acting_as(ANN):
        assert run(m.set_domain_brand("Sales", "brand test"))["brand"] == "Brand test"
        assert run(m.list_brands())["brands"][0]["domains"] == ["Sales"]
        db.x("insert or replace into workspace_domains values ('w1', ?, 'root', 0)", did)

        async def ws(name):
            return {"project-id": "w1", "project-name": "Sales"}
        monkeypatch.setattr(m, "_ws", ws)

        async def apply(pid, ids=None):
            return {"brand": brands.of_workspace(pid)["name"], "reports": 3}
        monkeypatch.setattr(brands, "apply_reports", apply)
        assert run(m.apply_brand("Sales")) == {"workspace": "Sales", "domain": "Sales", "brand": "Brand test", "reports": 3}
        with pytest.raises(Exception, match="platform admins"):
            run(m.delete_brand("Brand test"))
        assert run(m.set_domain_brand("Sales", ""))["brand"] is None
    db.x("delete from domain_people where sub='a'")

    async def allowed(user, pid):
        return set()
    monkeypatch.setattr(svc, "allowed", allowed)
    with m.acting_as(ANN):
        with pytest.raises(Exception, match="workspace admins|Only workspace admins|apply the brand"):
            run(m.apply_brand("Sales"))
    with m.acting_as(ADMIN):
        assert run(m.delete_brand("Brand test"))["deleted"] == "Brand test"
        assert run(m.list_brands())["brands"] == []


def test_brands_have_their_own_configuration_tab(monkeypatch):
    """Brands carry reports and apps (and more later), so they're a Configuration tab of their own, between Workspaces and
    Gateway; an old AI apps link to a brand goes there."""
    import re
    import base64 as b64
    import json as js
    from starlette.requests import Request
    from app.auth import User
    from app.main import tpl
    from app.services import Forbidden
    from app.web import admin_ai

    def who(groups):
        claims = b64.urlsafe_b64encode(js.dumps({"groups": groups, "auth_time": int(__import__("time").time())}).encode()).decode().rstrip("=")
        return User(sid="s", sub="u1", username="ann", name="Ann", token=f"h.{claims}.s")
    req = lambda path: Request({"type": "http", "path": path, "query_string": b"", "headers": [], "scheme": "https",     # noqa: E731
                                "server": ("poldrix", 443), "method": "GET"})
    html = tpl.get_template("error.html").render(request=req("/admin/brands"), user=None, nav_workspaces=[], account_kind="admin", error="x")
    tabs = re.findall(r'<a href="(/admin/[a-z-]+)"', html.split('aria-label="Configuration"')[1].split("</nav>")[0])
    assert tabs.index("/admin/brands") == tabs.index("/admin/workspaces") + 1 == tabs.index("/admin/gateway") - 1
    assert 'href="/admin/brands" class="active"' in html

    seen = {}

    async def page(request, name, user, **ctx):
        seen.update(name=name, **ctx)
        return name
    monkeypatch.setattr(admin_ai, "page", page)
    admin = who(["poldrix-admins"])
    assert asyncio.run(admin_ai.admin_brands(req("/admin/brands"), user=admin)) == "admin_brands.html"
    assert seen["edit_brand"] is None and "brands" in seen
    r = asyncio.run(admin_ai.admin_ai_apps(req("/admin/ai-apps"), brand="7", user=admin))
    assert r.status_code == 303 and r.headers["location"] == "/admin/brands?brand=7"
    with pytest.raises(Forbidden):
        asyncio.run(admin_ai.admin_brands(req("/admin/brands"), user=who(["poldrix-creators"])))

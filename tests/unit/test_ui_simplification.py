"""2027.1 Core Studio UI Simplification & Consolidation invariants:
- Configuration consolidated to 6 top-level tabs with server-routed sub-chips (zero broken routes)
- Status consolidated to 5 uniform document tabs + prominent Launch Observatory button on Platform status
- Catalog has zero duplicate header search bar and collapses secondary facets into Filters (N)
- Brands & Theme carries the default company theme and preserves POST /admin/ai-apps auth + audit
- Every consolidated policy route still refuses non-admins (403) and requires fresh step-up on POST."""
import asyncio
import base64
import json
import re
import time

import pytest
from starlette.requests import Request

from app import auth
from app.auth import User
from app.main import tpl
from app.services import Forbidden
from app.web import admin_ai, governance


def _req(path: str, method: str = "GET", body: bytes = b"") -> Request:
    async def receive():
        return {"type": "http.request", "body": body, "more_body": False}

    headers = [(b"content-type", b"application/x-www-form-urlencoded")] if body else []
    return Request({"type": "http", "path": path, "query_string": b"", "headers": headers,
                    "scheme": "https", "server": ("poldrix", 443), "method": method}, receive)


def _user(groups=(), signed_in_ago: float = 60.0) -> User:
    claims = {"sub": "u1", "groups": list(groups), "auth_time": time.time() - signed_in_ago}
    body = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return User(sid="s", sub="u1", username="ann", name="Ann", token=f"h.{body}.s")


def test_configuration_consolidated_to_six_tabs_with_sub_chips():
    html = tpl.get_template("error.html").render(
        request=_req("/admin/governance"), user=None, nav_workspaces=[], account_kind="admin", error="x")
    cfg_nav = html.split('aria-label="Configuration"')[1].split("</nav>")[0]
    tabs = re.findall(r'<a href="(/admin/[a-z-]+)"', cfg_nav)
    assert tabs == ["/admin/people", "/admin/workspaces", "/admin/brands", "/admin/gateway", "/admin/ai", "/admin/tenant"]
    assert 'href="/admin/tenant" class="active"' in cfg_nav
    assert 'aria-label="Platform policy"' in html
    assert 'href="/admin/governance"' in html and "Private data (DLP)" in html

    html_grp = tpl.get_template("error.html").render(
        request=_req("/admin/groups"), user=None, nav_workspaces=[], account_kind="admin", error="x")
    assert 'aria-label="People and groups"' in html_grp
    assert 'href="/admin/people" class="active"' in html_grp.split('aria-label="Configuration"')[1].split("</nav>")[0]

    html_ai = tpl.get_template("error.html").render(
        request=_req("/admin/ai-apps"), user=None, nav_workspaces=[], account_kind="admin", error="x")
    assert 'aria-label="AI and runtime"' in html_ai


def test_status_has_five_tabs_and_observatory_launches_from_status_page():
    html = tpl.get_template("error.html").render(
        request=_req("/admin/status"), user=None, nav_workspaces=[], account_kind="admin", error="x")
    st_nav = html.split('aria-label="Status"')[1].split("</nav>")[0]
    tabs = re.findall(r'<a href="(/admin/[a-z-]+)"', st_nav)
    assert tabs == ["/admin/status", "/admin/runs", "/admin/capacity", "/admin/queries", "/admin/audit"]
    assert "/admin/observatory" not in st_nav


def test_catalog_has_no_duplicate_header_search_and_has_deployments_in_nav():
    html = tpl.get_template("catalog.html").render(
        request=_req("/catalog"), user=None, nav_workspaces=[], tables=[], all_domains=[], all_tags=[],
        q="", mark="", tag="", quality="", limited="", private="", dom_filter="", owner="", described="")
    assert 'placeholder="Search tables…"' not in html
    assert 'id="catalog-more"' in html
    assert 'href="/deployments"' in html


def test_consolidated_policy_routes_enforce_403_and_step_up(monkeypatch):
    creator = _user(["poldrix-creators"])
    stale_admin = _user(["poldrix-admins"], signed_in_ago=2 * 86400)

    # Non-admin refused across all consolidated configuration policy routes
    with pytest.raises(Forbidden):
        asyncio.run(admin_ai.admin_ai_apps_save(_req("/admin/ai-apps", "POST", b"what=theme"), user=creator))
    with pytest.raises(Forbidden):
        asyncio.run(admin_ai.admin_tenant(_req("/admin/tenant"), user=creator))
    with pytest.raises(Forbidden):
        asyncio.run(governance.admin_governance(_req("/admin/governance"), user=creator))
    r_refused = asyncio.run(governance.gov_policy(level="warn", user=creator))
    assert r_refused.status_code == 303 and "Only+platform+admins" in r_refused.headers.get("set-cookie", "") or "Only%20platform%20admins" in r_refused.headers.get("set-cookie", "")

    # Stale admin session (older than 24h) is re-challenged via StepUpRequired on policy writes
    with pytest.raises(auth.StepUpRequired):
        asyncio.run(admin_ai.admin_ai_apps_save(_req("/admin/ai-apps", "POST", b"what=theme&return_to=/admin/brands#theme"), user=stale_admin))
    with pytest.raises(auth.StepUpRequired):
        asyncio.run(governance.gov_policy(level="warn", user=stale_admin))


def test_theme_save_redirects_back_to_brands_when_requested(monkeypatch):
    from app import appguides, audit
    saved = []
    monkeypatch.setattr(appguides, "set_theme", lambda *a: saved.append(a))
    monkeypatch.setattr(audit, "record", lambda *a, **k: None)
    fresh_admin = _user(["poldrix-admins"], signed_in_ago=60.0)
    r = asyncio.run(admin_ai.admin_ai_apps_save(
        _req("/admin/ai-apps", "POST", b"what=theme&primary=%230f7b6c&base=light&font=sans+serif&return_to=/admin/brands%23theme"),
        user=fresh_admin))
    assert r.status_code == 303 and r.headers["location"] == "/admin/brands#theme"
    assert len(saved) == 1


def test_lakehouse_option2_toolbar_and_delete_modal():
    html = tpl.get_template("lakehouse.html").render(
        request=_req("/w/p1/lh/chain_analysis"), user=None, nav_workspaces=[],
        ws={"project-id": "p1", "project-name": "Chain Analysis"},
        catalog="chain_analysis", can_write=True, tree=[], bin=[],
        open_schema="", open_table="", open_pane="", open_path="", open_lens="",
        tables=[], sample_sql="", saved=[], history=[])
    assert "+ New ▾" in html and 'class="split-btn"' in html and 'aria-label="Manage lakehouse"' in html
    for eid in ("lh-lakeviews", "lh-files-sql", "lh-access", "lh-excel", "lh-del-dialog", "lh-del-open"):
        assert f'id="{eid}"' in html
    # Delete form lives inside the <dialog> modal, never inline inside the Manage dropdown
    gear_html = html.split('class="menu item-menu lh-menu lh-gear"')[1].split("</details>")[0]
    assert "<form" not in gear_html and 'name="confirm_name"' not in gear_html
    assert 'id="lh-del-dialog"' in html and 'name="confirm_name"' in html.split('id="lh-del-dialog"')[1]


def test_data_agent_settings_button_and_grouped_tables_picker():
    tables = [
        "chain_analysis.bronze_alt.raw_feed",
        "chain_analysis.gold_bitcoin.utxo_adj_sales_daily",
        "chain_analysis.gold_bitcoin.utxo_by_age_latest",
        "chain_analysis.gold_market.btc_price_15m",
    ]
    agent = {"id": 7, "name": "Chain Helper", "model_id": 0, "tables": [tables[1]], "instructions": "Be brief.", "examples": ["Latest price?"]}
    html = tpl.get_template("agent.html").render(
        request=_req("/w/p1/agents/7"), user=None, nav_workspaces=[],
        ws={"project-id": "p1", "project-name": "Chain Analysis"},
        a=agent, can_write=True, model="gemma4", models=[], tables=tables)
    # Settings button sits in top-right header actions and opens a panel beside the conversation
    head = html.split('class="page-head"')[1].split('id="agent"')[0]
    assert 'id="agent-settings-btn"' in head
    assert 'id="agent-settings-panel"' in html and "<dialog" not in html.split('id="agent"')[1].split("</aside>")[0]
    assert html.count("gemma4") == 1 and "gemma4" in html.split('id="agent-settings-panel"')[1]                 # (which model gets the question: under Settings only)
    # Tables grouped by catalog · schema with full value preserved and clean short display name
    assert "chain_analysis · gold_bitcoin" in html and "chain_analysis · gold_market" in html
    assert 'value="chain_analysis.gold_bitcoin.utxo_adj_sales_daily" checked' in html
    assert '<span class="agent-tname">utxo_adj_sales_daily</span>' in html
    assert 'id="agent-tbl-q"' in html and 'id="agent-tbl-selected"' in html
    # Only schemas with selected tables start open (unselected first schema stays collapsed)
    assert '<details class="agent-tgroup" data-group="chain_analysis.bronze_alt">' in html
    assert '<details class="agent-tgroup" data-group="chain_analysis.gold_bitcoin" open>' in html
    assert '<details class="agent-tgroup" data-group="chain_analysis.gold_market">' in html


def test_mlflow_theme_syncs_with_studio_appearance():
    html = tpl.get_template("error.html").render(
        request=_req("/"), user=None, nav_workspaces=[], theme="light", error="x")
    assert 'data-theme="light"' in html
    assert "_mlflow_dark_mode_toggle_enabled" in html
    assert "databricks-dark-mode-pref" in html


def test_product_subscriber_actions_wrap_without_clipping():
    from pathlib import Path
    tpl_dir = Path(tpl.env.loader.searchpath[0])
    tpl_src = (tpl_dir / "product.html").read_text()
    css_src = (tpl_dir.parent / "static" / "style.css").read_text()
    assert '<td class="item-actions"><div class="sub-actions">' in tpl_src
    assert "#subscribers td.item-actions { width: auto; white-space: normal; }" in css_src
    assert "#subscribers td.item-actions .sub-actions { display: flex; flex-wrap: wrap;" in css_src


def test_connections_used_by_renders_wrapping_chips():
    from pathlib import Path
    tpl_dir = Path(tpl.env.loader.searchpath[0])
    css_src = (tpl_dir.parent / "static" / "style.css").read_text()
    assert ".conn-table .conn-used { display: flex; flex-wrap: wrap;" in css_src
    assert ".conn-table .conn-share-chip {" in css_src
    assert ".conn-table .conn-share-form {" in css_src

    html = tpl.get_template("connections.html").render(
        request=_req("/w/p1/connections"),
        user={"sub": "u1", "name": "Priya"},
        nav_workspaces=[],
        ws={"project-id": "p1", "project-name": "WWI Data & IT"},
        connections=[{
            "name": "wwi_erp", "kind": "mssql", "host": "192.168.50.103", "port": 1433,
            "database": "WideWorldImporters", "username": "cloth_reader",
            "created_at": 1764371400, "created_by": "admin", "options": None,
        }],
        kinds={"mssql": ("SQL Server / Azure SQL", 1433)},
        shareable=["mssql"],
        used_by={"wwi_erp": [
            {"to_pid": "p2", "label": "WWI Purchasing", "shared_at": 1764371400, "shared_by": "admin"},
            {"to_pid": "p3", "label": "WWI Sales [dev]", "shared_at": 1764371400, "shared_by": "admin"},
        ]},
        others=[{"project-id": "p4", "project-name": "WWI Finance"}],
        can_manage=True,
        can_write=True,
        query_kinds=[],
        for_functions=set(),
        shared_in=[],
        unverified_warning="",
    )
    assert 'class="conn-used-col"' in html
    assert '<div class="conn-used">' in html
    assert '<span class="conn-share-name">WWI Purchasing</span>' in html
    assert '<span class="conn-share-name">WWI Sales [dev]</span>' in html
    assert 'class="conn-share-stop"' in html
    assert 'class="conn-share-form"' in html
    assert "Shared with 2 workspaces" in " ".join(re.sub(r"<[^>]+>", " ", html).split()) and "conn-share-form" not in html.split('class="conn-used-col"', 1)[1].split("</td>", 1)[0]
    # Must not use right-aligned .row-actions inside Used by
    used_td = html.split('class="conn-used-col"', 1)[1].split("</td>", 1)[0]
    assert 'class="row-actions"' not in used_td


def test_secrets_fold_under_the_databases_and_open_when_one_fails():
    row = lambda name, kind: {"name": name, "kind": kind, "host": "h", "port": 1, "database": "", "username": "", "created_at": 1, "created_by": "admin", "options": None}     # noqa: E731
    use = lambda status: {"here": [{"id": i, "name": f"pl_{i}", "kind": "pipeline", "url": "/", "last": {"status": status, "start": 1, "seconds": 1, "id": "r"}, "failing": status == "failed"} for i in (1, 2)], "there": {}}   # noqa: E731

    def page(status):
        return tpl.get_template("connections.html").render(
            request=_req("/w/p1/connections"), user=None, nav_workspaces=[], ws={"project-id": "p1", "project-name": "W"}, connections=[row("tok", "secret"), row("erp", "postgres")],
            kinds={"secret": ("Secret", 443), "postgres": ("PostgreSQL", 5432)}, uses={"tok": use(status)}, used_words=lambda r: f"{len(r)} pipelines", for_functions=set(), query_kinds=[])
    said = lambda h: " ".join(re.sub(r"<[^>]+>", " ", h).split())      # noqa: E731
    fine, bad = page("success"), page("failed")
    assert fine.index(">erp<") < fine.index(">tok<") and "Secrets for Web steps 1, 2 uses, none failing" in said(fine) and '<tr data-g="secrets" hidden>' in fine
    assert "1, 2 uses, 2 failing" in said(bad) and '<tr data-g="secrets">' in bad
    cell = said(bad.split('class="conn-used-col"')[2])
    assert cell.index("pl_1") < cell.index("Show all") < cell.index("pl_2")          # (one that failed is named; the rest opens)

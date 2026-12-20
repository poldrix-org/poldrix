# /// script
# requires-python = ">=3.11"
# dependencies = ["requests", "httpx", "mcp==2.3.0", "confluent-kafka>=2.6"]
# ///
"""Studio UI flows as a browser does them (signed-in session, form/JSON posts with Origin), on the
demo tutorial workspaces (tests/build_tutorials.py): report Add chart (and its error path), alert
Test condition, the pipeline editor save, and the cross-site refusal.

    uv run tests/ui_flows.py
"""
import sys, re, json
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))
from studio_e2e import Ctx, STUDIO, check
from mcp_client import Client, dev_token
m = Client(dev_token())
w = m("get_workspace", workspace="Data Warehouse tutorial")
pid = w["id"]; rep = next(i for i in w["items"] if i["type"] == "report")["report_id"]
c = Ctx(dev=True); c.login(c.s, f"{STUDIO}/login", c.user)
O = {"Origin": STUDIO}
# report: Add chart (form post, like the browser)
page = c.s.get(f"{STUDIO}/w/{pid}/report/{rep}").text
check("report page has Add chart + table list", "+ Add chart" in page and "wideworldimporters.dbo.aggregate_sale_by_city" in page)
cols = c.s.get(f"{STUDIO}/w/{pid}/report/{rep}/columns", params={"table": "wideworldimporters.dbo.aggregate_sale_by_city"}).text
check("columns endpoint lists sumofprofit", "sumofprofit" in cols)
r = c.s.post(f"{STUDIO}/w/{pid}/report/{rep}/charts", headers=O, data={"table": "wideworldimporters.dbo.aggregate_sale_by_city",
             "viz": "bar", "name": "UI test top cities", "dim": "city", "agg": "SUM", "measure": "sumofprofit", "limit": "10"})
check("Add chart via the form", "added=UI%20test" in r.url or "Added chart" in r.text, r.url)
r = c.s.post(f"{STUDIO}/w/{pid}/report/{rep}/charts", headers=O, data={"table": "wideworldimporters.dbo.aggregate_sale_by_city",
             "viz": "bar", "name": "bad", "dim": "nosuchcolumn", "agg": "SUM", "measure": "sumofprofit", "limit": "10"})
check("a bad column comes back as a readable error (chart not kept)", "chart_error" in r.url, r.url)
for ch in m("list_reports", workspace="Data Warehouse tutorial")["reports"][0]["charts"]:
    if ch["name"] in ("UI test top cities", "bad"):
        m("delete_chart", workspace="Data Warehouse tutorial", report=rep, chart_id=ch["id"])
# alert: Test condition
r = c.s.post(f"{STUDIO}/w/{pid}/alerts/test", headers={**O, "HX-Request": "true"},
             data={"lakehouse": "wideworldimporters", "sql": "SELECT city FROM dbo.dimension_city WHERE city = 'Bazemore'"})
check("alert Test condition: would fire", "would <b>fire now</b>" in r.text, r.text[:200])
# pipeline editor: save (JSON) + cross-site refusal
r = c.s.post(f"{STUDIO}/w/{pid}/pipelines/save", headers={**O}, json={"name": "UI test", "schedule": "",
             "steps": [{"kind": "sql", "lakehouse": "wideworldimporters", "sql": "SELECT 1"}]})
check("editor save", r.status_code == 200 and "/pipelines/" in r.json()["url"], r.text[:200])
new_id = int(r.json()["url"].rsplit("/", 1)[1])
r = c.s.post(f"{STUDIO}/w/{pid}/pipelines/save", headers={"Origin": "https://evil.example"}, json={"name": "x", "steps": []})
check("cross-site save refused", r.status_code == 403)
m("delete_pipeline", workspace="Data Warehouse tutorial", pipeline=new_id)
print("all UI flows OK")

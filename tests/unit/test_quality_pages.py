"""What a data steward acts from: an incident's next steps and whom to tell, a workspace's quality page, and what speaks for and
against certifying a table."""
import json
import re
import time

import pytest

from app import datagov, db, mailer, qualityincidents as qi, tablesecurity

from tablepages import FINANCE, SALES, table_checks, web  # noqa: F401
from test_table_pages import said

GOLD = "sales.gold.fact_sales"
REF = "table:" + GOLD
GOV = f"/governance/t/{SALES}/sales/gold/fact_sales"
HOUR = 3600


def incident(tid, checks, sub="cleo", name="Cleo Diaz", table="fact_sales", state="open", ago=5 * 24 * HOUR, pid=SALES, **more):
    at = time.time() - ago
    r = {"project_id": pid, "table_id": tid, "catalog": "sales" if pid == SALES else "finance", "schema_name": "gold", "table_name": table, "state": state, "opened_at": at, "updated_at": at,
         "owner_sub": sub, "owner_name": name, "owner_at": at, **more}
    iid = db.x(f"insert into quality_incidents ({','.join(r)}) values ({','.join('?' * len(r))})", *r.values())
    for c in checks:
        db.x("insert into quality_incident_checks (incident_id, check_id, table_id, role, first_at, last_at, first_pct, last_pct, worst_pct, failing, ok_runs, runs_failing, text) "
             "values (?,?,?,'cause',?,?,90,90,90,?,0,1,'1 of 10 rows fail')", iid, c, tid, at, at, int(state != "closed"))
    return iid


@pytest.fixture
def failing(web):  # noqa: F811
    tid, ids = table_checks(GOLD, ("range", ["margin_pct"], {"min": "0"}, 0, "fail", {"pct": 90.0, "in_scope": 10, "passed": 9, "text": "1 of 10 rows fail"}))
    web.tid, web.ids = tid, ids
    web.iid = incident(tid, ids)
    web.url = f"/w/{SALES}/quality/incidents/{web.iid}"
    return web


def test_an_incidents_next_steps_come_first(failing):
    page = failing.get(failing.url).text
    top, _, below = page.partition("<th>Check</th>")
    assert "With Cleo Diaz for 5 d" in said(top).replace("\xa0", " ") and "nobody was told yet" in top and "closes by itself after two passing runs" in top
    assert "Explain why it fails" in top and "Make it mine" in top and 'id="inc-accept" hidden' in top and "Act on it" not in page and 'name="until"' not in below
    failing.post(failing.url, {"action": "take"}, follow_redirects=False)
    page = said(failing.get(failing.url).text)
    assert "With Bob Lind" in page and "5 days" not in page.split("With Bob Lind")[1][:20] and "Make it mine" not in page
    db.x("update quality_incidents set state='accepted', accepted_until='2099-01-01', note='known', by='Bob Lind'")
    page = failing.get(failing.url).text
    assert "Open it again" in page and "Accept it until" not in page


def test_the_count_of_an_incident_leads_to_the_failing_rows(failing):
    ask = f'/table/quality/check?schema=gold&table=fact_sales&check={failing.ids[0]}"'
    assert ask in failing.get(failing.url).text
    db.x("update quality_incidents set state='closed'")
    assert ask not in failing.get(failing.url).text


def test_only_who_may_act_gets_the_buttons(failing):
    db.x("update quality_incidents set owner_sub='ann', owner_name='Ann Bell'")
    page = failing.as_("cleo").get(failing.url).text                               # (a viewer who has no part in it)
    assert "Make it mine" not in page and "Accept it until" not in page and "Explain why it fails" not in page and "With Ann Bell" in page
    failing.post(failing.url, {"action": "take"}, follow_redirects=False)
    assert db.q("select owner_sub from quality_incidents")[0]["owner_sub"] == "ann"
    assert failing.as_("dan").post(failing.url + "/explain").status_code >= 300 or "Why it fails" not in failing.post(failing.url + "/explain").text


def test_the_explanation_is_the_one_of_the_quality_tab(failing, monkeypatch):
    from app import qualityexplain
    asked = []

    async def explain(user, pid, cid):
        asked.append((user.sub, pid, cid))
        return {"lines": ["It fails since Monday"], "segments": [], "upstream": [], "downstream": []}
    monkeypatch.setattr(qualityexplain, "explain", explain)
    out = failing.post(failing.url + "/explain").text
    assert "It fails since Monday" in out and asked == [("bob", SALES, failing.ids[0])]


def test_owners_of_what_is_affected_as_far_as_the_person_may_see(failing):
    db.x("insert into semantic_models (project_id, name, definition, updated_by) values (?,?,?,?)", SALES, "sales model", json.dumps({"tables": [{"table": GOLD}]}), "ann")
    db.x("insert into semantic_models (project_id, name, definition, updated_by) values (?,?,?,?)", FINANCE, "secret model", json.dumps({"tables": [{"table": GOLD}]}), "dan")
    assert f'hx-get="{failing.url}/affected" hx-trigger="load"' in failing.get(failing.url).text       # (after the page: it asks for the reports)
    out = failing.get(failing.url + "/affected").text
    text = said(out)
    assert text.index("Copy a message") < text.index("What Kind How Owner") and "sales model semantic model reads this table live Ann Bell" in text
    assert "secret model" not in out and "Dan Vos" not in out and "1 more in a workspace you aren't in" in text
    assert "Copy a message for them" in text and "1 person to tell. Email isn't set up here, so paste it in your chat." in text
    message = re.search(r"<textarea[^>]*>(.*?)</textarea>", out, re.S)[1]
    assert GOLD in message and "sales model (Ann Bell)" in message and "margin_pct" in message and "secret" not in message
    assert "Copy a message" not in failing.as_("cleo").get(failing.url + "/affected").text or qi.get(failing.iid)["owner_sub"] == "cleo"


def test_with_mail_it_offers_to_tell_them(failing, monkeypatch):
    db.x("insert into semantic_models (project_id, name, definition, updated_by) values (?,?,?,?)", SALES, "sales model", json.dumps({"tables": [{"table": GOLD}]}), "ann")
    monkeypatch.setattr(mailer, "enabled", lambda: True)
    out = failing.get(failing.url + "/affected").text
    assert "Tell their owners" in out and "Copy a message" not in out


def test_the_quality_page_has_one_list_and_folds_what_closed(failing):
    other, ids = table_checks("sales.gold.customers", ("not_null", ["id"], {}, 1, "fail", {"pct": 100.0}))
    page = failing.get(f"/w/{SALES}/quality").text
    assert "closed in the last 30 days" not in page
    incident(other, ids, table="customers", state="closed", ago=9 * HOUR, closed_at=time.time() - HOUR, closed_how="passing again")
    page = failing.get(f"/w/{SALES}/quality").text
    rows = {r.split()[0]: r for r in map(said, re.findall(r"<tr>(.*?)</tr>", page.split("What's wrong")[1].split("</table>")[0], re.S)) if r.strip()}
    assert "Cleo Diaz Open the incident" in rows[GOLD] and "Open the incident" not in rows["sales.gold.customers"]
    fold = page.split('id="incidents"')[1]
    assert "<summary>1 incident closed in the last 30 days</summary>" in fold and page.index("What's wrong") < page.index('id="incidents"')
    db.x("update quality_incidents set state='accepted', accepted_until='2099-01-01' where id=?", failing.iid)
    assert "accepted until 2099-01-01" in failing.get(f"/w/{SALES}/quality").text


def test_an_incident_of_another_workspace_isnt_named(failing):
    db.x("delete from quality_incidents")
    iid = incident(999, [], sub="dan", name="Dan Vos", pid=FINANCE, table="ledger")
    db.x("insert into quality_incident_checks (incident_id, check_id, table_id, role, first_at, last_at, failing) values (?,?,?,'affected',1,1,1)", iid, failing.ids[0], failing.tid)
    page = failing.get(f"/w/{SALES}/quality").text
    assert "a workspace you aren't in" in page and "Dan Vos" not in page and "ledger" not in page


def evidence(web):  # noqa: F811
    page = web.as_("ann").get(GOV).text
    if 'id="gov-evidence"' not in page:
        return None, page
    return [said(x) for x in re.findall(r"<li>(.*?)</li>", page.split('id="gov-evidence"')[1].split("</ul>")[0], re.S)], page


def ask():
    db.x("insert into cert_requests (project_id, ref, by_sub, by_name, note, at, status) values (?,?,'bob','Bob Lind','please',1,'open')", SALES, REF)


def test_what_speaks_against_certifying_comes_first(web):  # noqa: F811
    assert evidence(web)[0] is None                                                # (nobody asked)
    ask()
    got, page = evidence(web)
    assert got == ["missing Nobody owns it. Name an owner", "missing It has no data steward. Name a steward", "missing It has no description. Describe it",
                   "missing 4 of 4 columns have no description. Describe them", "missing No quality checks on it. Suggest checks"]   # (never looked at for private data: no word on it)
    assert 'id="gov-answer-certify"' in page and 'id="gov-evidence"' not in web.as_("bob").get(GOV).text


def test_the_request_box_follows_every_answer(web, monkeypatch):  # noqa: F811
    async def nobody(*a, **k):
        return False
    monkeypatch.setattr(datagov, "tell_requester", nobody)
    base = GOV.split("?")[0].split("#")[0]

    def box(page):                                               # (what the page's own box would be swapped for: None = left alone)
        return page.split('id="gov-asked">')[1].split("</div>\n\n  <div class=\"gov-card\">")[0] if 'id="gov-asked"' in page else None
    page = web.as_("ann").get(GOV).text
    forms = {m[1]: m[0] for m in re.findall(r'(<form[^>]*hx-post="[^"]*/(\w+)"[^>]*>)', page)}
    assert "#gov-asked" in forms["certify"] and "#gov-asked" not in forms["people"]
    ask()
    page = web.as_("ann").get(GOV).text
    assert "Bob Lind" in box(page) and re.search(r'hx-post="[^"]*/answer"[^>]*hx-select-oob="[^"]*#gov-asked"', page)
    refused = web.post(base + "/answer", data={"answer": "decline", "reason": ""}).text
    assert box(refused) is None and "gov-said error" in refused        # (the typed answer stays on the page)
    done = web.post(base + "/answer", data={"answer": "decline", "reason": "no owner yet"}).text
    assert box(done) is not None and "Bob Lind" not in box(done)


def test_what_is_in_order_is_said_from_the_tables_own_state(web):  # noqa: F811
    ask()
    datagov.save_info(SALES, REF, "x", description="Sales per line", owner_member=True, owner={"sub": "bob", "name": "Bob Lind"}, steward={"sub": "cleo", "name": "Cleo Diaz"})
    for c in ("sale_id", "day", "amount", "margin_pct"):
        db.x("insert into column_info (project_id, ref, col, description) values (?,?,?,'d')", SALES, REF, c)
    table_checks(GOLD, ("not_null", ["day"], {}, 1, "fail", {"pct": 100.0}))
    db.x("insert into private_scans values ('sales','gold','fact_sales',1,1,'')")
    assert evidence(web)[0] == ["✓ It has an owner and a steward", "✓ Its quality checks pass", "✓ Described with its columns", "✓ No unmasked private data found"]
    db.x("insert into private_columns values ('sales','gold','fact_sales','amount','email',1,'',1)")
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types) values (?,?,?,?,?,'{}')", SALES, "sales", "gold", "fact_sales",
         json.dumps({"rows": [{"people": ["*"], "filter": "1=1"}], "columns": []}))
    assert evidence(web)[0][0] == "not masked Private data without a mask: amount. Mask it"      # (a rule on rows masks nothing)
    db.x("update table_security set definition=?", json.dumps({"rows": [], "columns": [{"column": "amount", "mask": "null", "except": []}]}))
    db.x("update quality_results set ok=0, pct=10")
    del web.roles["bob"]
    got = evidence(web)[0]
    assert got[0].startswith("missing The owner left the workspace. Name a new owner") and got[1].startswith("failing Its quality checks fail.") and "✓ No unmasked private data found" in got
    assert tablesecurity.get(SALES, "sales", "gold", "fact_sales")

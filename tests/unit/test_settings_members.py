"""Workspace settings, Members: a line per person, admins first, forms behind their buttons, the platform's own accounts folded."""
import re

from app import groups, services as svc

from tablepages import PEOPLE, SALES, web  # noqa: F401


def page(web, monkeypatch, who="ann"):  # noqa: F811
    async def members(*a):
        return [{"id": f"oidc~{s}", "name": n, "email": f"{s}@example.org", "role": web.roles[s], "service": ""} for s, n in reversed(PEOPLE) if s in web.roles] + \
            [{"id": "x", "name": "Workspace identity", "email": "", "role": "admin", "service": "identity"}]

    async def lk(user, method, path, *a, **k):
        return {"allowed-actions": ["read_grants"] if who == "ann" else []} if path == "/project/actions" else {"projects": [], "warehouses": []}
    monkeypatch.setattr(svc, "members", members)
    monkeypatch.setattr(svc, "lk", lk)
    monkeypatch.setattr(groups, "listing", lambda *a, **k: [{"id": 1, "name": "Sales team", "members": [1, 2]}])
    return web.as_(who).get(f"/w/{SALES}/settings").text


def test_people_by_role_with_the_forms_behind_buttons(web, monkeypatch):  # noqa: F811
    t = page(web, monkeypatch)
    names = re.findall(r'<td class="name">([^<]+)', t)
    assert names == ["Ann Bell", "Bob Lind", "Cleo Diaz"] and '<small class="muted">(3)</small>' in t
    assert re.search(r'id="add-member"[^>]*hidden', t) and re.search(r'id="add-group"[^>]*hidden', t)
    assert t.count('action="/w/%s/members/role"' % SALES) == 3 and t.count('action="/w/%s/members/remove"' % SALES) == 3
    assert "Workspace identity" in t.split('id="service-accounts"')[1] and "Workspace identity" not in t.split('id="service-accounts"')[0]


def test_who_may_not_manage_only_reads(web, monkeypatch):  # noqa: F811
    t = page(web, monkeypatch, "bob")
    assert "Cleo Diaz" in t and "members/role" not in t and "members/remove" not in t and "data-opens" not in t

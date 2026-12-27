"""Who waits for this person's answer (Governance, Your to-do): certifications asked for, requests for data products,
products in review, and proposed changes to groups. Only what the person can really decide; each is decided on its own page."""
import asyncio

from . import db


def _item(kind: str, title: str, where: str, who: str, note: str, at, url: str) -> dict:
    return {"kind": kind, "title": title, "where": where, "who": who or "", "note": (note or "").strip(), "at": at or 0, "url": url}


async def _certifications(user, names: dict[str, str]) -> list[dict]:
    from . import datagov
    mine, out = datagov.roles_of(user.sub), []
    for r in db.q("select * from cert_requests where status='open'"):
        pid = r["project_id"]
        if pid not in names:                                   # (in the recycle bin)
            continue
        d = datagov.table_domain(pid, r["ref"])
        if not (d and mine.get(d["id"])) and (await datagov._roles(pid)).get(user.sub) != "admin":
            continue
        parts = r["ref"].removeprefix("table:").split(".", 2)
        if len(parts) != 3:
            continue
        out.append(_item("certification", f"Certify {parts[1]}.{parts[2]}", names[pid], r["by_name"], r["note"], r["at"],
                         f"/governance/t/{pid}/{'/'.join(parts)}#gov-endorse"))
    return out


async def _products(user, names: dict[str, str]) -> list[dict]:
    from . import products, productsubs
    rows = productsubs.to_decide(user)
    ps = {r["product"]["id"]: r["product"] for r in rows}
    sure = dict(zip(ps, await asyncio.gather(*(productsubs.decides(user, p) for p in ps.values()), return_exceptions=True)))
    out = [_item("access", f"Access to {r['product']['name']} for {names.get(r['to_pid'], 'a workspace')}", names.get(r["product"]["project_id"], ""),
                 r["accepted_by"], r["note"], r["accepted_at"], f"/products/{r['product']['id']}#subscribers")
           for r in rows if sure[r["product"]["id"]] is True]
    return out + [_item("review", f"Review {p['name']}", names.get(p["project_id"], ""), p["sent_by"], "", p["sent_at"], f"/products/{p['id']}#draft")
                  for p in products.to_review(user)]


def _groups(user) -> list[dict]:
    from . import datagov, groups, tenant
    if not tenant.on("studio_groups"):                         # (the identity provider fills them: nothing to answer here)
        return []
    out, doms = [], {d["id"]: d["name"] for d in datagov.domains()}
    for r in groups.requests():
        g = groups.find(r["group_id"])
        if not g or g.get("domain_id") not in doms or not groups.may_answer(user, g) or r["by_sub"] == user.sub:
            continue
        if r["action"] == "add" and r["sub"] and r["sub"] == user.sub:     # (nobody approves their own addition)
            continue
        who = r["name"] or r["email"]
        out.append(_item("group", f"Add {who} to {g['name']}" if r["action"] == "add" else f"Take {who} out of {g['name']}", doms[g["domain_id"]],
                         r["by_name"], r["note"], r["at"], f"/governance/domains/{g['domain_id']}#g-{g['id']}"))
    return out


async def for_person(user, names: dict[str, str]) -> list[dict]:
    """[{kind, title, where, who, note, at, url}], the longest waiting first. names: {pid: workspace name} of every workspace."""
    return sorted([*await _certifications(user, names), *await _products(user, names), *_groups(user)], key=lambda x: x["at"])

"""Governance (datagov.py, docs/governance.md)."""
import asyncio
import datetime
import time
from urllib.parse import quote
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from .. import datagov, audit, governance, privatedata, marks, config, db, quality, lakefiles, services as svc, tablesecurity
from ..directory import manage as dir_manage
from .. import auth
from ..auth import User, current_user
from ..services import ApiError, Forbidden
from .common import _admin, _part, flash_redirect, page

router = APIRouter()


# ── governance (datagov.py, docs/governance.md) ─────────────────────
_all_workspaces = datagov.workspace_names


async def _dir_search(dirq: str, may_bring: bool) -> dict:
    """The domain page's "Bring in a directory group": with a directory connected, its owners search it (dirq) and bring one in."""
    from .. import directory
    from ..directory import manage
    out = {"dir_on": directory.CONNECTED, "dir_name": directory.NAME, "dirq": dirq.strip(), "dfound": None, "dlinked": set(), "derror": ""}
    if not (directory.CONNECTED and may_bring):
        return out
    out["dlinked"] = {r["dir_group"] for r in db.q("select dir_group from dir_links")}
    if out["dirq"]:
        try:
            out["dfound"] = await manage.search_groups(out["dirq"])
        except ApiError as e:
            out["dfound"], out["derror"] = [], str(e)
    return out


def _linked(dgroups: list) -> dict:
    """{group id: {"name": its directory group, "where": the directory}} for the groups that follow a directory group:
    their members change there, so the page offers no proposals for them."""
    from ..directory import LABEL, manage
    out = {}
    for g in dgroups:
        e = manage.linked(g["id"])
        if e:
            out[g["id"]] = {"name": e["name"], "where": LABEL}
    return out


async def _member_of(user) -> set[str]:
    """The workspaces whose pages this person can open: those they have a role in, not those a table shared with them or a
    shortcut's source puts in Lakekeeper's list (platform admins see every workspace, but only open their own)."""
    if user.kind != "admin":
        return {w["project-id"] for w in await svc.my_workspaces(user)}
    pids = [w["project-id"] for w in await svc.workspaces(user)]
    return {p for p, m in zip(pids, await asyncio.gather(*(svc.is_member(user, p) for p in pids))) if m}


def _gov_names(catalog: str, schema: str, table: str):
    try:
        governance.fqn(catalog, schema, table)
    except ApiError:
        raise ApiError("No such table.") from None


async def _gov_table(request, user, pid, catalog, schema, table, message="", error="", note="", saved="", split=False, edit=""):
    _gov_names(catalog, schema, table)
    if lakefiles.project_of(catalog) != pid or pid not in await _all_workspaces(pid):
        raise ApiError("No such table in this workspace.")
    ref = datagov.table_ref(catalog, schema, table)
    p = await datagov.powers(user, pid, ref)
    info = datagov.info(pid, ref)
    if not datagov.may_see(p, info, user.sub):
        raise Forbidden("Workspace not found, or you don't have access to it.")
    from .. import contracts
    columns = []
    if p["member"]:
        try:
            columns = [(c["name"], c["type"]) for c in await svc.describe(user, catalog, schema, table)]
            known = datagov.known_columns(catalog, schema, table)
            if columns and not known and await datagov.is_table(user, catalog, schema, table):
                datagov.remember_columns(catalog, schema, table, columns)          # (a new table joins the inventory now)
            elif columns and known and any(contracts.diff(known, columns)):
                datagov.remember_columns(catalog, schema, table, columns)          # (changed since: its schema history)
        except ApiError:
            columns = []
    columns = columns or [tuple(c) for c in datagov.known_columns(catalog, schema, table)]
    d = p["domain"]
    roles = await datagov._roles(pid)
    by_sub = {x["sub"]: x for x in await datagov.directory()}
    dpeople = {x["sub"] for x in (d["owners"] + d["stewards"] if d else [])}
    name = f"{catalog}.{schema}.{table}"
    secured = {f"{x['catalog']}.{x['schema_name']}.{x['table_name']}" for x in tablesecurity.list_for(pid)}
    facts = {"quality": next((x["state"] for x in quality.list_for(pid, catalog) if x["name"] == name), ""),
             "private": [privatedata.KINDS[k] for k in privatedata.tables_with(pid).get(name, [])] if name not in secured else [],
             "owner_left": bool(info["owner_sub"] and info["owner_member"] and roles and info["owner_sub"] not in roles and info["owner_sub"] not in dpeople),
             "certifiers": [x["name"] for x in ((d["stewards"] or d["owners"]) if d else [])],
             "admins": sorted(by_sub[x]["name"] for x, r in roles.items() if r == "admin" and x in by_sub),
             "renew": datagov._cert(marks.get(pid, ref), datetime.date.today()) in ("soon", "expired"),
             "year_on": (datetime.date.today() + datetime.timedelta(days=365)).isoformat(),
             "domains": datagov.domains() if (p["admin"] or p["platform_admin"]) else []}
    from .. import aiconfig, aidocs, contracts
    drafts = aidocs.open_drafts(pid, ref)
    contract, changes = contracts.state(catalog, schema, table), contracts.history(catalog, schema, table, 10)
    may_draft = datagov.may_describe(p, info, user.sub) and aiconfig.model_for("docs") is not None and aiconfig.allowed(user)
    from .. import copyflags, readiness, shownames
    cinfo, req = datagov.columns_info(pid, ref), datagov.open_request(pid, ref)
    evidence = readiness.evidence(pid, (catalog, schema, table), info, [c[0] for c in columns], {c for c, x in cinfo.items() if x["description"]},
                                  facts["quality"], contract, facts["owner_left"]) if req and datagov.may_assign(p) else []
    may, mark = datagov.may_describe(p, info, user.sub), marks.get(pid, ref)
    set_by = (contract["contract"] or {}).get("by") or ""
    shown = await shownames.of([x for x in (info["by"], mark.get("who"), set_by) if x], {})
    editing = may and bool(columns) and (edit == "columns" or (saved == "columns" and bool(error)))      # (what couldn't be saved stays open)
    return _part(request, "_gov_table.html", user=user, edit=editing,
                 edit_cols=sorted(columns, key=lambda c: bool(cinfo.get(c[0], {}).get("description"))) if editing else [], pid=pid, catalog=catalog, schema=schema, table=table, ref=ref, info=info, saved=saved,
                 copies=copyflags.of_table(catalog, schema, table), may_dismiss=copyflags.may_dismiss(p, info, user.sub),
                 drafts=drafts, may_draft=may_draft, may_decide=aidocs.may_decide(p, info, user.sub),
                 contract=contract, contract_by=shown.get(set_by, set_by), changes=changes, may_contract=contracts.may_set(p, info, user.sub), readers=contracts.readers(catalog, schema, table),
                 cols=columns, cinfo=cinfo, evidence=evidence, mark={**mark, "who": shown.get(mark.get("who"), mark.get("who"))}, by=shown.get(info["by"], info["by"]), p=p,
                 uncertified=not marks.endorsed(mark) and ref in marks.relied_on(pid),
                 may_describe=may, may_assign=datagov.may_assign(p), may_endorse=datagov.may_endorse(p), facts=facts,
                 req=req, last_req=datagov.last_request(pid, ref), me=user.sub,
                 terms=datagov.linkable_terms(pid, ref), col_formats=datagov.FORMATS, number_types=datagov.NUMBER_TYPES,
                 private={c["column_name"]: c["label"] for c in privatedata.columns_of(catalog, schema, table)}, split=split,
                 message=message, error=error, note=note, today=time.strftime("%Y-%m-%d"))


@router.get("/governance/t/{pid}/{catalog}/{schema}/{table}", response_class=HTMLResponse)
async def gov_table(request: Request, pid: str, catalog: str, schema: str, table: str, edit: str = "", user: User = Depends(current_user)):
    """A table's governance information on its own page (for domain owners and stewards who can't open the table itself).
    edit=columns: its columns as fields."""
    part = await _gov_table(request, user, pid, catalog, schema, table, edit=edit)
    if request.headers.get("HX-Request"):
        return part
    return await page(request, "governance_table.html", user, part=part.body.decode(), pid=pid, catalog=catalog, schema=schema, table=table,
                      workspace=(await _all_workspaces(pid)).get(pid, ""), member=(await datagov.powers(user, pid, datagov.table_ref(catalog, schema, table)))["member"])


@router.get("/governance/next", response_class=HTMLResponse)
async def gov_next(after: str = "", user: User = Depends(current_user)):
    """The way from one table to the next in the person's to-do (production's, as Data Governance lists it): asked for once the page
    is there, as the whole to-do is worked out for it. Nothing when no other table waits."""
    from markupsafe import escape
    at = lambda t: "/".join(quote(t[k]) for k in ("pid", "catalog", "schema", "table"))              # noqa: E731
    todo = [at(t) for t in datagov.in_production(await datagov.todo(user, await _all_workspaces()))]
    here = todo.index(after) + 1 if after in todo else 0
    left = [t for t in todo[here:] + todo[:here] if t != after]
    return HTMLResponse(f'<a role="button" class="secondary" href="/governance/t/{escape(left[0])}">Next in your to-do →</a>' if left else "")


async def _gov_change(request, user, pid, catalog, schema, table, work, part=""):
    """Run a change to a table's governance information and show the part again (with what happened)."""
    _gov_names(catalog, schema, table)
    if lakefiles.project_of(catalog) != pid:
        raise ApiError("No such table in this workspace.")
    ref = datagov.table_ref(catalog, schema, table)
    p = await datagov.powers(user, pid, ref)
    if not datagov.may_see(p, datagov.info(pid, ref), user.sub):
        audit.failed("no access")
        raise Forbidden("Workspace not found, or you don't have access to it.")
    try:
        message, note = await work(p, ref, datagov.info(pid, ref))
    except ApiError as e:
        audit.failed(str(e))
        return await _gov_table(request, user, pid, catalog, schema, table, error=str(e), saved=part)
    return await _gov_table(request, user, pid, catalog, schema, table, message=message, note=note, saved=part)


@router.post("/governance/t/{pid}/{catalog}/{schema}/{table}/about", response_class=HTMLResponse)
async def gov_table_about(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    """Its description or its contact, or both: what the form doesn't hold stays."""
    form = await request.form()
    given = {k: str(form[k]) for k in ("description", "contact") if k in form}

    async def work(p, ref, info):
        if not datagov.may_describe(p, info, user.sub):
            raise Forbidden("Only the workspace's contributors, the table's owner and steward, and the domain's owners and stewards describe it.")
        new = datagov.save_info(pid, ref, user.username, **given)
        note = await datagov.write_comments(user, pid, catalog, schema, table, description=new["description"], may_write_data=p["write"]) \
            if new["description"] != info["description"] else ""
        return "Saved.", note
    return await _gov_change(request, user, pid, catalog, schema, table, work, "reach" if set(given) == {"contact"} else "about")


@router.post("/governance/t/{pid}/{catalog}/{schema}/{table}/people", response_class=HTMLResponse)
async def gov_table_people(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    """Its owner or its steward, or both: who the form doesn't name stays."""
    form = await request.form()
    given = {k: str(form[k]) for k in ("owner", "steward") if k in form}

    async def work(p, ref, info):
        new = await datagov.name_people(user, pid, ref, p, info, **given)
        return "Saved: " + ", ".join(f"{k} {new[f'{k}_name'] or 'nobody'}" for k in given or ("owner", "steward")) + ".", ""
    return await _gov_change(request, user, pid, catalog, schema, table, work, "people")


NAMED = "Named a table's owner and steward"            # (as audit.NAMES calls the route above)


async def _several(user, pid: str, catalog: str, schema: str, tables: list[str]) -> list[tuple[str, str]]:
    """The tables of one schema a change for several is about, as [(table, ref)]; each table's own rights are checked with it."""
    tables = list(dict.fromkeys(t for t in tables if t))
    if not tables or len(tables) > 500:
        raise ApiError("Choose the tables (500 at most).")
    if lakefiles.project_of(catalog) != pid or pid not in await _all_workspaces(pid):
        raise ApiError("No such table in this workspace.")
    for t in tables:
        _gov_names(catalog, schema, t)
    return [(t, datagov.table_ref(catalog, schema, t)) for t in tables]


@router.post("/governance/several/{pid}/{catalog}/{schema}/people")
async def gov_several_people(pid: str, catalog: str, schema: str, table: list[str] = Form([]), owner: str = Form(""), steward: str = Form(""),
                             user: User = Depends(current_user)):
    """One owner and steward for several tables of a schema: for each the same check, change and audit entry as by itself. What's
    left empty stays as it is."""
    done, failed = 0, {}
    try:
        if not owner.strip() and not steward.strip():
            raise ApiError("Name an owner or a steward.")
        rows = await _several(user, pid, catalog, schema, table)
    except ApiError as e:
        return flash_redirect("/governance", str(e), "error")
    for t, ref in rows:
        target, said = f"{catalog} / {schema} / {t}", {"person": ", ".join(x for x in (owner.strip(), steward.strip()) if x)}
        try:
            p, info = await datagov.powers(user, pid, ref), datagov.info(pid, ref)
            if not datagov.may_see(p, info, user.sub):
                raise Forbidden("Workspace not found, or you don't have access to it.")
            await datagov.name_people(user, pid, ref, p, info, keep_empty=True, owner=owner, steward=steward)
            audit.record(user.username, user.sub, "studio", NAMED, pid, target, detail=said)
            done += 1
        except ApiError as e:
            audit.record(user.username, user.sub, "studio", NAMED, pid, target, ok=False, detail={**said, "error": str(e)})
            failed.setdefault(str(e), []).append(t)
    msg = f"Saved for {done} table{'' if done == 1 else 's'} of {schema}." if done else ""
    msg += "".join(f" Not for {len(ts)} ({', '.join(ts[:3])}{', …' if len(ts) > 3 else ''}): {why}" for why, ts in failed.items())
    return flash_redirect("/governance", msg.strip(), "error" if failed else "ok")


@router.post("/governance/several/{pid}/{catalog}/{schema}/draft", response_class=HTMLResponse)
async def gov_several_draft(request: Request, pid: str, catalog: str, schema: str, table: list[str] = Form([]), user: User = Depends(current_user)):
    """AI drafts for several tables, one after the other in the background; on each table its owner or steward accepts them."""
    from .. import aidocs, jobs
    rows = await _several(user, pid, catalog, schema, table)
    for t, ref in rows:
        if not datagov.may_describe(await datagov.powers(user, pid, ref), datagov.info(pid, ref), user.sub):
            raise Forbidden(f"You can't describe {schema}.{t}: the workspace's contributors, its owner and steward, and the domain's owners and stewards do.")

    async def work():
        done, wrong = 0, []
        for n, (t, ref) in enumerate(rows):
            jobs.progress(jid, f"{n} of {len(rows)} tables")
            try:
                if not aidocs.open_drafts(pid, ref):       # (drafts that wait already stay)
                    await aidocs.draft(user, pid, catalog, schema, t)
                    done += 1
            except ApiError as e:
                wrong.append(f"{t}: {e}")
        if wrong and not done:
            raise ApiError(" ".join(wrong)[:1500])
        return f"Drafts for {done} table{'' if done == 1 else 's'} wait: open each table to accept them." + (f" Not drafted: {' '.join(wrong)}"[:1500] if wrong else "")
    jid = jobs.start(pid, "drafts", f"Draft descriptions of {schema}", "", user.username, work)
    return _part(request, "_job.html", j=jobs.get(jid), elapsed=0)


@router.post("/governance/t/{pid}/{catalog}/{schema}/{table}/certify", response_class=HTMLResponse)
async def gov_table_certify(request: Request, pid: str, catalog: str, schema: str, table: str, state: str = Form(""),
                            reason: str | None = Form(None), until: str | None = Form(None), renew: str = Form(""), user: User = Depends(current_user)):
    async def work(p, ref, info):
        old = marks.get(pid, ref)
        if not datagov.may_endorse(p):
            raise Forbidden("Only the workspace's contributors promote; workspace admins and the domain's owners and stewards certify.")
        if renew:                                          # "Certify again for a year"
            m = marks.save(pid, ref, "certified", old["tags"], user.username, datagov.may_assign(p), reason=old["reason"],
                           until=(datetime.date.today() + datetime.timedelta(days=365)).isoformat())
            await datagov.after_certified(pid, ref, user)
            return f"Certified again, until {m['until']}.", ""
        marks.save(pid, ref, state, old["tags"], user.username, datagov.may_assign(p), reason=reason, until=until)
        await datagov.after_certified(pid, ref, user)
        return {"certified": "Certified.", "promoted": "Promoted."}.get(state, "Endorsement taken off." if old["state"] else "Saved."), ""
    return await _gov_change(request, user, pid, catalog, schema, table, work, "endorse")


@router.post("/governance/t/{pid}/{catalog}/{schema}/{table}/domain", response_class=HTMLResponse)
async def gov_table_domain(request: Request, pid: str, catalog: str, schema: str, table: str, domain_id: str = Form(""), user: User = Depends(current_user)):
    """Put one table in another domain than its workspace's (or back): the workspace's admins decide, as for the workspace itself."""
    async def work(p, ref, info):
        if not (p["admin"] or p["platform_admin"]):
            raise ApiError("The workspace's admins choose a table's domain.")
        cur = p["domain"]                                  # (as for a workspace: the domain it's in lets it go, by its owners)
        if cur and str(cur["id"]) != str(domain_id or (p["ws_domain"] or {}).get("id", "")) and not p["platform_admin"] \
                and "owner" not in datagov.roles_of(user.sub).get(cur["id"], set()):
            raise ApiError(f"The table is in {cur['name']}: its owners let it go (or a platform admin).")
        d = datagov.set_table_domain(pid, ref, domain_id or None, user.username)
        ws = p["ws_domain"]
        if d and ws and d["id"] == ws["id"] or (not d and not ws):
            return "It follows the workspace's domain.", ""
        return (f"This table is in {d['name']} now; its people look after it." if d else "It follows the workspace's domain."), ""
    return await _gov_change(request, user, pid, catalog, schema, table, work, "domain")


@router.post("/governance/t/{pid}/{catalog}/{schema}/{table}/copies", response_class=HTMLResponse)
async def gov_table_copies(request: Request, pid: str, catalog: str, schema: str, table: str, source: str = Form(...), reason: str = Form(""),
                           user: User = Depends(current_user)):
    """Dismiss a copy flag (copyflags.py): the copy of another domain's data is fine, and why."""
    async def work(p, ref, info):
        from .. import copyflags
        if not copyflags.may_dismiss(p, info, user.sub):
            raise ApiError("The workspace's admins, the table's owner and steward, and the domain's owners and stewards dismiss a copy flag.")
        copyflags.dismiss(user, catalog, schema, table, source, reason)
        audit.record(user.username, user.sub, "studio", "Dismissed a copy flag", pid=pid, target=f"{catalog}.{schema}.{table}",
                     detail={"source": source, "reason": reason[:300]})
        return "Dismissed, with your reason.", ""
    return await _gov_change(request, user, pid, catalog, schema, table, work, "copies")


def _asked_todo_msg(domain: dict | None) -> str:
    people = [x["name"] for x in ((domain["stewards"] or domain["owners"]) if domain else [])]
    if len(people) == 1:
        return f"Asked: {people[0]} sees it in their to-do."
    who = ", ".join(people) or "the workspace admins"
    return f"Asked: {who} see it in their to-do."


@router.post("/governance/t/{pid}/{catalog}/{schema}/{table}/ask", response_class=HTMLResponse)
async def gov_table_ask(request: Request, pid: str, catalog: str, schema: str, table: str, note: str = Form(""), user: User = Depends(current_user)):
    """Ask for a table to be certified (its owner or steward, or a contributor); the domain's stewards and workspace admins answer."""
    async def work(p, ref, info):
        if not datagov.may_describe(p, info, user.sub):
            raise ApiError("The table's owner and steward, and the workspace's contributors, ask for certification.")
        datagov.ask_certification(pid, ref, user, note)
        return _asked_todo_msg(p["domain"]), ""
    return await _gov_change(request, user, pid, catalog, schema, table, work, "endorse")


@router.post("/governance/t/{pid}/{catalog}/{schema}/{table}/answer", response_class=HTMLResponse)
async def gov_table_answer(request: Request, pid: str, catalog: str, schema: str, table: str, answer: str = Form(...),
                           reason: str = Form(""), until: str = Form(""), user: User = Depends(current_user)):
    """Certify what was asked (with why and until when), or decline it (saying why); who asked gets a mail."""
    async def work(p, ref, info):
        if not datagov.may_assign(p):
            raise ApiError("Workspace admins and the domain's owners and stewards answer certification requests.")
        req = datagov.answer_request(pid, ref, user, answer == "certify", reason, until)
        mailed = await datagov.tell_requester(req, f"{catalog}.{schema}.{table}", (await _all_workspaces(pid)).get(pid, ""))
        return (f"Certified, and {req['by_name']} " + ("was told." if mailed else "sees it here.") if answer == "certify"
                else f"Declined; {req['by_name']} " + ("was told why." if mailed else "sees why here.")), ""
    return await _gov_change(request, user, pid, catalog, schema, table, work, "endorse")


@router.post("/governance/t/{pid}/{catalog}/{schema}/{table}/draft", response_class=HTMLResponse)
async def gov_table_draft(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    """AI drafts of what's not described yet (aidocs.py): they wait for the owner."""
    from .. import aidocs

    async def work(p, ref, info):
        got = await aidocs.draft(user, pid, catalog, schema, table)
        return f"{got['drafted']} drafted by {got['model']}: the owner or steward accepts them." if got["drafted"] else "The model had nothing to suggest.", ""
    return await _gov_change(request, user, pid, catalog, schema, table, work, "drafts")


@router.post("/governance/t/{pid}/{catalog}/{schema}/{table}/drafts", response_class=HTMLResponse)
async def gov_table_drafts(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    """The owner decides: each draft accepted (as edited) or rejected; what's not ticked either way stays open."""
    from .. import aidocs
    form = await request.form()

    async def work(p, ref, info):
        accept, reject = {}, []
        for k, v in form.items():
            if k.startswith("do:") and k[3:].isdigit():
                if v == "accept":
                    i = int(k[3:])
                    t = str(form.get(f"t:{i}") or "")
                    accept[i] = {"description": str(form.get(f"d:{i}") or ""), "term_id": int(t) if t.isdigit() else None}
                elif v == "reject":
                    reject.append(int(k[3:]))
        if not accept and not reject:
            raise ApiError("Pick accept or reject for at least one draft.")
        got = await aidocs.decide(user, pid, catalog, schema, table, accept, reject)
        return f"{got['accepted']} accepted, {got['rejected']} rejected.", got["note"]
    return await _gov_change(request, user, pid, catalog, schema, table, work, "drafts")


@router.post("/governance/t/{pid}/{catalog}/{schema}/{table}/contract", response_class=HTMLResponse)
async def gov_table_contract(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    """The table's contract (contracts.py): the ticked columns with their types as they are now; or none ("remove")."""
    from .. import contracts
    form = await request.form()

    async def work(p, ref, info):
        if not contracts.may_set(p, info, user.sub):
            raise ApiError("The table's owner or steward sets its contract (a workspace admin when nobody owns it).")
        if form.get("remove"):
            contracts.remove(catalog, schema, table)
            return "The contract is off.", ""
        cols = [k[2:] for k in form if k.startswith("c:")]
        c = contracts.save(catalog, schema, table, cols, str(form.get("note") or ""), user.username)
        return f"Contract saved: {len(c['columns'])} column{'s' if len(c['columns']) != 1 else ''}.", ""
    return await _gov_change(request, user, pid, catalog, schema, table, work, "contract")


@router.post("/governance/t/{pid}/{catalog}/{schema}/{table}/withdraw", response_class=HTMLResponse)
async def gov_table_withdraw(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    async def work(p, ref, info):
        datagov.withdraw_request(pid, ref, user)
        return "Request taken back.", ""
    return await _gov_change(request, user, pid, catalog, schema, table, work, "endorse")


@router.post("/governance/t/{pid}/{catalog}/{schema}/{table}/columns", response_class=HTMLResponse)
async def gov_table_columns(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    form = await request.form()

    async def work(p, ref, info):
        if not datagov.may_describe(p, info, user.sub):
            raise Forbidden("Only the workspace's contributors, the table's owner and steward, and the domain's owners and stewards describe it.")
        known = {c[0] for c in datagov.known_columns(catalog, schema, table)}
        before, changed = datagov.columns_info(pid, ref), {}
        labels = {k[2:]: str(v) for k, v in form.items() if k.startswith("l:") and (not known or k[2:] in known)}
        datagov.check_labels(labels, [c[0] for c in datagov.known_columns(catalog, schema, table)], before)
        for k, v in form.items():
            if not k.startswith("d:"):
                continue
            col = k[2:]
            if known and col not in known:
                continue
            text, term = str(v).strip()[:2000], str(form.get(f"t:{col}") or "")
            fmt = str(form[f"f:{col}"]) if f"f:{col}" in form else None        # (number columns only: how it's shown)
            label = " ".join(labels[col].split()) if col in labels else None
            was = before.get(col, {"description": "", "term_id": None, "format": "", "label": ""})
            if (text != was["description"] or (int(term) if term.isdigit() else None) != was["term_id"] or (fmt is not None and fmt != was["format"])
                    or (label is not None and label != was["label"])):
                datagov.save_column(pid, ref, col, text, term, user.username, fmt, label)
                if text != was["description"]:
                    changed[col] = text
        note = await datagov.write_comments(user, pid, catalog, schema, table, columns=changed, may_write_data=p["write"]) if changed else ""
        return (f"Saved {len(changed)} column description{'s' if len(changed) != 1 else ''}." if changed else "Saved."), note
    return await _gov_change(request, user, pid, catalog, schema, table, work, "columns")


@router.get("/governance", response_class=HTMLResponse)
async def governance_page(request: Request, issue: str = "", gq: str = "", gdomain: str = "", all: int = 0, domain: str = "", user: User = Depends(current_user)):
    """Data Governance: tabs for the person's to-do, the domains and the glossary (gq, gdomain: its search).
    The to-do is production's; all=1: dev and test workspaces too; domain: only that domain's tables (0: those of none)."""
    from .. import aiconfig, dlp, waiting as waits
    names = await _all_workspaces()
    ds = datagov.domains()
    mine = datagov.roles_of(user.sub)
    health, known = {}, {}
    for d in ds:
        if not datagov.may_view_domain(user, d):            # (its numbers and workspaces are for its people and platform admins)
            continue
        hs = await datagov.domain_health(d["id"], names, known)      # (each table by its own domain)
        health[d["id"]] = datagov.total(hs.values())
        health[d["id"]]["problems"] = sum(len(h["problems"]) for h in hs.values())
    todo = await datagov.todo(user, names, known)
    from .. import sharing
    shares = await sharing.todo(user, names)                 # (shares ending or ended, for both sides' admins; tables to make a product of)
    production = datagov.in_production(todo)
    datagov.counted(user.sub, datagov.theirs(production, user.sub, ds) + len(shares["shares"]))
    early = len(todo) - len(production)
    todo = todo if all else production
    answers = await waits.for_person(user, names)
    todo_n, todo = datagov.theirs(todo, user.sub, ds) + len(shares["shares"]), datagov.listed(todo, answers)      # (the tab's number: the menu's)
    issue, in_domain = issue if issue in datagov.ISSUES else "", int(domain) if domain.isdigit() else None
    here = [t for t in todo if in_domain is None or (t["domain_id"] or 0) == in_domain]
    waiting = {(r["project_id"], r["ref"]) for r in db.q("select distinct project_id, ref from doc_drafts where status='open'")} if todo else set()
    return await page(request, "governance.html", user, domains=ds, health=health, mine=mine, todo_all=todo, todo_n=todo_n, issue=issue, in_domain=in_domain,
                      by_domain=datagov.todo_domains(todo, ds, mine),
                      answers=answers, share_todo=shares["shares"], product_hints=shares["products"],
                      parts=datagov.todo_parts([t for t in here if not issue or issue in t["kinds"]], user.sub, ds, fold=not issue and in_domain is None), early=early, with_all=bool(all),
                      waiting=waiting, may_ai=aiconfig.model_for("docs") is not None and aiconfig.allowed(user), counts=datagov.issue_counts(here),
                      glossary=_glossary(user, gq, gdomain, ds), om=f"https://governance.{config.DOMAIN}", visible=await _member_of(user),
                      owns_any=bool(db.q("select 1 from asset_info where owner_sub=? or steward_sub=? limit 1", user.sub, user.sub)),
                      dlp_p=dlp.policy("platform"))


@router.get("/admin/governance", response_class=HTMLResponse)
async def admin_governance(request: Request, user: User = Depends(current_user)):
    """Configuration › Governance: what holds for the whole platform (its private data policy); domains are on Governance."""
    from .. import dlp
    _admin(user)
    return await page(request, "admin_governance.html", user, dlp_p=dlp.policy("platform"), exposed=await asyncio.to_thread(dlp.exposed),
                      names=await datagov.workspace_names())


@router.post("/governance/policy")
@router.post("/admin/governance/policy")
async def gov_policy(level: str = Form(...), user: User = Depends(current_user)):
    """The platform's private data policy (dlp.py): platform admins."""
    from .. import dlp
    back = "/admin/governance#policy"
    if user.kind != "admin":
        return flash_redirect(back, "Only platform admins set the platform's policy.", "error")
    auth.require_recent_auth(user, 86400)          # (an admin page's change: the same step-up as the others)
    try:
        dlp.set_level("platform", level, user.username)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    audit.record(user.username, user.sub, "studio", "Set the private data policy", detail={"scope": "platform", "level": level})
    return flash_redirect(back, "Saved.")


@router.post("/governance/domains/{did}/policy")
async def gov_domain_policy(did: int, level: str = Form(...), user: User = Depends(current_user)):
    """A domain's private data policy: its owners and platform admins."""
    from .. import dlp
    back = f"/governance/domains/{did}#policy"
    try:
        if not _domain_powers(user, datagov.domain(did)) & {"owner", "admin"}:
            raise Forbidden("Only the domain's owners and platform admins set its policy.")
        dlp.set_level(f"domain:{did}", level, user.username)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    audit.record(user.username, user.sub, "studio", "Set the private data policy", detail={"scope": f"domain:{did}", "level": level})
    return flash_redirect(back, "Saved.")


@router.post("/governance/domains")
async def gov_domain_new(name: str = Form(...), description: str = Form(""), owner: str = Form(""), user: User = Depends(current_user)):
    if user.kind != "admin":
        return flash_redirect("/governance", "Only platform admins make domains.", "error")
    auth.require_recent_auth(user, 86400)          # (a platform admin's change: the same step-up as the admin pages)
    try:
        p = await datagov.person(owner) if owner.strip() else {"sub": user.sub, "name": user.name or user.username, "username": user.username}
        did = datagov.save_domain(None, name, description, user.username)
        datagov.set_person(did, p, "owner", True, user.username)
    except ApiError as e:
        return flash_redirect("/governance", str(e), "error")
    return flash_redirect(f"/governance/domains/{did}", f"Made the domain {name.strip()}.")


def _domain_powers(user, d) -> set[str]:
    out = set(datagov.roles_of(user.sub).get(d["id"], set()))
    if user.kind == "admin":
        out.add("admin")
    return out


async def _domain_head(user, did: int, names: dict[str, str], mine) -> dict:
    """What a domain's name, numbers and tabs show (_domain_head.html), on its page and on those of its tabs that are pages.
    names: every workspace's; mine: those this person is in."""
    from .. import qualityscores
    d = datagov.domain(did)
    full = datagov.may_view_domain(user, d)
    hs = await datagov.domain_health(did, names, only=None if full else set(mine))     # (others: only their own workspaces)
    problems = datagov.by_severity([{**x, "pid": pid, "workspace": names.get(pid, "")} for pid, h in hs.items() for x in h["problems"]])
    from .. import products as _pr, productsubs as _ps, productwarranty as _pw
    dproducts = []
    for x in _pr.all_products():
        v = _pr.latest(x["id"])
        if v and x["project_id"] in set(datagov.workspaces_of(did)) and (full or x["project_id"] in set(mine)):   # (a product is its workspace's domain's)
            dproducts.append({"id": x["id"], "name": x["name"], "version": v["version"], "public": bool(x.get("public")),
                              "tables": [f"{x['catalog']}.{t['schema']}.{t['table']}" for t in v["tables"]],
                              "subscribers": len(_ps.of_product(x["id"], ("active",))), "warranty": _pw.shown(x)["label"]})
    return {"d": d, "full": full, "hs": hs, "total": datagov.total(hs.values()), "powers": _domain_powers(user, d), "problems": problems,
            "n_problems": len(problems), "dproducts": dproducts, "dq": qualityscores.domain(did) if full else None,
            "terms": [t for t in datagov.terms(did) if t["domain_id"] == d["id"]]}


@router.get("/governance/domains/{did}", response_class=HTMLResponse)
async def gov_domain(request: Request, did: int, issue: str = "", dirq: str = "", user: User = Depends(current_user)):
    from .. import brands, dlp, wsrequests
    names = await _all_workspaces()
    mine = await _member_of(user)
    head = await _domain_head(user, did, names, mine)
    d, full, hs, powers, problems = (head[k] for k in ("d", "full", "hs", "powers", "problems"))
    admin_of = set(mine) if user.kind == "admin" else (                 # (workspaces this person may add: those they administer)
        {x for x, acts in zip(mine, await asyncio.gather(*(svc.allowed(user, x) for x in mine))) if "read_grants" in acts}
        if powers & {"owner"} else set())
    issue = issue if issue in datagov.ISSUES else ""
    from .. import groups, people, tenant
    dgroups = [g for g in groups.listing() if g.get("domain_id") == d["id"]]
    gview = full or bool(set(mine) & set(datagov.workspaces_of(did)))
    gpropose = gview and tenant.on("studio_groups") and await groups.may_propose(user, {"domain_id": d["id"]})
    return await page(request, "governance_domain.html", user, **{**head, "problems": [x for x in problems if not issue or issue in x["kinds"]]}, dgroups=dgroups if gview else [], gview=gview,
                      greqs=groups.requests({g["id"] for g in dgroups}) if gview else [], gused=groups.used_in() if gview else {},
                      gpropose=gpropose, ganswer=groups.may_answer(user, {"domain_id": d["id"]}), gshape=bool(powers & {"owner", "admin"}),
                      gidp=not tenant.on("studio_groups"),
                      glinked=_linked(dgroups) if gview else {},
                      **(await _dir_search(dirq, bool(powers & {"owner", "admin"}))),
                      gpeople=[p for p in await people.people() if p["enabled"]] if gpropose else [], names=names, proposed=wsrequests.proposals(d["id"]) if powers & {"owner", "admin"} else [], counts=datagov.issue_counts(problems), issue=issue, visible=mine, others=sorted(((pid, n) for pid, n in names.items() if (pid in admin_of or user.kind == "admin")
                                                                  and pid not in datagov.workspaces_of(did) and not datagov.domain_of(pid)), key=lambda x: x[1].lower())
                      if powers & {"owner", "admin"} else [],
                      ws_in=set(datagov.workspaces_of(did)), ws_domain_of={x: datagov.domain_of(x) for x in hs},
                      brand=brands.of_domain(did), all_brands=brands.brands() if powers & {"owner", "admin"} else [], data_uri=brands.data_uri,
                      dlp_p=dlp.policy(f"domain:{did}"), dlp_platform=dlp.level_of("platform"), dlp_can=bool(powers & {"owner", "admin"}),
                      role_groups=dir_manage.domain_groups(did), all_groups=groups.listing() if powers & {"owner", "admin"} else [])


@router.get("/best-practices", response_class=HTMLResponse)
async def best_practices_guide(request: Request, user: User = Depends(current_user)):
    """The platform's best practices (docs/best-practices.md), for everyone signed in."""
    from .. import bestpractice
    body, toc = bestpractice.guide_html()
    return await page(request, "best_practices_guide.html", user, body=body, toc=toc)


@router.get("/governance/domains/{did}/best-practices", response_class=HTMLResponse)
async def gov_domain_best_practices(request: Request, did: int, user: User = Depends(current_user)):
    """The domain's best-practice score: each workspace's checks and findings (bestpractice.py)."""
    from .. import bestpractice
    d = datagov.domain(did)
    if not datagov.may_view_domain(user, d):
        raise ApiError("A domain's people and platform admins see its best-practice score.")
    names, mine = await _all_workspaces(), await _member_of(user)
    head, got = await asyncio.gather(_domain_head(user, did, names, mine), bestpractice.domain_score(did, names))
    return await page(request, "best_practices.html", user, **head, tab="best-practices", title=d["name"], back=f"/governance/domains/{did}", score=got["score"], workspaces=got["workspaces"],
                      visible=mine)


@router.get("/governance/domains/{did}/demand", response_class=HTMLResponse)
async def gov_domain_demand(request: Request, did: int, user: User = Depends(current_user)):
    """The demand map of a domain's tables, under the domain's own name and tabs (the one of Data Governance picks its scope)."""
    d = datagov.domain(did)
    if not datagov.may_view_domain(user, d):
        raise ApiError("A domain's people and platform admins see its demand map.")
    head = await _domain_head(user, did, await _all_workspaces(), await _member_of(user))
    m, error = await _demand_of(user, f"domain:{did}")
    return await page(request, "governance_demand.html", user, **head, tab="demand", scopes={}, scope=f"domain:{did}", m=m, error=error)


@router.get("/w/{pid}/best-practices", response_class=HTMLResponse)
async def ws_best_practices(request: Request, pid: str, user: User = Depends(current_user)):
    from .. import bestpractice
    names = await _all_workspaces()
    if pid not in await _member_of(user) or pid not in names:
        raise ApiError("Its members see a workspace's best-practice score.")
    got = await bestpractice.score(pid)
    if request.query_params.get("part"):                # (the summary on the workspace's Settings › Governance tab)
        return _part(request, "_bp_card.html", pid=pid, **got)
    return await page(request, "best_practices.html", user, ws={"project-id": pid, "project-name": names[pid]}, title=names[pid], back=f"/w/{pid}/settings#tab-governance", score=got["score"],
                      workspaces=[{"pid": pid, "workspace": names[pid], **got}], visible={pid})


@router.post("/governance/domains/{did}/groups")
async def gov_domain_group_new(did: int, name: str = Form(...), user: User = Depends(current_user)):
    from .. import groups
    back = f"/governance/domains/{did}#groups"
    try:
        g = await groups.create(user, name, did)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    audit.record(user.username, user.sub, "studio", "Made a group", target=g["name"], detail={"domain": did})
    return flash_redirect(back, f"Group {g['name']} made: propose its people, then name it in a table's row rules or masks.")


@router.post("/governance/domains/{did}/groups/bring-in")
async def gov_domain_group_bring_in(did: int, dir_group: str = Form(...), user: User = Depends(current_user)):
    from ..directory import manage
    back = f"/governance/domains/{did}#groups"
    try:
        g = await manage.bring_in(user, dir_group, "", did)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, f"{g['name']} is in: its members follow {g['dir_name']} within a minute. Name it as owners or "
                                "stewards above, in a workspace's members, or in a table's row rules.")


@router.post("/governance/domains/{did}/groups/{gid}/propose")
async def gov_domain_group_propose(did: int, gid: str, action: str = Form(...), email: str = Form(...), note: str = Form(""),
                                   user: User = Depends(current_user)):
    from .. import groups
    back = f"/governance/domains/{did}#groups"
    try:
        r = await groups.propose(user, gid, action, email, note)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, f"Proposed: {'add' if action == 'add' else 'take out'} {r['person']}. One of the domain's owners or stewards (not you) answers it.")


@router.post("/governance/domains/{did}/groups/requests/{rid}")
async def gov_domain_group_answer(did: int, rid: int, approve: str = Form(""), reason: str = Form(""), user: User = Depends(current_user)):
    from .. import groups
    back = f"/governance/domains/{did}#groups"
    try:
        r = await groups.answer(user, rid, approve == "1", reason)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, f"{'Approved' if r['status'] == 'approved' else 'Declined'}: {r['group']} "
                          + ("is changed: its rules hold for its people from the next query." if r["status"] == "approved" else "stays as it was."))


@router.post("/governance/domains/{did}")
async def gov_domain_save(did: int, name: str = Form(...), description: str = Form(""), user: User = Depends(current_user)):
    back = f"/governance/domains/{did}#edit-domain"
    try:
        d = datagov.domain(did)
        if not _domain_powers(user, d) & {"owner", "admin"}:
            raise Forbidden("Only the domain's owners and platform admins change it.")
        datagov.save_domain(did, name, description, user.username)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, "Saved.")


@router.post("/governance/domains/{did}/brand")
async def gov_domain_brand(did: int, brand_id: str = Form(""), user: User = Depends(current_user)):
    """A domain's brand (brands.py): its owners and platform admins. Its workspaces' apps follow at once, reports in the background."""
    from .. import brands
    back = f"/governance/domains/{did}#brand"
    try:
        d = datagov.domain(did)
        if not _domain_powers(user, d) & {"owner", "admin"}:
            raise Forbidden("Only the domain's owners and platform admins choose its brand.")
        b = brands.set_domain(did, int(brand_id) if brand_id.isdigit() else None, user.username)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    audit.record(user.username, user.sub, "studio", "Set a domain's brand", detail={"domain": d["name"], "brand": b["name"] if b else ""})
    brands.later(datagov.workspaces_of(did))
    return flash_redirect(back, f"{d['name']} now carries {b['name']}: apps at once, reports in a minute." if b else f"{d['name']} has no brand now: the company theme.")


@router.post("/governance/domains/{did}/people")
async def gov_domain_people(did: int, person: str = Form(...), role: str = Form(...), on: str = Form("1"), user: User = Depends(current_user)):
    back = f"/governance/domains/{did}#members"
    try:
        d = datagov.domain(did)
        powers = _domain_powers(user, d)
        if role == "owner" and "admin" not in powers:
            raise Forbidden("Only platform admins name a domain's owners.")
        if role == "owner":
            auth.require_recent_auth(user, 86400)
        if role == "steward" and not powers & {"owner", "admin"}:
            raise Forbidden("Only the domain's owners and platform admins name its stewards.")
        if on == "1":
            p = await datagov.person(person)
        else:                                            # (by id: someone who left can still be taken off)
            p = next((x for x in d["owners"] + d["stewards"] if x["sub"] == person and x["role"] == role), None)
            if p is None:
                raise ApiError(f"Not a {role} of {d['name']}.")
        datagov.set_person(did, p, role, on == "1", user.username)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, f"{datagov.label(p)} is {'now' if on == '1' else 'no longer'} a {role} of {d['name']}.")


@router.post("/governance/domains/{did}/group-roles")
async def gov_domain_group_role(did: int, group: str = Form(...), role: str = Form(...), on: str = Form("1"),
                                user: User = Depends(current_user)):
    """A group as the domain's owners (platform admins) or stewards (its owners): each member gets the role, within a minute
    (directory/engine.py); leaving the group takes it away."""
    back = f"/governance/domains/{did}#members"
    if role == "owner" and user.kind == "admin":      # (only platform admins name owners: dir_manage refuses the others)
        auth.require_recent_auth(user, 86400)
    try:
        r = await dir_manage.set_domain_group(user, did, group, role, on == "1")
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, f"Everybody in {r['group']} ({r['members']}) is a {role} of {r['domain']} within a minute; who leaves "
                          "the group stops being one." if r["on"] else f"{r['group']} no longer makes {role}s of {r['domain']}: "
                          "the roles it gave go within a minute (one named by hand stays).")


@router.post("/governance/domains/{did}/workspaces/{pid}")
async def gov_domain_workspaces(did: int, pid: str, on: str = Form("1"), user: User = Depends(current_user)):
    """A domain's owners (and platform admins) put a workspace in it, or take one of theirs out; also the answer to a workspace
    proposed for it (wsrequests.py: on=1 confirms, 0 declines). (pid in the path: the workspace's audit log has it.)"""
    from .. import wsrequests
    back = f"/governance/domains/{did}#workspaces"
    try:
        d = datagov.domain(did)
        if not _domain_powers(user, d) & {"owner", "admin"}:
            raise Forbidden("Only the domain's owners and platform admins move workspaces into or out of it.")
        names = await _all_workspaces(pid)
        if pid not in names:
            raise ApiError("No such workspace.")
        cur = datagov.domain_of(pid)
        if on == "1":
            if cur and cur["id"] != d["id"]:
                raise ApiError(f"{names[pid]} is in {cur['name']}: its owners move it out first.")
            asked = wsrequests.proposal(pid)
            if user.kind != "admin" and not await wsrequests.proposer_agrees(pid, did):   # (a domain's people get to look after its tables: the workspace's admin agrees, or proposed it)
                await svc.require(user, pid, "read_grants", f"put {names[pid]} in a domain (as its admin)")
            datagov.set_workspace_domain(pid, d["id"], user.username)
            if asked and asked["domain_id"] == d["id"]:
                await wsrequests.told(asked, user, names[pid], True)
        elif (asked := wsrequests.proposal(pid)) and asked["domain_id"] == d["id"]:      # (proposed, not in it: declined)
            db.x("delete from domain_proposals where project_id=? and domain_id=?", pid, d["id"])
            await wsrequests.told(asked, user, names[pid], False)
            return flash_redirect(back, f"Declined: {names[pid]} isn't in {d['name']}. {asked['by_name']} can choose another domain.")
        else:
            if not cur or cur["id"] != d["id"]:
                raise ApiError(f"{names[pid]} isn't in {d['name']}.")
            datagov.set_workspace_domain(pid, None, user.username)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, f"{names[pid]} {'is now in' if on == '1' else 'left'} {d['name']}.")


@router.post("/governance/domains/{did}/delete")
async def gov_domain_delete(did: int, user: User = Depends(current_user)):
    if user.kind != "admin":
        return flash_redirect(f"/governance/domains/{did}", "Only platform admins delete domains.", "error")
    auth.require_recent_auth(user, 86400)
    try:
        name = datagov.delete_domain(did)
    except ApiError as e:
        return flash_redirect(f"/governance/domains/{did}", str(e), "error")
    return flash_redirect("/governance", f"Deleted the domain {name}.")


@router.post("/w/{pid}/domain")
async def ws_domain(pid: str, domain_id: str = Form(""), user: User = Depends(current_user)):
    """A workspace admin puts their workspace in a domain (or takes it out)."""
    back = f"/w/{pid}/settings#domain"
    try:
        await svc.require(user, pid, "read_grants", "choose the workspace's domain")
        cur = datagov.domain_of(pid)
        if cur and str(cur["id"]) != domain_id and "owner" not in datagov.roles_of(user.sub).get(cur["id"], set()) and user.kind != "admin":
            raise ApiError(f"The workspace is in {cur['name']}: its owners move it out.")
        d = datagov.set_workspace_domain(pid, domain_id or None, user.username)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, f"The workspace is now in {d['name']}." if d else "The workspace is in no domain now.")


def _glossary(user, q: str, domain: str, ds: list[dict]) -> dict:
    """What the Glossary tab shows: the terms found (q, domain: "shared" or a domain's id), and who may add which."""
    rows = datagov.terms(None, q)
    if domain:
        rows = [t for t in rows if str(t["domain_id"] or "shared") == domain]
    return {"terms": rows, "domains": ds, "q": q, "dom_filter": domain, "editable": [d for d in ds if datagov.may_edit_term(user, d["id"])],
            "shared_ok": datagov.may_edit_term(user, None), "uses": {t["id"]: len(datagov.term_uses(t["id"])) for t in rows},
            "count": len(datagov.terms())}


@router.get("/governance/glossary")
async def gov_glossary(q: str = "", domain: str = "", user: User = Depends(current_user)):
    """The glossary is Data Governance's Glossary tab now (old links, the term pages' way back, after a change)."""
    import urllib.parse
    qs = urllib.parse.urlencode({k: v for k, v in (("gq", q), ("gdomain", domain)) if v})
    return RedirectResponse(f"/governance{'?' + qs if qs else ''}#glossary", status_code=303)


@router.get("/governance/glossary/{tid}", response_class=HTMLResponse)
async def gov_term(request: Request, tid: int, user: User = Depends(current_user)):
    t = datagov.term(tid)
    names = await _all_workspaces()
    mine = {w["project-id"] for w in await svc.my_workspaces(user)}       # (a role there: not a shared table's reach)
    uses = [u for u in datagov.term_uses(tid) if u["pid"] in mine or datagov.roles_of(user.sub).get((datagov.table_domain(u["pid"], datagov.table_ref(u["catalog"], u["schema"], u["table"])) or {}).get("id"))]
    ds = datagov.domains()
    from .. import qualitytemplates
    may_edit = datagov.may_edit_term(user, t["domain_id"])
    rules = qualitytemplates.for_term(tid, uses)
    on = {r["id"] for r in rules}
    offer = [x for x in qualitytemplates.all_templates() if x["id"] not in on and (not x["domain_id"] or t["domain_id"] in (None, x["domain_id"]))] if may_edit else []
    return await page(request, "governance_term.html", user, t=t, uses=uses, names=names, domains=ds, rules=rules, offer=offer,
                      editable=[d for d in ds if datagov.may_edit_term(user, d["id"])], shared_ok=datagov.may_edit_term(user, None),
                      may_edit=may_edit, hidden=len(datagov.term_uses(tid)) - len(uses))


@router.post("/governance/glossary")
async def gov_term_save(tid: str = Form(""), name: str = Form(...), definition: str = Form(""), synonyms: str = Form(""),
                        domain_id: str = Form(""), status: str = Form("draft"), user: User = Depends(current_user)):
    back = f"/governance/glossary/{tid}" if tid.isdigit() else "/governance/glossary"
    try:
        if tid.isdigit() and not datagov.may_edit_term(user, datagov.term(tid)["domain_id"]):
            raise Forbidden("Only the term's domain owners and stewards change it.")
        if not datagov.may_edit_term(user, domain_id or None):
            raise ApiError("A domain's terms: its owners and stewards. Shared terms: domain owners and platform admins.")
        new = datagov.save_term(tid if tid.isdigit() else None, name, definition, synonyms, domain_id, status, user.username)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(f"/governance/glossary/{new}", "Saved.")


@router.post("/governance/glossary/{tid}/delete")
async def gov_term_delete(tid: int, user: User = Depends(current_user)):
    try:
        if not datagov.may_edit_term(user, datagov.term(tid)["domain_id"]):
            raise Forbidden("Only the term's domain owners and stewards delete it.")
        name = datagov.delete_term(tid)
    except ApiError as e:
        return flash_redirect(f"/governance/glossary/{tid}", str(e), "error")
    return flash_redirect("/governance/glossary", f"Deleted the term {name}; the columns it was on keep their descriptions.")


# ── the demand map (demand.py, docs/demand-map.md) ───────────────────────────────────────────────────────────────
async def _demand_scopes(user) -> dict:
    """The lakehouses, workspaces and domains whose demand map this person may see (demand.may_see): platform admins every
    one; domain owners and stewards their domains'; workspace admins their workspaces'."""
    names = await _all_workspaces()
    ds = [d for d in datagov.domains() if datagov.may_view_domain(user, d)]
    if user.kind == "admin":
        pids = set(names)
    else:
        pids = {p for d in ds for p in datagov.workspaces_of(d["id"])}
        mine = [w["project-id"] for w in await svc.workspaces(user)]
        acts = await asyncio.gather(*(svc.allowed(user, p) for p in mine), return_exceptions=True)
        pids |= {p for p, a in zip(mine, acts) if not isinstance(a, BaseException) and "read_grants" in a}
    pids = {p for p in pids if p in names}
    lakes = db.q(f"select catalog, project_id from lakehouses where project_id in ({','.join('?' * len(pids))}) order by catalog", *pids) if pids else []
    return {"domains": [(str(d["id"]), d["name"]) for d in ds], "workspaces": sorted(((p, names[p]) for p in pids), key=lambda x: x[1].lower()),
            "lakehouses": [(r["catalog"], names.get(r["project_id"], "")) for r in lakes]}


def _draft_link(c: dict) -> str:
    """The product draft page with a candidate's tables (and the columns its consumers use) ticked, a name and a description."""
    import urllib.parse
    if len(c["lakehouses"]) != 1 or len(c["owner_ids"]) != 1:
        return ""
    args = [("ws", c["owner_ids"][0]), ("lakehouse", c["lakehouses"][0]), ("name", c["name"].replace(" …", "").replace("_", " ").capitalize())]
    for t in c["tables"]:
        ref = t.split(".", 1)[1]
        cols = c["columns"].get(t) or []
        args.append(("t", ref + (":" + ",".join(cols) if cols and t not in c["all_columns"] else "")))
    lines = [f"Read by {', '.join(c['consumers'])}."]
    if c["relationships"]:
        lines.append("Joined on: " + "; ".join(f"{r['from'].split('.', 1)[1]} = {r['to'].split('.', 1)[1]}" for r in c["relationships"]) + ".")
    if c["measures"]:
        lines.append("Measures they compute: " + "; ".join(m["expression"] for m in c["measures"]) + ".")
    args.append(("description", " ".join(lines)[:4000]))
    return "/products/new?" + urllib.parse.urlencode(args)


async def _demand_of(user, scope: str) -> tuple[dict | None, str]:
    """(the demand map of a scope, its candidates with a link that drafts the product; or why it can't be shown)"""
    from .. import demand
    try:
        m = await demand.demand_map(user, scope)
    except ApiError as e:
        return None, str(e)
    for c in m["candidates"]:
        c["draft"] = _draft_link(c)
    return m, ""


@router.get("/governance/demand", response_class=HTMLResponse)
async def gov_demand(request: Request, scope: str = "", user: User = Depends(current_user)):
    scopes = await _demand_scopes(user)
    if not scope:
        if len(scopes["lakehouses"]) == 1:
            scope = f"lakehouse:{scopes['lakehouses'][0][0]}"
    m, error = await _demand_of(user, scope) if scope else (None, "")
    return await page(request, "governance_demand.html", user, scopes=scopes, scope=scope, m=m, error=error)


@router.get("/governance/readers")
async def gov_readers(lakehouse: str, product: int = 0, user: User = Depends(current_user)):
    """Who reads a lakehouse's tables (demand.readers), fetched after the page by a product's draft and the hand-over: the map
    behind it can take a few seconds. product: also what leaving out one of its tables or columns makes of its next version."""
    from .. import demand, products
    try:
        out = await demand.readers(user, lakehouse)
        if product:
            p = products.get(product)
            if p["catalog"] != lakehouse:
                raise ApiError("Not that product's lakehouse.")
            out["gone"] = products.if_gone(p)
    except ApiError as e:
        return JSONResponse({"error": str(e)}, status_code=403)
    return JSONResponse(out)


# ── data quality across domains: scores, rule templates (docs/data-quality.md) ──────────────────────────────────
@router.get("/governance/quality", response_class=HTMLResponse)
async def gov_quality(request: Request, user: User = Depends(current_user)):
    from .. import qualityrules as qr, qualityscores, qualitytemplates
    ds = [d for d in datagov.domains() if datagov.may_view_domain(user, d)]
    scores = [{"id": d["id"], "name": d["name"], **qualityscores.domain(d["id"])} for d in ds]
    scores.sort(key=lambda d: (d["score"] is None, d["score"] or 0, d["name"].lower()))          # (the lowest first)
    mine = datagov.roles_of(user.sub)
    makes = [d for d in datagov.domains() if user.kind == "admin" or {"owner", "steward"} & mine.get(d["id"], set())]
    return await page(request, "governance_quality.html", user, scores=scores, templates=qualitytemplates.all_templates(), makes=makes, visible=await _member_of(user),
                      admin=user.kind == "admin", kinds=qr.KINDS, dims=qr.DIMENSIONS, terms=datagov.terms(),
                      domains=datagov.domains(), template_kinds=("not_null", "range", "pattern", "in_list", "unique", "rule", "fresh", "volume"))


@router.post("/governance/quality/templates")
async def gov_quality_template(request: Request, user: User = Depends(current_user)):
    from .. import qualitytemplates
    from .tables import check_from_form
    f = await request.form()
    tid = str(f.get("tid") or "")
    try:
        t = qualitytemplates.save(user, f.get("tname", ""), check_from_form(f), f.get("description", ""), f.get("domain") or None,
                                  tid if tid.isdigit() else None)
    except ApiError as e:
        return flash_redirect("/governance/quality#templates", str(e), "error")
    return flash_redirect(f"/governance/quality#template-{t['id']}", f"Saved {t['name']}.")


@router.post("/governance/quality/templates/{tid}/delete")
async def gov_quality_template_delete(tid: int, user: User = Depends(current_user)):
    from .. import qualitytemplates
    try:
        qualitytemplates.delete(user, tid)
    except ApiError as e:
        return flash_redirect("/governance/quality#templates", str(e), "error")
    return flash_redirect("/governance/quality#templates", "Removed, with the checks it made.")


@router.post("/governance/quality/templates/{tid}/use")
async def gov_quality_template_use(tid: int, how: str = Form(...), term: str = Form(""), domain: str = Form(""), column: str = Form(""),
                                   table: str = Form(""), columns: str = Form(""), back: str = Form(""), user: User = Depends(current_user)):
    from .. import qualitytemplates
    to = _back(back, f"/governance/quality#template-{tid}")
    try:
        got = await qualitytemplates.use(user, tid, how, term=term, domain=domain, column=column, table=table, columns=columns)
    except ApiError as e:
        return flash_redirect(to, str(e), "error")
    a = got["applied"]
    return flash_redirect(to, f"Applied: {a['added']} check{'s' if a['added'] != 1 else ''} added"
                          + (f", {a['skipped']} skipped (see the template)" if a["skipped"] else "") + ".")


@router.post("/governance/quality/uses/{uid}/delete")
async def gov_quality_unuse(uid: int, back: str = Form(""), user: User = Depends(current_user)):
    from .. import qualitytemplates
    to = _back(back, "/governance/quality#templates")
    try:
        qualitytemplates.unuse(user, uid)
    except ApiError as e:
        return flash_redirect(to, str(e), "error")
    return flash_redirect(to, "Taken off; the checks it made there are gone.")


def _back(back: str, default: str) -> str:
    """Where a form asks to go back to: a Data Governance page only (a glossary term's, after its rules changed)."""
    return back if back.startswith("/governance/") and "//" not in back and "\\" not in back else default

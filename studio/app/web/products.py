"""Data Products (products.py, docs/data-products.md)."""
import asyncio
import logging
from fastapi import APIRouter, Depends, Form, HTTPException, Query, Request
from fastapi.responses import HTMLResponse
from .. import datagov, audit, db, nbstore, semantic, services as svc
from ..auth import User, current_user
from ..services import ApiError
from .common import flash_redirect, page
from .governance import _all_workspaces, _member_of

router = APIRouter()
log = logging.getLogger("studio.products")


# ── Data Products (products.py, docs/data-products.md) ──────────────────────────────────────────────────────
async def _writable_workspaces(user) -> dict[str, str]:
    """{pid: name} of the workspaces where this person may write: where they can draft a product."""
    ws = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    acc = await asyncio.gather(*(nbstore.access(user, pid) for pid in ws), return_exceptions=True)
    return {pid: n for (pid, n), a in zip(ws.items(), acc) if not isinstance(a, BaseException) and a[1]}


async def _product(user, ref) -> tuple[dict, dict]:
    from .. import products
    p = products.get(ref)
    pw = await products.powers(user, p)
    if not pw["see"]:
        raise HTTPException(404, "No such data product.")
    return p, pw


@router.get("/products", response_class=HTMLResponse)
async def products_page(request: Request, q: str = "", domain: str = "", user: User = Depends(current_user)):
    """Data Products: the catalog of published products, what waits for this person's review, their own."""
    from .. import products
    names = await _all_workspaces()
    found = sorted(products.search(q, domain or None), key=lambda p: p["owner_sub"] != user.sub)         # (their own first)
    inside = [p for p in (products.search("", None) if q or domain else found) if not p["public"]]      # (what's usual is about all of them, not the few found)
    mine_ws = await _member_of(user)
    roles = datagov.roles_of(user.sub)
    mine = [p for p in products.all_products() if p["owner_sub"] == user.sub or p.get("updated_by") == user.username
            or (p["status"] != "published" and (p["project_id"] in mine_ws or roles.get((products.domain(p) or {}).get("id"))))]
    from .. import productscore, productsubs, productwarranty
    subs = [{**x, "product": products.get(x["product_id"])} for x in productsubs.of_workspaces(mine_ws)]
    todo = productwarranty.to_do(user)
    strays = await _strays(user, todo)
    return await page(request, "products.html", user, strays=strays, found=found, have={x["product_id"] for x in subs if x["status"] == "active"},
                      usual=sum("internal" in p["version"]["tags"] for p in inside) * 2 > len(inside), q=q, dom_filter=domain, domains=datagov.domains(), names=names,
                      to_review=products.to_review(user), to_decide=productsubs.to_decide(user), subs=subs, sub_statuses=productsubs.STATUSES,
                      sub_workspaces=sorted({(x["to_pid"], names.get(x["to_pid"], x["to_pid"])) for x in subs}, key=lambda w: w[1].lower()),
                      warranty_todo=[x for x in todo if x["product"]["id"] not in strays["ids"] or x["kind"] != "owner"], wstatus={p["id"]: productwarranty.shown(p) for p in found},
                      numbers=productscore.in_list(), certs={p["id"]: products.cert(p) for p in found},
                      domain_cards=[(d, productscore.domain_card(d["id"])) for d in datagov.domains() if datagov.may_view_domain(user, d)
                                    and any(x["project_id"] in set(datagov.workspaces_of(d["id"])) for x in products.all_products())], mine=[{**p, "version": products.latest(p["id"]), "domain": products.domain(p)} for p in mine],
                      statuses=products.STATUSES, tags=products.TAGS, can_draft=bool(await _writable_workspaces(user)))


async def _strays(user, todo) -> dict:
    """The products of the to-do this person owns without being in their workspaces: settled together (join them, or hand the
    products over), not one by one. {"products", "ids", "ask": [workspaces to ask], "asked": [asked already], "hand": those they may hand over}"""
    from .. import productsubs, wsrequests
    ps = [x["product"] for x in todo if x["kind"] == "owner" and x["product"]["owner_sub"] == user.sub]
    waits = wsrequests.asked_by(user.sub) if ps else {}
    pids = list(dict.fromkeys(p["project_id"] for p in ps))
    return {"products": ps, "ids": {p["id"] for p in ps}, "ask": [x for x in pids if x not in waits], "asked": [x for x in pids if x in waits],
            "hand": [p for p in ps if await productsubs.decides(user, p)]}


@router.post("/products/join")
async def products_join(user: User = Depends(current_user)):
    """Ask the admins of the workspaces whose products this person owns, without being in them, for a role there."""
    from .. import productwarranty, wsrequests
    s = await _strays(user, productwarranty.to_do(user))
    names, sent, wrong = await _all_workspaces(), [], []
    for pid in s["ask"]:
        held = ", ".join(p["name"] for p in s["products"] if p["project_id"] == pid)
        try:
            if await wsrequests.ask_to_join(user, pid, f"I own its data product{'s' if ', ' in held else ''} {held}, and I'm not in the workspace."):
                sent.append(names.get(pid, pid))
        except ApiError as e:
            wrong.append(f"{names.get(pid, pid)}: {e}")
    if wrong:
        return flash_redirect("/products#products-todo", " ".join([f"Asked the admins of {', '.join(sent)}." if sent else "", *wrong]).strip(), "error")
    return flash_redirect("/products#products-todo", f"Asked the admins of {', '.join(sent)}: you hear what they answer." if sent else "Nothing to ask: you asked already.")


@router.post("/products/hand-over")
async def products_hand_over(person: str = Form(...), product: list[int] = Form([]), user: User = Depends(current_user)):
    """Hand several products to one person: each by the single hand-over (its checks, its audit entry)."""
    back, done, wrong = "/products#products-todo", [], []
    try:
        who = await datagov.person(person)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    for pid in dict.fromkeys(product):
        try:
            p, _ = await _product(user, pid)
            await _hand_to(user, p, who)
            done.append(p["name"])
        except (ApiError, HTTPException) as e:
            wrong.append(getattr(e, "detail", None) or str(e))
    said = f"{datagov.label(who)} owns {', '.join(done)} now." if done else ""
    if wrong or not done:
        return flash_redirect(back, " ".join([said, *(f"Not handed over: {w}" for w in dict.fromkeys(wrong))]).strip() or "Pick the products to hand over.", "error")
    return flash_redirect(back, said)


@router.get("/products/new", response_class=HTMLResponse)
async def product_new(request: Request, ws: str = "", lakehouse: str = "", table: str = "", tick: list[str] = Query([], alias="t"), name: str = "",
                      description: str = "", user: User = Depends(current_user)):
    """table: "<schema>.<table>" ticked to start with (Make this a data product, from a shared table). t: tables ticked to start with
    ("schema.table", or "schema.table:col1,col2" for some of its columns); name and description filled in (the demand map's candidate
    products start here)."""
    from .. import products
    wss = await _writable_workspaces(user)
    ws = ws if ws in wss else (next(iter(wss)) if len(wss) == 1 else "")
    lakes = [r["catalog"] for r in db.q("select catalog from lakehouses where project_id=? order by catalog", ws)] if ws else []
    lakehouse = lakehouse if lakehouse in lakes else (lakes[0] if len(lakes) == 1 else "")
    if lakehouse:
        await _fresh_tables(ws)
    tables = [(s_, t, products.columns_of(c, s_, t)) for c, s_, t in products.pickable(ws) if c == lakehouse] if lakehouse else []
    return await page(request, "product_new.html", user, wss=wss, ws_id=ws, lakes=lakes, lakehouse=lakehouse, tables=tables,
                      domain=datagov.domain_of(ws) if ws else None, tags=products.TAGS, p=None, draft_name=name[:80], draft_description=description[:4000],
                      chosen={**{f"{s_}.{t}": None for s_, t, _ in tables if f"{s_}.{t}" == table.strip().lower()},
                              **{ref: (cols.split(",") if cols else None) for ref, _, cols in (x.partition(":") for x in tick if x)}})


async def _fresh_tables(pid: str):
    """A workspace's tables as the catalog has them now (at most once a minute): a lake view or table made a moment ago
    can go into a product."""
    try:
        await datagov.refresh(pid, force=True)
    except Exception:                                     # noqa: BLE001 — what Studio knows will do
        pass
    from .. import productviews
    await productviews.try_refresh(pid)                   # (its views too: a product may hold them)


def _product_form(form) -> dict:
    tables = []
    refs = list(dict.fromkeys(form.getlist("t") + [k[2:] for k in form.keys() if k.startswith("c:") and form.getlist(k)]))
    for ref in refs:                                      # (a table ticked: all its columns; some of its columns ticked: those)
        cols = [str(c) for c in form.getlist(f"c:{ref}") if str(c).strip()]
        schema, _, table = ref.partition(".")
        tables.append({"schema": schema, "table": table, "columns": cols or None})
    warranty = {k: form.get(f"w_{k}", "") for k in ("fresh_mode", "fresh_at", "fresh_hours", "support", "response", "min_score")}
    warranty["weekdays"] = form.get("w_weekdays") == "on"
    warranty["checks"] = [int(c) for c in form.getlist("w_check") if str(c).isdigit()] + \
        [c for c in form.getlist("w_check_kept") if c and not str(c).isdigit()]          # (checks named in words before: kept)
    return {"description": form.get("description", ""), "terms": form.get("terms", ""), "tags": form.getlist("tag"), "tables": tables,
            "warranty": warranty, **({"model": form.get("model") or "0"} if "model" in form else {})}


@router.post("/products")
async def product_create(request: Request, user: User = Depends(current_user)):
    from .. import products
    form = await request.form()
    ws, lakehouse = form.get("ws", ""), form.get("lakehouse", "")
    back = f"/products/new?ws={ws}&lakehouse={lakehouse}"
    if ws not in await _writable_workspaces(user):
        return flash_redirect(back, "You draft products in workspaces where you may write.", "error")
    await _fresh_tables(ws)
    try:
        p = products.create(user, ws, lakehouse, form.get("name", ""), **_product_form(form))
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    audit.record(user.username, user.sub, "studio", "Drafted a data product", detail={"product": p["name"]}, pid=ws)
    return flash_redirect(f"/products/{p['id']}", f"Drafted {p['name']}. Send it to the domain's review when it's ready.")


@router.get("/products/{ref}", response_class=HTMLResponse)
async def product_page(request: Request, ref: str, user: User = Depends(current_user)):
    from .. import products
    p, pw = await _product(user, ref)
    o = products.out(p, see_draft=pw["see_draft"])
    from .. import productsubs
    if pw["edit"]:
        await _fresh_tables(p["project_id"])
    picks = [(s_, t, products.columns_of(c, s_, t)) for c, s_, t in products.pickable(p["project_id"]) if c == p["catalog"]] if pw["edit"] else []
    v = products.latest(p["id"])
    wss = await _writable_workspaces(user) if v else {}
    targets = [(pid, n, r["catalog"]) for pid, n in sorted(wss.items(), key=lambda x: x[1].lower()) if pid != p["project_id"]
               for r in db.q("select catalog from lakehouses where project_id=? order by catalog", pid)]
    mine = [x for x in productsubs.of_workspaces(set(wss) | await _member_of(user)) if x["product_id"] == p["id"]]
    decide = await productsubs.decides(user, p)
    from .. import productlife, productmigrate, productscore, productwarranty, qualityscores
    if v and (decide or pw["see_draft"]):
        try:
            await productscore.refresh_product(p)
        except Exception:                                 # noqa: BLE001 — the hourly figures will do
            pass
    subs = productsubs.of_product(p["id"]) if decide else []
    names, asked = await _all_workspaces(), {}
    for x in subs:                                        # (each request waiting for an answer: what saying yes means)
        if x["status"] == "requested":
            try:
                asked[x["id"]] = await productsubs.asks_for(user, p, x, names)
            except Exception as e:                        # noqa: BLE001 — the request can be answered without it
                log.warning("what request %s means: %s", x["id"], e)
    return await page(request, "product.html", user, asked=asked, p=p, o=o, pw=pw, tables=picks, targets=targets, my_subs=mine, decide=decide,
                      ws_=productwarranty.shown(p), wchecks=productwarranty.checks_for(p) if pw["edit"] else [],
                      lines=productlife.lines(p["id"]), today=productlife.today().isoformat(),
                      model_copy_name=products.model_copy_name(p, v["major"], v["minor"]) if v else "",
                      score=productscore.card(p) if (decide or pw["see_draft"]) and v else None,
                      models=[m for m in semantic.list_for(p["project_id"]) if not m.get("product_sub_id")] if pw["edit"] else [],
                      quality=qualityscores.product({**p, "tables": v["tables"]}) if v else None,
                      wnames={c: r["name"] for c, r in productwarranty.check_results([c for c in (v or {}).get("warranty", {}).get("checks", []) if isinstance(c, int)]).items() if r},
                      watching=lambda x: productwarranty.watching(x["id"], user.sub), hand_over=productwarranty.may_hand_over(user, p),
                      last_move=lambda x: next((m for m in productmigrate.migrations(x["id"])[:1] if not m["undone_at"] and m["to_mm"] == x["version"]), None),
                      subs=subs, sub_statuses=productsubs.STATUSES, sub_needs=productsubs.needs,
                      blocked=productsubs.blocked(p, v) if v else None, terms_changed=lambda x: productsubs.terms_changed(x, p),
                      majors=sorted({(x["major"], x["minor"]) for x in products.versions(p["id"])}, reverse=True), lakehouse=p["catalog"], tags=products.TAGS, names=names,
                      v=products.latest(p["id"]), versions=products.versions(p["id"]), schema=products.view_schema(p),
                      cert=products.cert(p), may_certify=products.may_certify(user, p), year_on=(productlife.today() + __import__("datetime").timedelta(days=365)).isoformat(),
                      chosen={f"{t['schema']}.{t['table']}": t["columns"] for t in p["tables"]})


@router.post("/products/{ref}")
async def product_save(request: Request, ref: str, user: User = Depends(current_user)):
    from .. import products
    p, pw = await _product(user, ref)
    back = f"/products/{p['id']}#draft"
    if not pw["edit"]:
        return flash_redirect(back, "People who may write in its workspace change the draft.", "error")
    form = await request.form()
    await _fresh_tables(p["project_id"])
    try:
        products.update(user, p, name=form.get("name"), **_product_form(form))
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, "Saved the draft.")


@router.post("/products/{ref}/subscribe")
async def product_subscribe(ref: str, target: str = Form(""), version: str = Form(""), accept: str = Form(""), note: str = Form(""),
                            user: User = Depends(current_user)):
    """Ask for a product into one of your workspaces' lakehouses, accepting its terms for that workspace (public: at once)."""
    from .. import productsubs
    p, pw = await _product(user, ref)
    back = f"/products/{p['id']}#subscribe"
    to_pid, _, lakehouse = target.partition("|")
    if to_pid not in await _writable_workspaces(user):
        return flash_redirect(back, "Subscribe a workspace where you may write.", "error")
    try:
        s = await productsubs.request(user, p, to_pid, lakehouse, version, accept == "on", note)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    audit.record(user.username, user.sub, "studio", "Subscribed to a data product" if s["status"] == "active" else "Asked for a data product",
                 pid=to_pid, detail={"product": p["name"], "version": s["version"], "terms": s["terms_version"]})
    if s["status"] == "waiting":
        return flash_redirect(back, f"Subscribed once the workspace subscribes to what {p['name']} is built on too: "
                              + ", ".join(f"{x['product']} ({productsubs.STATUSES.get(x['status'], x['status'])})" for x in productsubs.needs(s)) + ".")
    return flash_redirect(back, f"Subscribed: query it as {s['views'][0]}." if s["status"] == "active" and s["views"]
                          else f"Asked {p['owner_name']} for {p['name']} {s['version']}; you'll see the answer here.")


@router.post("/products/{ref}/public")
async def product_public(ref: str, on: str = Form(""), user: User = Depends(current_user)):
    from .. import productsubs
    p, pw = await _product(user, ref)
    back = f"/products/{p['id']}#subscribers"
    if not await productsubs.decides(user, p):
        return flash_redirect(back, "Its owner (or the domain's owners) makes it public.", "error")
    try:
        productsubs.set_public(p, on == "1")
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    audit.record(user.username, user.sub, "studio", "Made a data product public" if on == "1" else "Made a data product ask first",
                 pid=p["project_id"], detail={"product": p["name"]})
    return flash_redirect(back, f"{p['name']} is public: anyone who accepts its terms subscribes at once." if on == "1"
                          else f"{p['name']} asks first again: you approve each request.")


@router.post("/products/{ref}/certify")
async def product_certify(ref: str, state: str = Form(""), reason: str = Form(""), until: str = Form(""), user: User = Depends(current_user)):
    from .. import products
    p, _ = await _product(user, ref)
    back = f"/products/{p['id']}#certification"
    try:
        m = products.certify(user, p, state, reason, until)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    audit.record(user.username, user.sub, "studio", {"certified": "Certified a data product", "promoted": "Promoted a data product"}.get(state, "Took back a data product's endorsement"),
                 pid=p["project_id"], detail={"product": p["name"], "until": m["until"], "reason": m["reason"]})
    return flash_redirect(back, {"certified": f"Certified {p['name']}" + (f" until {m['until']}." if m["until"] else "."),
                                 "promoted": f"Promoted {p['name']}."}.get(state, f"{p['name']} is no longer endorsed."))


async def _hand_to(user, p: dict, who: dict):
    """One product to someone else: its owner may (while in its workspace), and the domain's owners."""
    from .. import productsubs, productwarranty
    if not await productsubs.decides(user, p):
        raise ApiError("Its owner, or the domain's owners, hand it to someone else.")
    productwarranty.set_owner(p, who)
    audit.record(user.username, user.sub, "studio", "Handed a data product to someone", pid=p["project_id"], detail={"product": p["name"], "to": datagov.label(who)})


@router.post("/products/{ref}/owner")
async def product_owner(ref: str, person: str = Form(...), user: User = Depends(current_user)):
    """Hand a product to someone else (its owner, or the domain's owners: when the owner left)."""
    from .. import productsubs
    p, pw = await _product(user, ref)
    back = f"/products/{p['id']}#owner"
    if not await productsubs.decides(user, p):
        return flash_redirect(back, "Its owner, or the domain's owners, hand it to someone else.", "error")
    try:
        who = await datagov.person(person)
        await _hand_to(user, p, who)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, f"{datagov.label(who)} owns {p['name']} now.")


@router.post("/products/{ref}/measure")
async def product_measure(ref: str, user: User = Depends(current_user)):
    """Measure the warranty now (it's measured every 10 minutes anyway)."""
    from .. import productwarranty
    p, pw = await _product(user, ref)
    s = await productwarranty.measure(p)
    return flash_redirect(f"/products/{p['id']}#warranty", productwarranty.STATES.get(s["state"], s["state"] or "Measured") + ".")


@router.post("/products/{ref}/versions/{version}/{act}")
async def product_version_act(ref: str, version: str, act: str, retire_on: str = Form(""), notice: str = Form(""), reason: str = Form(""),
                              ends: str = Form(""), user: User = Depends(current_user)):
    """Deprecate a version (a retirement date and a notice), or move its date later (with a reason): its owner, or the domain's owners."""
    from .. import productlife, productsubs
    p, pw = await _product(user, ref)
    back = f"/products/{p['id']}#versions"
    if not await productsubs.decides(user, p):
        return flash_redirect(back, "Its owner, or the domain's owners, deprecate a version.", "error")
    try:
        if act == "deprecate":
            x = await productlife.deprecate(user, p, version, retire_on, notice, ends_product=ends == "on")
            msg = f"{x['mm']} is deprecated; it's retired on {x['retire_on']}" + (", and the product ends with it" if ends == "on" else "") + ". Its subscribers were told."
        elif act == "extend":
            x = await productlife.extend(user, p, version, retire_on, reason)
            msg = f"{x['mm']} is now retired on {x['retire_on']}. Its subscribers were told."
        else:
            raise HTTPException(404)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    audit.record(user.username, user.sub, "studio", "Deprecated a data product version" if act == "deprecate" else "Moved a data product version's retirement",
                 pid=p["project_id"], detail={"product": p["name"], "version": version, "retire_on": retire_on, "reason": (reason or notice)[:300]})
    return flash_redirect(back, msg)


@router.post("/products/{ref}/purge")
async def product_purge(ref: str, reason: str = Form(""), name: str = Form(""), user: User = Depends(current_user)):
    """Platform admins: remove a product altogether (productlife.purge), typing its name to confirm."""
    from .. import productlife
    p, _pw = await _product(user, ref)
    back = f"/products/{p['id']}#purge"
    if user.kind != "admin":
        return flash_redirect(back, "Platform admins remove a data product.", "error")
    from .. import auth
    auth.require_recent_auth(user, 86400)          # (a platform admin's change: the same step-up as the admin pages)
    if name.strip().lower() != p["name"].lower():
        return flash_redirect(back, f"Type its name, {p['name']}, to confirm.", "error")
    try:
        out = await productlife.purge(user, p, reason)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    audit.record(user.username, user.sub, "studio", "Removed a data product", pid=p["project_id"],
                 detail={"product": p["name"], "reason": reason[:300], "subscriptions_ended": out["subscriptions_ended"]})
    return flash_redirect("/products", f"Removed {p['name']}" + (f"; {out['subscriptions_ended']} subscription{'s' if out['subscriptions_ended'] != 1 else ''} ended"
                                                                  if out["subscriptions_ended"] else "") + ".")


@router.post("/products/{ref}/changes")
async def product_changes(request: Request, ref: str, user: User = Depends(current_user)):
    """The draft's "what changed" (how subscribers move to a major): one choice per table or column that's gone."""
    from .. import products
    p, pw = await _product(user, ref)
    back = f"/products/{p['id']}#what-changed"
    if not pw["edit"]:
        return flash_redirect(back, "People who may write in its workspace change the draft.", "error")
    form = await request.form()
    changes: dict = {"tables": {}, "columns": {}}
    for g in products.gaps(p):
        key = f"{g['table']}.{g['column']}" if g["column"] else g["table"]
        typed = {k: str(form.get(f"{f}:{key}") or "").strip() for k, f in (("to", "to"), ("expr", "expr"), ("gone", "note"))}
        how = form.get(f"how:{key}") or ""
        if not typed.get(how):                                       # (no choice ticked, or its field empty: the one field typed in says it)
            filled = [k for k, v in typed.items() if v]
            if len(filled) > 1:
                return flash_redirect(back, f"{key}: pick renamed to, made from or removed; more than one has something typed in.", "error")
            how = filled[0] if filled else ""
        val = typed.get(how)
        if not how or not val:
            continue
        if g["column"]:
            changes["columns"].setdefault(g["table"], {})[g["column"]] = {how: str(val).strip()}
        else:
            changes["tables"][g["table"]] = {how: str(val).strip()}
    try:
        products.update(user, p, changes={k: v for k, v in changes.items() if v})
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, "Saved what changed.")


@router.post("/products/{ref}/changes/check")
async def product_change_check(request: Request, ref: str, user: User = Depends(current_user)):
    """The column builder (madefrom.py, static/column-builder.js): a suggestion, the SQL of what was clicked together and a preview
    of old and new values. Changes nothing: "Save what changed" does."""
    from .. import madefrom
    p, pw = await _product(user, ref)
    if not pw["edit"]:
        raise HTTPException(403, "People who may write in its workspace change the draft.")
    if not request.headers.get("content-type", "").startswith("application/json"):
        raise HTTPException(415, "JSON expected")
    body = await request.json()
    try:
        return await madefrom.build(user, p, body if isinstance(body, dict) else {})
    except ApiError as e:
        return {"error": str(e)}


@router.get("/products/{ref}/subs/{sid}/move", response_class=HTMLResponse)
async def product_move_plan(request: Request, ref: str, sid: int, version: str = "", user: User = Depends(current_user)):
    """What moving a subscription to another version would do to the workspace's items (productmigrate.py): nothing changes."""
    from .. import productmigrate, productsubs
    p, _pw = await _product(user, ref)
    s = productsubs.get(sid)
    if s["product_id"] != p["id"]:
        raise HTTPException(404)
    if s["to_pid"] not in await _writable_workspaces(user):
        return flash_redirect(f"/products/{p['id']}#subscribe", "Someone who may write in the subscribing workspace moves it to another version.", "error")
    try:
        plan = await productmigrate.plan(user, s, p, version)
    except ApiError as e:
        return flash_redirect(f"/products/{p['id']}#subscribe", str(e), "error")
    return await page(request, "product_move.html", user, p=p, s=s, plan=plan, ws_name=(await _all_workspaces()).get(s["to_pid"], s["to_pid"]))


@router.post("/products/{ref}/subs/{sid}/{act}")
async def product_sub_act(ref: str, sid: int, act: str, reason: str = Form(""), version: str = Form(""), plan_id: str = Form(""),
                          leave_broken: str = Form(""), user: User = Depends(current_user)):
    from .. import productsubs
    p, pw = await _product(user, ref)
    back = f"/products/{p['id']}#subscribers"
    s = productsubs.get(sid)
    if s["product_id"] != p["id"]:
        raise HTTPException(404)
    consumer = s["to_pid"] in await _writable_workspaces(user)
    try:
        if act == "approve":
            if not await productsubs.decides(user, p):
                raise ApiError("The product's owner answers requests.")
            if s["status"] not in ("requested", "waiting"):
                raise ApiError("It isn't waiting for an answer.")
            s2 = await productsubs.approve(user, s, p, getattr(user, "name", "") or user.username)
            msg = ("Approved: the workspace can read it now." if s2["status"] == "active" else
                   "Approved: it's active once the workspace's subscriptions to the products it's built on are ("
                   + ", ".join(f"{x['product']}: {productsubs.STATUSES.get(x['status'], x['status'])}" for x in productsubs.needs(s2)) + ").")
        elif act == "decline":
            if not await productsubs.decides(user, p):
                raise ApiError("The product's owner answers requests.")
            productsubs.decline(user, s, reason)
            msg = "Declined, with your reason."
        elif act == "end":
            if not (consumer or productsubs.may_end(user, p)):
                raise ApiError("The subscribing workspace, the product's owner or the domain's owners end a subscription.")
            mine = consumer and not productsubs.may_end(user, p) or (consumer and not reason.strip())
            got = await productsubs.end(user, s, p, reason, by_consumer=mine)
            back = f"/products/{p['id']}#subscribe" if mine else back
            msg = ("Ended: its views are gone." if s["status"] == "active" else "Withdrawn.") + (f" {got['warning']}" if got.get("warning") else "")
        elif act == "move":
            from .. import productlife
            if not consumer:
                raise ApiError("Someone who may write in the subscribing workspace moves it to another version.")
            s2 = await productlife.move(s, p, version, user)
            back, msg = f"/products/{p['id']}#subscribe", f"Moved to {s2['version']}: query {', '.join(s2['views'])}."
        elif act == "migrate":
            from .. import productmigrate
            if not consumer:
                raise ApiError("Someone who may write in the subscribing workspace moves it to another version.")
            out = await productmigrate.apply(user, s, p, version, plan_id=plan_id, leave_broken=leave_broken == "on")
            back = f"/products/{p['id']}#subscribe"
            hand = [x["item"] for x in out["change_by_hand"]]
            done = [x for x in out["rewritten"] if x not in set(hand)]      # (an item that needs you had its views moved too: counted there)
            msg = (f"Moved to {out['subscription']['version']}" + (f" and repointed {len(done)} item{'s' if len(done) != 1 else ''}" if done else "") + "."
                   + (f" Change by hand (it uses what {out['subscription']['version']} removed): " + ", ".join(hand) + "." if hand else ""))
        elif act == "undo":
            from .. import productmigrate
            if not consumer:
                raise ApiError("Someone who may write in the subscribing workspace undoes a move.")
            out = await productmigrate.undo(user, s, p, int(reason) if reason.isdigit() else 0)
            back = f"/products/{p['id']}#subscribe"
            msg = f"Back on {out['subscription']['version']}, with the items as they were." + (
                f" Left as they are (changed since): {', '.join(out['left_as_they_are'])}." if out["left_as_they_are"] else "")
        elif act in ("watch", "unwatch"):
            from .. import productwarranty
            if s["to_pid"] not in await _member_of(user) or s["status"] != "active":
                raise ApiError("People in the subscribing workspace choose to hear about it.")
            productwarranty.watch(s, user, act == "watch")
            back, msg = f"/products/{p['id']}#subscribe", ("You'll get a mail when it breaks its warranty, and when it keeps it again."
                                                           if act == "watch" else "No more mails about its warranty.")
        elif act == "accept":
            if not consumer:
                raise ApiError("Someone who may write in the subscribing workspace accepts the terms for it.")
            productsubs.accept_again(user, s, p)
            back, msg = f"/products/{p['id']}#subscribe", "Accepted the new terms for the workspace."
        else:
            raise HTTPException(404)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    audit.record(user.username, user.sub, "studio", {"approve": "Approved a data product request", "decline": "Declined a data product request",
                                                    "end": "Ended a data product subscription", "accept": "Accepted a data product's new terms",
                                                    "watch": "Asked to hear about a data product's warranty", "move": "Moved a data product subscription", "unwatch": "Stopped hearing about a data product's warranty",
                                                    "migrate": "Moved a data product subscription and its items", "undo": "Undid a data product move"}[act],
                 pid=s["to_pid"], detail={"product": p["name"], "subscription": s["id"], "reason": reason[:300]})
    return flash_redirect(back, msg)


@router.post("/products/{ref}/{act}")
async def product_act(ref: str, act: str, reason: str = Form(""), note: str = Form(""), user: User = Depends(current_user)):
    from .. import products
    p, pw = await _product(user, ref)
    back = f"/products/{p['id']}" + ("" if act == "publish" else "#draft")     # (published: its About tab)
    try:
        if act == "send":
            if not pw["edit"]:
                raise ApiError("People who may write in its workspace send it to review.")
            products.send(user, p)
            msg = f"Sent {p['name']} to the {products.domain(p)['name']} domain's owners and stewards."
        elif act == "publish":
            if not (pw["review"] or pw["self_publish"]):
                raise ApiError("A domain owner or steward publishes it, once it's sent to review (not whoever sent it).")
            got = await products.publish(user, p, note)
            from .. import readiness
            msg = f"Published {p['name']} {got['published']}." + (f" {readiness.said(got['not_ready'])}" if got.get("not_ready") else "")
        elif act == "decline":
            if not pw["review"]:
                raise ApiError("The domain's owners and stewards answer a review.")
            products.decline(user, p, reason)
            msg = "Sent it back with your reason."
        elif act == "delete":
            if not pw["delete"]:
                raise ApiError("Only a draft that was never published is deleted, by someone who may write in its workspace.")
            products.delete(p)
            audit.record(user.username, user.sub, "studio", "Deleted a data product draft", detail={"product": p["name"]}, pid=p["project_id"])
            return flash_redirect("/products", f"Deleted the draft {p['name']}.")
        else:
            raise HTTPException(404)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    audit.record(user.username, user.sub, "studio", {"send": "Sent a data product to review", "publish": "Published a data product",
                                                    "decline": "Sent a data product back"}[act], detail={"product": p["name"]}, pid=p["project_id"])
    return flash_redirect(back, msg)

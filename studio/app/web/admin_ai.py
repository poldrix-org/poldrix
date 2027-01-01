"""Platform admin: AI & Runtime (aiconfig.py), Apps & packages, brands, app packages and the tenant settings."""
import asyncio
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import JSONResponse, HTMLResponse, RedirectResponse
from html import escape
from urllib.parse import quote
from .. import apps, datagov, audit, helplinks, people, reports as rpt
from ..auth import User, current_user
from ..services import ApiError
from .common import _admin, _part, _writer, flash_redirect, page, tpl

router = APIRouter()


# ── platform admin: AI (aiconfig.py: connections, the default, who may use AI) ──
def _ai_form(form) -> dict:
    return {"name": form.get("name", ""), "provider": form.get("provider", ""), "base_url": form.get("base_url", ""),
            "model": form.get("model", ""), "api_key": form.get("api_key", ""), "clear_key": bool(form.get("clear_key")),
            "enabled": bool(form.get("enabled")),
            "options": {k: form.get(k, "") for k in ("num_ctx", "max_tokens", "effort")}}


@router.get("/admin/ai", response_class=HTMLResponse)
async def admin_ai(request: Request, edit: int = 0, new: str = "", user: User = Depends(current_user)):
    from .. import aiconfig
    _admin(user)
    try:
        everyone = await people.people()
    except Exception:                       # Keycloak unreachable: the page still works without the list
        everyone = []
    from .. import aievals, aiproviders
    on_server = {}                                         # (an Ollama connection: every model on its server is a choice)
    for m in aiconfig.models():
        if m["provider"] == "ollama" and m["enabled"]:
            try:
                on_server[m["id"]] = await asyncio.wait_for(aiproviders.list_models(aiconfig.model(m["id"], True)), 5)
            except Exception:                              # noqa: BLE001 — server away: its own model still is
                on_server[m["id"]] = []
    return await page(request, "admin_ai.html", user, models=aiconfig.models(), last=aiconfig.last_answers(), providers=aiconfig.PROVIDERS,
                      default_id=aiconfig.setting("default_model"), access_default=aiconfig.access_default(),
                      overrides=aiconfig.overrides(), people=everyone, edit=aiconfig.model(edit) if edit else None,
                      new=new if new in aiconfig.PROVIDERS else "", features=aiconfig.FEATURES,
                      choices={k: aiconfig.choice(k) for k in aiconfig.FEATURES}, on_server=on_server,
                      recommended={k: r for k in aiconfig.FEATURES if (r := aiconfig.recommendation(k))}, evals=aievals.board(), evals_auto=aievals.automatic())


@router.get("/admin/ai-apps", response_class=HTMLResponse)
async def admin_ai_apps(request: Request, brand: str = "", user: User = Depends(current_user)):
    """Configuration > AI & Runtime > Apps & packages: the company's app guidelines and app safety rules (in every app-builder prompt), the theme,
    the approved packages. (Brands moved to their own tab: an old ?brand= link goes there.)"""
    from .. import appguides
    _admin(user)
    if brand:
        return RedirectResponse(f"/admin/brands?brand={quote(brand)}", status_code=303)
    docs = {k: {"text": appguides.get(k), "meta": appguides.meta(k), "history": appguides.history(k),
                "proposed": k == "safety" and appguides.get(k) == appguides.SAFETY} for k in ("guidelines", "safety")}
    from .. import apppackages
    have = {k.lower(): v for k, v in (apppackages.base().get("packages") or {}).items()}
    fn_want = ("pandas", "numpy", "python-dateutil", "pydantic")
    fn_have = {k.lower(): v for k, v in (apppackages.base("functions").get("packages") or {}).items()}
    return await page(request, "admin_ai_apps.html", user, docs=docs, app_theme=appguides.theme(), fonts=appguides.FONTS,
                      checks={"modules": sorted(appguides.BANNED_MODULES), "calls": sorted(appguides.BANNED_CALLS)},
                      packages=apppackages.approved(), base_pkgs=[f"{k} {have[k]}" for k in apppackages.SHOWN if k in have],
                      fn_packages=apppackages.approved("functions"), fn_base_pkgs=[f"{k} {fn_have[k]}" for k in fn_want if k in fn_have])


@router.get("/admin/brands", response_class=HTMLResponse)
async def admin_brands(request: Request, brand: str = "", user: User = Depends(current_user)):
    """Configuration > Brands & Theme: one look per company or brand for its domains' reports and apps (brands.py; ?brand=<id> or
    new: the form), plus the default company theme for workspaces without a brand."""
    from .. import appguides, brands
    _admin(user)
    try:
        edit_brand = brands.brand(brand) if brand.isdigit() else ({} if brand == "new" else None)
    except ApiError:
        edit_brand = None
    domain_names = {d["id"]: d["name"] for d in datagov.domains()}
    return await page(request, "admin_brands.html", user, brands=brands.brands(), edit_brand=edit_brand,
                      brand_fonts=brands.FONTS, domain_names=domain_names, data_uri=brands.data_uri,
                      app_theme=appguides.theme(), fonts=appguides.FONTS)


@router.post("/admin/brands")
async def admin_brand_save(request: Request, user: User = Depends(current_user)):
    """Make or change a brand (platform admins): its workspaces' apps follow at once, their reports in the background."""
    from .. import brands
    _admin(user)
    form = await request.form()
    bid = str(form.get("id") or "")
    g = lambda k: str(form.get(k) or "")                                    # noqa: E731
    try:
        n = brands.save(int(bid) if bid.isdigit() else None, g("name"), g("primary"), user.username, base=g("base"), font=g("font") or "sans serif",
                        background=g("background") if form.get("use_background") else "",
                        secondary_background=g("secondary_background") if form.get("use_secondary_background") else "",
                        text=g("text") if form.get("use_text") else "", palette=g("palette"), logo=g("logo"), icon=g("icon"), rules=g("rules"))
    except ApiError as e:
        return flash_redirect(f"/admin/brands?brand={bid or 'new'}", str(e), "error")
    audit.record(user.username, user.sub, "studio", "Changed a brand" if bid else "Made a brand", detail={"brand": g("name")})
    brands.later(brands.workspaces_with(n))
    return flash_redirect(f"/admin/brands?brand={n}", "Saved. Apps carry it the next time they're opened; reports are being updated.")


@router.post("/admin/brands/{bid}/delete")
async def admin_brand_delete(bid: int, user: User = Depends(current_user)):
    from .. import brands
    _admin(user)
    try:
        pids = brands.workspaces_with(bid)
        out = brands.delete(bid)
    except ApiError as e:
        return flash_redirect("/admin/brands", str(e), "error")
    audit.record(user.username, user.sub, "studio", "Deleted a brand", detail={"brand": out["name"]})
    rpt._soon(brands.after_delete(bid, pids))
    return flash_redirect("/admin/brands", f"Deleted the brand {out['name']}.")


@router.post("/admin/brands/svg")
async def admin_brand_svg(request: Request, user: User = Depends(current_user)):
    """The live preview: the SVG as it would be saved ({"uri": data URI}), or why it's refused ({"error"})."""
    from .. import brands
    _admin(user)
    body = await request.json()
    try:
        svg = brands.sanitize_svg(str(body.get("svg") or ""), "The logo" if body.get("what") != "icon" else "The icon")
    except ApiError as e:
        return JSONResponse({"error": str(e)})
    return JSONResponse({"uri": brands.data_uri(svg) if svg else ""})


def _package_target(form) -> tuple[str, str]:
    """(target, the page's anchor) of a packages form: apps unless it says functions."""
    return ("functions", "fn-packages") if str(form.get("target") or "") == "functions" else ("apps", "packages")


@router.post("/admin/ai-apps/packages")
async def admin_app_package(request: Request, user: User = Depends(current_user)):
    """Approve a package for apps (or, with target=functions, for user data functions): installed, tried in the sandbox,
    then importable (apppackages.py)."""
    from .. import apppackages
    _admin(user)
    form = await request.form()
    target, anchor = _package_target(form)
    try:
        p = apppackages.approve(str(form.get("name") or ""), str(form.get("version") or ""), user.name or user.username, target)
    except ApiError as e:
        return flash_redirect(f"/admin/ai-apps#{anchor}", str(e), "error")
    audit.record(user.username, user.sub, "studio", f"Approved a package for {target}", detail={"package": p["name"], "version": p["version"]})
    return RedirectResponse(f"/admin/ai-apps#{anchor}", status_code=303)


@router.post("/admin/ai-apps/packages/remove")
async def admin_app_package_remove(request: Request, user: User = Depends(current_user)):
    from .. import apppackages
    _admin(user)
    form = await request.form()
    target, anchor = _package_target(form)
    name = str(form.get("name") or "")
    try:
        apppackages.remove(name, target)
    except ApiError as e:
        return flash_redirect(f"/admin/ai-apps#{anchor}", str(e), "error")
    audit.record(user.username, user.sub, "studio", f"Removed a package for {target}", detail={"package": name})
    return RedirectResponse(f"/admin/ai-apps#{anchor}", status_code=303)


@router.get("/admin/tenant", response_class=HTMLResponse)
async def admin_tenant(request: Request, user: User = Depends(current_user)):
    """Configuration > Tenant settings: features platform admins switch off for everyone (tenant.py)."""
    from .. import tenant
    _admin(user)
    from .. import embed
    return await page(request, "admin_tenant.html", user, settings=tenant.all_(), used=await asyncio.to_thread(tenant.used), embed_sites=embed.sites(),
                      help=helplinks.settings(), help_who=helplinks.WHO)


@router.post("/admin/tenant/help")
async def admin_help_links(who: str = Form(...), support_url: str = Form(""), user: User = Depends(current_user)):
    """Who sees the Help & feedback menu's outside links, and the organisation's own support page (helplinks.py)."""
    _admin(user)
    try:
        got = helplinks.set_(who, support_url, user.name or user.username)
    except ApiError as e:
        return flash_redirect("/admin/tenant#help", str(e), "error")
    audit.record(user.username, user.sub, "studio", "Changed the help links", detail={"who": got["who"], "support_url": got["support_url"]})
    return flash_redirect("/admin/tenant#help", "Saved.")


@router.post("/admin/tenant/embed")
async def admin_embed_sites(sites: str = Form(""), user: User = Depends(current_user)):
    """The sites that may show reports in their pages (embed.py)."""
    from .. import embed
    _admin(user)
    try:
        got = embed.set_(sites, user.name or user.username)
    except ApiError as e:
        return flash_redirect("/admin/tenant#embed", str(e), "error")
    audit.record(user.username, user.sub, "studio", "Changed the sites that may show reports", detail={"sites": ", ".join(got)[:200]})
    return flash_redirect("/admin/tenant#embed", f"{len(got)} site(s) may show reports." if got else "No site may show reports.")


@router.post("/admin/tenant")
async def admin_tenant_save(key: str = Form(...), on: str = Form("0"), user: User = Depends(current_user)):
    from .. import tenant
    _admin(user)
    try:
        tenant.set_(key, on == "1", user.name or user.username)
    except ApiError as e:
        return flash_redirect("/admin/tenant", str(e), "error")
    audit.record(user.username, user.sub, "studio", "Changed a tenant setting", detail={"setting": key, "on": on == "1"})
    return flash_redirect("/admin/tenant", f"{tenant.SWITCHES[key][0]}: {'on' if on == '1' else 'off'}.")


@router.get("/apps", response_class=HTMLResponse)
async def apps_gallery(request: Request, user: User = Depends(current_user)):
    """Every app you may open, across your workspaces: what it's for, how many people use it (Fabric: org apps)."""
    return await page(request, "apps_gallery.html", user, items=await apps.gallery(user))


@router.post("/w/{pid}/apps/{aid}/describe")
async def app_describe(request: Request, pid: str, aid: int, user: User = Depends(current_user)):
    """What the app is for, in a sentence (the gallery shows it)."""
    await _writer(user, pid)
    apps.describe(pid, aid, str((await request.form()).get("description") or ""), user.username)
    return RedirectResponse(f"/w/{pid}/apps/{aid}", status_code=303)


@router.post("/admin/ai-apps")
async def admin_ai_apps_save(request: Request, user: User = Depends(current_user)):
    from .. import appguides
    _admin(user)
    form = await request.form()
    what = str(form.get("what") or "")
    back = str(form.get("return_to") or "")
    dest = back if what == "theme" and back.startswith("/admin/brands") else f"/admin/ai-apps#{what}"
    try:
        if what in ("guidelines", "safety"):
            if form.get("reset"):
                appguides.reset(what, user.username)
            else:
                appguides.put(what, str(form.get("text") or ""), user.username)
        elif what == "theme":
            appguides.set_theme(str(form.get("primary") or ""), str(form.get("base") or ""), str(form.get("font") or ""), user.username)
        else:
            raise ValueError("Nothing to save.")
    except ValueError as e:
        return flash_redirect(dest, str(e), "error")
    audit.record(user.username, user.sub, "studio", f"Changed the company's app {'theme' if what == 'theme' else what}"
                 + (" (back to the proposed text)" if form.get("reset") else ""), detail={"what": what})
    return RedirectResponse(dest, status_code=303)


@router.post("/admin/ai/features")
async def admin_ai_feature(request: Request, user: User = Depends(current_user)):
    """Which model an AI use gets: "<connection>|<model on its server>" or "" for the default."""
    from .. import aiconfig
    _admin(user)
    form = await request.form()
    conn, _, model_name = str(form.get("choice") or "").partition("|")
    try:
        if str(form.get("feature")) == "*recommended":
            from .. import aiproviders
            have = {}
            for m in aiconfig.models():
                if m["provider"] == "ollama" and m["enabled"]:
                    try:
                        have[m["id"]] = await asyncio.wait_for(aiproviders.list_models(aiconfig.model(m["id"], True)), 5)
                    except Exception:                      # noqa: BLE001
                        have[m["id"]] = []
            n = aiconfig.apply_recommended(have)
            audit.record(user.username, user.sub, "studio", "Set the recommended AI models", detail={"features": n})
        else:
            aiconfig.set_choice(str(form.get("feature") or ""), conn, model_name)
            audit.record(user.username, user.sub, "studio", "Set an AI use's model", detail={"feature": form.get("feature"), "model": model_name or conn or "default"})
    except ValueError as e:
        return flash_redirect("/admin/ai#features", str(e), "error")
    from .. import aievals
    aievals.when_changed(by=user.name or user.username)           # (the uses whose model changed: scored again)
    return RedirectResponse("/admin/ai#features", status_code=303)


@router.post("/admin/ai/evals")
async def admin_ai_evals(request: Request, user: User = Depends(current_user)):
    """Run the AI evals: one suite, or every one ("all")."""
    from .. import aievals
    _admin(user)
    suite = str((await request.form()).get("suite") or "")
    todo = aievals.schedule(list(aievals.RUNNERS) if suite == "all" else [suite], by=user.name or user.username)
    audit.record(user.username, user.sub, "studio", "Ran the AI evals", detail={"suites": todo})
    return RedirectResponse("/admin/ai#evals", status_code=303)


@router.post("/admin/ai/evals/automatic")
async def admin_ai_evals_automatic(request: Request, user: User = Depends(current_user)):
    """The evals run by themselves when a use's model or a prompt changed (on), or only when an admin asks (off)."""
    from .. import aievals
    _admin(user)
    on = str((await request.form()).get("on") or "") == "on"
    aievals.set_automatic(on)
    audit.record(user.username, user.sub, "studio", "Set whether the AI evals run by themselves", detail={"on": on})
    return RedirectResponse("/admin/ai#evals", status_code=303)


@router.get("/admin/ai/evals/{suite}", response_class=HTMLResponse)
async def admin_ai_eval_detail(request: Request, suite: str, user: User = Depends(current_user)):
    """The cases of a suite's latest run (right and wrong, with what was said)."""
    from .. import aievals
    _admin(user)
    return _part(request, "_ai_eval_cases.html", user=user, run=aievals.latest(suite))


@router.post("/admin/ai/models")
async def admin_ai_create(request: Request, user: User = Depends(current_user)):
    from .. import aiconfig
    _admin(user)
    form = await request.form()
    try:
        mid = aiconfig.save(None, _ai_form(form), user.username)
    except ValueError as e:
        return flash_redirect(f"/admin/ai?new={quote(str(form.get('provider', '')))}", str(e), "error")
    if not aiconfig.setting("default_model"):
        aiconfig.set_setting("default_model", str(mid))
    return RedirectResponse(f"/admin/ai#m{mid}", status_code=303)


@router.post("/admin/ai/models/{mid}")
async def admin_ai_update(request: Request, mid: int, user: User = Depends(current_user)):
    from .. import aiconfig
    _admin(user)
    form = await request.form()
    try:
        aiconfig.save(mid, _ai_form(form), user.username)
    except ValueError as e:
        return flash_redirect(f"/admin/ai?edit={mid}", str(e), "error")
    return RedirectResponse(f"/admin/ai#m{mid}", status_code=303)


@router.post("/admin/ai/models/{mid}/delete")
async def admin_ai_delete(mid: int, user: User = Depends(current_user)):
    from .. import aiconfig
    _admin(user)
    aiconfig.delete(mid)
    return RedirectResponse("/admin/ai", status_code=303)


@router.post("/admin/ai/models/{mid}/default")
async def admin_ai_default(mid: int, user: User = Depends(current_user)):
    from .. import aiconfig
    _admin(user)
    if aiconfig.model(mid) is None:
        raise ApiError("No such connection.")
    aiconfig.set_setting("default_model", str(mid))
    from .. import aievals
    aievals.when_changed(by=user.name or user.username)
    return RedirectResponse("/admin/ai", status_code=303)


@router.post("/admin/ai/models/{mid}/test", response_class=HTMLResponse)
async def admin_ai_test(request: Request, mid: int, prompt: str = Form(""), user: User = Depends(current_user)):
    """Try a connection: an answer, a tool call and its result (or the prompt given), and the times."""
    from .. import aiconfig, aiproviders
    _admin(user)
    conn = aiconfig.model(mid, with_key=True)
    if conn is None:
        raise ApiError("No such connection.")
    result = await aiproviders.test(conn, prompt)
    if not prompt.strip():
        aiconfig.record_test(mid, {k: result[k] for k in ("ok", "error", "first_s", "total_s", "tool_calling")})
    return tpl.TemplateResponse(request, "_ai_test.html", {"r": result, "prompt": prompt, "m": conn})


@router.post("/admin/ai/discover", response_class=HTMLResponse)
async def admin_ai_discover(request: Request, user: User = Depends(current_user)):
    """The models a provider offers, as options for the model field (with the key typed, or a stored one)."""
    from .. import aiconfig, aiproviders
    _admin(user)
    form = await request.form()
    conn = {"provider": form.get("provider", ""), "base_url": str(form.get("base_url", "")).rstrip("/"),
            "api_key": form.get("api_key", ""), "options": {}}
    if not conn["api_key"] and form.get("id"):
        stored = aiconfig.model(form.get("id"), with_key=True) or {}
        # (as on save: a stored key goes only to the server it was given for, never to another address typed here)
        if (stored.get("provider"), (stored.get("base_url") or "").rstrip("/")) == (conn["provider"], conn["base_url"]):
            conn["api_key"] = stored.get("api_key", "")
    if not conn["base_url"] and conn["provider"] != "anthropic":
        conn["base_url"] = aiconfig.PROVIDERS.get(conn["provider"], {}).get("base_url", "")
    try:
        names = await aiproviders.list_models(conn)
    except Exception as e:                   # noqa: BLE001 — shown to the admin
        return HTMLResponse(f'<small class="error">Couldn\'t list models: {escape(aiproviders._short(e))}</small>')
    opts = "".join(f'<option value="{escape(n)}">' for n in names[:500])
    return HTMLResponse(f'<datalist id="ai-model-list">{opts}</datalist><small class="muted">{len(names)} models found: '
                        'pick one in the Model field.</small>')


@router.post("/admin/ai/access")
async def admin_ai_access(default: str = Form(...), user: User = Depends(current_user)):
    from .. import aiconfig
    _admin(user)
    aiconfig.set_setting("access_default", "on" if default == "on" else "off")
    return RedirectResponse("/admin/ai#access", status_code=303)


@router.post("/admin/ai/access/{sub}")
async def admin_ai_access_person(sub: str, value: str = Form(...), user: User = Depends(current_user)):
    from .. import aiconfig
    _admin(user)
    if value not in ("on", "off", "default"):
        raise ApiError("on, off or default")
    aiconfig.set_access(sub, value, user.username)
    return RedirectResponse("/admin/ai#access", status_code=303)

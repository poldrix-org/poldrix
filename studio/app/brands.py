"""Brands (Configuration > Brands & Theme): one look for every app and report of a company or brand on the platform.

Several unrelated teams share one platform, so the company theme (appguides.theme) can't be one team's look. A brand is:
colours (primary; background, secondary background and text when set; light or dark), a font, a categorical palette for
charts, a logo and a small icon (SVG, sanitized strictly: they're shown inside apps and reports), and the brand's own rules
for reports and numbers (Markdown, given to the app builder).

Platform admins make brands; a domain's owners (or platform admins) give their domain one. A workspace's brand is its
domain's; a workspace without one keeps the company theme, as before.

- Apps: the brand's theme in .streamlit/config.toml, its logo and icon as brand/logo.svg and brand/icon.svg next to app.py,
  and brand/brand.json for poldrix_app.brand() (images/apps/poldrix_app.py). A changed brand is a new app process (apps.running).
- Reports (Superset dashboards): the brand's palette as a colour scheme of its own (Superset reads the schemes from Studio:
  superset_config.COMMON_BOOTSTRAP_OVERRIDES_FUNC), a Superset theme (primary colour, font, colours) and a CSS part with the
  logo in the title area (apply_reports). Applied when a brand is saved or given to a domain, when a workspace moves
  domain, to new reports, and on request (MCP apply_brand).
"""
import base64
import json
import re
import sqlite3
import time
import xml.etree.ElementTree as ET

from . import db
from .services import ApiError

SCHEMA = """
create table if not exists brands (id integer primary key autoincrement, name text unique collate nocase, spec text, logo text,
  icon text, rules text, by text, at real);
create table if not exists domain_brands (domain_id integer primary key, brand_id integer, by text, at real);
"""
FONTS = ("sans serif", "serif", "monospace")
CSS_FONTS = {"sans serif": "Inter, Helvetica, Arial, sans-serif", "serif": "Georgia, 'Times New Roman', serif",
             "monospace": "'IBM Plex Mono', 'Courier New', monospace"}
COLOUR = re.compile(r"#[0-9a-fA-F]{6}")
NAME = re.compile(r"^\S(?:.{0,58}\S)?$")
MAX_SVG = 50_000
MAX_RULES = 5_000
SCHEME_PREFIX = "poldrix_brand_"                     # (a brand's colour scheme in Superset: poldrix_brand_<id>)


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


# ── SVG: only what draws ──────────────────────────────────────────────────────────────────────────────────────────────
SVG_NS = "http://www.w3.org/2000/svg"
XLINK_NS = "http://www.w3.org/1999/xlink"
XML_NS = "http://www.w3.org/XML/1998/namespace"
SVG_ELEMENTS = {"svg", "g", "path", "rect", "circle", "ellipse", "line", "polyline", "polygon", "text", "tspan", "defs",
                "linearGradient", "radialGradient", "stop", "clipPath", "title", "desc"}
SVG_ATTRS = {
    "id", "class", "style", "transform", "viewBox", "width", "height", "x", "y", "x1", "y1", "x2", "y2", "cx", "cy", "r", "rx", "ry",
    "d", "points", "fx", "fy", "fr", "offset", "dx", "dy", "rotate", "textLength", "lengthAdjust", "preserveAspectRatio", "version",
    "fill", "fill-opacity", "fill-rule", "stroke", "stroke-width", "stroke-opacity", "stroke-linecap", "stroke-linejoin",
    "stroke-miterlimit", "stroke-dasharray", "stroke-dashoffset", "opacity", "color", "display", "visibility", "clip-path",
    "clip-rule", "clipPathUnits", "gradientUnits", "gradientTransform", "spreadMethod", "stop-color", "stop-opacity",
    "font-family", "font-size", "font-weight", "font-style", "font-variant", "font-stretch", "letter-spacing", "word-spacing",
    "text-anchor", "dominant-baseline", "alignment-baseline", "baseline-shift", "text-decoration", "writing-mode",
    "vector-effect", "shape-rendering", "text-rendering", "color-interpolation", "paint-order", "role", "aria-label",
    "aria-hidden", "focusable"}
_LOCAL_URL = re.compile(r"url\(\s*(['\"]?)#[A-Za-z_][\w.:-]*\1\s*\)")


def sanitize_svg(text: str, what: str = "The logo") -> str:
    """The SVG as given, when it only draws: else ApiError saying what isn't allowed (nothing is quietly fixed).
    Elements and attributes from a list of presentation ones; links (href) only to '#id' inside it; url(...) only url(#id);
    no DOCTYPE, entities, processing instructions, scripts, event handlers, styles sheets, images or foreign content."""
    text = (text or "").replace("\r\n", "\n").strip()
    if not text:
        return ""
    if len(text.encode()) > MAX_SVG:
        raise ApiError(f"{what} is too big: SVG up to {MAX_SVG // 1000} KB.")
    body = re.sub(r"^<\?xml\s[^?]*\?>", "", text).lstrip()             # (the XML declaration is all that may come first)
    if "<?" in body:
        raise ApiError(f"{what}: processing instructions (<?...?>) aren't allowed in the SVG.")
    if re.search(r"<!(?!--)", body):
        raise ApiError(f"{what}: DOCTYPE, entities and CDATA aren't allowed in the SVG.")
    try:
        try:
            from defusedxml.ElementTree import fromstring
            root = fromstring(text, forbid_dtd=True, forbid_entities=True, forbid_external=True)
        except ImportError:                                           # (the parser of the standard library: DTDs refused above)
            root = ET.fromstring(text)
    except Exception as e:                                            # noqa: BLE001 — not XML, or defusedxml refused it
        raise ApiError(f"{what} isn't a valid SVG (XML): {str(e)[:150]}") from None

    def local(tag: str) -> tuple[str, str]:
        ns, _, name = tag[1:].partition("}") if tag.startswith("{") else ("", "", tag)
        return ns, name
    ns, name = local(root.tag) if isinstance(root.tag, str) else ("", "")
    if name != "svg" or ns != SVG_NS:
        raise ApiError(f'{what} must be an <svg> element with xmlns="{SVG_NS}".')
    for el in root.iter():
        if not isinstance(el.tag, str):                               # (comments)
            continue
        ns, name = local(el.tag)
        if ns != SVG_NS or name not in SVG_ELEMENTS:
            raise ApiError(f"{what}: <{name}> isn't allowed in the SVG (only shapes, text, groups, gradients and clip paths).")
        for k, v in el.attrib.items():
            ans, an = local(k)
            low = v.strip().lower()
            if an.lower().startswith("on"):
                raise ApiError(f"{what}: event handlers ({an}) aren't allowed in the SVG.")
            if an == "href" and ans in ("", XLINK_NS):
                if not re.fullmatch(r"#[A-Za-z_][\w.:-]*", v.strip()):
                    raise ApiError(f"{what}: links (href) may only point inside the SVG (#id), not to {v[:80]!r}.")
                continue
            if ans == XML_NS and an in ("space", "lang"):
                continue
            if ans or an not in SVG_ATTRS:
                raise ApiError(f"{what}: the attribute {an} isn't allowed in the SVG.")
            if "url(" in _LOCAL_URL.sub("", v).lower():
                raise ApiError(f"{what}: url(...) may only point inside the SVG (url(#id)), in {an}.")
            if any(x in low for x in ("javascript:", "data:", "expression(", "@import", "\\", "<")):
                raise ApiError(f"{what}: {an} has something that isn't allowed in the SVG.")
    return text


def svg_ratio(svg: str) -> float:
    """Its width over its height (viewBox, else width and height), 1 when unknown: how wide a logo of a given height is."""
    try:
        root = ET.fromstring(svg)
        vb = [float(x) for x in re.split(r"[\s,]+", (root.get("viewBox") or "").strip()) if x]
        if len(vb) == 4 and vb[2] > 0 and vb[3] > 0:
            return vb[2] / vb[3]
        w, h = (float(re.match(r"[\d.]+", root.get(k) or "").group()) for k in ("width", "height"))
        return w / h if w > 0 and h > 0 else 1.0
    except Exception:                                                  # noqa: BLE001
        return 1.0


def data_uri(svg: str) -> str:
    return "data:image/svg+xml;base64," + base64.b64encode(svg.encode()).decode()


# ── the store ─────────────────────────────────────────────────────────────────────────────────────────────────────────
def _row(r: dict) -> dict:
    s = json.loads(r["spec"] or "{}")
    return {"id": r["id"], "name": r["name"], "primary": s.get("primary", "#0f4c5c"), "base": s.get("base", ""),
            "font": s.get("font", "sans serif"), "background": s.get("background", ""), "secondary_background": s.get("secondary_background", ""),
            "text": s.get("text", ""), "palette": list(s.get("palette") or []), "logo": r["logo"] or "", "icon": r["icon"] or "",
            "rules": r["rules"] or "", "by": r["by"] or "", "at": r["at"] or 0}


def brands() -> list[dict]:
    out = [_row(r) for r in db.q("select * from brands order by name collate nocase")]
    used: dict[int, list[int]] = {}
    for r in db.q("select domain_id, brand_id from domain_brands"):
        used.setdefault(r["brand_id"], []).append(r["domain_id"])
    for b in out:
        b["domains"] = used.get(b["id"], [])
    return out


def brand(bid) -> dict:
    r = db.q("select * from brands where id=?", int(bid)) if str(bid).isdigit() else []
    if not r:
        raise ApiError("No such brand.")
    return _row(r[0])


def named(name_or_id) -> dict:
    s = str(name_or_id).strip()
    r = db.q("select * from brands where name=? collate nocase", s) or (db.q("select * from brands where id=?", int(s)) if s.isdigit() else [])
    if not r:
        raise ApiError(f"No brand {s!r} (list_brands).")
    return _row(r[0])


def _colour(v: str, what: str, required: bool = False) -> str:
    v = (v or "").strip()
    if not v and not required:
        return ""
    if not COLOUR.fullmatch(v):
        raise ApiError(f"{what} is a colour as #RRGGBB.")
    return v.lower()


def palette_of(value) -> list[str]:
    """3 to 10 colours, from a list or from text ("#112233, #445566 ...")."""
    items = value if isinstance(value, (list, tuple)) else re.split(r"[\s,;]+", str(value or "").strip())
    cols = [str(x).strip() for x in items if str(x).strip()]
    for c in cols:
        if not COLOUR.fullmatch(c):
            raise ApiError(f"The palette's colours are #RRGGBB ({c[:20]!r} isn't).")
    if not 3 <= len(cols) <= 10:
        raise ApiError("The palette has 3 to 10 colours.")
    return [c.lower() for c in cols]


def save(bid, name: str, primary: str, by: str, base: str = "", font: str = "sans serif", background: str = "",
         secondary_background: str = "", text: str = "", palette=None, logo: str = "", icon: str = "", rules: str = "") -> int:
    """Make a brand (bid None) or change one: the whole brand is given each time."""
    name = " ".join(str(name or "").split())
    if not NAME.match(name):
        raise ApiError("A brand's name: 1 to 60 characters.")
    clash = db.q("select id from brands where name=? collate nocase", name)
    if clash and str(clash[0]["id"]) != str(bid or ""):
        raise ApiError(f"There's a brand {name} already.")
    if base not in ("", "light", "dark"):
        raise ApiError("Light, dark, or as the viewer's browser has it (\"\").")
    if font not in FONTS:
        raise ApiError("The font: sans serif, serif or monospace.")
    rules = (rules or "").replace("\r\n", "\n").strip()
    if len(rules) > MAX_RULES:
        raise ApiError(f"The report and number rules: up to {MAX_RULES:,} characters.")
    spec = {"primary": _colour(primary, "The primary colour", True), "base": base, "font": font,
            "background": _colour(background, "The background colour"), "secondary_background": _colour(secondary_background, "The secondary background colour"),
            "text": _colour(text, "The text colour"), "palette": palette_of(palette if palette not in (None, "", []) else [primary, "#4c78a8", "#f58518", "#54a24b", "#e45756"])}
    logo, icon = sanitize_svg(logo, "The logo"), sanitize_svg(icon, "The icon")
    now = time.time()
    if bid:
        brand(bid)
        db.x("update brands set name=?, spec=?, logo=?, icon=?, rules=?, by=?, at=? where id=?", name, json.dumps(spec), logo, icon, rules, by, now, int(bid))
        return int(bid)
    return db.x("insert into brands (name, spec, logo, icon, rules, by, at) values (?,?,?,?,?,?,?)", name, json.dumps(spec), logo, icon, rules, by, now)


def delete(bid) -> dict:
    """The brand goes; its domains' workspaces go back to the company theme. {"name", "domains": [ids it had]}"""
    b = brand(bid)
    dids = [r["domain_id"] for r in db.q("select domain_id from domain_brands where brand_id=?", b["id"])]
    db.x("delete from domain_brands where brand_id=?", b["id"])
    db.x("delete from brands where id=?", b["id"])
    return {"name": b["name"], "domains": dids}


def set_domain(did, bid, by: str):
    """Give a domain a brand (bid None: none)."""
    if bid in (None, "", 0, "0"):
        db.x("delete from domain_brands where domain_id=?", int(did))
        return None
    b = brand(bid)
    db.x("insert or replace into domain_brands values (?,?,?,?)", int(did), b["id"], by, time.time())
    return b


def of_domain(did) -> dict | None:
    r = db.q("select brand_id from domain_brands where domain_id=?", int(did)) if did is not None else []
    if not r:
        return None
    try:
        return brand(r[0]["brand_id"])
    except ApiError:
        return None


def of_workspace(pid: str) -> dict | None:
    """A workspace's brand: its domain's (None: the company theme)."""
    try:
        r = db.q("select b.brand_id from workspace_domains w join domain_brands b on b.domain_id = w.domain_id where w.project_id=?", pid)
    except sqlite3.OperationalError:                                   # (governance or brands not set up yet: no brand)
        return None
    if not r:
        return None
    try:
        return brand(r[0]["brand_id"])
    except ApiError:
        return None


def workspaces_with(bid) -> list[str]:
    return [r["project_id"] for r in db.q("select w.project_id from workspace_domains w join domain_brands b on b.domain_id = w.domain_id "
                                          "where b.brand_id=?", int(bid))]


def public(b: dict | None, svg: bool = False) -> dict | None:
    """What tools and pages show of a brand (the SVGs only when asked: they're long)."""
    if b is None:
        return None
    out = {k: b[k] for k in ("id", "name", "primary", "base", "font", "background", "secondary_background", "text", "palette", "rules")}
    out |= {"has_logo": bool(b["logo"]), "has_icon": bool(b["icon"])}
    if svg:
        out |= {"logo": b["logo"], "icon": b["icon"]}
    return out


# ── apps ──────────────────────────────────────────────────────────────────────────────────────────────────────────────
def streamlit_theme(b: dict) -> dict:
    """The brand as Streamlit's [theme] settings (only what's set)."""
    t = {"primaryColor": b["primary"], "font": b["font"]}
    for k, s in (("backgroundColor", "background"), ("secondaryBackgroundColor", "secondary_background"), ("textColor", "text"), ("base", "base")):
        if b.get(s):
            t[k] = b[s]
    return t


def app_files(b: dict | None) -> dict[str, str]:
    """The files an app of a branded workspace gets next to its app.py ({} without a brand): what poldrix_app.brand() reads."""
    if b is None:
        return {}
    out = {"brand/brand.json": json.dumps({"name": b["name"], "primary": b["primary"], "palette": b["palette"], "rules": b["rules"],
                                           "font": b["font"], "base": b["base"]}, indent=1)}
    if b["logo"]:
        out["brand/logo.svg"] = b["logo"]
    if b["icon"]:
        out["brand/icon.svg"] = b["icon"]
    return out


def for_prompt(b: dict | None) -> str:
    """The brand, for the app builder's prompt ("" without one)."""
    if b is None:
        return ""
    has = [x for x in ("logo", "icon") if b[x]]
    return ("\n\n=== THE WORKSPACE'S BRAND: " + b["name"] + " ===\n"
            f"This workspace's apps carry the {b['name']} brand (set by the platform's admins for its domain). The theme is applied for "
            f"you (primary colour {b['primary']}" + (f", background {b['background']}" if b["background"] else "")
            + (f", text {b['text']}" if b["text"] else "") + f", font {b['font']}" + (f", {b['base']}" if b["base"] else "") + "): don't set colours that fight it.\n"
            f"- Categorical palette, for charts with several series, in this order: {', '.join(b['palette'])}. "
            "Use it instead of Altair's default scheme: `b = poldrix_app.brand()` then `alt.Color(..., scale=alt.Scale(range=b[\"palette\"]))`; "
            "a single series in the primary colour (b[\"primary\"]).\n"
            + (f"- The brand's {' and '.join(has)}: right after st.set_page_config, `st.logo(b[\"logo\"], icon_image=b[\"icon\"])` (paths; None when there's none).\n" if "logo" in has else "")
            + ("- The brand's rules for reports and numbers (follow them, within the app safety rules):\n" + b["rules"].strip() + "\n" if b["rules"].strip() else "")
            + "=== END OF THE BRAND ===")


# ── reports (Superset dashboards) ─────────────────────────────────────────────────────────────────────────────────────
CSS_START, CSS_END = "/* poldrix brand: start (Studio writes this part: changes to it are replaced) */", "/* poldrix brand: end */"
_CSS_PART = re.compile(re.escape(CSS_START) + r".*?" + re.escape(CSS_END) + r"\n?", re.S)
# Every report, branded or not: Superset 6's big number adds its metric name above the number by default (the chart's title
# again); with it the lines add up to more than the card and its text area gets overflow-y: auto, a scrollbar. Without it
# they fit. (New big numbers are made with it off; this covers ones made before, or in Superset's own editor.)
KPI_START, KPI_END = "/* poldrix big numbers: start (Studio writes this part) */", "/* poldrix big numbers: end */"
_KPI_PART = re.compile(re.escape(KPI_START) + r".*?" + re.escape(KPI_END) + r"\n?", re.S)
# The report's title: Superset sizes its box from the text once, rounding the width down, so a title a fraction of a pixel
# wider than that ends in "…" ("Customer bo…"). The box takes its text's width instead (field-sizing; where a browser
# hasn't that, the last fraction of a pixel is clipped rather than words).
KPI_CSS = "\n".join([KPI_START, ".dashboard .superset-legacy-chart-big-number .metric-name { display: none; }",
                     ".dashboard .superset-legacy-chart-big-number .text-container { overflow-y: hidden !important; }",
                     ".dashboard-header-container .dynamic-title-input { field-sizing: content; width: auto !important; min-width: 0; text-overflow: clip; }",
                     ".dashboard-header-container :has(> .dynamic-title-input) { width: auto !important; }", KPI_END]) + "\n"


def scheme(b: dict) -> dict:
    """The brand's palette as a Superset categorical colour scheme."""
    return {"id": f"{SCHEME_PREFIX}{b['id']}", "label": b["name"], "description": f"The {b['name']} brand's palette", "colors": b["palette"], "isDefault": False}


def theme_key(bid) -> str:
    return f"[poldrix brand {int(bid)}]"


def superset_theme(b: dict) -> dict:
    """A Superset theme (Ant Design tokens) of the brand: primary colour, font, and its colours where set."""
    tok = {"colorPrimary": b["primary"], "colorLink": b["primary"], "fontFamily": CSS_FONTS[b["font"]]}
    if b["background"]:
        tok["colorBgBase"] = b["background"]
    if b["text"]:
        tok["colorTextBase"] = b["text"]
    out = {"token": tok}
    if b["base"]:
        out["algorithm"] = "dark" if b["base"] == "dark" else "default"
    return {"key": theme_key(b["id"]), "name": f"{b['name']} {theme_key(b['id'])}", "json": out}


def dashboard_metadata(meta: dict, b: dict | None) -> dict:
    """A dashboard's json_metadata with the brand's colour scheme (b None: without a brand's, if it had one). The label
    colours worked out from the scheme before are dropped (Superset works them out again); ones set by hand stay."""
    meta = dict(meta or {})
    had = str(meta.get("color_scheme") or "").startswith(SCHEME_PREFIX)
    if b is not None:
        meta |= {"color_scheme": f"{SCHEME_PREFIX}{b['id']}", "color_scheme_domain": list(b["palette"]), "shared_label_colors": [], "map_label_colors": {}}
    elif had:
        meta.pop("color_scheme", None)
        meta.pop("color_scheme_domain", None)
        meta |= {"shared_label_colors": [], "map_label_colors": {}}
    return meta


def own_css(css: str) -> str:
    """A report's own CSS: without the parts Studio writes (the brand's, big numbers')."""
    own = _KPI_PART.sub("", _CSS_PART.sub("", css or "")).rstrip()
    return own + "\n" if own else ""


def dashboard_css(css: str, b: dict | None) -> str:
    """A dashboard's CSS with the brand's part (b None: without it): the logo before the title, the title in the brand's text
    colour and font, a line in the primary colour above the header. What the report's own CSS has stays as it is."""
    own = _KPI_PART.sub("", _CSS_PART.sub("", css or "")).rstrip()
    if b is None:
        return (own + "\n\n" if own else "") + KPI_CSS
    font = CSS_FONTS[b["font"]]
    lines = [CSS_START,
             f".dashboard-header-container {{ border-top: 4px solid {b['primary']}; }}",
             f".dashboard-header-container .title-panel, .dashboard-header-container .title-panel input, "
             f".dashboard-header-container [data-test=\"editable-title\"] {{ font-family: {font};"
             + (f" color: {b['text']};" if b["text"] else "") + " }",
             f".dashboard .dashboard-component-header .header-title, .dashboard .dashboard-markdown h1, .dashboard .dashboard-markdown h2 {{ color: {b['primary']}; font-family: {font}; }}"]
    svg = b["logo"] or b["icon"]
    if svg:
        width = max(24, min(240, round(32 * svg_ratio(svg))))
        lines.append(f".dashboard-header-container .title-panel::before {{ content: \"\"; flex: none; display: inline-block; width: {width}px; "
                     f"height: 32px; margin-right: 12px; background: url(\"{data_uri(svg)}\") no-repeat left center / contain; }}")
    lines.append(CSS_END)
    return (own + "\n\n" if own else "") + KPI_CSS + "\n".join(lines) + "\n"


async def apply_reports(pid: str, dash_ids: list[int] | None = None) -> dict:
    """Bring the workspace's reports in line with its brand (or take a brand's look off them when it has none any more).
    Native reports apply workspace brands live at render time; legacy Superset reports sync theme & CSS."""
    from . import nativereports as nr, reports as rpt
    b = of_workspace(pid)
    ids = [int(i) for i in (dash_ids if dash_ids is not None else [r["dashboard_id"] for r in rpt.linked(pid)])]
    if not ids:
        return {"brand": b["name"] if b else None, "reports": 0}
    native_ids = [i for i in ids if nr.is_native(i)]
    superset_ids = [i for i in ids if i not in native_ids]
    if not superset_ids:
        return {"brand": b["name"] if b else None, "reports": len(native_ids)}
    got = await rpt._sync_answer({"report_export": superset_ids})
    if got is None:
        raise ApiError("The reports service didn't answer; try again later.")
    todo = []
    for i in superset_ids:
        d = (got.get("reports") or {}).get(str(i))
        if d is None:
            continue
        try:
            meta = json.loads(d.get("metadata") or "{}")
        except ValueError:
            meta = {}
        new_meta, new_css = dashboard_metadata(meta, b), dashboard_css(d.get("css") or "", b)
        if b is not None or new_meta != meta or new_css.strip() != (d.get("css") or "").strip():
            todo.append({"id": i, "metadata": new_meta, "css": new_css})
    if not todo:
        return {"brand": b["name"] if b else None, "reports": len(native_ids)}
    out = await rpt._sync_answer({"brand_apply": {"theme": superset_theme(b) if b else None, "dashboards": todo}})
    if out is None:
        raise ApiError("The reports service didn't take the brand; try again later.")
    return {"brand": b["name"] if b else None, "reports": len(native_ids) + int(out.get("branded") or 0)}


async def apply_all(pids) -> dict:
    """apply_reports for several workspaces, each on its own (one that fails doesn't stop the others)."""
    done, failed = 0, []
    for pid in dict.fromkeys(pids):
        try:
            done += (await apply_reports(pid))["reports"]
        except Exception as e:                                         # noqa: BLE001 — said, and tried again on the next apply
            failed.append(pid)
            print(f"studio: applying the brand to {pid}'s reports: {e!r}", flush=True)
    return {"reports": done, "failed": failed}


def later(pids):
    """apply_all in the background (a page or tool doesn't wait for every report of a domain)."""
    from . import reports as rpt
    pids = list(pids)
    if pids:
        rpt._soon(apply_all(pids))


async def after_delete(bid, pids):
    """A deleted brand: off its workspaces' reports, then its Superset theme goes."""
    from . import reports as rpt
    await apply_all(pids)
    await rpt._sync({"brand_apply": {"drop_themes": [theme_key(bid)]}})


async def brand_new_report(pid: str, dash_id: int):
    """A new report starts with the brand, if its workspace has one, and big numbers that don't scroll (never fails what made it)."""
    try:
        await apply_reports(pid, [dash_id])
    except Exception as e:                                             # noqa: BLE001
        print(f"studio: the brand on a new report: {e!r}", flush=True)

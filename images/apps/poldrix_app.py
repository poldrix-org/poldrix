"""Data for a workspace app (Streamlit), as the person viewing it: read-only SQL on the lakehouses they may read.

    import poldrix_app
    df = poldrix_app.sql("SELECT region, sum(amount) AS amount FROM sales.gold.orders GROUP BY 1")    # a pandas DataFrame
    st.bar_chart(df, x="region", y="amount")

The app has no network: each query goes to Studio through the apps socket, with this viewing session's capability (Studio
gave it to the session; the app never sees the viewer's sign-in). Studio runs it as the viewer; one SELECT, WITH or VALUES
on the workspace's lakehouses; at most 50,000 rows.

A button may start a pipeline of the workspace, when a workspace admin allowed the app to (the pipeline does any writing,
and its Approval step keeps a person's check):

    if st.button("Propose credit holds"):
        run = poldrix_app.start_pipeline("Credit holds - review and apply", {"customers": ",".join(ids)})
        st.success(f"Started: {run['url']}")

An app of a workspace with a brand (its domain's) gets the brand's theme, and poldrix_app.brand() for the rest:

    b = poldrix_app.brand()                     # None: no brand, the company theme
    if b and b["logo"]:
        st.logo(b["logo"], icon_image=b["icon"])
    if b:
        color = alt.Color("region:N", scale=alt.Scale(range=b["palette"]))
"""
import json
import os
import socket

SOCK = os.environ.get("POLDRIX_APP_SOCK", "/run/poldrix-apps/studio.sock")
HEADER = "X-Poldrix-App-Cap"


class AppError(Exception):
    pass


def _capability() -> str:
    import streamlit as st
    try:
        cap = st.context.headers.get(HEADER) or ""
    except Exception:                                      # noqa: BLE001 — not in a Streamlit session
        cap = ""
    cap = cap or os.environ.get("POLDRIX_APP_CAP", "")       # (a test run: Studio's headless try of the app, as its author)
    if not cap:
        raise AppError("No viewing session: open the app from its page in Studio.")
    return cap


def _ask(req: dict) -> dict:
    s = socket.socket(socket.AF_UNIX)
    s.settimeout(130)
    try:
        s.connect(SOCK)
        s.sendall(json.dumps(req).encode() + b"\n")
        buf = b""
        while not buf.endswith(b"\n"):
            chunk = s.recv(1 << 20)
            if not chunk:
                break
            buf += chunk
            if len(buf) > 256 * 2**20:
                raise AppError("The answer is too big.")
    finally:
        s.close()
    out = json.loads(buf or b"{}")
    if out.get("error"):
        raise AppError(out["error"])
    return out


def sql(query: str, lakehouse: str = "", capability: str = ""):
    """The rows of a read-only query as a pandas DataFrame (lakehouse: the default catalog for unqualified names)."""
    import pandas as pd
    out = _ask({"cap": capability or _capability(), "sql": query, "lakehouse": lakehouse})
    df = pd.DataFrame(out.get("rows") or [], columns=out.get("columns") or [])
    for col, kind in zip(df.columns, out.get("kinds") or []):          # (dates and timestamps as pandas datetimes)
        if kind in ("date", "timestamp"):
            df[col] = pd.to_datetime(df[col], errors="coerce", utc=any(isinstance(v, str) and ("+" in v[10:] or v.endswith("Z")) for v in df[col].head(50)))
    return df


def start_pipeline(pipeline: str, values: dict | None = None) -> dict:
    """Start a pipeline of the app's workspace with these parameter values, as the person viewing (a button's action).
    A workspace admin allows the app to start it, and says who may; the run is the workspace's, with the viewer's name on
    it. {"started", "run_id", "pipeline", "url"}; in Studio's try-out of an app nothing starts ({"started": False, "test": True}).
    Raises AppError when the app or the viewer may not."""
    return _ask({"cap": _capability(), "start": {"pipeline": str(pipeline), "values": values or {}}})


def call_function(functions: str, function: str, args: dict | None = None):
    """Call a user data function of the app's workspace as the person viewing (a button's action), and get its result.
    A workspace admin allows the app to call it, and says who may; a function can write back (to a database connection the
    workspace lets functions use). In Studio's try-out of an app nothing is called: {"called": False, "test": True} comes
    back instead. Raises AppError when the app or the viewer may not, or with the function's own error."""
    out = _ask({"cap": _capability(), "call": {"functions": str(functions), "function": str(function), "args": args or {}}})
    return out if out.get("test") else out.get("result")


def writeback(action: str, rows: list[dict], idempotency_key: str, note: str = "") -> dict:
    """Hand rows to a write-back a workspace admin defined on this app (define_app_writeback): a function or a pipeline that
    changes a source system. Call it from a button. `idempotency_key` names this change (say "close-2026-12-" and the row's
    id): the same key and rows again don't write twice. Returns {"status", "request_id", "url", "result", "error", …};
    status "waiting": somebody approves it in Studio first (the url); "running": a pipeline was
    started and is still at it (the same key and rows again say how it went); "done"; "failed" (error says why). In a try-out the
    rows are checked and nothing is written."""
    return _ask({"cap": _capability(), "writeback": {"action": str(action), "rows": list(rows), "idempotency_key": str(idempotency_key),
                                                     "note": str(note or "")}})


GEO_DIR = "/opt/apps/geo"
GEO = {"us-states": ("us-states.json", "states"), "world-countries": ("world-countries.json", "countries")}


def geo(name: str = "us-states") -> dict:
    """Outlines to draw under points (apps have no network, so no map tiles), shipped with the platform, as a GeoJSON
    FeatureCollection (each feature's properties.name: the state or country): "us-states" (US Census 1:10m) or
    "world-countries" (Natural Earth 1:110m). With Altair:

        states = alt.Chart(alt.Data(values=poldrix_app.geo("us-states")["features"])).mark_geoshape(fill="#F3F5F8", stroke="#C9CFD6")
        dots = alt.Chart(df).mark_circle().encode(longitude="longitude:Q", latitude="latitude:Q")
        st.altair_chart(alt.layer(states, dots).project(type="albersUsa"), use_container_width=True)

    Plotly and pydeck take the same GeoJSON."""
    if name not in GEO:
        raise AppError(f"No outlines called {name!r}: {', '.join(GEO)}.")
    if name not in _geo_cache:
        with open(os.path.join(GEO_DIR, GEO[name][0])) as f:
            _geo_cache[name] = topojson_features(json.load(f), GEO[name][1])
    return _geo_cache[name]


_geo_cache: dict[str, dict] = {}


def topojson_features(topo: dict, obj: str) -> dict:
    """A TopoJSON object as a GeoJSON FeatureCollection (arcs decoded, quantized positions transformed; Vega doesn't take
    TopoJSON inline, only from a URL, and apps have none)."""
    t = topo.get("transform")
    sx, sy, tx, ty = (*t["scale"], *t["translate"]) if t else (1, 1, 0, 0)
    arcs = []
    for arc in topo["arcs"]:
        x = y = 0
        pts = []
        for p in arc:
            if t:
                x, y = x + p[0], y + p[1]
                pts.append([x * sx + tx, y * sy + ty])
            else:
                pts.append([p[0], p[1]])
        arcs.append(pts)

    def ring(ids):
        out = []
        for i in ids:
            a = arcs[i] if i >= 0 else arcs[~i][::-1]
            out.extend(a if not out else a[1:])
        return out

    def geometry(g):
        k, a = g.get("type"), g.get("arcs")
        if k == "Polygon":
            return {"type": k, "coordinates": [ring(r) for r in a]}
        if k == "MultiPolygon":
            return {"type": k, "coordinates": [[ring(r) for r in p] for p in a]}
        if k == "LineString":
            return {"type": k, "coordinates": ring(a)}
        if k == "MultiLineString":
            return {"type": k, "coordinates": [ring(r) for r in a]}
        if k in ("Point", "MultiPoint"):
            return {"type": k, "coordinates": g.get("coordinates")}
        return None
    geoms = topo["objects"][obj].get("geometries", [topo["objects"][obj]])
    return {"type": "FeatureCollection", "features": [
        {"type": "Feature", "id": g.get("id"), "properties": g.get("properties") or {}, "geometry": geometry(g)} for g in geoms]}


def viewer() -> dict:
    """Who is viewing: {"username", "name"}."""
    return _ask({"cap": _capability(), "who": True})


def brand() -> dict | None:
    """The workspace's brand, or None: {"name", "primary", "palette": [colours], "logo": path or None, "icon": path or None,
    "rules": the brand's rules for reports and numbers}. Studio writes it next to app.py (brand/), with the brand's theme."""
    here = os.path.join(os.getcwd(), "brand")
    try:
        with open(os.path.join(here, "brand.json")) as f:
            b = json.load(f)
    except (OSError, ValueError):
        return None
    if not isinstance(b, dict):
        return None

    def file(name):
        p = os.path.join(here, name)
        return p if os.path.isfile(p) else None
    return {"name": str(b.get("name") or ""), "primary": str(b.get("primary") or ""), "palette": [str(c) for c in b.get("palette") or []],
            "logo": file("logo.svg"), "icon": file("icon.svg"), "rules": str(b.get("rules") or "")}

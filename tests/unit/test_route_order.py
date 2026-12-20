"""No route is hidden behind an earlier one with a parameter in its place: POST /w/{pid}/models/{mid} once caught
/w/{pid}/models/ossie (and refused it: 'ossie' isn't a number), so the Ossie import form never reached its handler."""
from starlette.routing import Match

from app import main

PID = "01a22433-3b99-7224-8ad0-cf9b30ccaa2b"


def _routes():
    """Every route in the order FastAPI tries them (included routers' routes in their place)."""
    from fastapi.routing import iter_route_contexts
    out = []
    for c in iter_route_contexts(main.app.routes):
        r = getattr(c, "original_route", c)
        if getattr(r, "methods", None) and hasattr(r, "matches"):
            out.append(r)
    return out


def test_there_are_routes_to_check():
    assert len(_routes()) > 400


def test_every_fixed_path_reaches_its_own_route():
    routes = _routes()
    hidden = []
    for i, r in enumerate(routes):
        if "{" in r.path.replace("{pid}", "").replace("{catalog}", ""):
            continue                                   # (only paths whose other parts are fixed words)
        path = r.path.replace("{pid}", PID).replace("{catalog}", "lh")
        for m in sorted(r.methods):
            scope = {"type": "http", "path": path, "method": m}
            for earlier in routes[:i]:
                got, _ = earlier.matches(scope)
                if got == Match.FULL and earlier.path != r.path:
                    hidden.append(f"{m} {r.path} is caught by {earlier.path}")
                    break
    assert not hidden, hidden


def test_the_ossie_import_reaches_its_route():
    scope = {"type": "http", "path": f"/w/{PID}/models/ossie", "method": "POST"}
    first = next(r for r in _routes() if r.matches(scope)[0] == Match.FULL)
    assert first.path == "/w/{pid}/models/ossie"

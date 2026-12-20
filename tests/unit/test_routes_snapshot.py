"""Studio's routes, in the order FastAPI tries them, stay as they are (a safety net while main.py is split into routers in
app/web/: a route lost, renamed or moved behind another one that now catches its URLs shows here). The first run writes
fixtures/routes.json; after that a run compares. A route added or changed on purpose: delete the file and run once more."""
import json
from pathlib import Path

SNAPSHOT = Path(__file__).parent / "fixtures" / "routes.json"


def _routes():
    """[methods, path, endpoint's name] of every route, the included routers' ones in their place (FastAPI keeps those
    as one entry per router in app.routes)."""
    from fastapi.routing import iter_route_contexts
    from app import main
    out = []
    for r in iter_route_contexts(main.app.routes):
        endpoint = getattr(r, "endpoint", None)
        out.append([sorted(getattr(r, "methods", None) or []), getattr(r, "path", ""),
                    getattr(endpoint, "__name__", type(r.original_route).__name__)])
    return out


def test_routes_are_unchanged():
    now = _routes()
    if not SNAPSHOT.exists():
        SNAPSHOT.parent.mkdir(exist_ok=True)
        SNAPSHOT.write_text(json.dumps(now, indent=0) + "\n")
    assert now == json.loads(SNAPSHOT.read_text())

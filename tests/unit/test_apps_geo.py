"""poldrix_app.geo: map outlines shipped with the apps image (no network), as GeoJSON decoded from TopoJSON."""
import importlib.util
import json
from support import repo_path

ROOT = repo_path("images/apps")


def _poldrix_app():
    spec = importlib.util.spec_from_file_location("poldrix_app_alone", ROOT / "poldrix_app.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    m.GEO_DIR = str(ROOT / "geo")
    return m


def test_decodes_quantized_arcs_and_reversed_ones():
    m = _poldrix_app()
    topo = {"type": "Topology", "transform": {"scale": [1, 2], "translate": [10, 20]},
            "arcs": [[[0, 0], [1, 0], [0, 1]], [[1, 1], [-1, -1]]],
            "objects": {"x": {"type": "GeometryCollection", "geometries": [
                {"type": "Polygon", "arcs": [[0, 1]], "properties": {"name": "A"}, "id": "1"}]}}}
    fc = m.topojson_features(topo, "x")
    ring = fc["features"][0]["geometry"]["coordinates"][0]
    assert ring == [[10, 20], [11, 20], [11, 22], [10, 20]]            # (arc 1 joins arc 0 without repeating the shared point)
    assert fc["features"][0]["properties"] == {"name": "A"}
    topo["objects"]["x"]["geometries"][0]["arcs"] = [[0, ~1]]
    assert m.topojson_features(topo, "x")["features"][0]["geometry"]["coordinates"][0][-1] == [11, 22]


def test_shipped_outlines():
    m = _poldrix_app()
    us, world = m.geo("us-states"), m.geo("world-countries")
    names = {f["properties"]["name"] for f in us["features"]}
    assert {"California", "Texas", "Alaska", "Hawaii"} <= names and len(us["features"]) >= 50
    assert len(world["features"]) > 150
    lon, lat = us["features"][0]["geometry"]["coordinates"][0][0][0] if us["features"][0]["geometry"]["type"] == "MultiPolygon" \
        else us["features"][0]["geometry"]["coordinates"][0][0]
    assert -180 <= lon <= 180 and -90 <= lat <= 90
    try:
        m.geo("mars")
        assert False
    except m.AppError:
        pass
    assert "us-states.json" in (ROOT / "Dockerfile").read_text() or "COPY geo" in (ROOT / "Dockerfile").read_text()

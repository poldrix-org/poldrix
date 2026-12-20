"""Variable libraries."""
import asyncio
import json

import pytest

from app import db, folders, marks, pipelines as pl, recycle, triggers, variables as v
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="u", name="", token="")
D = {"sets": ["test", "prod"], "variables": [{"name": "host", "type": "string", "value": "dev.x", "values": {"prod": "x", "test": ""}},
                                             {"name": "n", "type": "integer", "value": "3", "values": {"prod": 9}}, {"name": "on", "type": "boolean", "value": "yes"}]}


@pytest.fixture
def lib():
    db.init()
    for m in (pl, v, folders, marks, recycle, triggers):
        m.init()
    for t in ("variable_libraries", "pipelines", "recycle"):
        db.x(f"delete from {t}")
    yield v.save("w", None, "Settings", D, "", U)
    for t in ("variable_libraries", "pipelines", "recycle"):
        db.x(f"delete from {t}")


def test_values_follow_the_active_set(lib):
    assert v.resolved("w") == {"settings": {"host": "dev.x", "n": 3, "on": True}} and v.resolved("other") == {}
    v.save("w", lib, "settings", D, "prod", U)
    assert v.resolved("w")["settings"] == {"host": "x", "n": 9, "on": True}
    v.save("w", lib, "settings", D, "test", U)
    assert v.resolved("w")["settings"]["host"] == "dev.x"


def test_what_is_refused(lib):
    one = lambda **k: {"variables": [{"name": "a", "type": "string", "value": "x", **k}]}
    for d, msg in ((one(name="A b"), "lowercase"), (one(type="date"), "type of"), (one(type="integer", value="x"), "an integer"), (one(type="number", value="nan"), "a number"),
                   ({"variables": one()["variables"] * 2}, "two variables"), ({"sets": ["default"]}, "Value set"), (one(value="x" * 5000), "characters")):
        with pytest.raises(ApiError, match=msg):
            v.clean(d)
    for args in (("w", None, "settings", D, ""), ("w", None, "9x", D, ""), ("w", lib, "settings", D, "nope"), ("other", lib, "zz", D, "")):
        with pytest.raises(ApiError):
            v.save(*args, U)


def test_pipelines_are_checked_against_it(lib):
    step = lambda t: [{"kind": "set", "variable": "x", "value": t}]
    pl.check_templates("w", step("{{ library.settings.host }}"), {"parameters": []})
    for bad in ("{{ library.settings.nope }}", "{{ library.other.host }}"):
        with pytest.raises(ApiError):
            pl.check_templates("w", step(bad), {"parameters": []})
    db.x("insert into pipelines (project_id,name,steps,schedule,created_by,created_at,settings) values (?,?,?,?,?,?,?)", "w", "p", json.dumps(step("{{ library.settings.host }}")), None, "a", 1.0, "{}")
    with pytest.raises(ApiError, match="use this library"):
        recycle.library("w", lib, U)
    db.x("delete from pipelines")
    recycle.library("w", lib, U)
    assert v.resolved("w") == {}
    asyncio.run(recycle.restore(U, "w", recycle.list_for("w")[0]["id"]))
    assert v.resolved("w")["settings"]["n"] == 3

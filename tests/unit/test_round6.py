"""Pages that said something else than what is so: a mirror's schedule, the eventhouses' counts, certified or in a certified product."""
import asyncio
from pathlib import Path

import pytest
from jinja2 import Environment

from app import db, items, status
from app import realtime as rt
from app.services import ApiError

TPL = Path(status.__file__).parent / "templates"


@pytest.fixture
def houses(monkeypatch):
    status._cache.pop("realtime", None)
    db.x("delete from realtime")
    for t in ("a", "b"):
        db.x("insert into realtime (project_id, tag) values (?,?)", f"p-{t}", t)
    yield monkeypatch
    db.x("delete from realtime")
    status._cache.pop("realtime", None)


def test_status_counts_every_eventhouse(houses):
    async def root(database, statements, fetch_last=False):
        return None, [{"ws_a": (2, 2, 3), "ws_b": (1, 0, 0)}[database]]
    houses.setattr(rt, "_root", root)
    assert asyncio.run(status.realtime_activity()) == {"workspaces": 2, "sources": 3, "views": 2, "sinks": 3}


def test_no_count_when_an_eventhouse_doesnt_answer(houses):
    async def root(database, statements, fetch_last=False):
        if database == "ws_b":
            raise ApiError("down")
        return None, [(2, 2, 3)]
    houses.setattr(rt, "_root", root)
    assert asyncio.run(status.realtime_activity()) == {"workspaces": 2}


def test_a_mirror_says_what_its_schedule_is():
    p = {"schedule": "*/5 * * * *", "settings": {"schedules": [{"cron": "*/5 * * * *", "tz": "", "start": "", "end": "", "on": False}]}}
    assert items._when(p) == "schedule off: every 5 minutes"
    line = next(x for x in (TPL / "sqldb.html").read_text().splitlines() if "Mirrored:" in x)
    env = Environment()
    env.filters["ts"] = str
    said = env.from_string(line + "{% endif %}").render(mirror=4, P="p", d={"name": "ops"}, mirror_when="schedule off: every 5 minutes", mirror_run={"run_id": "r", "start": "11:45", "status": "success"})
    assert "schedule off: every 5 minutes." in said and "11:45" in said and "follow every" not in said


@pytest.mark.parametrize("own,ok,words", [(1, 1, "1 of 3 certified)"), (0, 2, "2 of 3 in a certified product)"), (1, 2, "2 of 3 certified or in a certified product)")])
def test_an_agents_tables_are_counted_in_the_words_of_their_labels(own, ok, words):
    line = next(x for x in (TPL / "agent.html").read_text().splitlines() if 'class="agent-tgroup-name"' in x)
    small = line[line.index("({{ g.ok"):line.index("</small>")]
    assert Environment().from_string(small).render(g={"ok": ok, "own": own, "rows": [1, 2, 3]}) == "(" + words

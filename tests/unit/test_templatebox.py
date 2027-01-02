"""People's templates are filled in by a process of their own, with its own memory and time (templatebox.py)."""
import asyncio
import datetime
import decimal
import time

import pytest

from app import pipeline_templates as T, templatebox as box

HUGE = ["{{ 'a'|center(9000000000)|length }}", "{{ 'a'.ljust(9000000000)|length }}", "{{ '{:>9000000000}'.format(1)|length }}",
        "{{ '%9000000000d'|format(1)|length }}", "{{ '\\t'.expandtabs(9000000000)|length }}", "{{ 'a\\na'|indent(9000000000)|length }}",
        "{% set ns = namespace(s='ab') %}{% for i in range(60) %}{% set ns.s = ns.s ~ ns.s %}{% endfor %}{{ ns.s|length }}"]


@pytest.mark.parametrize("text", HUGE)
def test_what_makes_something_huge_is_refused(text):
    t = time.monotonic()
    with pytest.raises(T.TemplateProblem):
        box.check_step({"kind": "sql", "sql": text}, {}, {}, "Step 1")
    with pytest.raises(T.TemplateProblem):
        box.render(text, {"count": 1}, "parameter a")
    assert time.monotonic() - t < 9
    assert box.render("{{ count + 1 }}", {"count": 1}) == "2"                # (and the next one goes)


def test_finding_names_works_out_nothing_huge():
    try:
        assert box.names(HUGE[0]) == set()
    except T.TemplateProblem:
        pass
    assert box.names("{{ a }} {{ b.c }}") == {"a", "b"}


def test_what_goes_on_for_ever_is_stopped_and_a_request_waits_only_so_long(monkeypatch):
    monkeypatch.setattr(box, "SECONDS", 0.5)
    monkeypatch.setattr(box, "IN_ALL", 1.2)
    loop = "{% for a in range(99999) %}{% for b in range(99999) %}{% endfor %}{% endfor %}"

    async def request():
        t = time.monotonic()
        for _ in range(50):
            with pytest.raises(T.TemplateProblem, match="long"):
                box.render(loop, {}, "x")
        return time.monotonic() - t
    assert asyncio.run(request()) < 6


def test_values_arrive_as_they_are():
    ctx = {"rows": [{"d": datetime.date(2027, 1, 2), "n": decimal.Decimal("1.50"), "s": "é'"}]}
    assert box.render("{{ rows[0].d.year }} {{ rows[0].n * 2 }} {{ rows[0].s | sql }}", ctx) == "2027 3.00 'é'''"
    assert box.render("{{ x }}", {"x": lambda: 1}).startswith("<function") and box.render("no template", {}) == "no template"


def test_problems_read_as_before():
    with pytest.raises(T.TemplateProblem, match="Step 1, sql: 'typo' is undefined"):
        box.check_step({"kind": "sql", "sql": "{{ typo }}"}, {}, {}, "Step 1")
    got = box.check_step({"kind": "sql", "sql": "{{ region }} {{ steps.a.rows }} {{ library.l.v }}", "parameters": '{"p": "{{ run_date }}", "n": 1}'},
                         {"region": "EU"}, {"l": {"v": 3}}, "Step 1")
    assert got["sql"] == "EU 1 3" and got["parameters"] == '{"p": "2026-01-01", "n": 1}'


def test_it_knows_nothing_of_studios(monkeypatch):
    monkeypatch.setenv("STUDIO_SECRET", "s")
    box._box.stop()
    box.render("{{ 1 }}", {})
    with open(f"/proc/{box._box.p.pid}/environ", "rb") as f:
        assert b"STUDIO_SECRET" not in f.read()


def test_one_workspaces_slow_templates_are_nobody_elses_wait(monkeypatch):
    """The scheduler fills in every workspace's templates in one task."""
    monkeypatch.setattr(box, "SECONDS", 0.5)
    monkeypatch.setattr(box, "IN_ALL", 0.9)
    loop = "{% for a in range(99999) %}{% for b in range(99999) %}{% endfor %}{% endfor %}"

    async def tick():
        for _ in range(5):
            with pytest.raises(T.TemplateProblem):
                box.render(loop, {}, "x", "ws-slow")
        assert box.render("{{ count }}", {"count": 3}, "x", "ws-other") == "3"
        with pytest.raises(T.TemplateProblem, match="this workspace's templates"):
            box.render("{{ count }}", {"count": 3}, "x", "ws-slow")
    asyncio.run(tick())
    with pytest.raises(T.TemplateProblem, match="this workspace's templates"):            # (nor does a new request start afresh)
        box.render("{{ 1 }}", {}, "x", "ws-slow")


def test_when_it_cant_start(monkeypatch):
    b = box._Box()
    monkeypatch.setattr(b, "_start", lambda: (_ for _ in ()).throw(TimeoutError()))
    assert "try again" in b.ask(b"", 1)[0]["problem"]

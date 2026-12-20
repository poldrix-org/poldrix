"""A Quality checks step in warn mode with nothing to check warns and goes on (its tables may have moved to another
workspace, e.g. a hand-over); without warn mode it still fails, since a step that checks nothing is a mistake to see."""
import asyncio

import pytest
from fastapi import HTTPException

from app import api, lakefiles, nbstore, quality
from support import repo_path


class U:
    username, sub, name = "pipeline", "s-p", "Pipeline"


@pytest.fixture
def empty(monkeypatch):
    monkeypatch.setattr(lakefiles, "project_of", lambda catalog: "w")

    async def access(user, pid):
        return True, True
    monkeypatch.setattr(nbstore, "access", access)

    async def nothing(*a, **k):
        raise quality.NoChecks("No table of silver has quality checks.")
    monkeypatch.setattr(quality, "run_lakehouse", nothing)


def test_warn_mode_with_nothing_to_check_warns(empty):
    out = asyncio.run(api.run_quality("silver", {"mode": "warn"}, U))
    assert out == {"tables": [], "warning": "No table of silver has quality checks. Nothing was checked."}


def test_without_warn_mode_nothing_to_check_still_fails(empty):
    for mode in ("", "quarantine"):
        with pytest.raises(HTTPException) as e:
            asyncio.run(api.run_quality("silver", {"mode": mode}, U))
        assert e.value.status_code == 400 and "has quality checks" in e.value.detail


def test_the_runner_logs_the_warning():
    src = repo_path("images/pipelines/poldrix_pipelines/__init__.py").read_text()
    body = src[src.index("def _run_quality("):src.index("AI_PER_RUN")]
    assert 'r.json().get("warning")' in body and "context.log.warning" in body

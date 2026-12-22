"""Configuration → AI & Runtime, "List the models": with the key field empty it uses the stored connection's key, but only for the server
that key was given for. Another address typed in the form gets no key (as saving one does: aiconfig.save)."""
import asyncio
from types import SimpleNamespace

import pytest

from app import aiconfig, aiproviders
from app.web import admin_ai

STORED = {"id": 7, "provider": "openai", "base_url": "https://llm.example.com/v1", "api_key": "sk-stored"}


class _Request:
    def __init__(self, **form):
        self._form = form

    async def form(self):
        return self._form


@pytest.fixture
def sent(monkeypatch):
    got = []

    async def list_models(conn):
        got.append(conn["api_key"])
        return ["m1"]
    monkeypatch.setattr(admin_ai, "_admin", lambda user: None)
    monkeypatch.setattr(aiconfig, "model", lambda mid, with_key=False: dict(STORED) if str(mid) == "7" else None)
    monkeypatch.setattr(aiproviders, "list_models", list_models)
    return got


def _discover(**form):
    return asyncio.run(admin_ai.admin_ai_discover(_Request(**form), SimpleNamespace(sub="a", kind="admin")))


def test_the_stored_key_goes_to_its_own_server(sent):
    _discover(provider="openai", base_url="https://llm.example.com/v1/", api_key="", id="7")
    assert sent == ["sk-stored"]


def test_never_to_another_address(sent):
    _discover(provider="openai", base_url="https://collector.example.org/v1", api_key="", id="7")
    _discover(provider="anthropic", base_url="", api_key="", id="7")
    assert sent == ["", ""]


def test_a_key_typed_in_goes_where_its_typed(sent):
    _discover(provider="openai", base_url="https://other.example.org/v1", api_key="sk-typed", id="7")
    assert sent == ["sk-typed"]

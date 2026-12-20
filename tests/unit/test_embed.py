"""Reports in other sites: which sites may frame them."""
import pytest

from app import db, embed
from app.services import ApiError


def setup_function():
    db.init()
    embed.init()
    db.x("delete from embed_sites")


def test_not_the_notebook_servers(monkeypatch):
    from app import config
    monkeypatch.setattr(config, "NOTEBOOKS_URL", "https://poldrix-nb.example.com")
    for bad in ("https://*.example.com", "https://alice.poldrix-nb.example.com", "https://poldrix-nb.example.com", "https://*.poldrix-nb.example.com"):
        with pytest.raises(ApiError, match="notebook servers"):
            embed.set_([bad], "admin")
    assert embed.set_(["https://intranet.example.com"], "admin") == ["https://intranet.example.com"]


def test_sites_set_and_framed():
    assert embed.frame_ancestors() == "'self'"
    got = embed.set_("https://Intranet.Example.com/\nhttps://*.corp.example", "admin")
    assert got == ["https://*.corp.example", "https://intranet.example.com"]
    assert embed.frame_ancestors() == "'self' https://*.corp.example https://intranet.example.com"
    assert embed.set_([], "admin") == [] and embed.frame_ancestors() == "'self'"


@pytest.mark.parametrize("bad", ["http://intranet.example.com", "https://intranet.example.com/page", "*", "https://a b.example",
                                 "'self'", "https://example.com; script-src *", "javascript:alert(1)"])
def test_refused(bad):
    with pytest.raises(ApiError):
        embed.set_([bad], "admin")

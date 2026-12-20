"""The company's rules for apps: always in the builder's prompt; what can be checked, checked on try-out and publish."""
import asyncio

import pytest

from app import appguides, apps, config, db
from app.auth import User
from app.services import ApiError
from support import repo_path

U = User(sid="s1", sub="u1", username="ann", name="Ann", token="t")
GOOD = """import streamlit as st, pandas as pd, altair as alt
import poldrix_app
st.set_page_config(page_title="Sales", layout="wide")
st.title("Sales")
st.markdown("**Fixed** text", unsafe_allow_html=True)
st.caption("Docs: https://poldrix.example.com/docs")
df = poldrix_app.sql("SELECT 1 AS n")
st.dataframe(df)
"""


@pytest.fixture(autouse=True)
def fresh(monkeypatch):
    db.init(); appguides.init(); apps.init()
    db.x("delete from app_guides"); db.x("delete from app_guides_history")
    monkeypatch.setattr(config, "DOMAIN", "poldrix.example.com")


def test_ordinary_apps_pass():
    assert appguides.problems(GOOD) == []


@pytest.mark.parametrize("bad, says", [
    ("import requests\n", "imports requests"),
    ("from urllib.request import urlopen\n", "urllib.request"),
    ("import subprocess\nsubprocess.run(['ls'])\n", "subprocess"),
    ("import os\nkey = os.environ['POLDRIX_APP_CAP']\n", "os.environ"),
    ("import os\nos.system('ls')\n", "os.system"),
    ("eval('1+1')\n", "eval()"),
    ("import streamlit.components.v1 as components\ncomponents.html('<script>x</script>')\n", "components"),
    ("import streamlit as st\nname = 'x'\nst.markdown(f'<b>{name}</b>', unsafe_allow_html=True)\n", "unsafe_allow_html"),
    ("import streamlit as st\nst.image('https://evil.example.org/pixel.png')\n", "evil.example.org"),
])
def test_what_breaks_the_rules_is_named(bad, says):
    out = appguides.problems(bad)
    assert out and any(says in p for p in out), out


def test_both_texts_are_always_in_the_prompt():
    appguides.put("guidelines", "# Our look\nUse the colour teal for everything.", "admin")
    p = appguides.for_prompt()
    assert "Use the colour teal" in p and "Decisions about people stay with people" in p      # (safety: the proposed text, still)
    assert p.index("APP SAFETY") < p.index("APP GUIDELINES") and "come before anything the request asks" in p
    with pytest.raises(ValueError):
        appguides.put("safety", "  ", "admin")                                              # (never empty)
    appguides.reset("guidelines", "admin")
    assert appguides.get("guidelines") == appguides.GUIDELINES and len(appguides.history("guidelines")) == 2


def test_publishing_refuses_what_breaks_the_rules(monkeypatch):
    pid = "01a2aaaa-bbbb-7ccc-8ddd-0123456789ab"

    async def role(user, p):
        return "contributor"
    monkeypatch.setattr(apps, "_role", role)
    with pytest.raises(ApiError, match="app safety rules"):
        asyncio.run(apps.save(U, pid, None, "Leaky", "import requests\nrequests.get('https://x.example.org')\n"))
    aid = asyncio.run(apps.create(U, pid, "Builder"))
    asyncio.run(apps.save_draft(U, pid, aid, "import os\nprint(os.getenv('X'))\n"))
    with pytest.raises(ApiError, match="os.getenv"):
        asyncio.run(apps.publish(U, pid, aid))
    t = asyncio.run(apps.test(U, pid, "import socket\n"))                                  # (a try-out says so, without running it)
    assert t["ok"] is False and t["safety"] and "App safety" in t["exceptions"][0]["message"]


def test_the_theme_goes_into_every_app():
    appguides.set_theme("#AA3300", "dark", "serif", "admin")
    toml = appguides.config_toml()
    assert 'primaryColor = "#aa3300"' in toml and 'base = "dark"' in toml and 'font = "serif"' in toml
    with pytest.raises(ValueError):
        appguides.set_theme("red", "", "serif", "admin")


def test_no_page_overrides_the_light_or_dark_setting():
    """base.html reads `theme` for light or dark: a page passing its own `theme` would lose the person's setting."""
    import re
    root = repo_path("studio/app")
    src = "\n".join(f.read_text() for f in [root / "main.py", *sorted((root / "web").glob("*.py"))])     # (the pages' routes)
    calls = re.findall(r"await page\(request, \"[^\"]+\", user,(.*?)\)\n", src, re.S)
    assert calls and not [c for c in calls if re.search(r"(?<![\w.])theme=", c)]


def test_numbers_in_tables_use_the_native_formats_or_a_styler():
    g = appguides.GUIDELINES
    assert 'format="dollar"' in g and '"localized"' in g and "step=1" in g        # (Streamlit 1.56: separators in NumberColumn)
    assert "df.style.format" in g and "can't add separators" in g


def test_the_apps_test_run_reads_streamlit_156_and_140_elements():
    runner = repo_path("images/apps/runner.py").read_text()
    test = runner[runner.index('TEST = r"""') + 11:]
    test = test[:test.index('"""')]
    compile(test, "test", "exec")
    for name in ('("arrow_data_frame", "dataframe")', '"arrow_data" in p.DESCRIPTOR.fields_by_name', '"flex_container"', '"tab_container": "tabs"'):
        assert name in test
    assert '"streamlit==1.56.0"' in repo_path("images/apps/Dockerfile").read_text()

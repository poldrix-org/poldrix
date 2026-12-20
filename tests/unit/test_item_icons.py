"""Every item type has its icon: a symbol (templates/_macros.html icon) and a colour behind it (static/style.css .ico.<type>),
or the New item menu and the lists show a white symbol on nothing."""
import re
from support import repo_path

APP = repo_path("studio/app")


def test_every_item_type_has_a_symbol_and_a_colour():
    from app import items
    macros = (APP / "templates/_macros.html").read_text()
    css = (APP / "static/style.css").read_text()
    missing = []
    for t in items.TYPES:
        cls = "webapp" if t == "app" else t
        if f"type == '{t}'" not in macros:
            missing.append(f"{t}: no symbol")
        if not re.search(r"\.ico\." + cls + r"\b[^{]*\{[^}]*background", css):
            missing.append(f"{t}: no colour")
    assert not missing, missing


def test_contents_most_important_first_in_words():
    from app import items
    assert items._plural("Lakehouse", 3) == "lakehouses" and items._plural("SQL database", 2) == "SQL databases"
    assert items._plural("Variable library", 2) == "variable libraries" and items._plural("User data functions", 4) == "user data functions"
    assert items._plural("App", 1) == "app"
    assert items.CONTENT_ORDER[:3] == ("lakehouse", "sqldb", "pipeline")


def test_every_recent_tab_has_its_icon():
    # a page that puts itself in Recent tabs (<meta name="poldrix-item"> with a type) needs that type in base.html's
    # oi-icons list, or its tab shows no icon
    base = (APP / "templates/base.html").read_text()
    listed = set(re.findall(r"'([a-z]+)'", re.search(r'id="oi-icons">\{% for t in \[([^\]]*)\]', base).group(1)))
    used = set()
    for f in (APP / "templates").glob("*.html"):
        for meta in re.findall(r'name="poldrix-item" content=\'\{\{ \{"type": (.*?), "title"', f.read_text()):
            used |= set(re.findall(r"'([a-z]+)'", meta))
    used |= {"experiment", "model"}                       # (ml.html: its type is the page's kind)
    assert used - listed == set(), used - listed

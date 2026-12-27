"""AI documentation drafts: only what's asked, only real glossary terms, and who decides."""
from app import aidocs


def test_parse_keeps_only_asked_columns_and_real_terms():
    text = 'Sure! {"description": "One row per order.", "columns": {"amount": {"description": "Order total in EUR", "term": "revenue"},' \
           ' "secret": {"description": "x"}, "id": {"description": "", "term": "Made-up term"}}}'
    desc, cols = aidocs._parse(text, ["amount", "id"], {"Revenue": 7})
    assert desc == "One row per order."
    assert cols == {"amount": ("Order total in EUR", 7)}       # (not a column nobody asked for; no invented term)


def test_who_decides():
    p = {"write": True, "domain_roles": set(), "member": True}
    assert aidocs.may_decide(p, {"owner_sub": "o"}, "o")
    assert not aidocs.may_decide(p, {"owner_sub": "o"}, "someone")          # (a contributor, but the table has an owner)
    assert aidocs.may_decide({**p, "domain_roles": {"steward"}}, {"owner_sub": "o"}, "someone")
    assert aidocs.may_decide(p, {}, "someone")                              # (nobody owns it: who may describe it decides)
    assert not aidocs.may_decide({**p, "write": False, "member": False}, {}, "someone")


def test_accepting_drafts_draws_the_description_and_columns_again():
    """Accepted drafts become the description and the columns' descriptions: saving the decisions must redraw those sections,
    not only the drafts (they stayed empty on screen until a reload)."""
    import re
    from pathlib import Path
    src = (Path(aidocs.__file__).parent / "templates" / "_gov_table.html").read_text()
    form = re.search(r'<form [^>]*hx-post="\{\{ base \}\}/drafts"[^>]*>', src).group(0)
    also = re.search(r"hx\('drafts', '([^']*)'\)", form).group(1)
    assert "#gov-about" in also and "#gov-columns" in also
    assert re.search(r'hx-select-oob="#gov-facts,#gov-said-sr:innerHTML\{\{ also \}\}[^"]*"', src)

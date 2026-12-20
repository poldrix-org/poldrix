"""Long dotted names wrap at their dots and underscores (the breakable filter: the lineage tab's boxes)."""
from app.web.common import _breakable


def test_breaks_after_dots_and_underscores_but_not_inside_a_version():
    assert str(_breakable("shop_sales.product_x.dim_item__v1_3")) == "shop_<wbr>sales.<wbr>product_<wbr>x.<wbr>dim_<wbr>item<wbr>__v1_3"


def test_escaped_and_empty():
    assert str(_breakable("a<b>.c")) == "a&lt;b&gt;.<wbr>c"
    assert str(_breakable(None)) == "" and str(_breakable("plain")) == "plain"


def test_a_tiles_letter_skips_the_naming_conventions_prefix():
    from app.web.common import _initial
    assert _initial("app_executive_cockpit") == "E" and _initial("rpt_gold_sales") == "S" and _initial("Care queue") == "C"
    assert _initial("app_") == "A" and _initial("") == "?" and _initial("_x") == "X"

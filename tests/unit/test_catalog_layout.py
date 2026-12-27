"""The catalog: data products a line each above the tables, filters as chips that keep the other filters."""
import html as h
import re

from test_ui_refusals_and_words import _cat_row, _req, _tpl


def product(i, views=2):
    return {**_cat_row("mine", True), "name": "", "schema": "", "mark": None, "product": {"slug": f"p{i}", "id": i, "name": f"Product {i}"},
            "info": {"description": f"What product {i} holds, in full", "owner_name": "Kim", "domain_id": None},
            "views": [{"pid": "mine", "endpoint": "sales", "schema": "product_x", "name": f"v{n}", "lakehouse": "sales", "open": True} for n in range(views)]}


def render(tables, **f):
    f = {**dict.fromkeys(("q", "mark", "tag", "quality", "limited", "private", "dom_filter", "owner", "described"), ""), **f}
    return _tpl().get_template("catalog.html").render(request=_req("/catalog"), user=None, nav_workspaces=[], tables=tables, all_domains=[(3, "Sales")], all_tags=["x"], **f)


def test_products_first_the_rest_behind_show_all():
    page = render([_cat_row("mine", True), *[product(i) for i in range(6)]])
    body = page.split("<tbody>")[1]
    assert "Data products 6" in body and body.index("Product 5") < body.index("gold.<wbr>orders")
    rows = re.findall(r'<tr class="cat-product"[^>]*>', body)
    assert len(rows) == 6 and ["hidden" in r for r in rows] == [False] * 4 + [True] * 2
    assert body.count("What product") == 6 and "2 views" in body
    alone = render([_cat_row("mine", True)])
    assert "Data products" not in alone.split("<tbody>")[1].split("</table>")[0] and 'class="group-row"' not in alone


def test_a_chip_keeps_the_other_filters():
    page = h.unescape(render([], q="a b", owner="me", mark="certified", tag="x"))
    link = next(x for x in re.findall(r'href="(/catalog\?[^"]+)"', page) if "quality=failing" in x)
    assert all(p in link for p in ("owner=me", "mark=certified", "tag=x")) and ("q=a+b" in link or "q=a%20b" in link)
    assert "Endorsement: certified" in page and "More (1)" in page and '<input type="hidden" name="mark" value="certified">' in page
    assert "Nothing matches." in page

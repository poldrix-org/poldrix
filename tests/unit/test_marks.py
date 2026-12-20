import pytest

from app import db, folders, marks as mk
from app.services import ApiError


@pytest.fixture
def m(monkeypatch):
    db.init(); folders.init(); mk.init()
    db.x("delete from item_marks")
    monkeypatch.setattr(mk.lakefiles, "project_of", lambda c: "w" if c == "lh" else "other")
    return mk


def test_who_may_do_what(m):
    assert m.save("w", "notebook:a.ipynb", "promoted", "Sales, gold , sales", "ann", False)["tags"] == ["sales", "gold"]
    with pytest.raises(ApiError, match="admins certify"):
        m.save("w", "notebook:a.ipynb", "certified", "", "ann", False)
    m.save("w", "notebook:a.ipynb", "certified", "gold", "boss", True)
    for state, tags in (("", ""), ("promoted", "gold"), ("certified", "gold, x")):
        with pytest.raises(ApiError, match="admins certify"):
            m.save("w", "notebook:a.ipynb", state, tags, "ann", False)
    m.save("w", "notebook:a.ipynb", "certified", "gold", "ann", False)                  # unchanged
    m.save("w", "notebook:a.ipynb", "", "", "boss", True)
    assert m.all_for("w") == {}


def test_refs_and_tags_are_checked(m):
    m.save("w", "table:lh.dbo.t", "promoted", "", "ann", False)
    for ref in ("table:else.dbo.t", "table:lh.t", "nope:x", "notebook:", "folder:1"):
        with pytest.raises(ApiError):
            m.save("w", ref, "promoted", "", "ann", False)
    for tags in ("<b>", "x" * 31, ",".join(f"t{i}" for i in range(11))):
        with pytest.raises(ApiError):
            m.save("w", "query:1", "", tags, "ann", False)
    with pytest.raises(ApiError):
        m.save("w", "query:1", "best", "", "ann", False)


def test_marks_follow_renames_and_deletes(m):
    m.save("w", "notebook:a.ipynb", "promoted", "x", "ann", False)
    folders.renamed("w", "notebook:a.ipynb", "notebook:b.ipynb")
    assert m.get("w", "notebook:b.ipynb")["tags"] == ["x"] and not m.get("w", "notebook:a.ipynb")["state"]
    folders.forget("w", "notebook:b.ipynb")
    assert m.all_for("w") == {}
    m.save("w", "lakehouse:lh", "promoted", "", "ann", False); m.save("w", "table:lh.dbo.t", "promoted", "", "ann", False)
    folders.forget("w", "lakehouse:lh")
    assert m.all_for("w") == {}
    m.save("w", "query:1", "promoted", "", "ann", False)
    folders.forget_workspace("w")
    assert m.all_for("w") == {}


def test_a_products_endorsement_isnt_an_items_mark(m):
    """mark_item (and the item page's mark) never set a data product's certification: that's its domain's to give, and a
    certified product may go public. A product's state changes only through products.certify; its tags may change."""
    from app import products
    products.init()
    db.x("delete from products where id=901")
    db.x("insert into products (id, project_id, name, slug) values (901, 'w', 'Orders', 'orders')")
    for state in ("certified", "promoted"):
        with pytest.raises(ApiError, match="certify_product"):
            m.save("w", "product:901", state, "", "admin-of-w", True)
    assert m.save("w", "product:901", "", "sales", "ann", False)["tags"] == ["sales"]
    m.save("w", "product:901", "certified", "sales", "dana", True, reason="Reconciled", product_ok=True)
    with pytest.raises(ApiError, match="certify_product"):
        m.save("w", "product:901", "", "sales", "admin-of-w", True)                  # (nor taken off: it'd stay public)
    assert m.get("w", "product:901")["state"] == "certified"
    db.x("delete from products where id=901")

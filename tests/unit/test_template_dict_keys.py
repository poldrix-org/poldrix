"""A lookup row's column named like a dict method (items, keys, values) renders the column's value."""
from app import pipeline_templates as T


def test_row_key_wins_over_dict_method():
    ctx = {"steps": {"x": {"row": {"items": "3 pallets", "keys": "k1", "name": "a"}}}}
    assert T.render("{{ steps.x.row.items }} / {{ steps.x.row.keys }} / {{ steps.x.row.name }}", ctx) == "3 pallets / k1 / a"


def test_dict_methods_still_work_without_such_key():
    assert T.render("{% for k, v in d.items() %}{{ k }}={{ v }}{% endfor %}", {"d": {"a": 1}}) == "a=1"


def test_sandbox_still_blocks_private_attributes():
    import pytest
    with pytest.raises(Exception):
        T.render("{{ d.__class__.__mro__ }}", {"d": {}})

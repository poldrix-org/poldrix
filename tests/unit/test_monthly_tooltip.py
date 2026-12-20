"""A monthly chart's tooltip says the month: Superset's smart dates showed only "2020" for January 2020."""
from app.reports import monthly_tooltip


def test_a_monthly_chart_gets_a_month_and_year_tooltip():
    assert monthly_tooltip({"x_axis": "month", "time_grain_sqla": "P1M"})["tooltip_time_format"] == "%b %Y"


def test_other_grains_and_given_formats_are_kept():
    daily = {"x_axis": "ts", "time_grain_sqla": "P1D"}
    assert monthly_tooltip(daily) == daily
    own = {"x_axis": "ts", "time_grain_sqla": "P1M", "tooltip_time_format": "%Y-%m"}
    assert monthly_tooltip(own) == own
    assert monthly_tooltip({"groupby": ["region"]}) == {"groupby": ["region"]}

"""AutoML from a table (automl.py): what's asked is checked, and the notebook it writes."""
import pytest

from app import automl
from app.services import ApiError

COLS = ["id", "region", "visits", "churned", "signup_at"]


def test_the_request_is_checked():
    d = automl.clean("sales", "silver.Customers", "CHURNED", "auto", "300", "region, visits", "", COLS)
    assert d == {"catalog": "sales", "source": "silver.customers", "target": "churned", "task": "auto", "budget": 300,
                 "features": ["region", "visits"], "model": "customers-churned"}
    assert automl.clean("sales", "silver.c", "visits", "regression", 60, "", "visits model", COLS)["features"] == []
    for args, says in [(("nope",), "column to predict"), (("churned", "guess"), "Let it decide"), (("churned", "auto", "7"), "1 minute"),
                       (("churned", "auto", "300", "height"), "no column"), (("churned", "auto", "300", "", "bad/name"), "model's name")]:
        a = list(args) + ["auto", "300", "", ""][len(args) - 1:]
        with pytest.raises(ApiError, match=says):
            automl.clean("sales", "silver.c", *a[:5], COLS)
    with pytest.raises(ApiError, match="schema"):
        automl.clean("sales", "customers", "churned", "auto", 300, "", "", COLS)


def test_what_kind_of_prediction():
    assert automl.guess_task("varchar") == "classification" and automl.guess_task("boolean") == "classification"
    assert automl.guess_task("double") == "regression" and automl.guess_task("bigint", distinct=3) == "classification"


def test_the_notebook():
    d = automl.clean("sales", "silver.customers", "churned", "classification", 900, "", "churn", COLS)
    cells = automl.cells("Sales", d)
    code = "\n".join(c["source"] for c in cells if c["type"] == "code")
    assert 'poldrix.mlflow("churn", workspace="Sales")' in code and 'TABLE = "sales.silver.customers"' in code
    assert "TIME_BUDGET = 900" in code and 'registered_model_name=MODEL' in code and "FEATURES = None" in code
    compile(code.replace("display(", "print("), "nb", "exec")                    # (valid Python)

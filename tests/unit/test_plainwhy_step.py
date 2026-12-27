"""Monitor's reason of a pipeline that failed: what went wrong in the step, not only the step's name."""
import pytest

from app import plainwhy

TRACE = "\n".join(["failed: load", "load: nb_bronze_weather.ipynb failed: ", "-" * 40, 'Exception encountered at "In [4]":', "gaierror      Traceback (most recent call last)",
                   "File /opt/conda/urllib3/connection.py:204, in HTTPConnection._new_conn(self)", "ConnectionError: api.example.org can't be reached"])


@pytest.mark.parametrize("text,said", [
    ("failed: step1\nstep1: line 1:65: Table 'sales.gold.price_lists' does not exist", "Table sales.gold.price_lists doesn't exist"),
    ("failed: load_prices\nload_prices: line 3:1: Column 'x' cannot be resolved", "load_prices: Column 'x' cannot be resolved"),
    ("failed: c\nc: bronze.at has no column nope, so there's no telling what's new", "c: bronze.at has no column nope, so there's no telling what's new"),
    ("failed: fetch\nfetch: HTTPError: 503 Server Error: Service Unavailable for url: https://example.org/a", "fetch: HTTPError: 503 Server Error: Service Unavailable for url: https://example.org/a"),
    (TRACE, "load: ConnectionError: api.example.org can't be reached"),
    ("failed: load, check\nload: nb_a.ipynb failed: \nsomething odd\ncheck: nb_b.ipynb failed: \nValueError: of the other step", "load: nb_a.ipynb failed"),
    ("failed: a, b\na: 'dict object' has no attribute 'x'\nb: too late", "a: 'dict object' has no attribute 'x'"),
    ("failed: step1", "failed: step1"),
    ("The run's container stopped (out of memory)", "The run's container stopped (out of memory)"),
    ("The run was lost\nstep1: later", "The run was lost"),
    ("", ""), (None, "")])
def test_what_went_wrong_in_one_line(text, said):
    assert plainwhy.step(text) == said

"""write_notebook keeps a cell's tags, so a run's parameters override the cell tagged "parameters"."""
import pytest

pytest.importorskip("mcp")
from app import mcp_server as m  # noqa: E402


def test_tags_are_kept_from_either_place():
    a = m._cell({"type": "code", "source": "n = 20", "tags": ["parameters"]})
    b = m._cell({"type": "code", "source": "n = 20", "metadata": {"tags": ["parameters"], "collapsed": True}})
    assert a["metadata"]["tags"] == ["parameters"]
    assert b["metadata"] == {"tags": ["parameters"], "collapsed": True}


def test_a_cell_without_tags_has_empty_metadata():
    assert m._cell({"type": "markdown", "source": "# x"})["metadata"] == {}
    assert m._cell({"type": "sql", "source": "SELECT 1"})["source"].startswith("%%sql")

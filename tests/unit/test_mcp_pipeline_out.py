"""Pipelines as the MCP tools give them back: the fields kept as JSON text inside (after, cases, parameters, inner) as the
lists and objects they were given as (an MCP client that got JSON text back took the dependencies for broken)."""
import json

from app import mcp_server as m


def test_steps_come_back_as_given():
    inner = [{"name": "one", "kind": "sql", "after": json.dumps([{"step": "x", "on": "success"}])}]
    steps = [{"name": "a", "kind": "sql", "after": None},
             {"name": "b", "kind": "sql", "after": json.dumps([{"step": "a", "on": "success"}])},
             {"name": "loop", "kind": "foreach", "inner": json.dumps(inner)},
             {"name": "pick", "kind": "switch", "cases": json.dumps({"red": [{"name": "r", "kind": "wait"}]})},
             {"name": "api", "kind": "copy", "parameters": json.dumps({"records": "data"})},
             {"name": "odd", "kind": "sql", "after": "not json"}]
    out = m._steps_out(steps)
    assert out[0]["after"] is None and out[1]["after"] == [{"step": "a", "on": "success"}]
    assert out[2]["inner"][0]["after"] == [{"step": "x", "on": "success"}]
    assert out[3]["cases"] == {"red": [{"name": "r", "kind": "wait"}]} and out[4]["parameters"] == {"records": "data"}
    assert out[5]["after"] == "not json" and steps[1]["after"].startswith("[")          # (the stored steps aren't changed)
    assert m._steps_out(None) == []

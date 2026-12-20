"""The runner's calls to Studio wait out a Studio restart (the proxy's 502/503, or no connection), and send nothing
twice that Studio may have acted on (504, read timeouts)."""
import ast
from types import SimpleNamespace

import pytest
import requests as real_requests
from support import repo_path

SRC = repo_path("images/pipelines/poldrix_pipelines/__init__.py")


def _helper(answers, clock):
    sent = []

    def request(method, url, **kw):
        sent.append((method, url))
        a = answers.pop(0)
        if isinstance(a, Exception):
            raise a
        return SimpleNamespace(status_code=a)
    tree = ast.parse(SRC.read_text())
    keep = [n for n in tree.body if (isinstance(n, ast.FunctionDef) and n.name == "_to_studio")
            or (isinstance(n, ast.Assign) and any(getattr(t, "id", "") == "STUDIO_RESTART_WAIT" for t in n.targets))]
    fake_requests = SimpleNamespace(request=request, exceptions=real_requests.exceptions)
    fake_time = SimpleNamespace(monotonic=lambda: clock[0], sleep=lambda s: clock.__setitem__(0, clock[0] + s))
    ns = {"requests": fake_requests, "time": fake_time, "min": min}
    exec(compile(ast.Module(body=keep, type_ignores=[]), "runner", "exec"), ns)
    return ns["_to_studio"], sent


def test_waits_out_a_restart():
    call, sent = _helper([502, real_requests.exceptions.ConnectionError("refused"), 503, 200], [0.0])
    assert call("POST", "https://x/api/v1/a", json={}).status_code == 200
    assert len(sent) == 4


def test_no_retry_when_studio_may_have_acted():
    call, sent = _helper([504], [0.0])
    assert call("POST", "https://x/api/v1/a").status_code == 504 and len(sent) == 1
    call, sent = _helper([real_requests.exceptions.ReadTimeout("slow")], [0.0])
    with pytest.raises(real_requests.exceptions.ReadTimeout):
        call("POST", "https://x/api/v1/a")
    assert len(sent) == 1
    call, sent = _helper([400], [0.0])
    assert call("GET", "https://x/api/v1/a").status_code == 400 and len(sent) == 1


def test_gives_up_after_the_wait():
    call, sent = _helper([502] * 100, [0.0])
    assert call("POST", "https://x/api/v1/a").status_code == 502
    assert 3 < len(sent) < 20

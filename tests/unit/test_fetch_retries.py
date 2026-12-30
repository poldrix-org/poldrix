"""Reads over the network are tried again for about a minute, and only when another try may help (poldrix_pipelines/transient.py)."""
import importlib.util

import pytest
from support import repo_path

spec = importlib.util.spec_from_file_location("transient_f", repo_path("images/pipelines") / "poldrix_pipelines/transient.py")
T = importlib.util.module_from_spec(spec)
spec.loader.exec_module(T)


class Answer(OSError):
    def __init__(self, status):
        self.response = type("R", (), {"status_code": status})()


def failing(times, error):
    calls = []

    def fn():
        calls.append(1)
        if len(calls) <= times:
            raise error
        return "data"
    return fn, calls


def test_a_connection_away_for_a_minute_is_waited_out():
    waits, logs = [], []
    fn, calls = failing(5, ConnectionError("Network is unreachable"))
    assert T.fetch(fn, log=logs.append, label="copy", sleep=waits.append) == "data"
    assert waits == [2, 5, 10, 20, 30] and len(calls) == 6
    assert logs[0] == "copy: ConnectionError: Network is unreachable; trying again in 2 s (attempt 2 of 6)"
    fn, calls = failing(9, ConnectionError("x"))
    with pytest.raises(ConnectionError):
        T.fetch(fn, sleep=lambda s: None)
    assert len(calls) == 6


@pytest.mark.parametrize("error,tries", [(Answer(404), 1), (Answer(403), 1), (ValueError("no scheme"), 1), (PermissionError("x"), 1),
                                         (Answer(503), 2), (Answer(429), 2), (TimeoutError("x"), 2)])
def test_a_definite_no_is_not_asked_again(error, tries):
    fn, calls = failing(1, error)
    if tries == 1:
        with pytest.raises(type(error)):
            T.fetch(fn, sleep=lambda s: None)
    else:
        assert T.fetch(fn, sleep=lambda s: None) == "data"
    assert len(calls) == tries


def test_the_steps_time_limit_ends_it():
    def check():
        raise RuntimeError("took longer than 1 min")
    fn, calls = failing(9, ConnectionError("x"))
    with pytest.raises(RuntimeError):
        T.fetch(fn, check=check, sleep=lambda s: None)
    assert len(calls) == 1

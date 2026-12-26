"""A failed notebook cell's error as the run keeps it: what went wrong first, then where; never a credential."""
import json
import re
import urllib.parse

import pytest

import support

NS = support.runner_functions({"_redact", "_no_credentials", "cell_error"}, {"re": re, "json": json, "urllib": urllib, "_SECRETS": {"s3cr3t/value"}})
_src = support.repo_path(support.RUNNER).read_text()
exec(_src[_src.index("_CREDENTIALS = ["):_src.index("def _no_credentials")], NS)
cell_error = NS["cell_error"]


class CellFailed(Exception):
    def __init__(self, ename, evalue, source="", line=1, count=2, traceback=None):
        super().__init__("a long traceback")
        self.ename, self.evalue, self.source, self.exec_count = ename, evalue, source, count
        self.traceback = traceback if traceback is not None else [
            "\x1b[31m-----\x1b[39m", f"Traceback (most recent call last)\n\x1b[36mCell\x1b[39m\x1b[36m \x1b[39m\x1b[32mIn[{count}]\x1b[39m\x1b[32m, line {line}\x1b[39m\n----> {line} x",
            "File /usr/lib/python3/site-packages/requests/models.py:1026, in raise_for_status(self)", f"{ename}: {evalue}"]


def test_the_message_comes_first_then_the_cell_the_line_and_the_code():
    e = CellFailed("HTTPError", "404 Client Error: Not Found for url: https://example.org/data", "import requests\n\nrr.raise_for_status()  ", 3)
    assert cell_error(e) == "HTTPError: 404 Client Error: Not Found for url: https://example.org/data (cell 2, line 3: rr.raise_for_status())"


def test_a_long_message_is_cut_and_still_says_where():
    text = cell_error(CellFailed("ValueError", "x" * 5000, "y" * 5000))
    assert text.startswith("ValueError: xxx") and "(cell 2, line 1: yyy" in text and len(text) < 560      # (_short keeps 600)


def test_an_error_without_a_message_or_a_known_line():
    assert cell_error(CellFailed("KeyboardInterrupt", "", traceback=[])) == "KeyboardInterrupt (cell 2)"
    assert cell_error(RuntimeError("the kernel died")) == ""


@pytest.mark.parametrize("said, code, gone", [
    ("refused: s3cr3t/value", "x", "s3cr3t"), ("bad url https://h/?q=s3cr3t%2Fvalue", "x", "s3cr3t"),
    ("for url: https://user:hunter22@example.org/x", "x", "hunter22"), ("for url: https://example.org/x?api_key=hunter22&a=1", "x", "hunter22"),
    ("for url: https://example.org/x?key=hunter22", "x", "hunter22"), ("Authorization: Bearer hunter22abc", "x", "hunter22abc"),
    ("x", 'connect(host="db", password="hunter 22")', "hunter"), ("x", "API_TOKEN = 'hunter22'", "hunter22"), ("{'client_secret': 'hunter22'}", "x", "hunter22"),
])
def test_no_credential_ends_up_in_it(said, code, gone):
    text = cell_error(CellFailed("Error", said, code))
    assert gone not in text and "•••" in text


def test_a_secret_is_masked_before_the_text_is_cut():
    text = cell_error(CellFailed("Error", "a" * 332 + "s3cr3t/value"))
    assert "s3cr" not in text

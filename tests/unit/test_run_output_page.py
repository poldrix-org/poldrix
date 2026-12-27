"""A run's executed notebook as a page (runoutput.py): which run it is, how it ended, the results first."""
import re

import nbformat
from nbformat.v4 import new_code_cell, new_markdown_cell, new_notebook, new_output

from app import runoutput


def book(ename="", evalue="", status="failed", traceback="Traceback of it"):
    red = lambda text: new_markdown_cell(text, metadata={"tags": ["papermill-error-cell-tag"]})                 # noqa: E731
    last = new_code_cell("x = 1\nstop()", outputs=[new_output("stream", name="stdout", text="so far")], metadata={"papermill": {"status": status}})
    if ename:
        last.outputs.append(new_output("error", ename=ename, evalue=evalue, traceback=[traceback]))
    cells = [new_markdown_cell("# Load"), new_code_cell("print(1)", outputs=[new_output("stream", name="stdout", text="one row")], metadata={"papermill": {"status": "completed"}}), last]
    if ename:
        cells = [red("An Exception was encountered"), *cells[:2], red("stopped here"), last]
    return nbformat.writes(new_notebook(cells=cells)).encode()


def show(raw, **kw):
    return runoutput.render(raw, **{"name": "nb_load", "run_id": "0123456789ab", "started": "2026-12-26 06:00", "back": "/w/w1/pipelines/3/runs/0123456789ab",
                                    "here": "/w/w1/pipelines/3/runs/0123456789ab/outputs/01-nb_load.ipynb", "notebook": "/w/w1/nb/nb_load.ipynb", **kw})


def test_an_exit_is_not_a_failure():
    page = show(book("NotebookExit", "<b>0</b>"))
    assert '<span class="ok">succeeded</span>' in page and "ended with the value &lt;b&gt;0&lt;/b&gt;" in page
    assert "An Exception was encountered" not in page and "Traceback of it" not in page and "Go to the error" not in page and "so far" in page


def test_an_exit_as_notebooks_record_it():
    """No error text: only the line exit() printed (images/notebook/poldrix.py keeps the traceback out)."""
    nb = nbformat.reads(book().decode(), as_version=4)
    nb.cells[-1].outputs = [new_output("stream", name="stdout", text="loaded\nNotebook exited: '0'\n")]
    page = show(nbformat.writes(nb).encode())
    assert '<span class="ok">succeeded</span>' in page and "ended with the value 0" in page and "Go to the error" not in page
    nb.cells[-1].outputs = [new_output("stream", name="stdout", text="Notebook exited: '0'\nand went on\n")]
    assert '<span class="bad">failed</span>' in show(nbformat.writes(nb).encode())


def test_a_failure_opens_its_cell_and_is_one_click_away():
    page = show(book("ValueError", "no rows"))
    assert '<span class="bad">failed</span>' in page and 'href="#error"' in page and "Traceback of it" in page and "An Exception was encountered" in page
    assert len(re.findall(r"<details[^>]* open", page)) == 1 and re.search(r'<details class="px-code" id="error" open=""><summary>2 lines of code', page)


def test_a_notebook_cut_off_while_a_cell_ran_failed():
    assert '<span class="bad">failed</span>' in show(book(status="running"))
    assert '<span class="ok">succeeded</span>' in show(book(status="completed"))


def test_the_code_on_request_and_the_way_back():
    page = show(book(status="completed"))
    assert page.count('<details class="px-code"') == 2 and "one row" in page and 'href="/w/w1/pipelines/3/runs/0123456789ab"' in page and "Open the notebook" in page
    page = show(book(status="completed"), with_code=True, notebook="")
    assert '<details class="px-code"' not in page and "Open the notebook" not in page and "one row" in page


def test_what_the_run_started_with_is_on_top():
    nb = nbformat.reads(book(status="completed").decode(), as_version=4)
    assert "px-with\">" not in show(nbformat.writes(nb).encode())
    nb.cells.insert(0, new_code_cell("mode = 'all'\nmax_files: int = 3\nthe_day = today()\napi_key = 'abc'", metadata={"tags": ["parameters"]}))
    nb.cells.insert(1, new_code_cell("mode = '<b>recent</b>'", metadata={"tags": ["injected-parameters"]}))
    assert runoutput.parameters(nb) == {"max_files": "3", "api_key": "•••", "mode": "<b>recent</b>"}                # (one that is worked out isn't known here)
    page = show(nbformat.writes(nb).encode())
    assert "With max_files = 3, api_key = •••, mode = &lt;b&gt;recent&lt;/b&gt;</span>" in page
    nb.cells = [new_code_cell("SELECT 1", metadata={"tags": ["parameters"]})]
    nb.metadata["papermill"] = {"parameters": {"day": "2026-12-26"}}
    assert runoutput.parameters(nb) == {"day": "2026-12-26"}

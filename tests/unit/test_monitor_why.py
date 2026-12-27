"""Monitor → runs: why a run failed opens full width in a row just above that run, not in the narrow name cell."""
import re
from datetime import datetime, timezone

from app import monitor as mon


def _req(path):
    from starlette.requests import Request
    return Request({"type": "http", "path": path, "query_string": b"", "headers": [], "scheme": "https", "server": ("poldrix", 443), "method": "GET"})


def _render(runs):
    from app.main import tpl
    t = datetime(2026, 11, 29, 9, 0, tzinfo=timezone.utc).timestamp()
    runs = [{"status": "success", "name": "ok", "type": "pipeline", "kind": "pipeline", "pid": "p", "workspace": "W", "start": t,
             "end": t, "trigger": "manual", "by": "ann", "exists": True, "url": "", "run_id": "r0", "pipeline_id": 1, **r} for r in runs]
    return tpl.get_template("monitor.html").render(
        request=_req("/monitor"), user=None, nav_workspaces=[], view="runs", runs=runs, total=len(runs), all_runs=len(runs), p=0, size=mon.PAGE,
        f={"status": "", "ws": "", "type": "", "range": "7d", "by": "", "q": ""}, workspaces={"p": "W"}, ranges=mon.RANGES,
        types=mon.TYPES, statuses=mon.STATUSES, counts={s: 0 for s in mon.STATUSES}, writable=set(), resumable=set(), back="/monitor", pages=1, first=1, last=len(runs), still=False)


def test_the_reason_opens_in_a_full_width_row_above_its_run():
    h = _render([{"name": "ok"},
                 {"name": "Load sales", "status": "failed", "message": "Table <orders> not found\n" + "x" * 400},
                 {"name": "Nightly", "status": "failed", "run_id": "r9", "pipeline_id": 7}])
    rows = re.findall(r"<tr[^>]*>.*?</tr>", h, re.S)
    body = [r for r in rows if "<th>" not in r]
    assert len(body) == 5                                                    # ok, (why, run) × 2
    why1, run1, why2, run2 = body[1:]
    assert 'class="why-row"' in why1 and "hidden" in why1.split(">", 1)[0] and 'colspan="7"' in why1
    assert "Table &lt;orders&gt; not found" in why1 and "Load sales" in run1 and "Table" not in run1
    assert f'data-why="{re.search(r"id=\"(why-\d+)\"", why1).group(1)}"' in run1   # (the toggle in the run's row opens that one)
    assert 'hx-get="/monitor/error?pid=p&pipeline_id=7&run_id=r9"' in why2 and 'hx-trigger="why-open once"' in why2
    assert "Nightly" in run2 and "why-toggle" in run2


def test_no_reason_no_row():
    h = _render([{"name": "Done"}, {"name": "Lost", "status": "failed", "run_id": "", "pipeline_id": None}])
    assert "why-row" not in h.split("<script>")[0] and "why-toggle" not in h.split("<script>")[0]

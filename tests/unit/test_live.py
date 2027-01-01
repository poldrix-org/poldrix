# SPDX-License-Identifier: AGPL-3.0-only
"""What's busy shows it the same everywhere: a live pill, a ticking time (static/live.js, _macros.html elapsed)."""
import re
import time
from pathlib import Path

APP = Path(__file__).resolve().parents[2] / "studio/app"
if not APP.exists():
    import app
    APP = Path(app.__file__).parent


def _macro(call, **ctx):
    from app.web.common import tpl
    return tpl.env.from_string('{% from "_macros.html" import run_status, elapsed %}{{ ' + call + " }}").render(**ctx)


def test_only_a_running_pill_is_live():
    assert "is-live" in _macro("run_status('running')")
    for s in ("success", "failed", "queued", "canceled"):
        assert "is-live" not in _macro(f"run_status('{s}')"), s


def test_a_timer_says_how_long_and_isnt_read_out_every_second():
    html = _macro("elapsed(t)", t=time.time() - 200)
    assert re.search(r'data-elapsed="20[0-2]"', html) and "3 min 2" in html
    assert 'role="timer"' in html                      # (a timer role isn't announced while it ticks)
    assert _macro("elapsed(none)") == "" and 'data-elapsed="0"' in _macro("elapsed(t)", t=time.time() + 60)


def test_a_background_job_ticks_only_while_it_runs():
    from app.web.common import tpl
    job = {"id": "j1", "title": "Load", "message": "", "url": ""}
    def page(status):
        return tpl.env.get_template("_job.html").render(j={**job, "status": status}, elapsed=75)
    assert "is-live" in page("running") and 'data-elapsed="75"' in page("running")
    assert "is-live" not in page("success") and "data-elapsed" not in page("success") and "1 min 15 s" in page("success")


def test_motion_stops_for_people_who_asked_for_less():
    css = (APP / "static/style.css").read_text()
    block = next(b for b in css.split("@media (prefers-reduced-motion: reduce)")[1:] if ".status.is-live::before" in b[:300])
    assert "animation: none" in block[:300]


def test_the_browser_words_a_time_as_the_server_does():
    import json
    import shutil
    import subprocess
    import pytest
    from app.web.common import _dur
    if not shutil.which("node"):
        pytest.skip("needs node")
    ns = [0, 59, 60, 61, 599, 600, 3599, 3600, 7500, 172799, 172800, 200000]
    got = subprocess.run(["node", "-e", f"const l=require({json.dumps(str(APP / 'static/live.js'))});console.log(JSON.stringify({ns}.map(l.dur)))"],
                         capture_output=True, text=True, timeout=20, check=True).stdout
    assert json.loads(got) == [_dur(n) for n in ns]

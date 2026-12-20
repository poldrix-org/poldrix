"""A restore drill's copy (POLDRIX_DRILL=1, set by a site's drill script): no mail, only the essential background tasks, a banner."""
import asyncio
import os

from app import config, mailer


def test_no_mail_in_a_drill(monkeypatch):
    monkeypatch.setattr(config, "SMTP_HOST", "smtp.example.com")
    assert mailer.enabled()
    monkeypatch.setattr(config, "DRILL", True)
    assert not mailer.enabled()


def _started(monkeypatch, drill: bool) -> set[str]:
    """The modules whose coroutines Studio's startup runs as tasks ("main" for its own)."""
    from fastapi.testclient import TestClient
    from app import main
    started: set[str] = set()
    real = asyncio.create_task

    def watch(coro, *a, **k):
        code = getattr(coro, "cr_code", None)
        if code is not None and "/app/" in code.co_filename:
            started.add(f"{os.path.basename(code.co_filename)[:-3]}.{code.co_name}")
        return real(coro, *a, **k)
    monkeypatch.setattr(config, "DRILL", drill)
    monkeypatch.setattr(asyncio, "create_task", watch)
    with TestClient(main.app):
        pass
    return started


def test_only_essential_background_work_in_a_drill(monkeypatch):
    normal = _started(monkeypatch, False)
    drill = _started(monkeypatch, True)
    assert {"quality.loop", "maintenance.loop", "triggers.loop", "streamjobs.loop", "productwarranty.loop"} <= normal
    assert drill & {"quality.loop", "maintenance.loop", "triggers.loop", "streamjobs.loop", "productwarranty.loop", "privatedata.loop",
                    "insights.loop", "gateway.loop", "subs.loop", "platformalerts.loop"} == set()
    assert {"apps.socket_loop", "wsevents.loop", "reports.sync_at_startup"} <= drill


def test_the_banner():
    from starlette.requests import Request
    from app import main
    req = Request({"type": "http", "path": "/x", "query_string": b"", "headers": [], "scheme": "https", "server": ("poldrix", 443), "method": "GET"})
    assert "Restore drill copy" in main.tpl.get_template("base.html").render(request=req, drill=True, user=None, nav_workspaces=[])
    assert "Restore drill copy" not in main.tpl.get_template("base.html").render(request=req, drill=False, user=None, nav_workspaces=[])

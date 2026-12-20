"""The platform's time zone is what the installation sets (PIPELINES_TIMEZONE), UTC when it sets none: schedules, the night
jobs, the audit log's days, a pipeline run's date and a function's local time all go by it."""
import os
import subprocess
import sys

from support import REPO, repo_path


def _tz(module_dir: str, module: str, env: dict) -> str:
    code = f"import sys; sys.path.insert(0, {module_dir!r}); import {module} as m; print(m.TZ)"
    out = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, timeout=60)
    assert out.returncode == 0, out.stderr
    return out.stdout.strip()


def _env(**more) -> dict:
    env = {k: v for k, v in os.environ.items() if k != "PIPELINES_TIMEZONE"}
    return {**env, **more}


def test_studio_defaults_to_utc_and_follows_the_installation():
    studio = str(REPO / "studio")
    assert _tz(studio, "app.schedules", _env()) == "UTC"
    assert _tz(studio, "app.schedules", _env(PIPELINES_TIMEZONE="")) == "UTC"
    assert _tz(studio, "app.schedules", _env(PIPELINES_TIMEZONE="America/New_York")) == "America/New_York"


def test_the_pipeline_runner_defaults_to_utc_and_takes_studios():
    runner = str(repo_path("images/pipelines"))
    env = _env(POLDRIX_DOMAIN="poldrix.test")
    assert _tz(runner, "poldrix_pipelines", env) == "UTC"
    assert _tz(runner, "poldrix_pipelines", {**env, "PIPELINES_TIMEZONE": "Asia/Tokyo"}) == "Asia/Tokyo"


def test_compose_gives_studio_and_functions_the_installations_zone():
    text = repo_path("compose.yaml").read_text()
    assert "PIPELINES_TIMEZONE: ${PIPELINES_TIMEZONE:-UTC}" in text and "TZ: ${PIPELINES_TIMEZONE:-UTC}" in text
    assert "Amsterdam" not in text

"""What scripts/render_compose.py fills in from the deploying checkout and host: a checkout of a release runs that
release's images (any other checkout :latest, STUDIO_TAG in .env wins), and RisingWave is pinned to the first four CPUs
the host lets Docker use, so the stack starts on a host whose CPUs 0-3 aren't all available."""
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

SCRIPTS = Path("/srv/scripts")
COMPOSE = Path("/srv/compose.yaml")
pytestmark = pytest.mark.skipif(not (SCRIPTS / "render_compose.py").exists(), reason="scripts not mounted")

ENV = {"TLS_MODE": "http", "NOTEBOOKS_USER_SUBDOMAINS": "false"}


def rc():
    sys.path.insert(0, str(SCRIPTS))
    import render_compose
    return render_compose


def _git(repo: Path, *args):
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True,
                   env={**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
                        "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com"})


@pytest.mark.skipif(not shutil.which("git"), reason="no git")
def test_a_release_checkout_runs_its_release_images(tmp_path):
    r = rc()
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "commit", "-q", "--allow-empty", "-m", "one")
    assert r.release(tmp_path) == "latest"                       # (main, between releases)
    _git(tmp_path, "tag", "2026.12.0")
    _git(tmp_path, "tag", "not-a-release")
    assert r.release(tmp_path) == "2026.12.0"
    _git(tmp_path, "tag", "2026.12.1")                           # (two on one commit: the newer)
    assert r.release(tmp_path) == "2026.12.1"
    _git(tmp_path, "commit", "-q", "--allow-empty", "-m", "two")
    assert r.release(tmp_path) == "latest"
    assert r.release(tmp_path / "nowhere") == "latest"


def test_poldrix_images_default_to_the_given_release():
    r = rc()
    text = "    image: ghcr.io/poldrix-org/poldrix-studio:${STUDIO_TAG:-latest}\n    x: ${OTHER:-latest}\n"
    out = r.render(text, env=ENV, tag="2026.12.0")
    assert "poldrix-studio:${STUDIO_TAG:-2026.12.0}" in out and "${OTHER:-latest}" in out


@pytest.mark.skipif(not COMPOSE.exists(), reason="compose.yaml not mounted")
def test_every_poldrix_image_in_the_stack_follows_the_release():
    r = rc()
    out = r.render(COMPOSE.read_text(), root=COMPOSE.parent, env=ENV, tag="2026.12.0", cpus=range(8))
    ours = [l for l in out.splitlines() if "ghcr.io/poldrix-org/poldrix-" in l and not l.lstrip().startswith("#")]
    assert ours and all("${STUDIO_TAG:-2026.12.0}" in l for l in ours), [l for l in ours if "2026.12.0" not in l]
    hub = yaml.safe_load(out)["services"]["jupyterhub"]["environment"]
    assert hub["NOTEBOOK_COLLAB_IMAGE"].endswith("poldrix-notebook-collab:${STUDIO_TAG:-2026.12.0}")


def test_risingwave_cpus_follow_the_host():
    r = rc()
    assert r.cpuset(range(16)) == "0-3"
    assert r.cpuset([0, 1]) == "0-1"                            # (fewer than four: what there is; setup refuses it)
    assert r.cpuset([4, 5, 6, 7, 8]) == "4-7"                   # (a container limited to CPUs 4-8)
    assert r.cpuset({9, 2, 3, 7, 11}) == "2-3,7,9"
    text = '    cpuset: "${RISINGWAVE_CPUSET:-0-3}"\n'
    assert '"${RISINGWAVE_CPUSET:-4-7}"' in r.render(text, env=ENV, tag="x", cpus=[4, 5, 6, 7])
    assert '"${RISINGWAVE_CPUSET:-0-3}"' in r.render(text, env=ENV, tag="x")      # (host unknown: compose's default)


@pytest.mark.skipif(not COMPOSE.exists(), reason="compose.yaml not mounted")
def test_the_stack_pins_risingwave_through_the_setting():
    r = rc()
    out = yaml.safe_load(r.render(COMPOSE.read_text(), root=COMPOSE.parent, env=ENV, tag="x", cpus=[2, 3]))
    assert out["services"]["risingwave"]["cpuset"] == "${RISINGWAVE_CPUSET:-2-3}"

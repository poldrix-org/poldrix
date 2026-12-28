"""Studio's unit tests: no platform needed (no Keycloak, Lakekeeper, Trino or Docker).

How to run them: scripts/check.sh runs them inside the Studio image, with the repository mounted (see support.py for
the layout). From a checkout with Studio's requirements installed, `python -m pytest tests/unit` works the same way.

What every test gets from here:

- A fresh Studio database for each test module (fixture `studio_db`, automatic). A template database with every table
  of every Studio module (each module's init()) is made once per run; each test module works on its own copy, so what
  one module writes, or deletes, never reaches another, and the order modules run in doesn't matter. Tests in the same
  module share their module's copy: a test that needs tables empty of its own module's earlier rows clears them, or asks
  for `fresh_db` (a copy of its own, for that one test). config.DB_PATH and STUDIO_DB point at the copy in use.
- Module state through `monkeypatch` only: `monkeypatch.setattr(module, "name", stand_in)`, `monkeypatch.setitem(...)`.
  pytest puts everything back after the test, also when it fails. Never assign to a module's attribute directly, and
  never make a `pytest.MonkeyPatch()` by hand: a failing test would leave the stand-in for every test after it.
- `support.REPO` and `support.repo_path("deploy/init.sh")`: the repository's files, in a checkout and in check.sh's
  container alike. A missing file fails the test instead of skipping it.
- Stand-ins for what unit tests can't reach (below): nobody is a data-roles reader, everybody has a second factor, a
  data product's views are made like the rest of its SQL. Each module's own tests opt out by name.
"""
import base64
import os
import pkgutil
import importlib
import inspect
import sqlite3
import sys
import tempfile

import pytest

from support import REPO

_tmp = tempfile.mkdtemp(prefix="studio-tests-")
_TEMPLATE = os.path.join(_tmp, "template.db")
os.environ.update({
    "POLDRIX_DOMAIN": "poldrix.test", "STUDIO_CLIENT_SECRET": "x", "STUDIO_HUB_TOKEN": "hub",
    "LAKEKEEPER_S3_ACCESS_KEY": "lk", "LAKEKEEPER_S3_SECRET_KEY": "lks", "TRINO_CLIENT_SECRET": "t",
    "S3_ACCESS_KEY": "s3", "S3_SECRET_KEY": "s3s", "STUDIO_S3_ACCESS_KEY": "st", "STUDIO_S3_SECRET_KEY": "sts", "STUDIO_DB": _TEMPLATE,
    "OPA_DATA_FILE": f"{_tmp}/opa/poldrix/data.json", "STATIC_CATALOGS": '{"lakehouse": "lakehouse"}',
    "STUDIO_KC_SECRET": "kc",
    "STUDIO_ENCRYPTION_KEY": base64.urlsafe_b64encode(b"unit tests only: not a real key!").decode(),   # (a Fernet key: 32 bytes)
    "STUDIO_LINEAGE_SIGNING_KEY": "test-lineage-signing-key-0123456789abcdef",
    "KAFKA_ADMIN_PASSWORD": "kp", "RISINGWAVE_ROOT_PASSWORD": "rw",
    "PIPELINES_TIMEZONE": "Europe/Amsterdam",   # (a zone with summer time, which the schedule tests need, whatever the default)
    "PIPELINES_IMAGE": "ghcr.io/poldrix-org/poldrix-pipelines:unit-test",   # (compose.yaml passes the release's)
    "POLDRIX_RUNS_PAUSED": "1",      # (Studio started by a test's TestClient starts no run containers; test_runs.py unpauses)
})
sys.path.insert(0, str(REPO / "studio"))

import app  # noqa: E402
from app import config, db, pipeline_templates  # noqa: E402

# The pipelines image's poldrix_pipelines.templates is this same file (images/pipelines/Dockerfile copies it in at build
# time), so the runner's code imports it from here in the tests.
sys.modules.setdefault("poldrix_pipelines.templates", pipeline_templates)


def _make_template():
    """Every table of every Studio module, as on a new installation: each module of the app package that has an init()
    without arguments gets it called (until none is left that fails: an init() may need another module's tables)."""
    db.init()
    inits = []
    for m in sorted(pkgutil.walk_packages(app.__path__, "app."), key=lambda m: m.name):
        mod = importlib.import_module(m.name)
        f = getattr(mod, "init", None)
        if inspect.isfunction(f) and f.__module__ == m.name and not inspect.iscoroutinefunction(f) and not any(
                p.default is p.empty and p.kind not in (p.VAR_POSITIONAL, p.VAR_KEYWORD)
                for p in inspect.signature(f).parameters.values()):
            inits.append(f)
    while inits:
        failed = []
        for f in inits:
            try:
                f()
            except sqlite3.OperationalError:
                failed.append(f)
        if len(failed) == len(inits):
            failed[0]()                                  # (none got further: let the first one's error show)
        inits = failed
    db.ensure_indexes()
    with db.conn() as c:
        c.execute("pragma wal_checkpoint(truncate)")


_make_template()


def _copy_template(path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    src, dst = sqlite3.connect(_TEMPLATE), sqlite3.connect(path)
    try:
        src.backup(dst)
    finally:
        src.close()
        dst.close()


def _use_db(mp, path):
    _copy_template(path)
    mp.setattr(config, "DB_PATH", path)
    mp.setenv("STUDIO_DB", path)            # (for a test that reloads app.config)


@pytest.fixture(scope="module", autouse=True)
def studio_db(tmp_path_factory, request):
    """This test module's own Studio database (a copy of the template); its path."""
    path = str(tmp_path_factory.mktemp(request.module.__name__.rpartition(".")[2]) / "studio.db")
    with pytest.MonkeyPatch.context() as mp:
        _use_db(mp, path)
        yield path


@pytest.fixture
def fresh_db(tmp_path, monkeypatch):
    """A Studio database of this test's own (a copy of the template), for a test that needs every table empty; its path."""
    path = str(tmp_path / "studio.db")
    _use_db(monkeypatch, path)
    return path


@pytest.fixture(autouse=True)
def _fresh_access_cache():
    from app import services
    services.forget_access()
    yield
    services.forget_access()


@pytest.fixture(autouse=True)
def _no_storage_or_kafka_to_wait_for(request, monkeypatch):
    """Unit tests have neither: what reaches for them fails at once, as it would after half a minute of trying."""
    from app import objstore, realtime

    def nobody(*a, **k):
        raise ConnectionError("no such service in unit tests")
    monkeypatch.setattr(realtime, "_kadmin", nobody)
    if not request.module.__name__.endswith("test_objstore"):
        monkeypatch.setattr(objstore, "_client", nobody)


@pytest.fixture(autouse=True)
def _nobody_is_a_reader(request, monkeypatch):
    """Files reads ask Lakekeeper who's a reader (dataroles.py; it fails closed); unit tests have no Lakekeeper: nobody is,
    except in the data access roles' own tests."""
    if request.module.__name__.endswith("test_dataroles"):
        return
    from app import dataroles

    async def role(user, pid):
        return "admin"
    monkeypatch.setattr(dataroles, "role_of", role)


@pytest.fixture(autouse=True)
def _everybody_has_a_second_factor(request, monkeypatch):
    """Studio asks Keycloak whether a signed-in person has a second factor (auth.require_second_factor); unit tests have
    no Keycloak: everybody has one, except in the second factor's own tests."""
    if request.module.__name__.endswith("test_second_factor"):
        return
    from app import auth

    async def kinds(token):
        return {"otp"}
    monkeypatch.setattr(auth, "second_factors", kinds)


@pytest.fixture(autouse=True)
def _product_views_made_like_the_rest(request, monkeypatch):
    """A data product's views are made by its workspace's identity (productdefiner._run); unit tests have no Trino: they go
    the way the test makes a product's other SQL go (products._run, which tests replace), except in the definer's own tests."""
    if request.module.__name__.endswith("test_productdefiner"):
        return
    from app import productdefiner, products

    async def run(p, sqls):
        return await products._run(p, None, sqls)
    monkeypatch.setattr(productdefiner, "_run", run)


@pytest.fixture(autouse=True)
def nothing_kept():
    """No test sees a list another one asked for (listcache.py)."""
    from app import listcache
    listcache.forget()

"""Streamlit 1.40 apps on 1.56 (images/apps/compat.py): width=None / height=None, "the default" in 1.40 and refused in 1.56,
are left out so 1.56's default applies; installed before app code in both serving and tests (runner LOCK)."""
import importlib.util
from support import repo_path

ROOT = repo_path("images/apps")


def test_none_sizes_are_dropped_only_where_the_default_isnt_none():
    spec = importlib.util.spec_from_file_location("compat_alone", ROOT / "compat.py")
    compat = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(compat)
    seen = {}

    def dataframe(data=None, width="stretch", height="auto", **k):
        seen["df"] = (width, height)
    g = compat._wrap(dataframe, ("width", "height"))
    g([1], height=None)
    assert seen["df"] == ("stretch", "auto")
    g([1], height=200, width=None)
    assert seen["df"] == ("stretch", 200)


def test_installed_before_app_code():
    runner = (ROOT / "runner.py").read_text()
    lock = runner[runner.index("LOCK = ("):runner.index("APPS_TMP")]
    assert lock.index("sandbox.lock()") < lock.index("compat.install()") < lock.index("sys.path.pop(0)")
    assert "compat.py" in (ROOT / "Dockerfile").read_text()

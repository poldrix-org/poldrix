"""Approved packages for apps: names and versions checked, the image's own copies dropped, imports of what isn't there named."""
import json
import os

import pytest

from app import appguides, apppackages, db
from app.services import ApiError
from support import repo_path


@pytest.fixture
def base(tmp_path, monkeypatch):
    db.init(); apppackages.init(); db.x("delete from app_packages")
    p = tmp_path / "base.json"
    p.write_text(json.dumps({"packages": {"pandas": "2.2.3", "numpy": "2.1.0"}, "modules": ["pandas", "numpy", "streamlit"], "stdlib": ["json", "os", "math"]}))
    monkeypatch.setattr(apppackages, "BASE", str(p))
    yield


def test_names_and_versions_checked(base):
    for name, version in (("../evil", ""), ("ok-name", "1.0; rm -rf"), ("a b", "")):
        with pytest.raises(ApiError):
            apppackages.approve(name, version, "x")
    with pytest.raises(ApiError, match="in the apps image already"):
        apppackages.approve("Pandas", "", "x")


def test_imports_of_what_isnt_installed(base):
    db.x("insert into app_packages values (?,?,?,?,?,?,?,?)", "scikit-learn", "1.5.2", '["sklearn"]', "ok", "", 1, "x", 0)
    code = "import json, pandas\nimport sklearn.linear_model\nfrom scipy import stats\nimport poldrix_app\n"
    bad = appguides.problems(code)
    assert len(bad) == 1 and "imports scipy, which isn't installed" in bad[0]


def test_the_images_own_copies_dropped(tmp_path):
    t = tmp_path / "t"
    (t / "numpy").mkdir(parents=True); (t / "numpy" / "__init__.py").write_text("")
    (t / "numpy-2.2.0.dist-info").mkdir(); (t / "numpy-2.2.0.dist-info" / "RECORD").write_text("numpy/__init__.py,,\n")
    (t / "sklearn").mkdir(); (t / "sklearn" / "__init__.py").write_text("")
    (t / "scikit_learn-1.5.2.dist-info").mkdir()
    apppackages._drop_base(str(t), {"numpy": "2.1.0"})
    assert sorted(os.listdir(t)) == ["scikit_learn-1.5.2.dist-info", "sklearn"]
    assert apppackages._top_modules(str(t)) == ["sklearn"]


# ── functions: the same machinery, a list, folder and image of their own ──
@pytest.fixture
def fn_base(tmp_path, monkeypatch):
    db.init(); apppackages.init(); db.x("delete from app_packages"); db.x("delete from function_packages")
    p = tmp_path / "fn-base.json"
    p.write_text(json.dumps({"packages": {"numpy": "2.3.5", "pandas": "2.3.3", "pydantic": "2.12.5"},
                             "modules": ["numpy", "pandas", "pydantic", "fabric"], "stdlib": ["json", "os", "math", "re"]}))
    monkeypatch.setattr(apppackages, "FN_BASE", str(p))
    monkeypatch.setattr(apppackages, "FN_DIR", str(tmp_path / "fn-packages"))
    monkeypatch.setattr(apppackages, "BASE", str(tmp_path / "no-apps-base.json"))
    yield tmp_path
    db.x("delete from app_packages"); db.x("delete from function_packages")


def _fake_pip(monkeypatch, dist="tabulate", version="0.9.0", modules=("tabulate",), fail=False):
    """pip install --target X: writes the package and a copy of numpy (a dependency the image has) into X."""
    seen = {}

    class Proc:
        returncode = 1 if fail else 0

        async def communicate(self):
            return (b"ERROR: No matching distribution found for nope\n" if fail else b"", None)

        def kill(self):
            pass

    async def fake_exec(*args, **kw):
        seen["args"] = args
        target = args[args.index("--target") + 1]
        if not fail:
            os.makedirs(target)
            for m in modules:
                os.makedirs(os.path.join(target, m)); open(os.path.join(target, m, "__init__.py"), "w").close()
            os.makedirs(os.path.join(target, f"{dist}-{version}.dist-info"))
            os.makedirs(os.path.join(target, "numpy")); open(os.path.join(target, "numpy", "__init__.py"), "w").close()
            os.makedirs(os.path.join(target, "numpy-2.3.5.dist-info"))
            with open(os.path.join(target, "numpy-2.3.5.dist-info", "RECORD"), "w") as f:
                f.write("numpy/__init__.py,,\n")
        return Proc()
    monkeypatch.setattr(apppackages.asyncio, "create_subprocess_exec", fake_exec)
    return seen


def _approve(name, target="functions"):
    import asyncio

    async def installed():
        while (target, apppackages.norm(name)) in apppackages._installing:
            await asyncio.sleep(0.01)

    async def go():
        apppackages.approve(name, "", "admin", target)
        await asyncio.wait_for(installed(), 10)                         # (a hung install fails the test, not the run)
    asyncio.run(go())
    return next(p for p in apppackages.approved(target) if p["name"] == apppackages.norm(name))


def test_functions_checked_against_their_own_image(fn_base):
    with pytest.raises(ApiError, match="in the functions image already"):
        apppackages.approve("pydantic", "", "x", "functions")
    with pytest.raises(ApiError, match="apps or functions"):
        apppackages.approved("notebooks")
    with pytest.raises(ApiError, match="apps service hasn't said"):    # (the apps' image isn't the functions')
        apppackages.approve("pydantic", "", "x", "apps")


def test_a_function_package_installed_tried_and_kept_apart(fn_base, monkeypatch):
    from app import udf
    seen, tried = _fake_pip(monkeypatch), []

    async def fake_trial(mods):
        tried.append(mods)
        return {"result": "ok", "log": "", "ms": 1}
    monkeypatch.setattr(udf, "trial", fake_trial)
    p = _approve("tabulate")
    assert p["status"] == "ok" and p["modules"] == ["tabulate"] and p["version"] == "0.9.0", p
    assert tried == [["tabulate"]]
    assert "--only-binary=:all:" in seen["args"]
    pins = open(os.path.join(apppackages.FN_DIR, ".pins.txt")).read()
    assert "numpy==2.3.5" in pins and "pandas==2.3.3" in pins                # (the functions image's versions)
    folder = os.path.join(apppackages.FN_DIR, "tabulate")
    assert sorted(os.listdir(folder)) == ["tabulate", "tabulate-0.9.0.dist-info"]    # (the image's numpy dropped)
    assert oct(os.stat(folder).st_mode & 0o777) == "0o755"
    assert apppackages.approved("apps") == []                                  # (apps don't get it)
    assert "tabulate" in apppackages.modules("functions")
    assert "Also approved for functions" in apppackages.for_prompt("functions")
    apppackages.remove("tabulate", "functions")
    assert not os.path.exists(folder) and apppackages.approved("functions") == []


def test_a_function_package_that_doesnt_import_in_the_sandbox_fails(fn_base, monkeypatch):
    from app import udf
    _fake_pip(monkeypatch)

    async def fake_trial(mods):
        return {"error": "ImportError: libfoo.so: cannot open shared object file", "log": "", "ms": 1}
    monkeypatch.setattr(udf, "trial", fake_trial)
    p = _approve("tabulate")
    assert p["status"] == "failed" and "functions sandbox" in p["error"] and "libfoo" in p["error"]
    assert not os.path.exists(os.path.join(apppackages.FN_DIR, "tabulate"))
    assert "tabulate" not in apppackages.modules("functions")


def test_pip_failing_and_a_package_shadowed_by_the_image(fn_base, monkeypatch):
    from app import udf

    async def never(mods):
        raise AssertionError("not tried")
    monkeypatch.setattr(udf, "trial", never)
    _fake_pip(monkeypatch, fail=True)
    assert "pip couldn't install it" in _approve("nope")["error"]
    _fake_pip(monkeypatch, dist="fabric", version="3.2.2", modules=("fabric",))   # (PyPI's fabric: the functions' own module comes first)
    p = _approve("fabric")
    assert p["status"] == "failed" and "of its own" in p["error"]


def test_function_imports_of_what_isnt_installed(fn_base):
    from app import udf
    db.x("insert into function_packages values (?,?,?,?,?,?,?,?)", "tabulate", "0.9.0", '["tabulate"]', "ok", "", 1, "x", 0)
    code = ("import json, pandas\nimport fabric.functions as fn\nfrom tabulate import tabulate\nimport scipy.stats\n"
            "from . import x\n\nudf = fn.UserDataFunctions()\n")
    bad = udf.problems(code)
    assert len(bad) == 1 and "line 4: imports scipy, which isn't installed for functions" in bad[0]
    db.x("insert into app_packages values (?,?,?,?,?,?,?,?)", "scipy", "1.14.1", '["scipy"]', "ok", "", 1, "x", 0)
    assert len(udf.problems(code)) == 1                                          # (an app's package isn't a function's)
    assert udf.problems("def broken(:\n") == []


def test_function_imports_unknown_until_the_service_says(fn_base, monkeypatch):
    from app import udf
    monkeypatch.setattr(apppackages, "FN_BASE", str(fn_base / "missing.json"))
    assert apppackages.modules("functions") is None and udf.problems("import scipy\n") == []


def test_the_trial_runs_as_nobody(monkeypatch):
    import asyncio
    from app import udf
    sent = {}

    async def fake_call(user, pid, call):
        sent.update(user=user, pid=pid, call=call)
        return {"result": "ok", "log": "", "ms": 1}
    monkeypatch.setattr(udf, "_call", fake_call)
    assert asyncio.run(udf.trial(["tabulate", "bad name; import os"])) == {"result": "ok", "log": "", "ms": 1}
    assert sent["user"] is None and sent["call"]["function"] == "check"
    assert "import tabulate\n" in sent["call"]["source"] and "bad name" not in sent["call"]["source"]
    udf.read(sent["call"]["source"])                                             # (a valid functions file)
    assert asyncio.run(udf.answer(None, "", {"sql": "SELECT 1"})) == {"error": "No queries here."}


def test_the_functions_service_says_what_its_image_has(tmp_path, monkeypatch):
    import importlib.util
    src = repo_path("images/functions/runner.py")
    spec = importlib.util.spec_from_file_location("fn_runner", src)
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    monkeypatch.setattr(runner, "DIR", str(tmp_path))
    runner.describe_base()
    b = json.loads((tmp_path / "base.json").read_text())
    assert "fabric" in b["modules"] and "json" in b["stdlib"] and "pip" in {k.lower() for k in b["packages"]}
    assert "runner" not in b["modules"] and "child" not in b["modules"]
    assert oct((tmp_path / "base.json").stat().st_mode & 0o777) == "0o600"


def test_a_failed_upgrade_says_the_version_still_installed(fn_base, monkeypatch):
    """An upgrade that fails before it replaces the installed version leaves that one importable, so the list
    keeps it (ok, with why the upgrade failed) instead of saying "failed" over a folder apps still import."""
    from app import udf

    async def fine(mods):
        return {"result": "ok", "log": "", "ms": 1}
    monkeypatch.setattr(udf, "trial", fine)
    _fake_pip(monkeypatch)
    assert _approve("tabulate")["version"] == "0.9.0"
    folder = os.path.join(apppackages.FN_DIR, "tabulate")
    _fake_pip(monkeypatch, fail=True)                                       # (pip can't get the new one)
    p = _approve("tabulate")
    assert os.path.isdir(folder)                                            # (still there, still imported)
    assert p["status"] == "ok" and p["version"] == "0.9.0" and p["modules"] == ["tabulate"], p
    assert "Upgrading to the latest version failed, so 0.9.0 is still installed" in p["error"] and "pip couldn't" in p["error"]
    assert "tabulate" in apppackages.modules("functions")

    async def broken(mods):
        return {"error": "ImportError: libfoo.so", "log": "", "ms": 1}
    monkeypatch.setattr(udf, "trial", broken)                              # (installed over the old one, then doesn't import: gone)
    _fake_pip(monkeypatch)
    p = _approve("tabulate")
    assert p["status"] == "failed" and not os.path.exists(folder) and "tabulate" not in apppackages.modules("functions")
    db.x("update function_packages set status='failed' where name='tabulate'")
    os.makedirs(os.path.join(folder, "tabulate"))                           # (a folder left from before, under a failed row)
    _fake_pip(monkeypatch, fail=True)
    assert _approve("tabulate")["status"] == "failed" and not os.path.exists(folder)

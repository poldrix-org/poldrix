"""Showcases (showcases.py): what ships, the import and who it's refused to; and the help links (helplinks.py), which share the
switch for closed networks."""
import asyncio
import json
import re
import types

import pytest

from app import db, definitions as df, helplinks, showcases
from app.services import ApiError


@pytest.fixture(autouse=True)
def _db(tmp_path, monkeypatch):
    monkeypatch.setattr(db.config, "DB_PATH", tmp_path / "s.db")
    for k in ("POLDRIX_EXTERNAL_LINKS", "POLDRIX_SUPPORT_URL", "POLDRIX_VERSION"):
        monkeypatch.delenv(k, raising=False)
    db.init()
    helplinks.init()


@pytest.mark.parametrize("slug", showcases.ORDER)
def test_each_is_complete_and_names_nobody(slug):
    s, files = showcases.one(slug), showcases.files(slug)
    assert s["slug"] == slug and s["source"]["url"].startswith("https://") and s["source"]["license"] and s["scale"] in ("Light", "Medium", "Heavy")
    assert f"pipelines/{s['pipeline']}.json" in files and sum(p.startswith("reports/") for p in files) == 1
    assert all(df.split(p)[0] for p in files), "every file is an item definitions.apply knows"
    text = b"\n".join(files.values()).decode()
    assert not re.search(r"192\.168\.|@gmail|01a2[0-9a-f]{4}-", text)
    steps = json.loads(files[f"pipelines/{s['pipeline']}.json"])["steps"]
    for st in steps:
        assert st["kind"] != "notebook" or f"notebooks/{st['notebook']}" in files


@pytest.mark.parametrize("slug", showcases.ORDER)
def test_notebooks_try_a_dropped_download_again(slug):
    for path, data in showcases.files(slug).items():
        if path.startswith("notebooks/"):
            code = ["".join(c["source"]) for c in json.loads(data)["cells"] if c["cell_type"] == "code"]
            for c in code:
                compile(c, path, "exec")
            assert sum(c.count("urlopen(") for c in code) == 1 and "trying again" in code[0], path


@pytest.mark.parametrize("slug", showcases.ORDER)
def test_the_lakehouse_gets_a_name_of_its_own_everywhere(slug):
    s = showcases.one(slug)
    mine = df.renamed(showcases.files(slug), {s["lakehouse"]: s["lakehouse"] + "_abc123"})
    for path, data in mine.items():
        assert not re.search(rf"(?<![\w-]){s['lakehouse']}(?![\w-])", path + "\n" + data.decode()), path


def test_a_closed_network_has_no_gallery(monkeypatch):
    assert len(showcases.gallery()) == 6
    monkeypatch.setenv("POLDRIX_EXTERNAL_LINKS", "off")
    assert showcases.gallery() == []
    with pytest.raises(ApiError, match="links outside"):
        showcases.one("solitude-shift")


def test_a_small_server_is_told():
    heavy, light = showcases.one("ride-fare-split"), showcases.one("solitude-shift")
    assert "15.6 GB" in showcases.tight(heavy, int(15.6 * 2**30)) and "32 GB" in showcases.tight(heavy, int(15.6 * 2**30))
    assert not showcases.tight(heavy, int(31.2 * 2**30)) and not showcases.tight(light, int(15.6 * 2**30)) and not showcases.tight(heavy, None)


def test_an_unknown_one_is_refused():
    with pytest.raises(ApiError, match="No showcase"):
        showcases.one("../../etc")


def test_import_applies_everything_then_runs(monkeypatch):
    from app import branch, localgit, nativereports as nr, pipelines as pl, services as svc
    did = []
    user = types.SimpleNamespace(username="ann", sub="s1", sid="")

    async def lake(u, pid, name): did.append(("lakehouse", name))
    async def apply(u, pid, name, files): did.append(("apply", sorted({p.split("/")[0] for p in files}))); return []
    async def launch(p, u): did.append(("run", p["id"]))
    monkeypatch.setattr(svc, "create_lakehouse", lake)
    monkeypatch.setattr(df, "apply", apply)
    monkeypatch.setattr(pl, "launch", launch)
    monkeypatch.setattr(pl, "get", lambda pid, i: {"id": i})
    monkeypatch.setattr(nr, "apply_definition", lambda u, pid, title, d: did.append(("report", title)))
    monkeypatch.setattr(localgit, "touched", lambda *a: None)
    monkeypatch.setattr(db, "q", lambda *a: [{"id": 7}])
    out = asyncio.run(showcases.fill(user, "0000-00abc123", "Orbital", "orbital-chokepoint"))
    assert did[0] == ("lakehouse", "orbital_catalog_abc123") and "reports" not in did[1][1] and did[2][0] == "report" and did[3] == ("run", 7)
    assert "pl_bronze_gcat" in out and branch

    async def broken(u, pid, name, files): return [{"path": "tables/x.sql", "ok": False, "message": "no"}]
    monkeypatch.setattr(df, "apply", broken)
    with pytest.raises(ApiError, match="tables/x.sql: no"):
        asyncio.run(showcases.fill(user, "0000-00abc123", "Orbital", "orbital-chokepoint"))


# ── help links ──
def test_admins_only_until_changed():
    assert len(helplinks.menu("admin")["links"]) == 2 and not helplinks.menu("creator")["links"] and not helplinks.menu("creator")["report"]
    helplinks.set_("everyone", "", "ann")
    assert helplinks.menu("guest")["links"]
    helplinks.set_("nobody", "", "ann")
    assert not helplinks.menu("admin")["links"]


def test_an_own_support_page_replaces_github(monkeypatch):
    helplinks.set_("everyone", "https://help.example.com/data", "ann")
    m = helplinks.menu("guest")
    assert m["support"] == "https://help.example.com/data" and not m["links"] and not m["report"]
    for bad in ("javascript:alert(1)", "https://", "https://a b", "//x.com"):
        with pytest.raises(ApiError):
            helplinks.set_("everyone", bad, "ann")
    with pytest.raises(ApiError):
        helplinks.set_("friends", "", "ann")


def test_closed_network_has_no_github_but_keeps_the_support_page(monkeypatch):
    monkeypatch.setenv("POLDRIX_EXTERNAL_LINKS", "off")
    assert not helplinks.menu("admin")["links"]
    monkeypatch.setenv("POLDRIX_SUPPORT_URL", "https://help.example.com")
    assert helplinks.menu("admin")["support"] == "https://help.example.com"


def test_the_report_names_nobody(monkeypatch):
    monkeypatch.setenv("POLDRIX_VERSION", "2027.01.1")
    host = {"hostname": "secret-host", "mem": {"total": 16 * 2**30, "used": 8 * 2**30}, "cpu": {"n": 8}, "fs": [{"pct": 52, "paths": ["/srv/ann"]}]}
    groups = [{"key": "notebooks", "title": "Notebooks", "rows": [{"level": "bad", "label": "poldrix-nb-ann"}]},
              {"key": "query", "title": "Query", "rows": [{"level": "bad", "label": "trino", "note": "ann's query"}]}]
    out = helplinks.report("admin", host, groups, helplinks.route("/w/01a2cee2-b90e/lh/ann_sales?table=x"))
    assert "2027.01.1" in out and "16 GB" in out and "50% used" in out and "Query: 1 of 1" in out and "`/w/…/lh/…`" in out
    assert "ann" not in out and "secret" not in out and "01a2" not in out
    assert "Server" not in helplinks.report("creator", host, groups)

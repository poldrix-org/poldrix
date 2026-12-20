"""A table shortcut whose source gained a column is made again (shortcuts.remake). Trino's CREATE OR REPLACE writes only
its own reading of the view, and Iceberg refuses to drop the spark one unless the view allows it ("Cannot replace view
due to loss of view dialects")."""
import asyncio
from types import SimpleNamespace as U

from app import lakefiles, pipelines as pl, shortcuts as sc


class Catalog:
    """One view as Lakekeeper keeps it: versions with readings per engine, properties, refusing a lost dialect."""
    def __init__(self, props=None):
        self.meta = {"view-uuid": "u1", "current-version-id": 1, "properties": dict(props or {}),
                     "versions": [{"version-id": 1, "representations": [{"type": "sql", "dialect": "trino", "sql": "SELECT * FROM a"},
                                                                         {"type": "sql", "dialect": "spark", "sql": "x"}]}]}
        self.log = []

    async def rest(self, user, method, path, json=None, **kw):
        if method == "GET":
            return {"metadata": self.meta}
        for u in json["updates"]:
            self.log.append(u["action"])
            if u["action"] == "set-properties":
                self.meta["properties"].update(u["updates"])
            elif u["action"] == "add-view-version":
                self.meta["versions"].append(u["view-version"])
                self.meta["current-version-id"] = u["view-version"]["version-id"]

    async def trino_replace(self, user, sql, *a, **kw):
        """CREATE OR REPLACE VIEW from Trino: a version with the trino reading only."""
        if self.meta["properties"].get("replace.drop-dialect.allowed") != "true":
            raise RuntimeError("Cannot replace view due to loss of view dialects (replace.drop-dialect.allowed=false)")
        self.log.append("trino replace")
        v = max(x["version-id"] for x in self.meta["versions"]) + 1
        self.meta["versions"].append({"version-id": v, "representations": [{"type": "sql", "dialect": "trino", "sql": "SELECT * FROM a"}]})
        self.meta["current-version-id"] = v


def _setup(monkeypatch, cat):
    monkeypatch.setattr(sc, "_rest", cat.rest)
    monkeypatch.setattr(sc, "run_sql", cat.trino_replace)
    monkeypatch.setattr(sc, "_warehouse", lambda c: "wh")
    monkeypatch.setattr(sc, "get", lambda c, kind, path: {"source": {"table": "gold.finance.cash"}})
    monkeypatch.setattr(sc, "forget_health", lambda *a: None, raising=False)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "p")
    monkeypatch.setattr(pl, "identity", lambda pid: None)


def _current(cat):
    return next(v for v in cat.meta["versions"] if v["version-id"] == cat.meta["current-version-id"])


def test_a_shortcut_made_before_the_fix_is_made_again_with_both_readings(monkeypatch):
    cat = Catalog()                                           # (no property yet: as every shortcut made before)
    _setup(monkeypatch, cat)
    assert asyncio.run(sc.remake("lh", "finance", "cash", user=U(token="t")))
    assert cat.log.index("set-properties") < cat.log.index("trino replace")
    assert sorted(r["dialect"] for r in _current(cat)["representations"]) == ["spark", "trino"]
    assert cat.meta["view-uuid"] == "u1"                      # (the same view: its grants stay)


def test_new_shortcuts_carry_the_property_and_nothing_is_written_twice(monkeypatch):
    cat = Catalog()
    _setup(monkeypatch, cat)
    asyncio.run(sc.add_spark_dialect(U(token="t"), "lh", "finance", "cash", ["gold", "finance", "cash"]))
    assert cat.meta["properties"]["replace.drop-dialect.allowed"] == "true"
    cat.log.clear()
    asyncio.run(sc._allow_replace(U(token="t"), "lh", "finance", "cash"))
    asyncio.run(sc.add_spark_dialect(U(token="t"), "lh", "finance", "cash", ["gold", "finance", "cash"]))
    assert cat.log == []

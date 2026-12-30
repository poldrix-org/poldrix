"""High concurrency: the Spark Connect session a person's notebooks share (images/notebook/poldrix_shared_spark.py and
poldrix.Lakehouse.spark(shared=...)): memory fits or it says what holds it, the settings it starts with, who uses it, when it
stops, and when a notebook uses it by default."""
import importlib
import json
import os
from pathlib import Path

import pytest
from support import repo_path

ROOT = repo_path("images/notebook")


@pytest.fixture
def css(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))
    monkeypatch.setenv("POLDRIX_SHARED_SPARK_DIR", str(tmp_path / "shared"))
    import poldrix_shared_spark
    return importlib.reload(poldrix_shared_spark)


G = 2**30


def test_the_heap_fits_the_container(css):
    assert css.heap_for("1g", 2 * G) == "1024m"
    assert css.heap_for("3g", 2 * G) == f"{(2 * G - css.OVERHEAD - 400 * 2**20) // 2**20}m"   # (capped below the limit)
    assert css.heap_for(None, 2 * G) == "1024m"
    assert css.default_heap(int(3.5 * G)) == "1024m" and css.default_heap(8 * G) == "3328m"  # (half of what's beyond 1.5 GB)
    assert css.heap_for(None, 8 * G) == "3328m"
    assert css.heap_for("100m", 2 * G) == "512m"                                             # (at least 512m)
    assert css.bytes_of("1536m") == 1536 * 2**20 and css.bytes_of("2g") == 2 * G


def test_too_little_memory_names_what_holds_it(css):
    css.check_memory("1024m", used=int(0.4 * G), limit=2 * G, others=[])                     # fits
    others = [{"pid": 9, "rss": int(1.2 * G), "shared": False, "kernel": 5}]
    with pytest.raises(css.SharedSessionError) as e:
        css.check_memory("1024m", used=int(1.4 * G), limit=2 * G, others=others)
    assert "1 other notebook runs its own Spark (1.2 GB)" in str(e.value) and "0.6 GB of 2.0 GB is free" in str(e.value)
    with pytest.raises(css.SharedSessionError, match="Stop kernels you don't use"):
        css.check_memory("1024m", used=int(1.9 * G), limit=2 * G, others=[])
    css.check_memory("1024m", used=None, limit=None, others=[])                              # (unknown: no check)


def test_the_server_listens_on_loopback_only(css):
    props = css.properties({"spark.sql.catalog.sales": "x", "spark.driver.memory": "9g", "spark.connect.grpc.binding.address": "0.0.0.0"}, 15123, "1024m")
    lines = dict(l.split(" ", 1) for l in props.strip().splitlines())
    assert lines["spark.connect.grpc.binding.address"] == "127.0.0.1" and lines["spark.connect.grpc.binding.port"] == "15123"
    assert lines["spark.driver.memory"] == "1024m" and lines["spark.sql.catalog.sales"] == "x" and lines["spark.master"] == "local[*]"
    with pytest.raises(css.SharedSessionError):
        css.properties({"spark.x": "a\nspark.y b"}, 1, "1g")


def test_who_uses_it_and_when_it_stops(css, monkeypatch):
    assert css.state() is None and css.status() == {"running": False}
    css.register(os.getpid())
    css.register(2**22 + 12345)                                                             # (a kernel that's gone)
    assert css.clients() == [os.getpid()]
    assert not (Path(css.DIR) / f"client-{2**22 + 12345}").exists()
    css._write_state({"pid": os.getpid(), "port": 1, "session_id": "s", "lakehouse": "sales", "heap": "1024m", "started": 0})
    assert oct(os.stat(css.DIR).st_mode & 0o777) == "0o700" and oct(os.stat(Path(css.DIR) / "state.json").st_mode & 0o777) == "0o600"
    st = css.status()
    assert st["running"] and st["lakehouse"] == "sales" and st["kernels"] == 1
    assert css.idle_since(100.0, True, 500.0) == 500.0 and css.idle_since(100.0, False, 500.0) == 100.0
    with pytest.raises(css.SharedSessionError, match="on the lakehouse sales"):
        monkeypatch.setattr(css, "clients", lambda st=None: [os.getpid(), 4242])
        css.ensure("hr", {})                                                                  # (another kernel uses it for sales)
    (Path(css.DIR) / "state.json").write_text(json.dumps({"pid": 2**22 + 12345}))
    assert css.state() is None                                                                # (its process is gone)


@pytest.fixture
def poldrix(css, monkeypatch):
    for k in ("POLDRIX_RUN_ID", "POLDRIX_SHARED_SPARK", "POLDRIX_COLLAB", "JUPYTERHUB_USER"):
        monkeypatch.delenv(k, raising=False)
    import poldrix as c
    c = importlib.reload(c)
    monkeypatch.setattr(c, "_notebook_path", lambda: "shared/Sales/a.ipynb")
    return c


def test_a_notebook_shares_when_its_setting_says(poldrix, monkeypatch):
    monkeypatch.setattr(poldrix, "_notebook_metadata", lambda path: {"poldrix": {"lakehouse": "sales", "shared_session": True}})
    assert poldrix.shared_default() is True
    poldrix._meta_cache.clear()
    monkeypatch.setattr(poldrix, "_notebook_metadata", lambda path: {"poldrix": {"lakehouse": "sales"}})
    assert poldrix.shared_default() is False
    monkeypatch.setenv("POLDRIX_SHARED_SPARK", "1")
    assert poldrix.shared_default() is True
    monkeypatch.setenv("POLDRIX_RUN_ID", "run-1")                                              # (pipeline runs: never)
    assert poldrix.shared_default() is False
    monkeypatch.delenv("POLDRIX_RUN_ID")
    monkeypatch.setenv("JUPYTERHUB_USER", "poldrix-ws-abc")                                    # (a co-editing server: never)
    assert poldrix.shared_default() is False


def test_the_settings_a_session_starts_with_later_wins(poldrix):
    b = poldrix._Conf().config("spark.a", 1).config("spark.b", "x").config("spark.a", "2")
    assert b.pairs == {"spark.b": "x", "spark.a": "2"} and list(b.pairs) == ["spark.b", "spark.a"]


def test_the_shared_session_replaces_the_kernels_own(poldrix, css, monkeypatch):
    """Attaching stops this kernel's own Spark first, then asks for the server with the session's settings."""
    seen = []
    lh = poldrix.Lakehouse("sales", "Sales", "p/sales")
    monkeypatch.setattr(poldrix.Lakehouse, "spark_conf", lambda self, app, conf: {"spark.sql.defaultCatalog": "sales", "spark.driver.memory": "1g", **(conf or {})})
    monkeypatch.setattr(poldrix, "_stop_local_spark", lambda: seen.append("stopped own"))

    def ensure(name, pairs, memory, restart=False):
        seen.append(("ensure", name, memory, "spark.driver.memory" in pairs, restart))
        raise css.SharedSessionError("no room")
    monkeypatch.setattr(css, "ensure", ensure)
    monkeypatch.setattr(css, "state", lambda: None)
    with pytest.raises(css.SharedSessionError):
        lh.spark(shared=True, conf={"spark.sql.shuffle.partitions": "4"})
    assert seen == ["stopped own", ("ensure", "sales", "1g", False, False)]
    poldrix._shared_state[0] = {"lakehouse": "sales", "pid": 1}
    monkeypatch.setattr(css, "state", lambda: {"lakehouse": "sales", "pid": 1})            # (its server is running)
    with pytest.raises(RuntimeError, match="restart the kernel"):
        lh.spark(shared=False)
    poldrix._shared_state[0] = None

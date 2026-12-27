"""The restore drill (scripts/dr_verify_drill.py). The restore into Postgres itself needs Docker: here it's faked."""
import importlib.util
import gzip
import json
import sqlite3
from pathlib import Path

import pytest


def _load_drill():
    for root in (Path("/srv"), Path(__file__).resolve().parents[2]):
        p = root / "scripts/dr_verify_drill.py"
        if p.exists():
            spec = importlib.util.spec_from_file_location("dr_verify_drill", p)
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            return mod
    pytest.skip("scripts/dr_verify_drill.py not mounted")


def _make_healthy_snapshot(root: Path) -> Path:
    (root / "stage/db").mkdir(parents=True)
    (root / "stage/volumes/poldrix_studio-data").mkdir(parents=True)
    (root / "config").mkdir(parents=True)
    (root / "seaweed/ws/p1/wh/gold/orders/metadata").mkdir(parents=True)
    (root / "seaweed/ws/p1/wh/gold/orders/data").mkdir(parents=True)

    (root / "stage/BACKUP_INFO").write_text("prepared_at=2026-12-26T04:00:00Z\ndatabases=lakekeeper \nseaweed_files=2\n")
    (root / "config/compose.yaml").write_text("services:\n  poldrix-db:\n    image: postgres:17-alpine@sha256:abc\n")
    (root / "config/env").write_text("DOMAIN=data.example.com\nWAREHOUSE=lakehouse\n")
    (root / "stage/db/lakekeeper.dump").write_bytes(b"PGDMP" + b"\x00" * 64)
    (root / "stage/db/globals.sql").write_text("CREATE ROLE poldrix;\n")

    # Valid Studio SQLite DB with tables
    conn = sqlite3.connect(root / "stage/volumes/poldrix_studio-data/studio.db")
    conn.execute("CREATE TABLE lakehouses (catalog TEXT)")
    conn.execute("INSERT INTO lakehouses VALUES ('sales'), ('finance')")
    conn.execute("CREATE TABLE products (id INTEGER)")
    conn.execute("INSERT INTO products VALUES (1)")
    conn.commit()
    conn.close()

    # Valid Iceberg metadata.json + Parquet file
    (root / "seaweed/ws/p1/wh/gold/orders/metadata/00001-abc.metadata.json").write_text(
        json.dumps({"format-version": 2, "table-uuid": "11111111-2222-3333-4444-555555555555", "current-snapshot-id": 99})
    )
    (root / "seaweed/ws/p1/wh/gold/orders/data/part-000.parquet").write_bytes(b"PAR1" + b"\x00" * 128 + b"PAR1")
    return root


@pytest.fixture
def mod(monkeypatch):
    m = _load_drill()
    monkeypatch.setattr(m.shutil, "which", lambda x: "/usr/bin/" + x)
    monkeypatch.setattr(m, "restore_databases", lambda snap, image, timeout=0: ([f"{p.stem} (3 tables)" for p in (snap / "stage/db").glob("*.dump")], []))
    return m


def _by_name(rec):
    return {c["name"]: c for c in rec["checks"]}


def test_a_good_backup_passes_where_fetch_puts_it(mod, tmp_path, capsys):
    snap = _make_healthy_snapshot(tmp_path / "snap/var/backups/poldrix")
    out_file = tmp_path / "results/latest.json"
    assert mod.main(["--from-dir", str(tmp_path / "snap"), "--out", str(out_file)]) == 0
    assert "PASS (5/5 checks passed)" in capsys.readouterr().out
    rec = json.loads(out_file.read_text())
    assert rec["status"] == "PASS" and rec["not_verified"] == 0 and len(rec["receipt_sha256"]) == 64
    by = _by_name(rec)
    assert by["studio_sqlite"]["row_counts"] == {"lakehouses": 2, "products": 1}
    assert by["iceberg_storage"]["tables"] == 1 and by["iceberg_storage"]["data_files"] == 1
    assert by["postgres_dumps"]["restored"] == ["lakekeeper (3 tables)"]
    assert mod.main(["--from-dir", str(snap), "--json"]) == 0             # (the inner folder works too)
    assert json.loads(capsys.readouterr().out)["status"] == "PASS"


def test_fetching_a_snapshot(mod, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(mod, "LIVE", tmp_path / "none")
    seen = []

    def fetch(cmd, **kw):
        seen.append(cmd)
        _make_healthy_snapshot(Path(cmd[3]) / "var/backups/poldrix")
        return mod.subprocess.CompletedProcess(cmd, 0, "", "")
    monkeypatch.setattr(mod.subprocess, "run", fetch)
    assert mod.main(["--work-dir", str(tmp_path)]) == 0
    assert seen[0][:3] == ["poldrix-backup", "fetch", "latest"] and not Path(seen[0][3]).exists()      # (cleaned up)

    def slow(cmd, **kw):
        raise mod.subprocess.TimeoutExpired(cmd, 1)
    monkeypatch.setattr(mod.subprocess, "run", slow)
    assert mod.main(["--work-dir", str(tmp_path)]) == 1 and "couldn't be fetched" in capsys.readouterr().err
    assert not list(tmp_path.glob("poldrix-dr-drill-*"))


def test_no_room_for_the_snapshot_is_said_before_fetching(mod, tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "LIVE", tmp_path)
    monkeypatch.setattr(mod.subprocess, "run", lambda cmd, **kw: mod.subprocess.CompletedProcess(cmd, 0, f"{10**12}\t/x\n", ""))
    assert "--work-dir" in mod.room_for(tmp_path)


def test_what_wasnt_looked_at_isnt_ok(mod, tmp_path, monkeypatch):
    snap = _make_healthy_snapshot(tmp_path / "enc")
    (snap / "config/env").unlink()
    (snap / "config/env.age").write_bytes(b"age-encryption.org/v1\n...")
    rec = mod.verify_snapshot_dir(snap)
    assert rec["status"] == "PARTIAL" and _by_name(rec)["config_and_keys"]["verified"] is False
    assert mod.main(["--from-dir", str(snap)]) == 2
    bad = mod.check_config_and_keys(snap, age_key=str(tmp_path / "missing.key"))
    assert bad["ok"] is False and "not found" in bad["detail"]
    assert mod.check_postgres_dumps(snap, restore=False)["verified"] is False
    monkeypatch.setattr(mod.shutil, "which", lambda x: None)
    assert "no Docker" in mod.check_postgres_dumps(snap)["detail"]


def test_a_dump_that_doesnt_restore_fails(mod, tmp_path, monkeypatch):
    snap = _make_healthy_snapshot(tmp_path / "s")
    monkeypatch.setattr(mod, "restore_databases", lambda *a, **k: ([], ["lakekeeper.dump: unexpected end of file"]))
    rec = mod.verify_snapshot_dir(snap)
    assert rec["status"] == "FAIL" and "unexpected end" in _by_name(rec)["postgres_dumps"]["detail"]


def test_damage_and_missing_parts_fail(mod, tmp_path):
    bad = _make_healthy_snapshot(tmp_path / "bad")
    (bad / "stage/db/lakekeeper.dump").write_bytes(b"NOT_PGDMP")
    (bad / "stage/volumes/poldrix_studio-data/studio.db").write_bytes(b"corrupt sqlite bytes!!")
    (bad / "seaweed/ws/p1/wh/gold/orders/metadata/00001-abc.metadata.json").write_text("{not-json")
    (bad / "stage/BACKUP_INFO").unlink()
    rec = mod.verify_snapshot_dir(bad)
    assert rec["status"] == "FAIL" and rec["passed"] == 1
    by = _by_name(rec)
    assert not by["backup_manifest"]["ok"] and "PGDMP" in by["postgres_dumps"]["detail"] and not by["studio_sqlite"]["ok"] and not by["iceberg_storage"]["ok"]

    gone = _make_healthy_snapshot(tmp_path / "gone")
    (gone / "stage/BACKUP_INFO").write_text("databases=lakekeeper keycloak\nseaweed_files=5000\n")
    rec = mod.verify_snapshot_dir(gone)
    assert "keycloak.dump is missing" in _by_name(rec)["postgres_dumps"]["detail"]
    assert "2 files, while the backup counted 5,000" in _by_name(rec)["iceberg_storage"]["detail"]

    cut = _make_healthy_snapshot(tmp_path / "cut")
    (cut / "seaweed/ws/p1/wh/gold/orders/data/part-000.parquet").write_bytes(b"PAR1" + b"\x00" * 60)
    assert "cut short" in mod.check_iceberg_storage(cut)["detail"]


def test_compressed_table_metadata_is_read(mod, tmp_path):
    snap = _make_healthy_snapshot(tmp_path / "gz")
    f = snap / "seaweed/ws/p1/wh/gold/orders/metadata/00001-abc.metadata.json"
    f.with_name("00002-abc.gz.metadata.json").write_bytes(gzip.compress(f.read_bytes()))
    f.unlink()
    assert mod.check_iceberg_storage(snap)["ok"] is True


def test_a_saved_views_metadata_is_no_damage(mod, tmp_path):
    """A view has a metadata file of its own, with a view's uuid; one with neither is damaged."""
    snap = _make_healthy_snapshot(tmp_path)
    near = next(snap.rglob("*.metadata.json")).parent
    (near / "00000-v.gz.metadata.json").write_bytes(gzip.compress(json.dumps({"format-version": 1, "view-uuid": "v-1", "versions": []}).encode()))
    rec = _by_name(mod.verify_snapshot_dir(snap))["iceberg_storage"]
    assert rec["ok"] and rec["views"] == 1 and "1 view(s)" in rec["detail"]
    (near / "00001-x.metadata.json").write_text(json.dumps({"format-version": 2}))
    rec = _by_name(mod.verify_snapshot_dir(snap))["iceberg_storage"]
    assert not rec["ok"] and "00001-x.metadata.json" in rec["detail"] and "00000-v" not in rec["detail"]


def test_the_result_is_left_for_the_status_page_on_the_platforms_own_server(mod, tmp_path, monkeypatch, capsys):
    live, snap = tmp_path / "live", _make_healthy_snapshot(tmp_path / "snap")
    live.mkdir()
    monkeypatch.setattr(mod, "LIVE", live)
    monkeypatch.setattr(mod.socket, "gethostname", lambda: "here")
    info = snap / "stage/BACKUP_INFO"
    info.write_text(info.read_text() + "host=here\n")
    assert mod.main(["--from-dir", str(snap)]) == 0 and not (live / "restore-test").exists()              # (no backup was ever stored here)
    (live / "last-ok").write_text("20261226T040000Z\n")
    assert mod.main(["--from-dir", str(snap)]) == 0 and "Status page shows this" in capsys.readouterr().out
    r = json.loads((live / "restore-test").read_text())
    assert r["status"] == "PASS" and r["prepared_at"] == "2026-12-26T04:00:00Z" and r["open"] == [] and (live / "restore-test").stat().st_mode & 0o777 == 0o644
    assert "detail" not in json.dumps(r) and [p.name for p in live.iterdir() if p.name.endswith(".tmp")] == []
    (snap / "stage/db/lakekeeper.dump").unlink()
    assert mod.main(["--from-dir", str(snap)]) == 1
    r = json.loads((live / "restore-test").read_text())
    assert r["status"] == "FAIL" and r["open"]
    info.write_text(info.read_text().replace("host=here", "host=elsewhere"))
    (live / "restore-test").unlink()
    assert mod.main(["--from-dir", str(snap)]) == 1 and not (live / "restore-test").exists()              # (another installation's backup says nothing of this one's)


def test_a_snapshot_that_doesnt_come_back_is_a_failed_test_no_target_isnt(mod, tmp_path, monkeypatch):
    live = tmp_path / "live"
    live.mkdir()
    (live / "last-ok").write_text("20261226T040000Z\n")
    monkeypatch.setattr(mod, "LIVE", live)
    monkeypatch.setattr(mod, "room_for", lambda work: "")
    code = {"n": 2}
    monkeypatch.setattr(mod.subprocess, "run", lambda *a, **k: mod.subprocess.CompletedProcess(a, code["n"], "", "nothing there"))
    assert mod.main(["--work-dir", str(tmp_path)]) == 1 and not (live / "restore-test").exists()
    code["n"] = 1
    assert mod.main(["--work-dir", str(tmp_path)]) == 1
    r = json.loads((live / "restore-test").read_text())
    assert r["status"] == "FAIL" and r["open"] == ["Fetch the snapshot"] and "nothing there" not in json.dumps(r)

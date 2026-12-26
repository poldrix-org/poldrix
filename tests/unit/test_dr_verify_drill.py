"""CORE-08 unit tests: Verifiable One-Click DR Restore Drill (scripts/dr_verify_drill.py)."""
import importlib.util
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

    (root / "stage/BACKUP_INFO").write_text("2026-12-26T04:00:00Z snapshot=abc123\n")
    (root / "config/compose.yaml").write_text("services:\n  studio: {}\n")
    (root / "config/env").write_text("DOMAIN=data.example.com\nWAREHOUSE=lakehouse\n")
    (root / "stage/db/lakekeeper.dump").write_bytes(b"PGDMP" + b"\x00" * 64)
    (root / "stage/db/roles.sql").write_text("CREATE ROLE poldrix;\n")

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
    (root / "seaweed/ws/p1/wh/gold/orders/data/part-000.parquet").write_bytes(b"PAR1" + b"\x00" * 128)
    return root


def test_healthy_dr_verify_drill_emits_receipt_and_passes(tmp_path, capsys):
    mod = _load_drill()
    snap = _make_healthy_snapshot(tmp_path / "snap")
    out_file = tmp_path / "receipts/latest.json"

    rc = mod.main(["--from-dir", str(snap), "--out", str(out_file)])
    assert rc == 0
    stdout = capsys.readouterr().out
    assert "PASS (5/5 checks)" in stdout and "receipt_sha256:" in stdout

    receipt = json.loads(out_file.read_text())
    assert receipt["status"] == "PASS" and receipt["passed"] == 5 and len(receipt["receipt_sha256"]) == 64
    by_name = {c["name"]: c for c in receipt["checks"]}
    assert by_name["studio_sqlite"]["row_counts"] == {"lakehouses": 2, "products": 1}
    assert by_name["iceberg_storage"]["tables"] == 1 and by_name["iceberg_storage"]["data_files"] == 1

    # JSON output mode works cleanly
    assert mod.main(["--from-dir", str(snap), "--json"]) == 0
    j_rec = json.loads(capsys.readouterr().out)
    assert j_rec["status"] == "PASS" and len(j_rec["receipt_sha256"]) == 64


def test_dr_verify_drill_catches_corruption_and_missing_artifacts(tmp_path):
    mod = _load_drill()

    # 1. Truncated Postgres dump + corrupt SQLite DB + invalid Iceberg metadata JSON
    bad = _make_healthy_snapshot(tmp_path / "bad")
    (bad / "stage/db/lakekeeper.dump").write_bytes(b"NOT_PGDMP")
    (bad / "stage/volumes/poldrix_studio-data/studio.db").write_bytes(b"corrupt sqlite bytes!!")
    (bad / "seaweed/ws/p1/wh/gold/orders/metadata/00001-abc.metadata.json").write_text("{not-json")
    (bad / "stage/BACKUP_INFO").unlink()

    rec = mod.verify_snapshot_dir(bad, snapshot_id="corrupt-1")
    assert rec["status"] == "FAIL" and rec["passed"] == 1
    by_name = {c["name"]: c for c in rec["checks"]}
    assert by_name["backup_manifest"]["ok"] is False
    assert by_name["postgres_dumps"]["ok"] is False and "PGDMP" in by_name["postgres_dumps"]["detail"]
    assert by_name["studio_sqlite"]["ok"] is False
    assert by_name["iceberg_storage"]["ok"] is False
    assert mod.main(["--from-dir", str(bad)]) == 1

    # 2. Encrypted config/env.age without key passes with note; missing key file fails
    enc = _make_healthy_snapshot(tmp_path / "enc")
    (enc / "config/env").unlink()
    (enc / "config/env.age").write_bytes(b"age-encryption.org/v1\n...")
    r_nokey = mod.check_config_and_keys(enc)
    assert r_nokey["ok"] is True and "env.age" in r_nokey["detail"]
    r_badkey = mod.check_config_and_keys(enc, age_key=str(tmp_path / "missing.key"))
    assert r_badkey["ok"] is False and "not found" in r_badkey["detail"]

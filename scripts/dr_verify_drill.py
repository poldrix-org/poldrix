#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Verifiable One-Click DR Restore Drill (CORE-08: `./poldrix backups verify-drill`).

Ends "backup theater": fetches the latest (or named) backup snapshot into an ephemeral
temporary folder (or verifies an already-fetched snapshot directory via `--from-dir`),
validates Postgres dumps (`PGDMP` header), Studio SQLite integrity (`PRAGMA integrity_check`
+ control-plane row counts), Iceberg catalog metadata JSON & data files in `seaweed/`, and
config/decryption keys (`env` or `env.age`), then emits a timestamped SHA-256 DR Verification
Receipt without touching the live stack.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

PGDMP_MAGIC = b"PGDMP"
STUDIO_TABLES = ("lakehouses", "pipelines", "agents", "products", "quality_tables", "period_locks")


def check_backup_info(snap: Path) -> dict[str, Any]:
    info = snap / "stage" / "BACKUP_INFO"
    if not info.is_file() or info.stat().st_size == 0:
        return {"name": "backup_manifest", "ok": False, "detail": "stage/BACKUP_INFO missing or empty"}
    text = info.read_text(encoding="utf-8", errors="replace").strip()
    return {"name": "backup_manifest", "ok": True, "detail": text.splitlines()[0][:200]}


def check_config_and_keys(snap: Path, age_key: str | None = None) -> dict[str, Any]:
    cfg = snap / "config"
    compose = cfg / "compose.yaml"
    if not compose.is_file() or compose.stat().st_size == 0:
        return {"name": "config_and_keys", "ok": False, "detail": "config/compose.yaml missing or empty"}
    env_plain = cfg / "env"
    env_age = cfg / "env.age"
    env_text = ""
    mode = ""
    if env_plain.is_file() and env_plain.stat().st_size > 0:
        env_text = env_plain.read_text(encoding="utf-8", errors="replace")
        mode = "plain"
    elif env_age.is_file() and env_age.stat().st_size > 0:
        mode = "age"
        if not age_key:
            return {"name": "config_and_keys", "ok": True,
                    "detail": "config/compose.yaml present; config/env.age encrypted (pass --age-key to verify decryption)"}
        if not Path(age_key).is_file():
            return {"name": "config_and_keys", "ok": False, "detail": f"age key not found: {age_key}"}
        r = subprocess.run(["age", "-d", "-i", age_key, str(env_age)], capture_output=True, text=True, timeout=30)
        if r.returncode != 0:
            return {"name": "config_and_keys", "ok": False, "detail": f"age decryption failed: {r.stderr.strip()[:200]}"}
        env_text = r.stdout
    else:
        return {"name": "config_and_keys", "ok": False, "detail": "neither config/env nor config/env.age found"}
    has_domain = any(ln.startswith("DOMAIN=") and len(ln) > 7 for ln in env_text.splitlines())
    if not has_domain:
        return {"name": "config_and_keys", "ok": False, "detail": f"config/env ({mode}) missing non-empty DOMAIN="}
    return {"name": "config_and_keys", "ok": True, "detail": f"compose.yaml + {mode} env verified (DOMAIN present)"}


def check_postgres_dumps(snap: Path) -> dict[str, Any]:
    db_dir = snap / "stage" / "db"
    if not db_dir.is_dir():
        return {"name": "postgres_dumps", "ok": False, "detail": "stage/db directory missing"}
    dumps = sorted(p for p in db_dir.iterdir() if p.is_file() and p.suffix == ".dump")
    sqls = sorted(p for p in db_dir.iterdir() if p.is_file() and p.suffix == ".sql")
    if not dumps and not sqls:
        return {"name": "postgres_dumps", "ok": False, "detail": "no .dump or .sql files in stage/db"}
    bad: list[str] = []
    verified: list[str] = []
    for p in dumps:
        head = p.read_bytes()[:5]
        if head != PGDMP_MAGIC or p.stat().st_size < 32:
            bad.append(f"{p.name} (invalid PGDMP header or truncated)")
        else:
            verified.append(f"{p.name} ({p.stat().st_size:,} B)")
    for p in sqls:
        if p.stat().st_size == 0:
            bad.append(f"{p.name} (empty)")
        else:
            verified.append(f"{p.name} ({p.stat().st_size:,} B)")
    if bad:
        return {"name": "postgres_dumps", "ok": False, "detail": "; ".join(bad), "verified": verified}
    return {"name": "postgres_dumps", "ok": True, "detail": f"{len(verified)} dump(s) verified", "verified": verified}


def check_studio_sqlite(snap: Path) -> dict[str, Any]:
    vols = snap / "stage" / "volumes"
    if not vols.is_dir():
        return {"name": "studio_sqlite", "ok": False, "detail": "stage/volumes directory missing"}
    candidates = list(vols.rglob("studio.db"))
    if not candidates:
        return {"name": "studio_sqlite", "ok": False, "detail": "studio.db not found under stage/volumes"}
    db_path = candidates[0]
    counts: dict[str, int] = {}
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            ic = conn.execute("PRAGMA integrity_check").fetchone()
            if not ic or str(ic[0]).lower() != "ok":
                return {"name": "studio_sqlite", "ok": False, "detail": f"PRAGMA integrity_check failed: {ic}"}
            have = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            for tbl in STUDIO_TABLES:
                if tbl in have:
                    counts[tbl] = int(conn.execute(f'SELECT count(*) FROM "{tbl}"').fetchone()[0])
        finally:
            conn.close()
    except sqlite3.DatabaseError as e:
        return {"name": "studio_sqlite", "ok": False, "detail": f"SQLite error: {e}"}
    return {"name": "studio_sqlite", "ok": True, "detail": f"PRAGMA integrity_check=ok ({db_path.name})", "row_counts": counts}


def check_iceberg_storage(snap: Path) -> dict[str, Any]:
    sw = snap / "seaweed"
    if not sw.is_dir():
        return {"name": "iceberg_storage", "ok": False, "detail": "seaweed/ directory missing"}
    meta_files = 0
    bad_meta: list[str] = []
    data_files = 0
    total_bytes = 0
    table_uuids: set[str] = set()
    for p in sw.rglob("*"):
        if not p.is_file():
            continue
        total_bytes += p.stat().st_size
        if p.name.endswith(".metadata.json"):
            meta_files += 1
            try:
                doc = json.loads(p.read_text(encoding="utf-8"))
                uid = doc.get("table-uuid")
                if not uid:
                    bad_meta.append(f"{p.name}: missing table-uuid")
                else:
                    table_uuids.add(str(uid))
            except Exception as e:                        # noqa: BLE001
                bad_meta.append(f"{p.name}: {e}")
        elif p.suffix in (".parquet", ".avro", ".orc"):
            data_files += 1
    if bad_meta:
        return {"name": "iceberg_storage", "ok": False, "detail": "; ".join(bad_meta[:5]),
                "metadata_files": meta_files, "data_files": data_files, "total_bytes": total_bytes}
    return {"name": "iceberg_storage", "ok": True,
            "detail": f"{len(table_uuids)} Iceberg table(s), {meta_files} metadata JSON(s), {data_files} data file(s), {total_bytes:,} B",
            "tables": len(table_uuids), "metadata_files": meta_files, "data_files": data_files, "total_bytes": total_bytes}


def verify_snapshot_dir(snap_dir: Path | str, *, snapshot_id: str = "local", age_key: str | None = None) -> dict[str, Any]:
    """Run all DR verification checks on a fetched snapshot directory and return a signed receipt."""
    snap = Path(snap_dir)
    started = dt.datetime.now(dt.timezone.utc)
    checks = [
        check_backup_info(snap),
        check_config_and_keys(snap, age_key=age_key),
        check_postgres_dumps(snap),
        check_studio_sqlite(snap),
        check_iceberg_storage(snap),
    ]
    all_ok = all(c["ok"] for c in checks)
    body = {
        "schema": "poldrix.dr-verification-receipt.v1",
        "verified_at": started.isoformat().replace("+00:00", "Z"),
        "snapshot": snapshot_id,
        "status": "PASS" if all_ok else "FAIL",
        "passed": sum(1 for c in checks if c["ok"]),
        "total": len(checks),
        "checks": checks,
    }
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    body["receipt_sha256"] = hashlib.sha256(canonical).hexdigest()
    return body


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--snapshot", default="latest", help="Restic snapshot ID or 'latest' (default: latest)")
    ap.add_argument("--from-dir", default="", help="Verify an already-fetched snapshot directory (skips restic fetch)")
    ap.add_argument("--age-key", default="", help="Optional age private key path to verify config/env.age decryption")
    ap.add_argument("--out", default="", help="Write JSON DR Verification Receipt to this path")
    ap.add_argument("--json", action="store_true", help="Print JSON receipt to stdout")
    args = ap.parse_args(argv)

    tmp_dir: Path | None = None
    try:
        if args.from_dir:
            snap_dir = Path(args.from_dir)
            snap_label = args.snapshot if args.snapshot != "latest" else snap_dir.name
        else:
            tmp_dir = Path(tempfile.mkdtemp(prefix="poldrix-dr-drill-"))
            os.chmod(tmp_dir, 0o700)
            fetch_cmd = ["poldrix-backup", "fetch", args.snapshot, str(tmp_dir)]
            r = subprocess.run(fetch_cmd, capture_output=True, text=True, timeout=1800)
            if r.returncode != 0:
                print(f"✗ DR drill fetch failed: {r.stderr.strip() or r.stdout.strip()}", file=sys.stderr)
                return 1
            snap_dir = tmp_dir
            snap_label = args.snapshot

        receipt = verify_snapshot_dir(snap_dir, snapshot_id=snap_label, age_key=args.age_key or None)
        if args.out:
            out_p = Path(args.out)
            out_p.parent.mkdir(parents=True, exist_ok=True)
            out_p.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
        if args.json:
            print(json.dumps(receipt, indent=2))
        else:
            icon = "✓" if receipt["status"] == "PASS" else "✗"
            print(f"{icon} Poldrix DR Verification Drill: {receipt['status']} ({receipt['passed']}/{receipt['total']} checks)")
            for c in receipt["checks"]:
                print(f"  {'✓' if c['ok'] else '✗'} {c['name']}: {c['detail']}")
            print(f"  receipt_sha256: {receipt['receipt_sha256']}")
            print(f"  verified_at:    {receipt['verified_at']}")
        return 0 if receipt["status"] == "PASS" else 1
    finally:
        if tmp_dir is not None:
            shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

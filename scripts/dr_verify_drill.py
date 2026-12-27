#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Restore drill (`./poldrix backups verify-drill`): is the latest (or a named) backup one you could restore from?

Fetches the snapshot into a temporary folder (or takes one fetched before: --from-dir) and, without touching the running
stack: restores every database into throwaway Postgres containers (no network, removed afterwards; the image the stack runs),
checks Studio's SQLite database, the Iceberg tables' metadata and data files against what BACKUP_INFO counted, and the
settings (env, or env.age with --age-key). What couldn't be looked at is "not verified", never "ok": PASS (exit 0) means every
check was made and passed, PARTIAL (exit 2) that nothing failed but something wasn't verified, FAIL is exit 1.

--out writes the result as JSON with its SHA-256: a checksum to spot a damaged file, not a signature (whoever can change the
file can work it out again). It isn't a rehearsal of the whole restore: that is scripts/restore.sh on a spare server
(docs/backup.md).
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import gzip
import hashlib
import json
import os
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

PGDMP_MAGIC = b"PGDMP"
INNER = Path("var/backups/poldrix")                       # (where a fetched snapshot has it all: poldrix-backup fetch)
LIVE = Path("/var/backups/poldrix")
STUDIO_TABLES = ("lakehouses", "pipelines", "agents", "products", "quality_tables", "period_locks")


def root_of(d: Path) -> Path:
    """The backup itself in a folder `poldrix-backup fetch` filled, or that folder."""
    return d / INNER if (d / INNER).is_dir() else d


def info_of(snap: Path) -> dict[str, str]:
    try:
        text = (snap / "stage" / "BACKUP_INFO").read_text(encoding="utf-8", errors="replace")
    except OSError:
        return {}
    return {k.strip(): v.strip() for k, sep, v in (ln.partition("=") for ln in text.splitlines()) if sep}


def unverified(name: str, detail: str, **more: Any) -> dict[str, Any]:
    return {"name": name, "ok": False, "verified": False, "detail": detail, **more}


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
            return unverified("config_and_keys", "compose.yaml is there; env.age is encrypted: give --age-key to check that it opens")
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


def _docker(*a: str, **kw: Any) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", *a], capture_output=True, timeout=kw.pop("timeout", 120), **kw)


def postgres_image(snap: Path) -> str:
    """The Postgres the backed up stack ran (its rendered compose file)."""
    try:
        m = re.search(r"image:\s*[\"']?(postgres:[\w.@:-]+)", (snap / "config" / "compose.yaml").read_text(encoding="utf-8", errors="replace"))
    except OSError:
        m = None
    return m[1] if m else ""


@contextlib.contextmanager
def throwaway_postgres(image: str, user: str):
    """A Postgres of its own, without network or ports, gone afterwards with what was restored into it."""
    name = f"poldrix-drill-{user}-{os.getpid()}"
    r = _docker("run", "-d", "--rm", "--network", "none", "--name", name, "-e", f"POSTGRES_USER={user}", "-e", "POSTGRES_HOST_AUTH_METHOD=trust", image, timeout=600)
    if r.returncode:
        raise RuntimeError(f"no throwaway Postgres: {r.stderr.decode(errors='replace').strip()[-300:]}")
    try:
        for _ in range(120):                              # (over TCP: while it sets itself up it answers on its socket only)
            if _docker("exec", name, "pg_isready", "-q", "-h", "127.0.0.1", "-U", user).returncode == 0:
                break
            time.sleep(0.5)
        else:
            raise RuntimeError("the throwaway Postgres didn't start within a minute")
        yield name
    finally:
        _docker("rm", "-f", "-v", name)


def _psql(name: str, user: str, sql: str, db: str = "postgres") -> str:
    r = _docker("exec", name, "psql", "-U", user, "-d", db, "-Atqc", sql)
    if r.returncode:
        raise RuntimeError(r.stderr.decode(errors="replace").strip()[-300:])
    return r.stdout.decode().strip()


def _load_sql(name: str, user: str, path: Path, expected: str, timeout: int) -> str:
    """Run a dump of statements; the first errors that aren't expected ("" when none), as scripts/restore.sh judges them."""
    with path.open("rb") as f:
        r = _docker("exec", "-i", name, "psql", "-U", user, "-d", "postgres", "-q", "-o", "/dev/null", stdin=f, timeout=timeout)
    err = r.stderr.decode(errors="replace").splitlines()
    bad = [x for x in err if re.search(r"(ERROR|FATAL|PANIC):", x) and not re.search(expected, x)]
    return "; ".join(bad[:3]) or ("" if r.returncode == 0 else f"psql ended with {r.returncode}")


TABLES = "select count(*) from pg_class c join pg_namespace n on n.oid=c.relnamespace where c.relkind in ('r','p') and n.nspname not in ('pg_catalog','information_schema')"


def restore_databases(snap: Path, image: str, timeout: int = 3600) -> tuple[list[str], list[str]]:
    """Restore stage/db as scripts/restore.sh does, into throwaway servers: (what went in, what failed)."""
    db_dir, good, bad = snap / "stage" / "db", [], []
    with throwaway_postgres(image, "postgres") as c:
        if err := _load_sql(c, "postgres", db_dir / "globals.sql", "already exists", timeout):
            bad.append(f"globals.sql: {err}")
        for p in sorted(db_dir.glob("*.dump")):
            d = p.stem
            try:
                _psql(c, "postgres", f'create database "{d}"')
                with p.open("rb") as f:
                    r = _docker("exec", "-i", c, "pg_restore", "-U", "postgres", "-d", d, stdin=f, timeout=timeout)
                if r.returncode:
                    raise RuntimeError(r.stderr.decode(errors="replace").strip()[-300:])
                good.append(f"{d} ({_psql(c, 'postgres', TABLES, d)} tables)")
            except (RuntimeError, subprocess.TimeoutExpired) as e:
                bad.append(f"{p.name}: {e}")
    if (db_dir / "sqldb.sql").is_file():
        with throwaway_postgres(image, "sqldb") as c:
            if err := _load_sql(c, "sqldb", db_dir / "sqldb.sql", 'role "sqldb" already exists|database "sqldb" already exists', timeout):
                bad.append(f"sqldb.sql: {err}")
            else:
                n = _psql(c, "sqldb", "select count(*) from pg_database where not datistemplate and datname not in ('postgres','sqldb')")
                good.append(f"sqldb.sql ({n} workspace databases)")
    return good, bad


def check_postgres_dumps(snap: Path, *, restore: bool = True, timeout: int = 3600) -> dict[str, Any]:
    name = "postgres_dumps"
    db_dir = snap / "stage" / "db"
    if not db_dir.is_dir():
        return {"name": name, "ok": False, "detail": "stage/db directory missing"}
    dumps = {p.stem: p for p in db_dir.glob("*.dump")}
    bad = [f"{d}.dump is missing (BACKUP_INFO lists it)" for d in info_of(snap).get("databases", "").split() if d not in dumps]
    if not dumps:
        bad.append("no .dump files in stage/db")
    for p in dumps.values():
        with p.open("rb") as f:
            if f.read(5) != PGDMP_MAGIC:
                bad.append(f"{p.name} isn't a Postgres dump (no PGDMP header)")
    if not (db_dir / "globals.sql").is_file():
        bad.append("globals.sql (the roles) is missing")
    bad += [f"{p.name} is empty" for p in db_dir.glob("*.sql") if p.stat().st_size == 0]
    if bad:
        return {"name": name, "ok": False, "detail": "; ".join(bad)}
    image = postgres_image(snap)
    if not restore or not image or not shutil.which("docker"):
        why = "--no-restore" if not restore else "no Postgres image in config/compose.yaml" if not image else "no Docker here"
        return unverified(name, f"{len(dumps)} dump(s) are there, not restored ({why})")
    try:
        good, bad = restore_databases(snap, image, timeout)
    except (RuntimeError, OSError, subprocess.TimeoutExpired) as e:
        return unverified(name, f"{len(dumps)} dump(s) are there, not restored: {e}")
    if bad:
        return {"name": name, "ok": False, "detail": "; ".join(bad)[:1000], "restored": good}
    return {"name": name, "ok": True, "detail": f"restored into a throwaway Postgres: {', '.join(good)}", "restored": good}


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


def _whole_parquet(p: Path) -> bool:
    """It starts and ends as Parquet does (its footer is written last)."""
    if p.stat().st_size < 12:
        return False
    with p.open("rb") as f:
        head = f.read(4)
        f.seek(-4, os.SEEK_END)
        return head == f.read(4) and head in (b"PAR1", b"PARE")


def check_iceberg_storage(snap: Path) -> dict[str, Any]:
    sw = snap / "seaweed"
    if not sw.is_dir():
        return {"name": "iceberg_storage", "ok": False, "detail": "seaweed/ directory missing"}
    meta_files = files = 0
    bad_meta: list[str] = []
    data_files = 0
    total_bytes = 0
    table_uuids: set[str] = set()
    view_uuids: set[str] = set()
    for p in sw.rglob("*"):
        if not p.is_file():
            continue
        files += 1
        total_bytes += p.stat().st_size
        if p.name.endswith(".metadata.json"):
            meta_files += 1
            try:
                raw = p.read_bytes()
                doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                if doc.get("table-uuid"):
                    table_uuids.add(str(doc["table-uuid"]))
                elif doc.get("view-uuid"):                    # (a saved view has a metadata file of its own)
                    view_uuids.add(str(doc["view-uuid"]))
                else:
                    bad_meta.append(f"{p.name}: neither a table's nor a view's metadata (no uuid)")
            except Exception as e:                        # noqa: BLE001
                bad_meta.append(f"{p.name}: {e}")
        elif p.suffix in (".parquet", ".avro", ".orc"):
            data_files += 1
            if p.suffix == ".parquet" and not _whole_parquet(p):
                bad_meta.append(f"{p.name}: cut short, or not Parquet")
    # (the folder is kept current while the platform runs, so a few files more or fewer than when they were counted is normal)
    want = info_of(snap).get("seaweed_files", "")
    if want.isdigit() and files < int(want) - max(20, int(want) // 50):
        bad_meta.insert(0, f"{files:,} files, while the backup counted {int(want):,}")
    elif not want.isdigit() and not bad_meta:
        return unverified("iceberg_storage", f"{files:,} files; BACKUP_INFO doesn't say how many there should be", metadata_files=meta_files, data_files=data_files, total_bytes=total_bytes)
    if bad_meta:
        return {"name": "iceberg_storage", "ok": False, "detail": "; ".join(bad_meta[:5]),
                "metadata_files": meta_files, "data_files": data_files, "total_bytes": total_bytes}
    return {"name": "iceberg_storage", "ok": True,
            "detail": f"{len(table_uuids)} Iceberg table(s), {len(view_uuids)} view(s), {meta_files} metadata JSON(s), {data_files} data file(s), {total_bytes:,} B",
            "tables": len(table_uuids), "views": len(view_uuids), "metadata_files": meta_files, "data_files": data_files, "total_bytes": total_bytes}


def verify_snapshot_dir(snap_dir: Path | str, *, snapshot_id: str = "local", age_key: str | None = None, restore: bool = True,
                        timeout: int = 3600) -> dict[str, Any]:
    """Run every check on a fetched snapshot; the result, with its checksum."""
    snap = root_of(Path(snap_dir))
    started = dt.datetime.now(dt.timezone.utc)
    checks = [
        check_backup_info(snap),
        check_config_and_keys(snap, age_key=age_key),
        check_postgres_dumps(snap, restore=restore, timeout=timeout),
        check_studio_sqlite(snap),
        check_iceberg_storage(snap),
    ]
    for c in checks:
        c.setdefault("verified", True)
    failed = [c for c in checks if c["verified"] and not c["ok"]]
    body = {
        "schema": "poldrix.dr-verification-receipt.v2",
        "verified_at": started.isoformat().replace("+00:00", "Z"),
        "snapshot": snapshot_id,
        "status": "FAIL" if failed else "PASS" if all(c["ok"] for c in checks) else "PARTIAL",
        "passed": sum(1 for c in checks if c["ok"]),
        "not_verified": sum(1 for c in checks if not c["verified"]),
        "total": len(checks),
        "checks": checks,
    }
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    body["receipt_sha256"] = hashlib.sha256(canonical).hexdigest()
    return body


def room_for(work: Path) -> str:
    """Why a snapshot won't fit in the work folder, "" when it does (by this host's own backup folder: a snapshot is a copy of it)."""
    if not LIVE.is_dir():
        return ""
    r = subprocess.run(["du", "-sk", str(LIVE)], capture_output=True, text=True, timeout=600)
    size = r.stdout.split()[0] if r.stdout.split() else ""
    need, free = int(size) * 1024 * 12 // 10 if size.isdigit() else 0, shutil.disk_usage(work).free
    return f"{work} has {free / 1e9:.1f} GB free and a snapshot takes about {need / 1e9:.1f} GB: give a bigger disk with --work-dir" if free < need else ""


MARK = {"PASS": "✓", "PARTIAL": "–", "FAIL": "✗"}


def leave_result(receipt: dict[str, Any], prepared_at: str = "", host: str | None = None) -> bool:
    """The result, short, where Studio's Status page finds it: next to the last backup's time (LIVE/restore-test, read by sysmon).
    Only on the platform's own server, and only of its own backup (`host`: whose the snapshot is): a drill elsewhere, or of
    another installation's snapshot, says nothing about this one's. True when it was left."""
    if not (LIVE / "last-ok").exists() or (host is not None and host != socket.gethostname()):
        return False
    short = {"verified_at": receipt["verified_at"], "prepared_at": prepared_at, "snapshot": receipt["snapshot"], "status": receipt["status"],
             "passed": receipt["passed"], "total": receipt["total"], "open": [c["name"] for c in receipt["checks"] if not c["ok"]]}
    tmp = LIVE / "restore-test.tmp"
    try:
        tmp.write_text(json.dumps(short) + "\n", encoding="utf-8")
        tmp.chmod(0o644)
        tmp.replace(LIVE / "restore-test")
    except OSError as e:
        print(f"The result couldn't be left for the Status page: {e}", file=sys.stderr)
        return False
    return True


def not_fetched(snapshot: str, why: str, tried: bool = True) -> int:
    """The snapshot didn't come back from where backups are kept: that's a failed restore test (unless nothing was tried: no
    target set up here, or no poldrix-backup)."""
    print(f"✗ The snapshot couldn't be fetched: {why}", file=sys.stderr)
    if not tried:
        return 1
    leave_result({"verified_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "snapshot": snapshot, "status": "FAIL", "passed": 0, "total": 1,
                  "checks": [{"name": "Fetch the snapshot", "ok": False}]})
    return 1


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--snapshot", default="latest", help="Restic snapshot ID or 'latest' (default: latest)")
    ap.add_argument("--from-dir", default="", help="Verify a snapshot fetched before (`poldrix-backup fetch`) instead of fetching one")
    ap.add_argument("--age-key", default="", help="age private key file, to check that config/env.age opens")
    ap.add_argument("--no-restore", action="store_true", help="Don't restore the databases (they're then not verified)")
    ap.add_argument("--work-dir", default="/var/tmp", help="Where to unpack the snapshot: it needs the backup's size, and is emptied afterwards")
    ap.add_argument("--timeout", type=int, default=4 * 3600, help="Seconds the fetch, and each database's restore, may take (default: 4 hours)")
    ap.add_argument("--out", default="", help="Write the result as JSON to this path")
    ap.add_argument("--json", action="store_true", help="Print the result as JSON")
    args = ap.parse_args(argv)

    tmp_dir: Path | None = None
    try:
        if args.from_dir:
            snap_dir = Path(args.from_dir)
            snap_label = args.snapshot if args.snapshot != "latest" else snap_dir.name
        else:
            if why := room_for(Path(args.work_dir)):
                print(f"✗ {why}", file=sys.stderr)
                return 1
            tmp_dir = Path(tempfile.mkdtemp(prefix="poldrix-dr-drill-", dir=args.work_dir))      # (0700)
            try:
                r = subprocess.run(["poldrix-backup", "fetch", args.snapshot, str(tmp_dir)], capture_output=True, text=True, timeout=args.timeout)
            except (OSError, subprocess.TimeoutExpired) as e:
                return not_fetched(args.snapshot, str(e), tried=isinstance(e, subprocess.TimeoutExpired))
            if r.returncode != 0:
                return not_fetched(args.snapshot, r.stderr.strip() or r.stdout.strip(), tried=r.returncode != 2)      # (2: poldrix-backup has no target)
            snap_dir = tmp_dir
            snap_label = args.snapshot

        receipt = verify_snapshot_dir(snap_dir, snapshot_id=snap_label, age_key=args.age_key or None, restore=not args.no_restore, timeout=args.timeout)
        if args.out:
            out_p = Path(args.out)
            out_p.parent.mkdir(parents=True, exist_ok=True)
            out_p.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
        info = info_of(root_of(snap_dir))
        left = leave_result(receipt, info.get("prepared_at", ""), info.get("host", ""))
        if args.json:
            print(json.dumps(receipt, indent=2))
        else:
            print(f"{MARK[receipt['status']]} Poldrix restore drill: {receipt['status']} ({receipt['passed']}/{receipt['total']} checks passed"
                  + (f", {receipt['not_verified']} not verified" if receipt["not_verified"] else "") + ")")
            for c in receipt["checks"]:
                print(f"  {'✓' if c['ok'] else '✗' if c['verified'] else '– not verified:'} {c['name']}: {c['detail']}")
            print(f"  sha256 of the result: {receipt['receipt_sha256']}")
            print(f"  verified_at:          {receipt['verified_at']}")
            if left:
                print("  Studio's Status page shows this result from now on.")
        return {"PASS": 0, "FAIL": 1, "PARTIAL": 2}[receipt["status"]]
    finally:
        if tmp_dir is not None:
            shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

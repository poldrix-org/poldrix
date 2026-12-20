"""scripts/restore.sh stops on a failed step and doesn't start the stack on a partial copy; a pushed snapshot leaves no
stack.env behind (it would override ./poldrix backups setup for good); an encrypted env is never left in the clear next
to the snapshot. (Docker, rsync and age stood in for.)"""
import os
import shutil
import subprocess

from support import repo_path

SCRIPTS = repo_path("scripts")

DOCKER = r'''#!/bin/sh
echo "docker $*" >> "$LOG"
case "$*" in
  "volume inspect"*) exit 1 ;;
  *"pg_restore"*) exit "${PG_RESTORE_RC:-0}" ;;
  *"select count(*) from pg_database where datname"*) echo 1 ;;
  *"filer.copy"*) exit "${FILER_COPY_RC:-0}" ;;
  *" shell -master="*) echo "1 directories, ${FILER_FILES:-2} files" ;;
esac
exit 0
'''


def _restore(tmp_path, encrypted=False, **env):
    repo, b, etc, snap = tmp_path / "repo", tmp_path / "bin", tmp_path / "etc", tmp_path / "snap"
    (repo / "scripts").mkdir(parents=True)
    b.mkdir()
    etc.mkdir()
    shutil.copy(SCRIPTS / "restore.sh", repo / "scripts/restore.sh")
    stubs = {repo / "poldrix": "#!/bin/sh\nexit 0\n", b / "docker": DOCKER,
             b / "rsync": '#!/bin/sh\necho "rsync $*" >> "$LOG"\nexit "${RSYNC_RC:-0}"\n',
             b / "age": '#!/bin/sh\necho "age $*" >> "$LOG"\ncat "$T/plain-env"\n'}
    for name in ("du", "chown", "cp", "mkdir"):
        stubs[b / name] = f'#!/bin/sh\necho "{name} $*" >> "$LOG"\n'
    for f, body in stubs.items():
        f.write_text(body)
        f.chmod(0o755)
    for d in ("stage/volumes/poldrix_studio-data", "stage/db", "config", "seaweed/buckets/b1"):
        (snap / d).mkdir(parents=True)
    (snap / "stage/BACKUP_INFO").write_text("snapshot\n")
    (snap / "stage/db/studio.dump").write_text("dump")
    (snap / "stage/db/globals.sql").write_text("-- roles\n")
    (snap / "seaweed/buckets/b1/x.parquet").write_text("x")
    (snap / "seaweed/buckets/b1/y.parquet").write_text("y")
    (snap / "config/compose.yaml").write_text("image: chrislusf/seaweedfs:4\n")
    (tmp_path / "plain-env").write_text("DOMAIN=x\nBACKUP_TARGET=/old\n")
    if encrypted:
        (snap / "config/env.age").write_text("age-encrypted")
        (tmp_path / "key").write_text("AGE-SECRET-KEY")
    else:
        (snap / "config/env").write_text("DOMAIN=x\nBACKUP_TARGET=/old\n")
    (etc / "stack.env").write_text("BACKUP_TARGET=/old\n")              # (left by an earlier restore)
    e = {**os.environ, "PATH": f"{b}:{os.environ['PATH']}", "LOG": str(tmp_path / "log"), "T": str(tmp_path),
         "POLDRIX_BACKUP_ETC": str(etc), "TMPDIR": str(tmp_path), "NO_FIREWALL": "1",
         **({"AGE_KEY": str(tmp_path / "key")} if encrypted else {}), **env}
    p = subprocess.run(["bash", str(repo / "scripts/restore.sh"), str(snap)], env=e, capture_output=True, text=True, timeout=60)
    log = (tmp_path / "log").read_text() if (tmp_path / "log").exists() else ""
    return p, log.splitlines(), snap, etc


def _started(log):
    return any(ln.startswith("docker compose") and ln.endswith(" up -d") for ln in log)


def test_a_clean_restore_starts_the_stack(tmp_path):
    p, log, _, _ = _restore(tmp_path)
    assert p.returncode == 0, p.stdout + p.stderr
    assert _started(log) and "done." in p.stdout and "FAILED" not in p.stdout


def test_a_failed_database_restore_starts_nothing(tmp_path):
    p, log, _, _ = _restore(tmp_path, PG_RESTORE_RC="1")
    assert p.returncode == 1 and "database studio: pg_restore reported errors" in p.stdout and "NOT DONE" in p.stdout
    assert not _started(log) and "done." not in p.stdout


def test_force_starts_on_what_was_restored(tmp_path):
    p, log, _, _ = _restore(tmp_path, PG_RESTORE_RC="1", FORCE="1")
    assert p.returncode == 0 and _started(log) and "FORCE=1" in p.stdout


def test_files_missing_in_the_filer_are_a_failure(tmp_path):
    p, log, _, _ = _restore(tmp_path, FILER_FILES="1")           # (filer.copy said nothing, but one of two files is there)
    assert p.returncode == 1 and "/buckets/b1: 1 of 2 files in the filer" in p.stdout and not _started(log)
    p, log, _, _ = _restore(tmp_path / "again", FILER_COPY_RC="1")
    assert p.returncode == 1 and "/buckets/b1: the copy stopped" in p.stdout and not _started(log)


def test_a_data_only_restore_says_when_it_failed(tmp_path):
    p, log, _, _ = _restore(tmp_path, PG_RESTORE_RC="1", NO_START="1")
    assert p.returncode == 1 and "the data is in place" not in p.stdout


def test_a_failed_volume_copy_stops_before_anything_else(tmp_path):
    p, log, _, _ = _restore(tmp_path, RSYNC_RC="11")
    assert p.returncode == 1 and "couldn't be put back" in p.stdout
    assert not any("poldrix-db" in ln for ln in log) and not _started(log)


def test_a_pushed_snapshot_leaves_no_stack_env(tmp_path):
    p, _, _, etc = _restore(tmp_path)
    assert p.returncode == 0 and not (etc / "stack.env").exists()


def test_an_encrypted_env_is_never_left_in_the_clear(tmp_path):
    p, log, snap, etc = _restore(tmp_path, encrypted=True)
    assert p.returncode == 0, p.stdout + p.stderr
    assert not (snap / "config/env").exists() and not list(tmp_path.glob("poldrix-restore-env.*"))     # (the temporary copy: gone)
    assert (etc / "stack.env").read_text().startswith("DOMAIN=x")                                      # (a pull site's alerts read it)
    assert any("--env-file" in ln and "poldrix-restore-env." in ln for ln in log)
    p, log, snap, etc = _restore(tmp_path / "failing", encrypted=True, PG_RESTORE_RC="1")
    assert p.returncode == 1 and not (snap / "config/env").exists() and not list((tmp_path / "failing").glob("poldrix-restore-env.*"))

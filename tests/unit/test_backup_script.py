"""deploy/host/poldrix-backup.sh `run`: a failed dump is never stored as a backup (nor marked ok); the repository's .env
wins over a stack.env a restore left behind; each installation forgets only its own snapshots; Lakekeeper's catalog is
dumped while the streaming services are paused. (Docker, restic and runuser stood in for.)"""
import os
import subprocess

from support import repo_path

SCRIPT = repo_path("deploy/host/poldrix-backup.sh")

DOCKER = r'''#!/bin/sh
echo "docker $*" >> "$LOG"
case "$*" in
  "ps -q -f label=com.docker.compose.project=poldrix -f label=com.docker.compose.service="*) echo "c-${*##*service=}" ;;
  *"pg_dumpall"*) echo "-- dumped" ;;
  *"psql -U postgres -Atc"*) printf 'keycloak\nlakekeeper\nstudio\n' ;;
  *"pg_restore --list"*) cat > /dev/null ;;
  *"pg_dump -U postgres -Fc "*)
    d=${*##* }
    if [ "$d" = "${FAIL_DUMP:-}" ]; then echo "half a dump"; exit 1; fi
    echo "dump of $d" ;;
esac
exit 0
'''


def _run(tmp_path, args=("run",), **env):
    b, etc, repo, binp = tmp_path / "b", tmp_path / "etc", tmp_path / "repo", tmp_path / "bin"
    for d in (b / "stage/db", etc, repo, binp, tmp_path / "vol"):
        d.mkdir(parents=True, exist_ok=True)
    (etc / "repo-dir").write_text(f"{repo}\n")
    (repo / ".env").write_text("DOMAIN=x\nBACKUP_TARGET=/new-target\nBACKUP_PASSWORD=pw\n")       # (./poldrix backups setup)
    (etc / "stack.env").write_text("DOMAIN=x\nBACKUP_TARGET=/old-target\nBACKUP_PASSWORD=old\n")  # (a restore left it)
    stubs = {
        "docker": DOCKER,
        "restic": '#!/bin/sh\necho "restic $* repo=$RESTIC_REPOSITORY" >> "$LOG"\ncase "$1" in snapshots) echo "[{\\"short_id\\":\\"d261daae\\"}]" ;; esac\nexit 0\n',
        "runuser": '#!/bin/sh\necho "runuser $*" >> "$LOG"\necho "services: {}"\n',
        "rsync": '#!/bin/sh\necho "rsync $*" >> "$LOG"\n',
        "chown": '#!/bin/sh\n',
    }
    for name, body in stubs.items():
        (binp / name).write_text(body)
        (binp / name).chmod(0o755)
    e = {**os.environ, "PATH": f"{binp}:{os.environ['PATH']}", "LOG": str(tmp_path / "log"),
         "POLDRIX_BACKUP_DIR": str(b), "POLDRIX_BACKUP_VOLUMES": str(tmp_path / "vol"), "POLDRIX_BACKUP_ETC": str(etc), **env}
    e.pop("POLDRIX_BACKUP_ENV", None)
    p = subprocess.run(["bash", str(SCRIPT), *args], env=e, capture_output=True, text=True, timeout=60)
    log = (tmp_path / "log").read_text().splitlines() if (tmp_path / "log").exists() else []
    return p, log, b, etc


def test_pre_upgrade_snapshots_are_tagged_and_never_pruned(tmp_path):
    p, log, _, _ = _run(tmp_path, args=("run", "--tag", "pre-upgrade"))
    assert p.returncode == 0, p.stderr
    assert any(ln.startswith("restic backup") and "--tag poldrix --tag pre-upgrade" in ln for ln in log)
    assert any(ln.startswith("restic forget") and "--keep-tag pre-upgrade" in ln for ln in log)

    p2, log2, _, _ = _run(tmp_path, args=("protect", "57a8763f"))
    assert p2.returncode == 0, p2.stderr
    assert p2.stdout.strip() == "d261daae"
    assert any(ln.startswith("restic tag") and "--add pre-upgrade 57a8763f" in ln for ln in log2)
    assert any(ln.startswith("restic snapshots") and "--tag poldrix,pre-upgrade" in ln for ln in log2)

    poldrix_cli = (SCRIPT.parents[2] / "poldrix").read_text()
    fetch_idx = poldrix_cli.index("./poldrix backups fetch $snap /var/tmp/poldrix-restore")
    down_idx = poldrix_cli.index("docker compose -p poldrix down -v", fetch_idx)
    assert fetch_idx < down_idx


def test_a_good_run_is_stored_to_the_repositorys_target_under_its_own_name(tmp_path):
    p, log, b, etc = _run(tmp_path)
    assert p.returncode == 0, p.stderr
    backup = [ln for ln in log if ln.startswith("restic backup")]
    assert backup and "repo=/new-target" in backup[0]                       # (not the stack.env a restore left)
    host = (etc / "restic-host").read_text().strip()
    assert host.startswith("poldrix-") and f"--host {host}" in backup[0]
    assert any(ln.startswith("restic forget") and f"--host {host}" in ln for ln in log)
    assert (b / "last-ok").exists() and (b / "stage/db/studio.dump").read_text() == "dump of studio\n"
    assert not any("python3" in ln and "runuser" not in ln for ln in log)  # (the renderer: as the checkout's owner)
    assert any(ln.startswith("runuser -u ") and " -- python3 -I " in ln for ln in log)


def test_an_installation_that_backed_up_before_keeps_its_name(tmp_path):
    (tmp_path / "b").mkdir()
    (tmp_path / "b/last-ok").write_text("20261201T000000Z\n")
    p, log, _, etc = _run(tmp_path)
    assert p.returncode == 0 and (etc / "restic-host").read_text().strip() == "poldrix"


def test_a_failed_dump_is_never_stored_nor_marked_ok(tmp_path):
    (tmp_path / "b/stage/db").mkdir(parents=True)
    (tmp_path / "b/stage/db/studio.dump").write_text("the last good one")
    (tmp_path / "b/last-ok").write_text("20261201T000000Z\n")
    p, log, b, _ = _run(tmp_path, FAIL_DUMP="studio")
    assert p.returncode == 1
    assert (b / "stage/db/studio.dump").read_text() == "the last good one"
    assert not any(ln.startswith("restic backup") for ln in log)
    assert (b / "last-ok").read_text() == "20261201T000000Z\n" and (b / "run-failed").exists()


def test_the_catalog_is_dumped_while_streaming_is_paused(tmp_path):
    p, log, _, _ = _run(tmp_path)
    assert p.returncode == 0, p.stderr
    pause = next(i for i, ln in enumerate(log) if ln.startswith("docker pause"))
    unpause = next(i for i, ln in enumerate(log) if ln.startswith("docker unpause"))
    lk = next(i for i, ln in enumerate(log) if "pg_dump -U postgres -Fc lakekeeper" in ln)
    studio = next(i for i, ln in enumerate(log) if "pg_dump -U postgres -Fc studio" in ln)
    assert studio < pause < lk < unpause


def test_where_it_went_and_its_size_are_left_for_studio_without_the_login(tmp_path):
    p, log, b, etc = _run(tmp_path)
    assert p.returncode == 0, p.stderr
    assert (b / "kept-at").read_text().splitlines()[0] == "/new-target" and int((b / "size").read_text()) > 0
    assert (b / "kept-at").stat().st_mode & 0o777 == 0o644 == (b / "size").stat().st_mode & 0o777
    fn = SCRIPT.read_text()
    fn = fn[fn.index("kept_at() {"):fn.index("\n}\n", fn.index("kept_at() {")) + 3]
    here = tmp_path / "folder"
    here.mkdir()
    for target, said in (("rest:https://user:p/w@backup.example.com/poldrix", "rest:https://backup.example.com/poldrix"), ("sftp:someone@backup.example.com:/x", "sftp:backup.example.com:/x"),
                         ("s3:https://store.example.com/b?key=1", "s3:https://store.example.com/b"), (str(here), f"{here}\nsame"), ("/not/there", "/not/there\nserver")):
        subprocess.run(["bash", "-euo", "pipefail", "-c", f'B={tmp_path}; VOL={tmp_path}\n{fn}\nkept_at "$1"', "x", target], check=True)
        assert (tmp_path / "kept-at").read_text().strip() == said

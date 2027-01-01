#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# poldrix backups, the stack's host's side (docs/backup.md). Installed as /usr/local/sbin/poldrix-backup by
# scripts/install-host-backup.sh. Two ways to get the copies off the host:
#
# Push (any target, restic; BACKUP_TARGET in .env): poldrix-backup.timer runs `run` (hourly or daily):
#   run         prepare, then a restic snapshot of /var/backups/poldrix to BACKUP_TARGET (encrypted with BACKUP_PASSWORD,
#               deduplicated), then forget/prune by BACKUP_KEEP. Targets: a folder (/mnt/backup/poldrix), S3 or an
#               S3-compatible store (s3:https://host/bucket/poldrix, BACKUP_S3_ACCESS_KEY/_SECRET_KEY), SFTP
#               (sftp:user@host:/path, root's SSH key), restic's REST server (rest:https://user:pw@host/poldrix).
#   list        the snapshots (last-id: the newest one's id);  fetch [<snapshot>|latest] <dir>: one of them into <dir>,
#               for scripts/restore.sh
# Pull (a backup server logs in, set up by a site: deploy/sites/<site>/): as `poldrixbackup`, with a key whose forced
# command is `sudo /usr/local/sbin/poldrix-backup "$SSH_ORIGINAL_COMMAND"`, so the key can do only this:
#   prepare     consistent copies of everything into /var/backups/poldrix/stage
#   rsync ...   read-only rsync of /var/backups/poldrix (rrsync), for the pull itself
#   done <id>   the backup server has stored snapshot <id>
# Both: check (timer, every 30 min: alert when the last stored backup is older than BACKUP_STALE_AFTER), status,
# test-alert. Run as root.
#
# What's in /var/backups/poldrix:
#   stage/db/        pg_dump of every database (custom format) + roles
#                    + sqldb.sql: the workspaces' SQL databases (pg_dumpall of the sqldb server)
#   stage/volumes/   Docker volumes as files; SQLite databases through SQLite's online backup;
#                    Kafka and RisingWave copied while paused together (a few seconds)
#   seaweed/         every file in SeaweedFS, kept current by the seaweed-backup service
#   config/          the env, the whole .env and the rendered compose file. Pull: written by scripts/deploy.py, the
#                    env and .env encrypted with age (env.age, dotenv.age: only the platform owner's key opens them;
#                    /etc/poldrix-backup/age.pub here is its public half); the host's own copy of the env, for alerts,
#                    is /etc/poldrix-backup/stack.env, outside what is pulled. Push: copied from the repository at
#                    every run (/etc/poldrix-backup/repo-dir names it), in the clear here: the restic repository is
#                    encrypted.
# Not backed up (rebuilt): OpenMetadata's search index, OPA policies, images, SeaweedFS internals.
set -euo pipefail
umask 077
# (the three POLDRIX_BACKUP_* paths are for tests: tests/unit/test_backup_script.py)
B=${POLDRIX_BACKUP_DIR:-/var/backups/poldrix}
S=$B/stage
P=poldrix
VOL=${POLDRIX_BACKUP_VOLUMES:-/var/lib/docker/volumes}
ETC=${POLDRIX_BACKUP_ETC:-/etc/poldrix-backup}
SELF=$(readlink -f "${BASH_SOURCE[0]}")
LIVE_VOLUMES="studio-data hub-data trino-catalogs traefik openmetadata-keys opa-data"
PAUSED_VOLUMES="kafka-data risingwave-data"
PAUSED_SERVICES="kafka risingwave"

# the settings: push, the repository's .env when it names a BACKUP_TARGET (what ./poldrix backups setup writes: a
# stack.env a restore left behind never overrides it); pull, the stack's env (stack.env, written by deploy.py).
# POLDRIX_BACKUP_ENV names another file: ./poldrix backups fetch on a new server, before anything is installed there
REPO=$(cat "$ETC/repo-dir" 2>/dev/null || true)
if [ -n "${POLDRIX_BACKUP_ENV:-}" ]; then E=$POLDRIX_BACKUP_ENV
elif [ -n "$REPO" ] && [ -s "$REPO/.env" ] && grep -q '^BACKUP_TARGET=.' "$REPO/.env"; then E=$REPO/.env
else
  E=$ETC/stack.env
  [ -s "$E" ] || E=${REPO:+$REPO/.env}
  [ -n "$E" ] && [ -s "$E" ] || E=$B/config/env
fi
conf() { sed -n "s/^$1=//p" "$E" 2>/dev/null | tail -1; }
STALE_AFTER=${STALE_AFTER:-$(conf BACKUP_STALE_AFTER)}
[ "$(conf BACKUP_SCHEDULE)" = daily ] && STALE_AFTER=${STALE_AFTER:-100800}   # (daily: stale after 28 h)
STALE_AFTER=${STALE_AFTER:-9000}          # 2.5 h for hourly backups (an RPO of 2 h)

log() { echo "$(date -u +%FT%TZ) $*" >&2; }
ctr() { docker ps -q -f "label=com.docker.compose.project=$P" -f "label=com.docker.compose.service=$1" | head -1; }
need() { local c; c=$(ctr "$1"); [ -n "$c" ] || { log "FAIL: service $1 is not running"; exit 1; }; echo "$c"; }

sqlite_copies() {   # online backup of every SQLite database under $1 into the same path under $2 (the stack's own volumes)
  # (as root: a link is never followed, neither in the source nor, through a directory, in the copy; only regular files)
  python3 - "$1" "$2" <<'PY'
import os, shutil, sqlite3, stat, sys
src, dst = sys.argv[1:3]
top, home = os.path.realpath(dst), os.path.realpath(src)


def inside(p, d):
    return p == d or p.startswith(d + os.sep)


for root, _, files in os.walk(src):
    for f in files:
        p = os.path.join(root, f)
        try:
            st = os.lstat(p)
            if not stat.S_ISREG(st.st_mode) or not inside(os.path.realpath(root), home):
                continue                                   # (a link, a pipe, or under a directory that became a link)
            fd = os.open(p, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
            with os.fdopen(fd, "rb") as fh:
                is_sqlite = fh.read(16) == b"SQLite format 3\x00"
        except OSError:
            continue
        out = os.path.join(dst, os.path.relpath(p, src))
        if not inside(os.path.realpath(os.path.dirname(out)), top):          # (checked before a folder is made through it)
            print(f"skipped {os.path.relpath(p, src)}: its copy's folder is a link", file=sys.stderr)
            continue
        os.makedirs(os.path.dirname(out), exist_ok=True)
        for x in (out, out + ".tmp"):
            if os.path.islink(x):
                os.unlink(x)
        if not is_sqlite:
            # (a file the rsync above left out by its name, *.db / *.sqlite*, that isn't SQLite (a DuckDB file, say):
            #  copied as it is, or it would be in no backup at all; -wal/-shm/-journal belong to a SQLite database)
            if f.endswith((".db", ".sqlite", ".sqlite3")):
                fd = os.open(p, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
                with os.fdopen(fd, "rb") as a, open(out + ".tmp", "wb") as b:
                    shutil.copyfileobj(a, b)
                os.chown(out + ".tmp", st.st_uid, st.st_gid); os.chmod(out + ".tmp", st.st_mode & 0o7777)
                os.utime(out + ".tmp", ns=(st.st_atime_ns, st.st_mtime_ns))
                os.replace(out + ".tmp", out)
            continue
        s = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=60)
        d = sqlite3.connect(out + ".tmp")
        s.backup(d); d.close(); s.close()
        os.replace(out + ".tmp", out)
        os.chown(out, st.st_uid, st.st_gid); os.chmod(out, st.st_mode & 0o7777)
        print(f"sqlite {os.path.relpath(p, src)}", file=sys.stderr)
PY
}

copy_volume() {     # $1 volume name (without project prefix or with), files only; SQLite separately
  local name=$1 src
  src=$VOL/$name/_data
  [ -d "$src" ] || { log "  (no volume $name)"; return 0; }
  mkdir -p "$S/volumes/$name"
  rsync -a --delete --numeric-ids \
    --exclude '*.db' --exclude '*.sqlite' --exclude '*.sqlite3' \
    --exclude '*-wal' --exclude '*-shm' --exclude '*-journal' \
    "$src/" "$S/volumes/$name/"
  sqlite_copies "$src" "$S/volumes/$name"
}

# A person's notebook home (poldrix-nb-*): its owner decides what's in it, links included, so root on the host never
# walks it. It's copied inside a throwaway container (Studio's image, no network) that sees only the home, read-only, and
# its copy: a link there (/etc/shadow, a folder swapped for a link to /root/.ssh) points into that container, never at
# the host. Links are copied as links, SQLite databases through SQLite's online backup, unchanged files skipped.
COPY_HOME_PY=$(cat <<'PY'
import os, shutil, sqlite3, stat, sys
SRC, DST, SKIP = "/src", "/dst", ("-wal", "-shm", "-journal")
seen, dirs = set(), []


def lst(p):
    try:
        return os.lstat(p)
    except FileNotFoundError:
        return None


def clear(p, st):
    if st is not None:
        shutil.rmtree(p) if stat.S_ISDIR(st.st_mode) else os.unlink(p)


def meta(p, st):
    os.lchown(p, st.st_uid, st.st_gid)
    if not stat.S_ISLNK(st.st_mode):
        os.chmod(p, stat.S_IMODE(st.st_mode))
    os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns), follow_symlinks=False)


def is_sqlite(p):
    try:
        with open(p, "rb") as fh:
            return fh.read(16) == b"SQLite format 3\x00"
    except OSError:
        return False


for root, dnames, fnames in os.walk(SRC):
    rel = os.path.relpath(root, SRC)
    droot = DST if rel == "." else os.path.join(DST, rel)
    for name in dnames + fnames:
        s, d = os.path.join(root, name), os.path.join(droot, name)
        st, dt = lst(s), lst(d)
        if st is None or (stat.S_ISREG(st.st_mode) and name.endswith(SKIP)):
            continue
        seen.add(os.path.normpath(os.path.join(rel, name)))
        if stat.S_ISDIR(st.st_mode):
            if dt is None or not stat.S_ISDIR(dt.st_mode):
                clear(d, dt)
                os.mkdir(d)
            dirs.append((d, st))
        elif stat.S_ISLNK(st.st_mode):
            t = os.readlink(s)
            if dt is None or not stat.S_ISLNK(dt.st_mode) or os.readlink(d) != t:
                clear(d, dt)
                os.symlink(t, d)
            meta(d, st)
        elif stat.S_ISREG(st.st_mode):
            db = is_sqlite(s)
            if (not db and dt is not None and stat.S_ISREG(dt.st_mode) and (dt.st_size, dt.st_mtime_ns, dt.st_mode, dt.st_uid, dt.st_gid)
                    == (st.st_size, st.st_mtime_ns, st.st_mode, st.st_uid, st.st_gid)):
                continue
            tmp = d + ".poldrix-copy"
            clear(tmp, lst(tmp))
            try:
                if db:
                    a = sqlite3.connect(f"file:{s}?mode=ro", uri=True, timeout=60)
                    b = sqlite3.connect(tmp)
                    a.backup(b); b.close(); a.close()
                else:
                    shutil.copyfile(s, tmp, follow_symlinks=False)
            except FileNotFoundError:                      # (gone meanwhile)
                clear(tmp, lst(tmp))
                continue
            meta(tmp, st)
            if dt is not None and stat.S_ISDIR(dt.st_mode):
                shutil.rmtree(d)
            os.replace(tmp, d)
        # (pipes, sockets and devices: not copied)
for root, dnames, fnames in os.walk(DST, topdown=False):
    rel = os.path.relpath(root, DST)
    for name in dnames + fnames:
        if os.path.normpath(os.path.join(rel, name)) not in seen:
            p = os.path.join(root, name)
            clear(p, lst(p))
for d, st in reversed(dirs):
    meta(d, st)
meta(DST, os.lstat(SRC))
PY
)

copy_home() {       # $1: a notebook home volume (poldrix-nb-<name>)
  local name=$1 img
  [ -d "$VOL/$name/_data" ] || { log "  (no volume $name)"; return 0; }
  img=$(c=$(ctr studio); [ -n "$c" ] && docker inspect -f '{{.Image}}' "$c" || docker images -q ghcr.io/poldrix-org/poldrix-studio | head -1)
  [ -n "$img" ] || { log "FAIL: no Studio image to copy the notebook homes with"; exit 1; }
  mkdir -p "$S/volumes/$name"
  docker run --rm --network none --read-only --tmpfs /tmp --user 0:0 --cap-drop ALL --cap-add CHOWN --cap-add DAC_OVERRIDE \
    --cap-add DAC_READ_SEARCH --cap-add FOWNER --security-opt no-new-privileges --entrypoint python3 \
    -v "$name:/src:ro" -v "$S/volumes/$name:/dst" "$img" -c "$COPY_HOME_PY"
}

dump_db() {   # dump_db <container> <database>: a custom-format dump, checked readable, then (only then) in place of the last one
  docker exec "$1" pg_dump -U postgres -Fc "$2" > "$S/db/$2.dump.tmp"
  docker exec -i "$1" pg_restore --list < "$S/db/$2.dump.tmp" > /dev/null
  mv "$S/db/$2.dump.tmp" "$S/db/$2.dump"
}

# Every step must work: a failed dump or copy stops it (set -e; `run` starts it as a process of its own, so that holds
# there too), and nothing it left half-done is stored.
prepare() {
  local t0 db d dbs
  t0=$(date +%s)
  mkdir -p "$S/db" "$S/volumes" "$B/seaweed" "$B/config"
  # the SeaweedFS mirror: running, writable (the image runs as user 1000), and actually filled
  local sb; sb=$(ctr seaweed-backup)
  [ -n "$sb" ] || { log "FAIL: seaweed-backup (the SeaweedFS mirror) is not running"; exit 1; }
  [ "$(stat -c %u "$B/seaweed")" = 1000 ] || chown 1000:1000 "$B/seaweed"
  if docker logs --since 10m "$sb" 2>&1 | grep -q -E '^E[0-9]{4} .*(permission denied|initial snapshot:)'; then
    log "FAIL: the SeaweedFS mirror reports errors: $(docker logs --since 10m "$sb" 2>&1 | grep -E '^E[0-9]{4}' | tail -1 | cut -c1-200)"; exit 1
  fi
  # (an empty mirror is fine on a new platform; after a backup that had files, it means the mirror broke)
  if [ -z "$(find "$B/seaweed" -type f -print -quit)" ] && [ "$(sed -n 's/^seaweed_files=//p' "$S/BACKUP_INFO" 2>/dev/null || echo 0)" -gt 0 ]; then
    log "FAIL: the SeaweedFS mirror is empty (the last backup had files)"; exit 1
  fi

  # 1. Databases first: the catalog (Lakekeeper) must not point at files newer than the copy of
  #    SeaweedFS (that copy is live, so it's always at least as new as the dump). Lakekeeper's own: in 3., with the
  #    streaming state, so the commits of the eventhouse's sinks and the catalog match.
  db=$(need poldrix-db)
  docker exec "$db" pg_dumpall -U postgres --globals-only > "$S/db/globals.sql.tmp"
  mv "$S/db/globals.sql.tmp" "$S/db/globals.sql"
  rm -f "$S/db"/*.dump.tmp
  dbs=$(docker exec "$db" psql -U postgres -Atc \
      "select datname from pg_database where not datistemplate and datname <> 'postgres' order by 1")
  [ -n "$dbs" ] || { log "FAIL: no databases listed in poldrix-db"; exit 1; }
  for d in $dbs; do
    [ "$d" = lakekeeper ] || dump_db "$db" "$d"
  done
  # the workspaces' SQL databases (sqldb.py): every database and its roles, as the server's superuser (a dump of
  # the platform's own databases doesn't hold them). Replication slots aren't in a dump: after a restore, CDC mirrors of them start with a full copy.
  sq=$(need sqldb)
  docker exec "$sq" pg_dumpall -U sqldb > "$S/db/sqldb.sql.tmp"
  mv "$S/db/sqldb.sql.tmp" "$S/db/sqldb.sql"

  # 2. Volumes that can be copied live (plus everyone's notebook home)
  # (copies of volumes the stack no longer has go: a service replaced, a notebook home removed)
  for d in "$S"/volumes/*/; do
    if [ -d "$d" ] && [ ! -d "$VOL/$(basename "$d")" ]; then rm -rf "$d"; fi
  done
  for v in $LIVE_VOLUMES; do copy_volume "${P}_$v"; done
  for v in $(docker volume ls -q -f "name=^${P}-nb-"); do copy_home "$v"; done

  # 3. Streaming state: Kafka and RisingWave paused together, so the copies match each other, and the catalog's dump
  #    taken while they're paused (no sink commits in between)
  local ids=() s c
  for s in $PAUSED_SERVICES; do c=$(ctr "$s"); [ -n "$c" ] && ids+=("$c"); done
  if [ ${#ids[@]} -gt 0 ]; then
    trap 'docker unpause "${ids[@]}" >/dev/null 2>&1 || true' EXIT
    docker pause "${ids[@]}" >/dev/null
    local p0; p0=$(date +%s)
    if grep -qx lakekeeper <<<"$dbs"; then dump_db "$db" lakekeeper; fi
    for v in $PAUSED_VOLUMES; do
      mkdir -p "$S/volumes/${P}_$v"
      rsync -a --delete --numeric-ids "$VOL/${P}_$v/_data/" "$S/volumes/${P}_$v/"
    done
    docker unpause "${ids[@]}" >/dev/null
    trap - EXIT
    log "  streaming paused $(( $(date +%s) - p0 ))s"
  elif grep -qx lakekeeper <<<"$dbs"; then
    dump_db "$db" lakekeeper
  fi

  # 4. Push: the settings and the stack file, from the repository (restore.sh needs config/env and config/compose.yaml)
  #    (the renderer is the repository's code: it runs as the checkout's owner, isolated (-I: nothing next to it is
  #    imported), never as root)
  if [ -n "$REPO" ] && [ -s "$REPO/.env" ]; then
    install -m 600 "$REPO/.env" "$B/config/env"
    install -m 600 "$REPO/.env" "$B/config/dotenv"
    runuser -u "$(stat -c %U "$REPO")" -- python3 -I "$REPO/scripts/render_compose.py" > "$B/config/compose.yaml.tmp" &&
      [ -s "$B/config/compose.yaml.tmp" ] && mv "$B/config/compose.yaml.tmp" "$B/config/compose.yaml" ||
      { log "FAIL: couldn't render the stack file"; exit 1; }
  fi

  # 5. What this is
  { echo "prepared_at=$(date -u +%FT%TZ)"
    echo "seconds=$(( $(date +%s) - t0 ))"
    echo "host=$(hostname)"
    echo "databases=$(cd "$S/db" && ls *.dump | sed 's/\.dump$//' | tr '\n' ' ')"
    echo "volumes=$(ls "$S/volumes" | tr '\n' ' ')"
    echo "seaweed_files=$(find "$B/seaweed" -type f | wc -l)"
    echo "config=$( [ -s "$B/config/env.age" ] && echo encrypted || { [ -n "$REPO" ] && [ -s "$B/config/env" ] && echo "copied (the restic repository is encrypted)"; } || { [ -s "$B/config/env" ] && echo "IN THE CLEAR"; } || echo MISSING)"
    echo "images=$(docker ps -f "label=com.docker.compose.project=$P" --format '{{.Image}}' | sort -u | tr '\n' ' ')"
  } > "$S/BACKUP_INFO"
  local size; size=$(du -sB1 "$B" | cut -f1)
  echo "$size" > "$B/size"; chmod 644 "$B/size"                # (Capacity says what fills the disk: sysmon)
  log "prepared in $(( $(date +%s) - t0 ))s: $(numfmt --to=iec "$size") in $B"
}

alert() {   # email to BACKUP_ALERT_EMAIL through the stack's SMTP server (SMTP_* in .env, or RESEND_API_KEY alone for Resend's)
  local subject=$1 body=$2 to host port sec user pass key from dom url
  v() { conf "$1"; }
  to=$(v BACKUP_ALERT_EMAIL); host=$(v SMTP_HOST); port=$(v SMTP_PORT); sec=$(v SMTP_SECURITY)
  user=$(v SMTP_USER); pass=$(v SMTP_PASSWORD); key=$(v RESEND_API_KEY)
  if [ -z "$host" ] && [ -n "$key" ]; then host=smtp.resend.com; port=${port:-465}; user=${user:-resend}; pass=${pass:-$key}; fi
  port=${port:-587}
  [ -n "$sec" ] || { [ "$port" = 465 ] && sec=ssl || sec=starttls; }
  dom=$(v MAIL_DOMAIN); [ -n "$dom" ] || dom=$(v DOMAIN)
  from=$(v MAIL_FROM); from=${from:-noreply@${dom:-localhost}}
  if [ -z "$host" ] || [ -z "$to" ]; then log "ALERT (no mail configured): $subject"; return 1; fi
  local opts=(--silent --show-error --fail --max-time 30 --crlf --mail-from "$from" --mail-rcpt "$to" --upload-file -)
  case "$sec" in
    ssl) url="smtps://$host:$port" ;;
    starttls) url="smtp://$host:$port"; opts+=(--ssl-reqd) ;;
    *) url="smtp://$host:$port" ;;
  esac
  # (the login goes to curl as a config file on a pipe, not on its command line where `ps` shows it)
  printf 'From: Poldrix backups <%s>\nTo: %s\nSubject: %s\nDate: %s\nContent-Type: text/plain; charset=utf-8\n\n%s\n' \
      "$from" "$to" "$subject" "$(date -R)" "$body" |
    curl --url "$url" "${opts[@]}" --config <( [ -n "$user" ] && printf 'user = "%s"\n' "$(printf '%s:%s' "$user" "$pass" | sed 's/[\\"]/\\&/g')" ) >/dev/null
}

rhost() {   # this installation's name in the restic repository: its snapshots are only ever forgotten by itself, never by
            # a second server (a restore drill, a replacement still next to the old one) that backs up to the same target.
            # One that backed up before keeps the name it used ("poldrix"); a new or restored one gets its own.
  local f=$ETC/restic-host h
  h=$(cat "$f" 2>/dev/null || true)
  if [ -z "$h" ]; then
    if [ -e "$B/last-ok" ]; then h=poldrix; else h="poldrix-$(head -c 12 /etc/machine-id 2>/dev/null || hostname)"; fi
    mkdir -p "$ETC"; echo "$h" > "$f"
  fi
  echo "$h"
}

restic_env() {   # the restic repository from the settings (push)
  export RESTIC_REPOSITORY; RESTIC_REPOSITORY=$(conf BACKUP_TARGET)
  export RESTIC_PASSWORD; RESTIC_PASSWORD=$(conf BACKUP_PASSWORD)
  [ -n "$RESTIC_REPOSITORY" ] || { log "no BACKUP_TARGET in $E"; exit 2; }
  [ -n "$RESTIC_PASSWORD" ] || { log "no BACKUP_PASSWORD in $E"; exit 2; }
  local ak; ak=$(conf BACKUP_S3_ACCESS_KEY)
  if [ -n "$ak" ]; then export AWS_ACCESS_KEY_ID=$ak; AWS_SECRET_ACCESS_KEY=$(conf BACKUP_S3_SECRET_KEY); export AWS_SECRET_ACCESS_KEY; fi
  export RESTIC_CACHE_DIR=/var/cache/poldrix-restic
  command -v restic >/dev/null || { log "restic isn't installed (scripts/install-host-backup.sh)"; exit 2; }
}

kept_at() {   # where the last backup went, for the Status page (sysmon): the target without a login (all before its last @) or
              # query; a folder also says whether it's on the data's own filesystem
  local t=$1 disk="" here data
  case "$t" in
    /*) disk=server; here=$(stat -c %d "$t" 2>/dev/null || true); data=$(stat -c %d "$VOL" 2>/dev/null || true)
        if [ -n "$here" ] && [ "$here" = "$data" ]; then disk=same; fi ;;
    *) t=$(printf '%s' "$t" | sed -E 's#^(([a-z0-9]+:)?[a-z0-9]+://|[a-z0-9]+:).*@#\1#; s/[?#].*$//') ;;
  esac
  printf '%s\n%s\n' "$t" "$disk" > "$B/kept-at"; chmod 644 "$B/kept-at"
}

run() {   # push: prepare, a restic snapshot, retention; alerts once when it fails, and once more when it works again
  local id t0 keep h extra_tags=()
  while [ $# -gt 0 ]; do
    case "$1" in
      --tag)
        [[ ${2:-} =~ ^[a-zA-Z0-9._-]+$ ]] || { log "bad tag: ${2:-}"; exit 2; }
        extra_tags+=(--tag "$2"); shift ;;
      *) log "usage: poldrix-backup run [--tag <name>]"; exit 2 ;;
    esac
    shift
  done
  t0=$(date +%s)
  restic_env
  h=$(rhost)
  # (prepare as a process of its own: inside a condition bash ignores set -e, so a failed dump would go on to be stored)
  if ! { "${BASH:-bash}" "$SELF" prepare && { restic cat config >/dev/null 2>&1 || restic init >/dev/null; } &&
         restic backup --quiet --host "$h" --tag poldrix "${extra_tags[@]}" "$S" "$B/seaweed" "$B/config"; }; then
    log "FAIL: the backup to $RESTIC_REPOSITORY didn't complete"
    if [ ! -e "$B/run-failed" ]; then
      alert "poldrix: a backup failed" "The backup to $RESTIC_REPOSITORY on $(hostname) failed. It is tried again at the next run.

Check on $(hostname): journalctl -u poldrix-backup.service -n 50" || true
      touch "$B/run-failed"
    fi
    exit 1
  fi
  id=$(date -u +%Y%m%dT%H%M%SZ)
  echo "$id" > "$B/last-ok"
  echo "$STALE_AFTER" > "$B/stale-after"; chmod 644 "$B/last-ok" "$B/stale-after"     # (the Status page reads them: sysmon)
  kept_at "$RESTIC_REPOSITORY"
  [ -e "$B/run-failed" ] && { rm -f "$B/run-failed"; alert "poldrix: backups work again" "The backup to $RESTIC_REPOSITORY on $(hostname) completed ($id)." || true; }
  keep=$(conf BACKUP_KEEP); keep=${keep:---keep-hourly 24 --keep-daily 14 --keep-weekly 8 --keep-monthly 12}
  # shellcheck disable=SC2086  # (the flags are words; pre-upgrade snapshots are never pruned by hourly/daily retention)
  restic forget --quiet --host "$h" --tag poldrix --prune --keep-tag pre-upgrade $keep || log "warning: forget/prune failed (the backup itself is stored)"
  log "stored $id in $(( $(date +%s) - t0 ))s to $RESTIC_REPOSITORY"
}

protect() {   # protect <snapshot>: tag an existing snapshot pre-upgrade so retention never prunes it; prints its new id
  local snap=${1:?usage: poldrix-backup protect <snapshot>}
  [[ $snap =~ ^[0-9a-fA-F]{6,64}$ ]] || { log "bad snapshot id: $snap"; exit 2; }
  restic_env
  # restic snapshots are immutable: adding a tag writes a new snapshot id and removes the old one
  restic tag --quiet --add pre-upgrade "$snap" >&2
  restic snapshots --host "$(rhost)" --tag poldrix,pre-upgrade --latest 1 --json |   # (a comma: both tags; two --tag would be either)
    python3 -c 'import json, sys; s = json.load(sys.stdin); print(s[-1]["short_id"] if s else "")'
}

fetch() {   # fetch [<snapshot>|latest] <dir>: a snapshot into <dir>; scripts/restore.sh then takes <dir>/var/backups/poldrix
  local snap=latest dir
  if [ $# -ge 2 ]; then snap=$1; shift; fi
  dir=${1:?usage: poldrix-backup fetch [<snapshot>|latest] <dir>}
  restic_env
  mkdir -p "$dir"
  if [ "$snap" = latest ]; then         # (this installation's newest; on a new server, the newest of any: `list` names them)
    if restic snapshots --host "$(rhost)" --tag poldrix --latest 1 --json | grep -q '"id"'; then
      restic restore latest --host "$(rhost)" --tag poldrix --target "$dir"
    else
      restic restore latest --tag poldrix --target "$dir"
    fi
  else
    restic restore "$snap" --tag poldrix --target "$dir"
  fi
  log "fetched $snap: sudo scripts/restore.sh $dir$B (with the stack stopped and its volumes gone: docs/backup.md)"
}

check() {   # (timer, every 30 min) alert once when the last stored snapshot is older than STALE_AFTER
  local last age
  last=$(stat -c %Y "$B/last-ok" 2>/dev/null || echo 0)
  age=$(( $(date +%s) - last ))
  if [ "$age" -gt "$STALE_AFTER" ]; then
    if [ ! -e "$B/alerted" ] || [ "$(stat -c %Y "$B/alerted")" -lt "$last" ]; then
      alert "poldrix: no backup for $(( age / 60 )) minutes" \
"No backup of poldrix was stored since $( [ "$last" -gt 0 ] && date -d @"$last" '+%F %T %Z' || echo 'ever').
Check on $(hostname): sudo poldrix-backup status$( [ -n "$(conf BACKUP_TARGET)" ] && echo "; journalctl -u poldrix-backup.service -n 50" || echo " (and the backup server's log)")" && touch "$B/alerted"
    fi
    log "STALE: last backup ${age}s ago"; return 1
  fi
  rm -f "$B/alerted"
  log "ok: last backup ${age}s ago ($(cat "$B/last-ok"))"
}

cmd=${1:-}
case "$cmd" in
  prepare) prepare ;;
  run) shift; run "$@" ;;
  protect) shift; protect "$@" ;;
  list) restic_env; echo "this installation: $(rhost)"; restic snapshots --tag poldrix ;;
  last-id) restic_env; restic snapshots --host "$(rhost)" --tag poldrix --latest 1 --json |
             python3 -c 'import json, sys; s = json.load(sys.stdin); print(s[-1]["short_id"] if s else "")' ;;
  fetch) shift; fetch "$@" ;;
  check) check ;;
  test-alert) alert "poldrix backups: test alert" "This is a test of the poldrix backup alert (sudo poldrix-backup test-alert on $(hostname)). Nothing is wrong." && log "test alert sent" ;;
  status) cat "$S/BACKUP_INFO" 2>/dev/null; echo "last_stored=$(cat "$B/last-ok" 2>/dev/null || echo never)" ;;
  "done "*) id=${cmd#done }
            [[ "$id" =~ ^[0-9]{8}T[0-9]{6}Z$ ]] || { log "bad snapshot id"; exit 2; }
            echo "$id" > "$B/last-ok"
            printf 'a backup server that fetches it from here\n\n' > "$B/kept-at"; chmod 644 "$B/kept-at" ;;
  "rsync --server --sender "*) SSH_ORIGINAL_COMMAND=$cmd exec /usr/bin/rrsync -ro "$B" ;;
  *) log "usage: poldrix-backup run|list|last-id|fetch|prepare|check|status|test-alert (or, from a pull key: rsync ..., done <id>)"; exit 2 ;;
esac

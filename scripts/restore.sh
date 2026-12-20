#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Restore Poldrix from a backup snapshot onto a host with Docker (docs/backup.md).
# Run on the target host as root, with the stack NOT running and its volumes absent (a fresh host, or after
# `docker compose -p poldrix down -v`):
#
#   1. Put a snapshot on the host with the files' original owners: ./poldrix backups fetch <snapshot> /var/tmp/restore
#      (docs/operate.md); a site with its own backup server says how in its README (deploy/sites/<site>/).
#   2. sudo scripts/restore.sh /var/tmp/restore/var/backups/poldrix: the user-code firewall first (installed if it
#      isn't in place: people's code doesn't start without it; NO_FIREWALL=1 on a host that keeps it off the network
#      another way), then volumes, databases, files, then the stack starts with the snapshot's own settings and stack
#      file (NO_START=1: data only, nothing of people's started, no firewall needed). A snapshot whose env is encrypted
#      (config/env.age, a site with BACKUP_AGE_PUB) needs AGE_KEY=<the key file>; it's opened into a private temporary
#      file, never next to the snapshot. When a step fails (a volume, a database, a folder of files), the stack isn't
#      started: the failures are listed and the script exits 1 (FORCE=1 starts it anyway, on what was restored).
#   3. On a new server: DNS, ./poldrix harden (checks the firewall from the inside), ./poldrix backups setup; a
#      Portainer site: scripts/deploy.py.
# (all in a function: bash reads the whole script before running it, so the script also works
# when it arrives on stdin, and no command in it can read the rest of the script as its input)
main() {
exec </dev/null
R=${1:?usage: restore.sh <snapshot directory>}
R=$(cd "$R" && pwd)
P=poldrix
VOL=/var/lib/docker/volumes
ETC=${POLDRIX_BACKUP_ETC:-/etc/poldrix-backup}       # (another folder only for tests)
say() { echo "── $*"; }
FAILED=()
failed() { FAILED+=("$1"); echo "  FAILED: $1"; }
ENVF=$R/config/env
if [ ! -s "$R/config/env" ] && [ -s "$R/config/env.age" ]; then   # (opened into a private temporary file, removed at the end)
  [ -n "${AGE_KEY:-}" ] && [ -r "$AGE_KEY" ] || { echo "the snapshot's env is encrypted: AGE_KEY=<the backup key file>"; exit 1; }
  ENVF=$(umask 077; mktemp "${TMPDIR:-/tmp}/poldrix-restore-env.XXXXXX") || exit 1
  trap 'rm -f "$ENVF"' EXIT
  age -d -i "$AGE_KEY" "$R/config/env.age" > "$ENVF" || { echo "that key doesn't open config/env.age"; exit 1; }
fi
C=(docker compose -p "$P" -f "$R/config/compose.yaml" --env-file "$ENVF")
[ -s "$R/stage/BACKUP_INFO" ] && [ -s "$ENVF" ] && [ -s "$R/config/compose.yaml" ] || { echo "not a snapshot: $R"; exit 1; }
cat "$R/stage/BACKUP_INFO" | sed -n '1,2p;/^databases/p'
if docker ps -q -f "label=com.docker.compose.project=$P" | grep -q .; then
  echo "the stack is running here: remove it first, with its data: docker compose -p $P down -v"; exit 1
fi
# every volume of the snapshot must be absent (compose's own and the people's notebook volumes, poldrix-nb-*, which
# `down -v` leaves): all named at once, before anything is changed
in_way=()
for d in "$R"/stage/volumes/*/; do
  if docker volume inspect "$(basename "$d")" >/dev/null 2>&1; then in_way+=("$(basename "$d")"); fi
done
if [ ${#in_way[@]} -gt 0 ]; then
  echo "these volumes exist here already (${#in_way[@]}); the restore replaces them, so remove them first:"
  printf '  %s\n' "${in_way[@]}"
  echo "  docker compose -p $P down -v && docker volume rm \$(docker volume ls -q --filter name=poldrix-nb-)"
  exit 1
fi
seaweed_img=$(grep -m1 -o 'chrislusf/seaweedfs:[^ "]*' "$R/config/compose.yaml")
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." 2>/dev/null && pwd || true)
[ -n "$repo" ] && [ -x "$repo/poldrix" ] || repo=''

# The stack starts people's code (notebooks, pipeline runs: scheduled ones on their own, functions, apps): only behind
# the user-code firewall (deploy/host/poldrix-egress.sh), checked before anything is changed, installed if need be.
if [ -z "${NO_START:-}" ]; then
  say "the user-code firewall"
  if [ -n "${NO_FIREWALL:-}" ]; then
    echo "  not checked (NO_FIREWALL=1): this host must keep people's code off your network and off itself some other way"
  elif [ -n "$repo" ] && [ -r "$repo/scripts/lib/egress.sh" ] && . "$repo/scripts/lib/egress.sh" && egress_ensure; then
    echo "  in place"
  else
    echo "the user-code firewall isn't in place here, so nothing was restored: once the stack started, people's notebooks"
    echo "and pipeline runs (scheduled ones start by themselves) could reach your network and this server. Put it in place"
    echo "first (./poldrix harden, or scripts/install-host-firewall.sh, from the repository), or run this again with"
    echo "NO_FIREWALL=1 on a host that keeps them off another way, or NO_START=1 to put the data back without starting it."
    exit 1
  fi
fi

say "volumes"
for d in "$R"/stage/volumes/*/; do
  [ -d "$d" ] || continue
  name=$(basename "$d")
  if [[ $name == ${P}_* ]]; then      # compose's own volumes carry its labels, so compose adopts them
    docker volume create --label com.docker.compose.project=$P --label "com.docker.compose.volume=${name#${P}_}" \
      --label com.docker.compose.version=2 "$name" >/dev/null
  else
    docker volume create "$name" >/dev/null
  fi && rsync -a --numeric-ids "$d" "$VOL/$name/_data/" || {
    echo "the volume $name couldn't be put back (see above): stopped here, nothing was started. Once the cause is fixed"
    echo "(disk space?), remove what this run made (docker compose -p $P down -v, and the volumes above) and run it again."
    exit 1
  }
  echo "  $name ($(du -sh "$VOL/$name/_data" | cut -f1))"
done
# Studio sees it was restored: what was in its recycle bin stays there at least a day, even past the bin's own days, so
# whatever the restore was for can still be taken back (studio/app/recycle.py, RESTORE_GRACE)
if [ -d "$VOL/${P}_studio-data/_data" ]; then date +%s > "$VOL/${P}_studio-data/_data/restored-at"; fi

sql_errors() {   # the errors psql printed ($1), less the ones expected ($2: an extended regular expression)
  printf '%s\n' "$1" | grep -E '(ERROR|FATAL|PANIC):' | grep -v -E "$2" || true
}
say "databases"
"${C[@]}" up -d --wait poldrix-db || { echo "poldrix-db didn't start: nothing else was done (docker compose -p $P logs poldrix-db)"; exit 1; }
# roles first (the owners of the databases poldrix-init would otherwise create; same passwords as env)
out=$("${C[@]}" exec -T poldrix-db psql -U postgres -q -o /dev/null < "$R/stage/db/globals.sql" 2>&1) || true
bad=$(sql_errors "$out" 'already exists')
if [ -n "$bad" ]; then printf '%s\n' "$bad" | head -5; failed "the roles (globals.sql): $(printf '%s\n' "$bad" | wc -l) error(s)"; fi
for f in "$R"/stage/db/*.dump; do
  [ -e "$f" ] || continue
  d=$(basename "$f" .dump)
  [ "$("${C[@]}" exec -T poldrix-db psql -U postgres -Atc "select count(*) from pg_database where datname = '$d'")" = 1 ] ||
    "${C[@]}" exec -T poldrix-db psql -U postgres -q -c "create database \"$d\" owner \"$d\"" ||
    { failed "database $d: couldn't be created"; continue; }
  if "${C[@]}" exec -T poldrix-db pg_restore -U postgres -d "$d" --clean --if-exists < "$f"; then
    echo "  $d"
  else
    failed "database $d: pg_restore reported errors (above)"
  fi
done
if [ -s "$R/stage/db/sqldb.sql" ]; then     # the workspaces' SQL databases (in every snapshot since they were backed up)
  if "${C[@]}" up -d --wait sqldb; then
    # (its own superuser and database exist already: those two statements fail, everything else goes in)
    out=$("${C[@]}" exec -T sqldb psql -U sqldb -d postgres -q -o /dev/null < "$R/stage/db/sqldb.sql" 2>&1) || true
    bad=$(sql_errors "$out" 'role "sqldb" already exists|database "sqldb" already exists')
    if [ -n "$bad" ]; then printf '%s\n' "$bad" | head -5; failed "the workspaces' SQL databases (sqldb.sql): $(printf '%s\n' "$bad" | wc -l) error(s)"; fi
    echo "  sqldb: $("${C[@]}" exec -T sqldb psql -U sqldb -d postgres -Atc "select count(*) from pg_database where not datistemplate and datname not in ('postgres','sqldb')") workspace databases"
  else
    failed "the workspaces' SQL databases: sqldb didn't start"
  fi
else
  echo "  (no sqldb.sql: a snapshot without the workspaces' SQL databases)"
fi

say "files (SeaweedFS)"
"${C[@]}" up -d --wait seaweed-filer || { failed "files: seaweed-filer didn't start"; }
net=$(docker network ls -q -f "label=com.docker.compose.project=$P" -f "label=com.docker.compose.network=storage")
wcopy() {   # wcopy <host dir> <filer folder> [collection]: copy the folder <host dir> into <filer folder>, then count what
            # the filer has there (filer.copy's own exit status doesn't say whether every file went in)
  local want got out
  want=$(find "$1" -type f | wc -l)
  if ! out=$(docker run --rm --network "$net" -v "$1:/src/$(basename "$1"):ro" --entrypoint /usr/bin/weed "$seaweed_img" \
      filer.copy ${3:+-collection=$3} "/src/$(basename "$1")" "http://seaweed-filer:8888$2" 2>&1); then
    printf '%s\n' "$out" | tail -3; failed "files $2$(basename "$1"): the copy stopped"; return
  fi
  got=$(printf 'fs.tree %s\nexit\n' "$2$(basename "$1")" | docker run --rm -i --network "$net" --entrypoint /usr/bin/weed "$seaweed_img" \
      shell -master=seaweed-master:9333 -filer=seaweed-filer:8888 2>/dev/null | sed -n 's/^[0-9]* directories, \([0-9]*\) files$/\1/p' | tail -1)
  if [ "${got:-0}" -lt "$want" ]; then
    failed "files $2$(basename "$1"): ${got:-no} of $want files in the filer"; return
  fi
  echo "  $2$(basename "$1") ($want files)"
}
for top in "$R"/seaweed/*/; do
  [ -d "$top" ] || continue
  top=${top%/}
  if [ "$(basename "$top")" = buckets ]; then      # S3 buckets: one collection each
    for b in "$top"/*/; do [ -d "$b" ] && wcopy "${b%/}" /buckets/ "$(basename "$b")"; done
    for b in "$top"/.[!.]*/; do [ -d "$b" ] && wcopy "${b%/}" /buckets/; done   # .system: bucket owners
  else
    wcopy "$top" /
  fi
done
mkdir -p /var/backups/poldrix/seaweed /var/backups/poldrix/config /etc/poldrix-backup
chown 1000:1000 /var/backups/poldrix/seaweed   # the seaweed-backup mirror runs as the image's user 1000
cp "$R/config/compose.yaml" /var/backups/poldrix/config/
for f in env.age dotenv.age; do [ -s "$R/config/$f" ] && cp "$R/config/$f" /var/backups/poldrix/config/; done
# a site whose backup server pulls (the env encrypted: env.age): the host's backup alerts read the env from here (never
# pulled). A pushed snapshot's settings are the repository's .env (below): a stack.env would override what ./poldrix
# backups setup writes there for good, sending this server's backups to the old server's target.
if [ -s "$R/config/env.age" ]; then
  mkdir -p "$ETC" && install -m 600 "$ENVF" "$ETC/stack.env"
else
  rm -f "$ETC/stack.env"
fi
# the repository's own .env (a pushed snapshot carries it as config/dotenv): on a new server, so ./poldrix works there
if [ -n "$repo" ] && [ ! -e "$repo/.env" ] && [ -s "$R/config/dotenv" ]; then
  install -m 600 -o "${SUDO_UID:-0}" -g "${SUDO_GID:-0}" "$R/config/dotenv" "$repo/.env"
  echo "  .env: the settings from the backup"
fi

if [ ${#FAILED[@]} -gt 0 ]; then
  echo
  echo "NOT DONE: ${#FAILED[@]} step(s) of the restore failed:"
  printf '  %s\n' "${FAILED[@]}"
  if [ -z "${FORCE:-}" ]; then
    say "stopping the restore's containers (volumes stay); the stack was not started"
    "${C[@]}" down || true
    echo "Fix the cause and restore again (docker compose -p $P down -v, then this script), or start the stack on what was"
    echo "restored with FORCE=1 (people would work on a partial copy)."
    return 1
  fi
  echo "FORCE=1: going on with what was restored."
fi
if [ -n "${NO_START:-}" ]; then        # deploy.py starts the stack: don't start it twice
  say "stopping the restore's containers (volumes stay)"
  "${C[@]}" down
  echo "done: the data is in place. Next: scripts/deploy.py from the workstation starts the stack."
  return 0
fi
say "everything else"
"${C[@]}" up -d || { echo "the stack didn't start (above): docker compose -p $P ps"; return 1; }
echo "done. On a new server: point DNS at it, then ./poldrix harden (checks the firewall from the inside) and ./poldrix"
echo "backups setup (on the same server both are still in place). A site deployed through Portainer: scripts/deploy.py,"
echo "so Portainer manages this stack again."
echo "Governance's search rebuilds itself within the hour (or Settings → reindex in Governance)."
}
main "$@"

# Backups and restore

## Setting them up

```bash
./poldrix backups setup     # where to, how often, the encryption password; installs it (sudo) and makes the first backup
./poldrix backups now       # one now
./poldrix backups list      # what's there
./poldrix backups fetch latest /var/tmp/restore      # a snapshot back onto this server, for scripts/restore.sh
```

The server makes consistent copies of everything (`poldrix-backup prepare`) and `restic` sends them to the target:

- a folder (another disk or a mounted share), e.g. `/mnt/backup/poldrix`;
- S3 or any S3-compatible store (Backblaze B2, Wasabi, MinIO), e.g. `s3:https://host/bucket/poldrix`, with an access key
  and a secret key;
- SFTP, e.g. `sftp:user@host:/path`, with root's SSH key;
- a restic REST server, e.g. `rest:https://user:pw@host/poldrix`.

Backups are encrypted with your password and deduplicated: each run sends only what changed. A run in which any dump or
copy fails stores nothing and counts as failed. Each installation keeps its snapshots under a name of its own in the
repository (`poldrix-backup list` shows it), and thins out only those: a restore drill or a new server backing up to the same target never thins the other's. They run hourly or daily
(`BACKUP_SCHEDULE`) and are thinned out by `BACKUP_KEEP` (default: 24 hourly, 14 daily, 8 weekly, 12 monthly). A failed
run mails `BACKUP_ALERT_EMAIL` once, and again when it works. A backup older than 2.5 hours (daily: 28 hours) shows on
**Status › Status** (no backup at all: a check on the first day, a problem after that) and is mailed by the freshness check, which runs every 30 minutes.

**Keep the encryption password outside the server**: without it nothing can be restored.

## What a backup holds

| Part | How |
|---|---|
| The platform's Postgres databases (Keycloak, Lakekeeper, OpenFGA, Superset, MLflow, OpenMetadata) | `pg_dump` of each (checked readable before it replaces the last one), plus the roles. Dumped before the files' copy is taken, so the catalog doesn't point at files missing from it; Lakekeeper's while Kafka and RisingWave are paused (below), so the eventhouse's sinks and the catalog agree |
| The workspaces' SQL databases | `pg_dumpall` of their server: every database and role. Replication slots aren't in a dump: after a restore, a CDC mirror of one starts with a full copy |
| Lakehouse tables and Files, MLflow artifacts, Studio's files and run outputs | every file in SeaweedFS, through a live mirror (the `seaweed-backup` service) |
| Studio, JupyterHub | their SQLite databases, through SQLite's online backup. Connection secrets in them stay encrypted (their key is in `.env`) |
| People's notebook homes (`poldrix-nb-*`), Trino catalogs, Traefik's certificates, OpenMetadata's keys, OPA data | the Docker volumes as files |
| Kafka and RisingWave (the eventstreams and the eventhouse) | copied while both are paused together for a few seconds, so the two copies match (and Lakekeeper's dump with them) |
| The settings | the whole `.env` and the rendered stack file |

**Not backed up**, because it is rebuilt: OpenMetadata's search index, OPA's policies, the images and SeaweedFS's
internal volume files (the file mirror replaces them).

**The secrets in a backup.** `.env` holds every password and key of the platform. It is copied into the snapshot as
it is and protected by restic's encryption, like the rest of the backup: whoever has the backup password and access to
the target can read it. The Keycloak dump also holds people's password hashes and every client's secret.

## Restoring

The restore needs a server with this repository and Docker, the stack not running and its volumes absent. It takes a
few minutes; the stack is down meanwhile.

**On a new server:**

```bash
git clone https://github.com/poldrix-org/poldrix.git && cd poldrix
scripts/setup-host.sh                    # Docker; log in again afterwards for the docker group
./poldrix backups fetch latest /var/tmp/restore --target <where the backups are> --password <the encryption password>
sudo scripts/restore.sh /var/tmp/restore/var/backups/poldrix
```

For an S3 target add `--s3-key` and `--s3-secret`. Without the flags, `fetch` asks. It installs restic if it is
missing. `restore.sh` puts the databases, volumes and files back, puts the backup's `.env` into the repository folder
(when there is none yet) and starts the stack as it was at the backup. Before it changes anything it makes sure the
firewall for people's code is in place, installing it from the repository if need be, and stops when it can't: the
restored stack starts notebooks and scheduled pipeline runs, which must not reach your network
([operate.md](operate.md#the-firewall-for-peoples-code)). `NO_FIREWALL=1` skips that, only for a host that isolates
them another way; `NO_START=1` restores the data without starting anything. Then point DNS at the new server and run
`./poldrix harden` (it checks the firewall from the inside) and `./poldrix backups setup`: a restored server backs up
under a name of its own, so the old server's snapshots stay until you remove them (`restic forget --host poldrix …`).

When a step fails (a volume, a database, a folder of files missing in the filer), `restore.sh` lists the failures,
doesn't start the stack and exits 1: fix the cause and restore again, or `FORCE=1` to start on what was restored. What
was in Studio's recycle bin at the backup stays there at least a day after the restore, even when its days are over, so
something purged by mistake can be taken back from an older snapshot.

### Checking that a backup can be restored

`./poldrix backups verify-drill` fetches the latest snapshot (`--snapshot <id>`: another) and checks it without touching
the running stack: it restores every database into throwaway Postgres containers, opens Studio's database, and compares the
stored files and the tables' metadata with what the backup counted. It needs free disk space the size of the backup
(`--work-dir`, default `/var/tmp`) and removes everything afterwards.

`PASS` (exit 0) means every check was made and passed. `PARTIAL` (exit 2): nothing failed, but something wasn't verified,
such as an encrypted `env.age` without `--age-key <file>`. `FAIL` is exit 1. `--out <file>` keeps the result as JSON; its
SHA-256 shows damage to the file, it isn't a signature.

Run on the platform's own server, on its own backup, the drill also leaves its result in
`/var/backups/poldrix/restore-test` (when, of which backup, passed or not, and the names of the checks that weren't: no
details), and **Status › Status** shows it under *Can it be restored?*. A snapshot that can't be fetched counts as a
failed test. Next to it, `poldrix-backup` writes where the last backup went (`kept-at`, without a login) and the size of
the copy here (`size`). On a server set up before this, both are there after `sudo scripts/install-host-backup.sh` and the
next backup.

The drill doesn't start the platform on the restored data: rehearse
`restore.sh` on a spare server for that.

**On the same server:**

```bash
./poldrix backups fetch latest /var/tmp/restore          # or a snapshot id from `list`
docker compose -p poldrix down -v                        # removes the stack AND its data
sudo scripts/restore.sh /var/tmp/restore/var/backups/poldrix
```

`restore.sh` checks that no volume of the snapshot exists yet. `down -v` leaves people's notebook volumes
(`poldrix-nb-*`): `restore.sh` lists every volume in the way, with the command that removes them.

Unpack a snapshot under `/var/tmp`, never under `/var/backups/poldrix` (it would go into the next backup). After a
restore, Governance's search rebuilds itself within the hour.

## Options for operators with more than one machine

Both of these are optional; the setup above needs neither. They use a **site**: a folder `deploy/sites/<name>/` (or
any path, named by `POLDRIX_SITE` in `.env`) whose `site.env` tells the operator scripts where the stack runs and how
it's deployed ([development.md](development.md#sites); `scripts/lib/site.sh` lists every setting).

**A backup server that pulls.** Instead of the server pushing to a target, a backup machine on your network logs in
and fetches the copies, so the platform's server holds no credentials for where the backups go. In the site's
`site.env`:

```
POLDRIX_HOST=admin@10.0.0.20          # the platform's server, over SSH (empty: this machine)
NAS_IP=10.0.0.30                      # the backup machine: the only address allowed to log in for the pull
BACKUP_AGE_PUB=age1...                # the public half of an age key you keep off the server
BACKUP_CONFIG_HOST=admin@10.0.0.20    # where scripts/deploy.py leaves the encrypted settings for the backups
```

`scripts/install-host-backup.sh "<the backup machine's SSH public key>"` then installs, on the platform's server, a
`poldrixbackup` user whose key can only run `poldrix-backup` (`prepare`, a read-only `rsync` of
`/var/backups/poldrix`, and `done <id>` to report a stored snapshot), only from `NAS_IP`, plus the freshness check. The
backup machine runs `prepare`, pulls with rsync and keeps its own snapshots (restic or its own tool). `.env` and the
stack's settings are encrypted with age to `BACKUP_AGE_PUB`, so `restore.sh` then needs `AGE_KEY=<the key file>`.
The rest of what it pulls is in the clear, secrets included: the Keycloak dump (every client's secret, people's
password hashes), Traefik's certificate keys, JupyterHub's cookie secret and OpenMetadata's signing key. Keep the
backup machine's disk and its copies as protected as the platform itself.

**A stack managed by Portainer.** With `POLDRIX_DEPLOY=portainer` (and `PORTAINER_URL`, `PORTAINER_API_KEY`,
`PORTAINER_ENDPOINT` in `site.env`), `scripts/deploy.py` deploys the stack through Portainer's API. Portainer's
certificate is checked: against the system's certificate authorities, or against `PORTAINER_CA_FILE` (a PEM file: your
own CA, or Portainer's self-signed certificate). `PORTAINER_INSECURE=1` turns the check off, with a warning each time.
After a restore, run `scripts/deploy.py` once more so Portainer manages the stack again.

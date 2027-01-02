# Running Poldrix

Everyday care of an installation made with `./poldrix setup` ([install.md](install.md)). Commands run on the server,
in the repository folder.

## Is it healthy?

- **Status › Status** in Studio: every service, the server's memory, disk and load, the backups' age, mail. Platform
  admins get an email when something goes wrong there, and again when it's fixed. What waits for someone is at the top,
  under **Needs you**: the problems of the services, disks and backups, alerts that reach nobody, a lakehouse whose
  nightly maintenance keeps failing, pipelines whose last run failed. *Close* hides those problems for you only; a line
  says how many are hidden, with *show*. The box returns by itself for a new problem, for one that got worse, and for
  one that went away and came back. When every service is fine, **Services** is one line that opens; otherwise the groups
  with a problem stand open, first.
- **Can it be restored?**, under the services: the last backup, where it's kept, the last restore test, and what you would lose now.
  It says *yes* only when a restore test passed in the last 90 days, of a backup that isn't on the data's own disk
  ([how to test](backup.md#checking-that-a-backup-can-be-restored)); what Poldrix can't tell, it calls *not known*.
  While there's a problem with the backup, *Needs you* gives the answer instead.
- **Status › Query insights**: which table most failed queries have in common. Poldrix's own queries (the nightly
  maintenance) are left out of the lists unless you tick *Also Poldrix's own*; the red line counts them, and says so. The
  quality checks of one table are one line that opens to each query. In a workspace, under *Usage › Queries*, its admins
  see everybody's queries and its contributors their own.
- `docker compose -p poldrix ps -a`: the containers; `scripts/logs.sh <service>` (e.g. `studio`, `traefik`,
  `poldrix-init`) a service's log.
- `./poldrix check`: the server, DNS and certificate checks of the install, again.
- **Slow or failing requests** (the app hangs, a page errors): the edge logs every request that failed (5xx, 429), was
  retried, or took longer than 3 seconds, as one JSON line: `scripts/logs.sh traefik | grep DownstreamStatus`. Each says
  which router and service (`RouterName`, `ServiceName`), how long it took (`Duration`, in ns), and where the error came
  from: `OriginStatus` is what the service answered, 0 when Traefik answered itself (a forwardAuth guard that refused or
  failed, a service that couldn't be reached). Paths are logged with their query; headers are not.

The **status bar** is a thin line with these numbers along the bottom of every page: the services, CPU, memory, disk, running
pipelines and queries. It's off until a platform admin turns it on for themselves (Status › Status bar, or Account), and only takes
on a color when something needs a look. It refreshes every 10 seconds while the page is in view; not on phones.

## Large work in Studio

Studio doesn't refuse large work beforehand: it tries. Large notebooks as pages, queries on databases and files loaded to tables run in
programs of their own, which get a share of Studio's memory. When one runs out, only that piece of work fails, and it says so.
Three settings in `.env` (then `docker compose up -d studio` in Poldrix's folder):

| Setting | Default | What it does |
|---|---|---|
| `STUDIO_MEM_LIMIT` | `1536m` | Studio's memory. More means larger notebooks, results and files. |
| `STUDIO_MAX_RESULT_MB` | `64` | The largest query result shown or downloaded in one go. Raise Studio's memory with it. |
| `STUDIO_MAX_BLOCK` | `60` | When a single request keeps everybody waiting for this many seconds, it's stopped and the person is told why; the log says where it was. `0` turns this off. |

## Help and feedback

The menu at the bottom left has the tours, the best practices and, for platform admins, links to Poldrix's GitHub to ask a question,
suggest a feature or report a problem. Nothing is sent from Studio: *Report a problem* first shows the details (version, server size,
which services aren't fine; no names, addresses or log lines), and you paste them yourself.
Configuration › Tenant settings decides who sees the links (admins, everyone or nobody) and takes a support page of your own instead.
On a closed network set `POLDRIX_EXTERNAL_LINKS=off` in `.env`: then none of these links, and no showcase, leads outside.

## What fills the disk

**Status › Capacity** says when the disk is full at the pace of the time you chose (after three days of readings, and when
that's within a year), and splits the disk Docker is on by kind, measured once a day (and after Studio starts) and kept 90
days, with what grew most: container images, build cache, databases and streams, lakehouse files, notebook and other
volumes, the backups' copy on this server, and the rest (the system, the containers' logs, which are capped at 300 MB a
container, anything else on that disk). The page removes nothing. To free space, on the server:

- **Images no container uses** (older versions, after upgrades): `docker image ls` shows them, `docker image prune -a`
  removes them (`--filter until=168h` keeps those made in the last week). Run it while the stack is up, so its own images are in
  use. One that's needed again is pulled again; an image you built yourself has to be built again.
- **Build cache** (only on a server that builds images): `docker builder prune`.
- **Lakehouse files**: the nightly maintenance removes old table history; dropped tables and deleted items wait in the
  recycle bins. Capacity's *Workspaces* list says whose they are.
- **Never** `docker volume prune` or `docker system prune --volumes`: people's notebook homes are volumes that no container
  uses while their server is stopped.

## Upgrades

```bash
./poldrix upgrade                      # the newest release (else the newest code); or ./poldrix upgrade <version>
```

It takes a backup first (and stops if that fails, or if backups aren't set up: `--no-backup` to go on without),
checks out the version, adds the settings it brings to `.env` (new secrets random, yours kept), runs its one-time
steps that this installation needs ([upgrades/](../upgrades/README.md)), pulls its images, starts it and waits until
it's ready. The stack's own databases (Studio, Keycloak, Superset, Lakekeeper, OpenMetadata) migrate
themselves at the start. Every upgrade is a line in `.poldrix/upgrades`.

If it goes wrong: `./poldrix upgrade --rollback` goes back to the version before: its code, settings and one-time
steps. The data stays as
the newer version left it; when the older version can't work with that, it prints how to restore the backup taken
just before the upgrade (which replaces the data). A failing one-time step stops the upgrade with the command that
goes on once you've fixed what it says.

**Releases** are git tags named `YYYY.MM.N` (`2026.12.0`), published with Poldrix's own images under the same tag
(`ghcr.io/poldrix-org/poldrix-*:2026.12.0`). A checkout of a release runs that release's images; any other checkout
(the `main` branch, a commit) runs `:latest`, the newest images built from `main`. `STUDIO_TAG` in `.env` overrides
both, for example to stay on one release's images while testing a branch. So an upgrade or a rollback to a release
changes the images with the code; read what changed first ([CHANGELOG.md](../CHANGELOG.md), its upgrade notes).

## The server's own updates

`scripts/setup-host.sh --auto-updates` (the first step of the [install](install.md#install), with that flag) sets
these up. Without the flag the server's own updates stay yours to run, as on any server you look after.

- **Ubuntu security updates every night**: `unattended-upgrades` at 03:30 (the server's clock), security updates only;
  the log is in `/var/log/unattended-upgrades/`.
- **A reboot when an update needs one** (a kernel, libc), at 04:30. The stack is healthy again a few minutes after it;
  open notebook servers stop.
- **Docker held back**: its packages (`docker-ce`, `containerd.io`, the plugins) aren't updated automatically, because
  an update restarts every container. Update them deliberately, at a quiet time:
  `sudo apt-get update && sudo apt-get install --only-upgrade docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin`.

## Backups

```bash
./poldrix backups setup                # where to (a folder, S3-compatible, SFTP, restic REST), how often, the password
./poldrix backups now                  # one now
./poldrix backups list                 # the snapshots
```

A backup holds every database, the files in the lakehouses, people's notebooks, the stream state and the platform's
settings (`.env`), encrypted with your password (restic). Hourly by default. A failed backup mails
`BACKUP_ALERT_EMAIL` (the first admin's address unless you change it in `.env`); Status › Status shows the age of the
last good one. **Keep the password outside the server**: without it nothing can be restored.

### Restoring

On the same server:

```bash
./poldrix backups fetch latest /var/tmp/restore         # or a snapshot id from `list`
docker compose -p poldrix down -v                       # removes the stack AND its data
sudo scripts/restore.sh /var/tmp/restore/var/backups/poldrix
```

`restore.sh` lists any volumes still in the way (people's notebook volumes, `poldrix-nb-*`) with the command that
removes them. It puts the data back and starts the stack as it was at the backup, but first makes sure the
[firewall for people's code](#the-firewall-for-peoples-code) is in place (installing it if need be): without it,
it restores nothing (`NO_FIREWALL=1` for a host that isolates them another way; `NO_START=1` puts the data back
without starting anything).

On a new server: clone the repository, run `scripts/setup-host.sh`, then
`./poldrix backups fetch latest /var/tmp/restore --target <where the backups are> --password <the encryption password>`
and the same `restore.sh`, which also puts the backup's `.env` into the repository folder. Then point DNS at the server
and run `./poldrix harden` and `./poldrix backups setup`.

What is and isn't in a backup, the targets and the details of a restore: [backup.md](backup.md).

### A table lost a file

**Status** and the alert emails say "can't be read: a file its newest snapshot needs is missing from storage" when the
server lost power (or its virtual machine was stopped hard) while a table was being written: the catalog knows the new
snapshot, the file didn't reach the disk. Reads, writes and maintenance of that table fail until it points to a snapshot
that is whole. Its older snapshots usually are.

1. Keep a copy of the table's metadata, and note its current snapshot and that snapshot's parent.
2. Point the table back to the newest whole snapshot (its manifest list and data files exist) and drop the broken one,
   with PyIceberg as someone who may write the table: `table.manage_snapshots().rollback_to_snapshot(<id>).commit()`,
   then `table.maintenance.expire_snapshots().by_ids([<broken id>]).commit()`.
3. A table an eventhouse sink writes catches up by itself. Compare it with the eventhouse table per day: events read
   again after a restart can arrive twice.

Shut the server down in order (`qm shutdown`, `systemctl poweroff`), never by cutting its power (`qm stop`).

## People and admins

- **Inviting**: Configuration › People (platform admins invite anyone), or a workspace's Settings → Members
  (workspace admins). Without mail, the invitation shows a temporary password to pass on.
- **Another platform admin**: in Keycloak's admin console, `https://auth.<domain>/admin`, signed in as `admin` with
  `KEYCLOAK_ADMIN_PASSWORD` from `.env`: realm **poldrix** → Users → the person → Groups → join `poldrix-admins`.
  It takes effect at their next sign-in.
- **Someone leaves**: Configuration › People says what each person looks after (tables they own or are steward of, data
  products, roles in domains). Someone disabled, or whose account is gone, who still looks after something comes first,
  with **Hand over…**: pick who gets it, look at the list, then hand it over. Of someone who left (disabled, or account
  gone) a platform admin can hand over everything, also in workspaces and domains they have no role in; the audit log
  says it was done as platform admin. It gives no other right: certifying and answering subscribers stay with the domain
  and the owner. Of someone who can still sign in, tables need an admin of the workspace or an owner or steward of its
  domain, products an owner of the domain, and the page says beforehand what you can't hand over and who can. Each table
  and product has its own audit entry. Roles in domains change on the domain's page, or in the group they come from.
  Nothing changes hands by itself. Of an account that was deleted in Keycloak, Studio can only say **No account found**
  (it may not look up platform admins either, so one who hasn't been here for 30 days shows the same): it asks you to
  confirm that the account was deleted, and the audit log keeps that you did. Disabling an account first, and deleting it
  after the hand-over, avoids the question.
- **Someone lost their second factor** (a new laptop, a lost phone, no recovery codes): check it's really them asking (a
  call, in person), then reset it. A guest or creator: Configuration › People → the person's ⋯ → **Reset 2FA** (or MCP
  `reset_second_factor`). A platform admin, also the only one, on the server: `./poldrix reset-2fa <username or email>`
  (it asks you to type the name again; `--yes` for a script). Their passkeys, authenticator apps and recovery codes go
  and they're signed out; their password stays, and at the next sign-in Studio asks them to set up a new one. Every
  reset is in the audit log. Keep two platform admins, so one can ask the other.
- **Someone leaves**: Configuration › People → disable. Their sessions and tokens end; what they made stays in the
  workspaces. Their keys (Kafka, events) are listed for workspace admins on the workspace's Settings.
- **With a directory** (SCIM 2.0 / OpenID Connect: [install-your-way.md](install-your-way.md#6-sign-in)),
  people join, leave and change roles there: Configuration › People › **Directory** shows where they come from, when
  Studio last applied it, accounts it couldn't make or leaves alone (a username already taken: link it, or rename one; a
  directory id on two accounts: take it off the wrong one in Keycloak's console; a sign-in link Keycloak has for another
  account: unlink it there; every round tries again), the SCIM endpoint
  and its tokens (*Make a SCIM token*, *Retire*), and the **to-dos**: a leaver's things to hand over (their pipeline
  schedules are paused until someone takes them over), a domain left without an owner. *Apply now* doesn't wait for the
  minute. When the directory can't be read for ten minutes, a platform alert says so; nothing changes meanwhile.
  Moving a running installation from its own accounts to a directory: `./poldrix link-directory plan`, then
  `./poldrix link-directory apply <check>` (by username, never by e-mail). With a directory there is no *Forgot
  password?* on the sign-in page: a local admin who lost theirs gets a new one in Keycloak's console (master realm's
  `admin`, `KEYCLOAK_ADMIN_PASSWORD`).
- Kinds of accounts, quotas and invitations in detail: [onboarding.md](onboarding.md).

## Changing settings

`./poldrix setup` again changes the mail, the certificates or the AI server: every other answer and every secret is
kept. Other settings are in `.env` (see `.env.example` for what each does); after a change, `./poldrix setup --yes`
applies it. One to look at first: `PIPELINES_TIMEZONE`, the platform's time zone (an IANA name such as
`Europe/Berlin`). Schedules without a zone of their own, the night jobs and the audit log's days go by it; empty is
UTC.

**The domain and the first admin can't be changed on a running installation** (`./poldrix setup` refuses): the
name is in the sign-in settings, the certificates, stored links and people's tokens, and a backup carries it too, so
restoring into an installation under a new name doesn't change it either. Choose the name you'll keep; adding more
platform admins (above) is how the first admin's role is shared or handed over.

## The firewall for people's code

Notebooks and pipeline runs run code people write. A host firewall (`deploy/host/poldrix-egress.sh`, the systemd unit
`poldrix-egress.service`) keeps that code off your internal network. `./poldrix setup` and `scripts/restore.sh` put it
in place before they start the stack, and refuse to start it without (setup's `--no-firewall` and restore's
`NO_FIREWALL=1` are for a host whose operator isolates the user-code networks another way); `./poldrix harden`
installs or updates it on its own and checks it; an upgrade warns when it isn't in place. On the server,
`sudo /usr/local/sbin/poldrix-egress.sh --check` says whether its rules are there now and in order: the bridges' jumps ahead of every other rule (IPv4 and IPv6), the refusals complete and nothing allowed ahead of them except the gateway's entries and DNS, and exactly those: an exception the configuration doesn't make (added by hand, or left over from a removed gateway entry) fails the check until the firewall is applied again (`sudo systemctl restart poldrix-egress.service`). A rule another tool puts on top of ours (ufw, your own `DOCKER-USER` rules) fails the check, and the next time the firewall applies, its jumps go back on top: put your own exceptions in the gateway instead. Traffic from the user-code networks (`poldrix-nb`, `poldrix-pl`) may reach the internet and the platform's
own public names. It is refused to private addresses (10/8, 172.16/12, 192.168/16), CGNAT (100.64/10, e.g. Tailscale),
link-local and multicast addresses, and to the server itself. DNS to the network's resolver stays open.

**The gateway** is the exception: a platform admin allows a private server by host and TCP port under
**Configuration › Gateway** (a database server, a file share). Studio writes the list, the firewall applies it within
seconds, and the page shows what was applied. The server itself, its Docker networks, loopback, link-local and
multicast addresses can't be added. The same list decides which private servers connections, webhooks, Git servers and
S3 shortcuts may reach. An entry opens that host and port to the code of every workspace, not one: add only servers
that check who connects (a database with its own logins, a bucket with keys).

`./poldrix harden` again checks the firewall from the inside (`scripts/check-egress.sh`: throwaway containers on the
two networks try the LAN, the host and the internet).

## Sizing

The platform needs about 10 GB of memory when idle and settles there; notebooks, pipeline runs and Spark jobs take
more while they run (each person's notebook server up to a few GB). 16 GB is for trying it out or a small team; for real
use by a team, with several Spark jobs, reports and open notebooks at once, take 32 GB (under such a load a 16 GB server
stayed up, but about one in five SQL queries and reports failed; on 32 GB none did). Disk: the lakehouses' files plus about 20 GB for the images.

The memory and CPU settings follow the server: every deploy works them out (`scripts/sizes.py`), and `./poldrix size` shows
them with the reason for each. For example:

| Server | SQL engine | One query (at most) | Per notebook server | A run (at most) | All runs together |
|---|---|---|---|---|---|
| 16 GB, 4 cores | 3 GB | 0.8 GB | 2 GB | 3.5 GB (7) | 10.5 GB |
| 32 GB, 8 cores | 8 GB | 2.5 GB | 4 GB | 5 GB (8) | 20 GB |
| 64 GB, 16 cores | 16 GB | 5 GB | 8 GB | 8 GB (16) | 41 GB |

The 16 and 32 GB values were measured with 30 minutes of SQL, reports, Spark jobs and notebooks at once; larger servers
follow from them. The sums are more than the server has, on purpose: runs seldom use all they may, and a run waits in the
queue while the server is short of memory. From 8 GB for the SQL engine, large queries may write to disk while they run
(`/tmp/spill` in Trino's container, until the disk is 90% full).

**Compressed swap** (zram, `deploy/host/poldrix-zram.sh`): half the memory, 8 GB at most, holds what programs keep but
don't touch, at about a third of its size and without writing to disk. A full server then slows down a little; without
it the kernel stops someone's run. `./poldrix setup` and `scripts/setup-host.sh` put it in place, `./poldrix check` says
whether it's on, `scripts/install-zram.sh` adds it to an existing server and `--remove` takes it out. Trino, Studio and
the sign-in services never go to swap.

A value in `.env` wins. Installations from before 2027.01 have the 16 GB values written there: `./poldrix size --apply`
empties the ones that differ, so they follow the server from the next deploy on. After adding memory to the server,
deploy again (`scripts/deploy.py`).

**At least 4 CPU cores**: `./poldrix setup` and `./poldrix check` refuse fewer. RisingWave (the eventhouse) is held to
four of them, because beyond 4 cores and 20 GiB its free licence no longer covers the features Poldrix uses (its
secret storage; [THIRD-PARTY.md](../THIRD-PARTY.md)). Which four: the first four the host lets Docker use, found at
deploy time; `RISINGWAVE_CPUSET` in `.env` names others (`2-5`), for example to keep it off the cores a busy
neighbour uses.

**Networks**: Studio reaches the workspaces' SQL databases on an internal Docker network with a fixed range,
`10.231.66.0/24`, because the database server lets its superuser in from that range only. If the host or its VPN uses
that range already (Docker then says "Pool overlaps with other one on this server"), set `SQLDB_SUBNET` in `.env` to a
free `/24` and run `./poldrix setup --yes`.

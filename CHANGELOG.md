# Changelog

Poldrix is released monthly as `YYYY.MM.N` and upgraded one release at a time with `./poldrix upgrade`
([docs/operate.md](docs/operate.md)), which takes a backup first and can roll back.

## 2027.01.1 (not released yet): Use in Excel, wrong results and data access fixes

Only fixes: no new features, and no new limits on what people run.

**Fixed**

- **Use in Excel / Power BI**: the Copy button works, and a semantic model's feed address (URL) is built as you tick measures and
  fields (#15). The feed's `in` filter takes all its values.
- **Connections**: an `INSERT` or `CREATE` on a Postgres connection no longer reports an error after it was done. MySQL copies keep to
  the connection's time limit.
- **Scripts and pipelines**: a failing statement in a batch is no longer hidden. A pipeline that hid one turns red.
- **Reports**: a native chart no longer leaves out a filter or column without saying so; it shows an error instead.
- **Tables and workspaces**: moving tables, deleting workspaces for good and backfills leave nothing behind, mix nothing up, and follow
  the tables' contracts. Deleting a workspace ends its data product subscriptions.
- **Write-backs**: never done twice, and never "done" while their pipeline still runs or after it failed.
- The Status page's figures and the backup made before an upgrade.

**Access to data: what you may notice**

- **Write-backs**: whoever asked can't approve it. When its function or pipeline changed after the request, ask again. Viewers and readers
  can't call a write-back's function themselves. Rows with fields that differ only in capitals are refused. Waiting requests of apps and
  workspaces that are gone are removed.
- **History**: only contributors and up can `git clone` a workspace's history. Readers don't get report definitions they can't open.
- **Deployments** are refused for items that hold more than you may read in the source workspace.
- **Runs**: viewers and readers see a summary of a failed run, without its details.
- **Row rules and masks**: a rule that can't be worked out closes its own table only. A mask that no longer fits a column's type hides
  the column.
- **Private data policy**: also holds for AI tools' samples, previews and error messages, and for quality explanations.
- **Linked Git repositories**: a file in `tables/` makes the table or view it's named after, and nothing else.
- **Eventhouse**: statements that show or stop other workspaces' work are refused (such as `SHOW PROCESSLIST`, `SHOW JOBS`, `KILL`).

## 2027.01.0 (2026-12-31): Native Reports

Reports are made in Studio itself (existing Superset reports keep working), with governed write-backs, column lineage, drift monitors,
verified restores and more. All of it, and what to do before you upgrade: the
[release notes](https://github.com/poldrix-org/poldrix/releases/tag/2027.01.0).

## 2026.12.5 (2026-12-22): Evaluation certificate renewal ordering fix

- **Evaluation certificate renewal (`./poldrix setup --try`)**: When renewing an expiring local evaluation certificate on a running installation, restart running services *before* running `deploy.py` so Traefik serves the renewed certificate before `tls-gate` verifies it (caught during live VM 151 renewal testing).

## 2026.12.4 (2026-12-22): Setup safety, Observatory light mode & CVE hardening

- **Observatory in light**: it follows the appearance setting of the Account page, with a Theme button for this browser;
  showcase screens stay dark unless their address says `&theme=light` ([docs/observatory.md](docs/observatory.md)).
- **`./poldrix setup --try` (and `--tls local`) refuses an installation with a domain and certificates of its own**. Before,
  it replaced the certificate mode with self-signed ones and emptied the mail settings and the admin's address. Running it
  again on an evaluation keeps the admin, email and mail settings that are there.
- **Evaluation certificate**: `./poldrix check` warns two weeks before it runs out; setup then makes a new one, also when
  the server's address changed, and restarts the services so they use it.
- **Python packages with known vulnerabilities** raised in the Superset, apps, file-SQL, pipelines, notebook, docker-guard
  and sysmon images. A weekly check watches them (`scripts/check-vulnerabilities.py`), Dependabot proposes updates.
- **Bug report diagnostic**: also hides secrets in JSON, passwords in addresses and bare tokens, and shows the logs of
  stopped *and* unhealthy containers (before, only of containers that were both).
- Keyboard: the arrow keys reach tabs behind "…", and the chips of AI & Runtime. The notebook's Parameters label is
  readable in dark mode. Texts and docs name the Configuration tabs as they are now.

## 2026.12.3 (2026-12-21): Studio UI simplification, consolidation & polish

- **Streamlined Admin & Navigation**:
  - Consolidated `Configuration` from 9 tabs to 6 cohesive tabs (`People & Groups`, `Workspaces`, `Brands & Theme`, `Gateway`, `AI & Runtime`, `Platform policy`) with server-routed sub-chips so every existing URL, audit entry, and step-up auth guard stays intact.
  - Unified the default company theme with `Brands & Theme`, separated `Apps & packages` (with clear in-page chips for `App guidelines & safety` and `Packages (Apps & Functions)`), and split `AI` into `Models & routing`, `AI evals`, and `Who may use AI`.
  - Consolidated `Status` to 5 uniform document tabs with a prominent **`◆ Launch Observatory ↗`** button on Platform status.
  - Promoted **`Deployments`** into the left sidebar under `Activity` and organized `Tools` into `Developer` and `Engines`.
- **Cleaner Day-1 & Data Workflows**:
  - **`+ New item`** opens to a 6-item `Start here` tier with an expandable `All 25 item types` section (instant type-to-search still searches all 25 immediately) and folds the 1-item `Models` group into `Reports & models`.
  - **Catalog**: Removed the duplicate header search box and condensed secondary governance facets into a collapsible `Filters (N)` chip drawer.
  - **Data Products**: Collapsed above-the-fold to-do stacks into a single `Needs you (N)` summary bar, renamed the inner tab to `Published`, consolidated Product detail tabs (`Certification` under `About`, `Next version` draft under `Versions`), and added responsive `…` overflow to `.page-tabs`.
  - **Lakehouse Explorer**: Replaced the wrapped 4-button actions bar and inline Delete form with a single-row `+ New ▾` · `SQL | ▾` split button · right-aligned `⚙` Manage toolbar and a centered `<dialog>` Delete confirmation modal; consolidated table actions into `Visualize`, `Use in Excel`, and `Analyze ▾`.
  - **Data Agents**: Moved Settings into a top-right `⚙ Settings` modal with a searchable, schema-grouped Tables picker (`catalog · schema`, short readable table names, `Selected only`, per-schema `All · None`).
  - **Notebooks, Pipelines & MLflow**: Synced MLflow's Light/Dark/System theme with Studio's appearance setting; widened the Notebook left pane (`290px`) so `Comments` never clips; moved parameter-cell badges into a crisp `PARAMETERS` pill above the cell; prevented long pipeline step headers from overflowing their cards (`240px` + ellipsis + tooltips).
- **Hygiene**: Replaced an example test IP in `tests/unit/test_try_mode.py` with RFC 5737 `198.51.100.42`.

## 2026.12.2 (2026-12-21): zero-domain evaluation mode (`--try`) & AI/MCP onboarding

- **Zero-domain evaluation mode (`./poldrix setup --try`, `TLS_MODE=local`)**:
  - Lets evaluators spin up Poldrix on a local 16 GB Ubuntu VM with zero domain registration, zero DNS API credentials, and no public port 80 required.
  - Auto-detects host IP and uses `<ip>.sslip.io` wildcard DNS, automatically falling back to `poldrix.local` when home-router DNS rebind protection blocks `sslip.io`.
  - Generates a per-install, ephemeral **30-day**, **X.509 name-constrained** local evaluation CA (`scripts/local_ca.py`, keys `0600` strictly on host, never baked into images) and mounts only the public trust bundle (`trust/ca-certificates.crt` + JVM `cacerts`) into services and spawned notebook/pipeline containers — keeping internal TLS verification strictly enabled (zero `INSECURE` bypasses).
  - Prints a clear evaluation-only banner with a 5-second `curl --cacert` verification command, browser trust / TOTP guidance, and the one-line production Let's Encrypt upgrade command.
- **AI & MCP onboarding clarity**:
  - Updated `./poldrix setup` and `docs/install.md` to clarify that no Ollama/GPU server is needed — evaluators can press Enter and connect Anthropic (Claude), OpenAI, or OpenAI-compatible API keys in Studio, or connect Claude Code / Desktop / Cursor directly to Poldrix's 300+ MCP tools.

## 2026.12.1 (2026-12-20): CI supply-chain pin refresh

Maintenance release on top of `2026.12.0` with updated SHA-pinned GitHub Actions workflows and freshly built
`ghcr.io/poldrix-org/poldrix-*:2026.12.1` images with SPDX-2.3 SBOM attestations. No runtime or schema changes from
`2026.12.0`.

- **CI & CLA workflow updates**:
  - Bumped `actions/github-script` from `7.0.1` to `9.0.0` (Node 24 / `@actions/github` v9) in `.github/workflows/cla.yml` (#1).
  - Bumped `docker/login-action` from `4.6.0` to `4.8.0` in `.github/workflows/images.yml` (#2).

## 2026.12.0 (2026-12-20): the first public release

Poldrix is a data platform you run on your own server: a lakehouse, notebooks, pipelines, SQL, reports, real-time
streams, governance and AI help, as one Docker Compose stack, under the GNU AGPL-3.0-only.

### What's in it

- **Lakehouse**: Apache Iceberg tables and files in SeaweedFS object storage, one Lakekeeper catalog, permissions per
  workspace, row and column rules that hold in every engine.
- **Notebooks and pipelines**: JupyterHub with Spark, PyIceberg and DuckDB; pipelines with schedules, triggers, copy
  jobs, dataflows, typed parameters and failure mail, each run in its own container as the workspace's identity.
- **SQL and reports**: Trino for SQL from any tool, Query Studio, Superset dashboards that query as the viewer, semantic
  models, scorecards.
- **Real-time**: Apache Kafka eventstreams and a RisingWave eventhouse that streams into the lakehouse.
- **Governance**: domains, owners and stewards, descriptions, glossary, certification, data quality checks, lineage,
  data products with versions and subscriptions, and an audit log.
- **Apps and agents**: Streamlit data apps, data agents, user data functions, and an MCP server, REST API and command
  line with more than 300 tools, each acting only with the signed-in person's rights.
- **Sign-in**: Keycloak with two-factor sign-in and passkeys, or your own OpenID Connect directory that pushes people
  and groups by SCIM 2.0.

### Installing and running it

- `./poldrix setup` asks for the address, the first admin, certificates and mail, checks the host and DNS, and starts the
  stack. `./poldrix check`, `./poldrix harden`, `./poldrix backups` and `./poldrix upgrade` look after it.
- Encrypted backups to a folder, S3, SFTP or a restic server, and a tested restore.
- Every third-party image and download is pinned by digest or checksum ([THIRD-PARTY.md](THIRD-PARTY.md)); Poldrix's own
  images are published per release (`ghcr.io/poldrix-org/poldrix-*:2026.12.0`) with an SBOM.

### Contributing

Contributions are welcome under the Contributor License Agreement ([CLA.md](CLA.md), [CONTRIBUTING.md](CONTRIBUTING.md)).

### Upgrading an installation from before this release

Installations that ran a build from before 2026.12.0 get these changes with `./poldrix upgrade`. Check each before
upgrading:

- **Time zone**: the platform's time zone is `PIPELINES_TIMEZONE` in `.env`, UTC when it's empty (it was fixed to
  Europe/Amsterdam). Schedules without a zone of their own, the night jobs and the audit log's days follow it. To keep
  the old times, set `PIPELINES_TIMEZONE=Europe/Amsterdam` before upgrading.
- **AI evals** no longer run by themselves when a model changes: a platform admin turns that on under
  Configuration › AI ("Run them by themselves when a use's model changes"). Running them by hand is unchanged.
- **Database connections check certificates**: Postgres and MySQL connections use TLS and check the server's
  certificate. Every Postgres and MySQL connection that exists at the upgrade is marked "certificate not checked" once,
  so it keeps working; "Check the certificate" on the connections page turns the check on. New connections are
  checked unless saved as a test server's.
- **Keycloak's administration**: an empty `ADMIN_SOURCES` now means the server itself only (an SSH tunnel). An
  installation that had it empty keeps every private range as `ADMIN_SOURCES=private`, with a warning; set your
  administrators' addresses (`./poldrix setup --admin-sources 10.8.0.0/24`) or `none`.
- **Sign-in with Microsoft Entra ID** (`--sign-in entra` in pre-release builds) is gone: people sign in with Poldrix's own
  accounts, or come from a directory that pushes them by SCIM.
- **PKCE**: Keycloak requires PKCE for Studio's sign-in. Studio's own images have sent it for a while; run this
  release's images with it.
- **Test sites**: the automated tests' accounts, secrets and host-name exceptions exist only on an installation marked a
  test site (`./poldrix setup --test-site`, `POLDRIX_TEST_SITE=1`). Anywhere else the upgrade removes
  `SMOKE_CLIENT_SECRET`, `E2E_DEV_PASSWORD`, `POLDRIX_TEST_PG_ADMIN_PASSWORD` and `POLDRIX_TEST_HUB_TOKEN` from `.env`.
  Mark a test installation before upgrading it.
- **Images follow the release**: a checkout of a release runs that release's images, any other checkout `:latest`;
  `STUDIO_TAG` in `.env` overrides it ([docs/operate.md](docs/operate.md#upgrades)).
- **The host**: `scripts/setup-host.sh` sets up nightly security updates only with `--auto-updates` (a host set up
  before keeps what it has). Setup and `./poldrix check` need at least 4 CPU cores; RisingWave runs on the first four
  the host lets Docker use (`RISINGWAVE_CPUSET` names others). `SQLDB_SUBNET` moves the SQL databases' network off
  `10.231.66.0/24` when the host uses that range. Portainer's certificate is checked (`PORTAINER_CA_FILE` for your own
  CA's or a self-signed one).
- **Removed**: the one-time import of Dagster's run history, and Studio's catch-up steps at start for installations
  from before the pre-release builds (the old pipelines secret `STUDIO_PIPELINES_SECRET`, table layouts, shortcut and
  SQL endpoint backfills, Kafka key and description imports). An installation that never started one of those builds
  must start one before this upgrade.

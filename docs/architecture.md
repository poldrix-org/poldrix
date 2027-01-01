# Architecture

How Poldrix is put together, component by component. Installing and running it: [install.md](install.md) and
[operate.md](operate.md). Working on it: [development.md](development.md). The security model in detail:
[security.md](security.md).

## Overview

Each row names the Microsoft Fabric feature a part of Poldrix corresponds to, so readers who know Fabric find their way;
Poldrix is independent of Microsoft.

| Microsoft Fabric | Poldrix |
|---|---|
| OneLake | **SeaweedFS** (S3 API): master, volume, filer and S3 gateway. Scale out by adding volume servers. |
| Delta tables and the OneLake catalog | **Apache Iceberg** in **Lakekeeper** (Iceberg REST catalog) |
| Microsoft Entra ID | **Keycloak** (realm `poldrix`): one sign-in for people and service accounts; people and groups from Poldrix itself or any directory that pushes by SCIM ([directory.md](directory.md)) |
| OneLake security, workspace roles | **OpenFGA** (Lakekeeper's authorizer), enforced in Trino by **OPA** |
| Warehouse, SQL endpoint | **Trino**, a catalog per lakehouse, every query checked for the calling person |
| Notebooks, Spark | **JupyterHub**: a container per person with Spark, Iceberg, PyIceberg, DuckDB and the Trino client |
| Data Factory | **Pipelines**: Studio's own queue and schedules, every run in its own container, as the workspace identity |
| Power BI | **Native Reports** in Studio (Apache ECharts directly on Trino, every query as the viewer); **Superset** kept as an opt-in fallback (`REPORTS_ENGINE=superset`) and for upgraded legacy reports |
| Real-Time Intelligence | **Apache Kafka** eventstreams and a **RisingWave** eventhouse, streaming into the lakehouse |
| Microsoft Purview | **Studio** governance (`studio/app/datagov.py`); **OpenMetadata** as an optional copy |
| Fabric portal | **Studio** (`studio/`, FastAPI) behind one **Traefik** TLS edge, with **oauth2-proxy** for admin-only tools |

Everything is served behind one Traefik edge with a certificate for `<domain>` and `*.<domain>`, each service on its
own name. Admin-only consoles sit behind single sign-on (oauth2-proxy, group `poldrix-admins`).

```mermaid
flowchart LR
  you(["People, notebooks,<br/>BI and SQL clients"]) -->|"https://*.your domain"| edge{{"Traefik<br/>TLS edge"}}

  edge -->|"your domain"| studio["Studio<br/>the portal"]
  edge -->|"app-*."| studio
  edge -->|"notebooks / reports / pipelines"| engines["JupyterHub · Superset · pipeline runs"]
  edge -->|"trino."| trino["Trino<br/>SQL"]
  edge -->|"catalog."| lk["Lakekeeper<br/>Iceberg REST catalog"]
  edge -->|"auth."| kc["Keycloak<br/>sign-in (OIDC)"]
  edge -->|"s3."| sw[("SeaweedFS<br/>S3 · filer · volumes")]
  edge -->|"storage. / seaweed."| sso["oauth2-proxy<br/>SSO, admins"] --> sw

  studio --> trino
  studio --> lk
  engines --> trino
  engines --> lk
  trino -->|"may this person do X?"| opa["OPA"]
  opa --> lk
  lk -->|"permissions"| fga["OpenFGA"]
  trino -->|"table files"| sw
  lk -->|"signs S3 requests"| sw

  kc & lk & fga --- pg[("poldrix-db<br/>Postgres")]
```

How a query is checked: every engine asks as the person, and the same permissions decide everywhere.

```mermaid
sequenceDiagram
  autonumber
  actor P as Person (or their notebook, report or pipeline)
  participant K as Keycloak
  participant T as Trino
  participant O as OPA
  participant L as Lakekeeper
  participant F as OpenFGA
  participant S as SeaweedFS (S3)
  P->>K: sign in
  K-->>P: token (OIDC)
  P->>T: SELECT … FROM lakehouse.sales.orders (with the token)
  T->>O: may this person select from sales.orders?
  O->>L: check
  L->>F: does the person have select on the table?
  F-->>L: yes / no
  L-->>O: yes / no
  O-->>T: allowed (with any row rules and masks)
  T->>L: load the table's metadata
  L-->>T: Iceberg metadata, S3 requests signed for this table
  T->>S: read the table's files
  S-->>T: Parquet data
  T-->>P: rows
```

## Endpoints

The routes are in `deploy/traefik-dynamic.yml`.

| Service | Address | Sign-in |
|---|---|---|
| **Studio** | `https://<domain>` | Keycloak |
| Apps | `https://app-<id>-<workspace>.<domain>`, an origin per app | Keycloak, through Studio |
| Notebooks (JupyterHub) | `https://notebooks.<domain>` (`NOTEBOOKS_HOST`) | Keycloak |
| Reports (legacy Superset, optional) | `https://reports.<domain>` (native reports run inside Studio at `/w/<id>/report/<rid>`) | Keycloak |
| Kafka | `kafka.<domain>:9093`, `SASL_SSL` with `SCRAM-SHA-256` | a Kafka key per app |
| Governance catalog (OpenMetadata, optional) | `https://governance.<domain>` | SSO, `poldrix-admins` |
| MCP, REST API, command line | `https://<domain>/mcp`, `/api/rest/<tool>`, `/api/cli/poldrix.py` (described at `/api`) | personal access token |
| Keycloak | `https://auth.<domain>` (admin console and master realm from private addresses only) | — |
| Lakekeeper UI | `https://catalog.<domain>/ui` | Keycloak |
| Iceberg REST catalog | `https://catalog.<domain>/catalog`, warehouse `lakehouse` | bearer token |
| Trino (UI and clients) | `https://trino.<domain>`, catalog per lakehouse | Keycloak / JWT |
| S3 (and STS) | `https://s3.<domain>` | signed by Lakekeeper, or 1-hour credentials scoped to one table |
| SeaweedFS filer and master UI | `https://storage.<domain>`, `https://seaweed.<domain>` | SSO, `poldrix-admins` |

By default notebook servers share one address. With `NOTEBOOKS_USER_SUBDOMAINS=true` each person's server gets
`<name>.<NOTEBOOKS_HOST>`, its own origin; `.env.example` says what that needs (a host outside `<domain>`, DNS and a
wildcard certificate for it).

**Hairpin naming:** `auth.`, `catalog.`, `s3.` and `trino.` are also network aliases of Traefik inside the stack, so
containers use the same HTTPS addresses as clients. Token issuers, signed S3 addresses and redirects stay consistent.

## Identity and permissions

Keycloak user ids are fixed, so permissions can be granted when the stack is first set up (`deploy/keycloak-realm.json`,
`deploy/init.sh`).

| Identity | Keycloak id (`sub`) | Lakekeeper grants |
|---|---|---|
| `$POLDRIX_ADMIN_USER` (a person, group `poldrix-admins`) | `…a001`, or `$POLDRIX_ADMIN_ID` when another account took over as first admin | server admin, project_admin, data_admin |
| `service-account-poldrix-ops` (setup) | `…b002` | bootstraps Lakekeeper (operator), owns the warehouse |
| `service-account-trino` (trusted engine) | `…b001` | server admin, project data_admin and security_admin |
| `service-account-smoke` (automated tests; test sites only) | `…b003` | warehouse `lakehouse`: create and write |

- **Trino as a trusted engine:** Trino reads data with its own service account. Every query is authorized for the
  *calling* person through OPA, against the same OpenFGA permissions Lakekeeper uses. Lakekeeper's OPA policies are
  vendored in `deploy/opa-policies-lakekeeper.sh`, taken from one Lakekeeper commit (`LAKEKEEPER_POLICY_COMMIT`) and
  checked against `LAKEKEEPER_POLICY_SHA256` before OPA starts; on a mismatch OPA doesn't start. Nothing is downloaded at
  start. `scripts/pin-opa-policies.sh <tag>` takes them from another Lakekeeper release.
- **Pinned images:** third-party images (compose and Dockerfile `FROM`s) carry digests. `scripts/pin-images.py
  --refresh` re-resolves them for a deliberate update; `scripts/check.sh` refuses unpinned ones.
- **The realm is imported once,** on Keycloak's first start. After that, change it in the admin console, or through
  the API for anything that should be reproducible.
- **People and invitations:** invite-only, with two-factor sign-in for everyone ([onboarding.md](onboarding.md)).
- **The directory** ([directory.md](directory.md)): where people and groups come from is one setting,
  `DIRECTORY_SOURCE`: `builtin` (Poldrix's own accounts, invitations),
  `scim` (your directory pushes to `/scim/v2`) or `sim` (a directory simulator for development and automated tests,
  `images/directory-sim`; it refuses to start outside a test site, so never in production). Every source fills one copy in Studio's database (`dir_*` tables) and one engine
  (`directory/engine.py`) applies it every minute: accounts made (pushed sources), disabled, enabled again, creators and
  guests; groups brought in follow their directory group; workspace roles and a domain's owners and stewards can come
  from groups. Keycloak brokers the sign-in (identity provider `directory`) and finds an account only by the
  directory's id (`dir_id`, the link Studio made with the pushed account: nobody else gets in); Studio
  judges a sign-in by Keycloak's `identity_provider` note in its token and acts through its Keycloak account
  `studio-directory`. A failed round changes nothing;
  the local break-glass admins (`poldrix-local`) are out of every source's reach.

## Storage and the catalog

- **SeaweedFS** holds everything: Iceberg tables, lakehouse Files, workspace notebooks, run outputs and MLflow
  artifacts, in the bucket `lakehouse` (`S3_BUCKET`). Studio reaches it over the S3 API (`studio/app/objstore.py`):
  `ws/<project>/<warehouse>/Files/…` for Files, `_studio/workspaces/<project>/` for notebooks and scripts,
  `_studio/runs/<project>/<pipeline>/<run>/` for run outputs. Where data could live instead: [decision
  0002](decisions/0002-storage-internal-external-hybrid.md).
- **Scoped keys:** MLflow may use only its `_mlflow/` folder; Trino and Studio use the bucket without admin rights; the
  admin key is `poldrix-init`'s only.
- **Two ways to reach table data:** by default Lakekeeper *remote-signs* each S3 request (PyIceberg needs
  `pyiceberg[s3fs]` for this). Clients that send `X-Iceberg-Access-Delegation: vended-credentials` get temporary STS
  keys instead; DuckDB uses these, including the Lakekeeper UI's in-browser preview. Lakekeeper (S3 identity
  `lakekeeper`, bucket-scoped) assumes the SeaweedFS role `LakekeeperVending` with a session policy for one table. The
  smoke test checks that these keys read their own table and are refused for others.
- **PyIceberg:** pass `token=`, or `credential="client:secret"` with `scope="openid"`.
- **Shortcuts** to other lakehouses and to S3 buckets: [shortcuts.md](shortcuts.md).

## Studio

Studio (`studio/app/`) is the portal and the API. It acts as the signed-in person, so Lakekeeper and OpenFGA decide
what each person can see and do; Studio grants nothing of its own. The item types are `TYPES` in
`studio/app/items.py`; each workspace also has Quality, History, Usage and Settings tabs. Platform admins have
**Status** (Status, Runs, Capacity, Query insights, Audit log, and the Observatory) and **Configuration** (People &
Groups, Workspaces, Brands & Theme, Gateway, AI & Runtime, Platform policy) in the menu.

| In Studio | Behind it |
|---|---|
| Workspace | a Lakekeeper **project**; the creator becomes admin (`project_admin` and `data_admin`) |
| Member roles (`ROLE_GRANTS` in `studio/app/services.py`) | admin → `project_admin` and `data_admin` · member → `create`, `write` and `security_admin` · contributor → `create` and `write` · viewer → `select` · reader → `describe` (data only through data access roles) |
| Lakehouse | a Lakekeeper **warehouse** at `s3://lakehouse/ws/<project>/<name>/`, with credential vending |
| SQL endpoint (automatic) | Trino `CREATE CATALOG <name>`, issued as `poldrix-ops` (the only identity OPA lets create catalogs) right after the person made the warehouse as themselves. The catalog-to-warehouse mapping goes to OPA's data (`opa-data`); Trino's service account gets `data_admin` and `security_admin` in the workspace. |
| Explorer, SQL editor | Trino queries as the person, so OPA checks every one |
| Notebook | stored with the workspace and shared by its members; opened in your own JupyterLab at `shared/<workspace>/` |
| Report | Native reports built into Studio (PostgreSQL spec + Apache ECharts directly on Trino as the viewer); legacy Superset dashboards also open inside Studio |
| Visualize (on a table) | opens a new native report chart on `"<lakehouse>"."<schema>"."<table>"` (or a Superset virtual dataset when `REPORTS_ENGINE=superset`) |
| Delete lakehouse or workspace | drops the SQL endpoint, purges the tables, deletes the warehouse or project; a workspace takes its dashboards, charts and datasets with it |

Lakehouse names are global, because each is also a Trino catalog ([decision 0001](decisions/0001-tenancy-and-lakehouse-names.md)).

**MLflow** is served at `/mlflow` behind Studio's sign-in, with one MLflow workspace per Studio workspace (`ws-<id>`):
Studio's proxy sets the `X-MLFLOW-WORKSPACE` header only for workspaces the caller belongs to (viewers: read calls),
so experiments, runs, models and artifacts stay inside their workspace. What runs record by themselves, and the Python
environments they use: [ml-runs.md](ml-runs.md).

**Governance** is kept by Studio itself: [governance.md](governance.md) and [data-products.md](data-products.md).
**Data quality** ([data-quality.md](data-quality.md)): `quality.py` keeps a table's checks, runs them (on a
schedule, in a pipeline or by hand, as the workspace identity) and stores each run's in scope, passed, % and Iceberg
snapshot; `qualityrules.py` turns each check kind into SQL (population and test, `KINDS`, `DIMENSIONS`);
`qualitycompare.py` compares with another table or a connection's database; `qualityscores.py` rolls scores up to
workspaces, domains and data products; `qualitytemplates.py` applies rule templates to glossary terms, domains and
columns; `qualityincidents.py` opens and closes incidents; `qualityexplain.py` says why a check fails; `qualityai.py`
drafts checks; `qualityodcs.py` reads and writes ODCS v3 quality.
**The Observatory** (Status › Observatory): [observatory.md](observatory.md). **Apps**: [apps.md](apps.md). **User
data functions**: [functions.md](functions.md). **Semantic models**: [semantic-models.md](semantic-models.md).

## Notebooks (JupyterHub)

- **In a notebook:** `import poldrix; lh = poldrix.lakehouse("sales")`, then `lh.sql(...)` (Trino),
  `lh.table("bronze.orders")` (PyIceberg), `lh.write_table("bronze.orders", df)` (a table from pandas, Arrow or DuckDB, no Spark) or `lh.spark()` (a SparkSession). All of these run as you, with your token.
- **Tokens:** the hub keeps your offline refresh token and renews the access token when it has under an hour left;
  notebook code only ever gets the access token (`poldrix.token()`, from the hub's `/hub/api/poldrix/token`). A Spark
  session keeps the token it started with; `lh.spark(new=True)` starts one with a fresh token for longer work.
- **Resources:** each server gets 2 GB and 4 CPUs on a 16 GB server, more on a bigger one (`NOTEBOOK_MEM_LIMIT`,
  `NOTEBOOK_CPU_LIMIT`; [Sizing](operate.md#sizing)), and stops after an hour
  idle (`NOTEBOOK_IDLE_TIMEOUT`).
- **When memory runs out:** the notebook page warns when the server is over 85% full. If Spark is stopped for lack of
  memory, the cell says so and the next one that uses `spark` starts a new session; what the old one held is gone.
  A notebook run as a job has its own memory (`PIPELINES_RUN_MEMORY_MB`).
- **Files that fit the readers:** a notebook that reads a Parquet file unpacks it a block (row group) at a time, so nightly
  table maintenance writes blocks that take, unpacked, at most a sixteenth of the smallest memory a notebook or pipeline
  run gets (`NOTEBOOK_MEM_LIMIT`, `PIPELINES_RUN_MEMORY_MB`): 128 MB with the defaults. How many rows that is follows from
  each table's columns. Blocks more than three times over it are rewritten once, also after you lower the memory,
  except a partition's only file, which Trino leaves as it is (`maintenance.block_rows`).
- **Shared notebooks:** JupyterLab shows `shared/<workspace>/` for every workspace you can see, through a contents
  manager (`images/notebook/poldrix_contents.py`) that calls Studio's `/api/v1` with your token. You read if you can see
  the workspace and write if you are a contributor or admin. Your home folder stays private. Saves are
  last-write-wins; JupyterLab warns when a file changed since you opened it.
- **Co-editing:** *Co-edit* on a notebook's page (MCP `coedit_notebook`) opens it in the workspace's shared JupyterLab
  (jupyter-collaboration), where everyone sees the others' edits, cursors and outputs live. Contributors and admins
  edit and run; viewers watch. The server belongs to a hub user that isn't a person (`poldrix-ws-<id>`, made through
  `/hub/api/poldrix/collab`), runs as the workspace identity, has 4 GB and 2 CPUs and stops after an hour without use
  (`studio/app/collab.py`). Studio keeps who may join in step with the workspace's members; when someone loses access,
  the server stops. It needs `NOTEBOOKS_USER_SUBDOMAINS`. Its image is `notebook-collab`: the notebook image with
  collaboration and the read-only rule, without VS Code or other proxied servers.
- **Comments on cells** (the notebook page's Comments tab, `studio/app/nbcomments.py`): threads on cells that follow
  the cell when it moves; `@username` mails that member.
- **VS Code in the browser:** each server runs code-server on demand (`<server>/vscode/`). It opens your work folder
  and *Workspaces*, the notebooks and files of every workspace you can see, kept in step with Studio every few seconds
  (`poldrix_sync.py`). Your save goes back over the version your copy came from; when both sides changed, the
  workspace's version wins and yours is kept next to it as `<name> (conflict <time>)`. Extensions are built in and
  pinned; there is no marketplace.
- **Network:** notebook containers run on `poldrix_nb` with only JupyterHub and Traefik on it, so user code reaches
  the platform only through its public HTTPS names. See [Networks and the gateway](#networks-and-the-gateway).

## Pipelines

Pipelines are built in Studio on a canvas (`studio/app/pipelines.py`); Studio queues, schedules and starts their runs
(`studio/app/runs.py`, `studio/app/launcher.py`).

- **Steps:** notebook (papermill), SQL, script, copy, mirror, alert, web, lookup, set variable, if, switch, for each,
  until, wait, fail, run pipeline, refresh lake views, email, report by email, function, quality checks (fail, warn or
  quarantine: failing rows moved to `<table>_quarantine`), delete data,
  eventhouse SQL and approval. A step runs after named earlier steps on success, failure or completion; steps that
  don't wait for each other run side by side. Each has retries, a retry wait and a time limit.
  Reads over the network (a copy's downloads, a GET, an SFTP connection) are tried again by themselves for about a
  minute; notebooks and scripts only when you set retries, as only you know whether they can safely run twice.
- **Templates:** `{{ … }}` in step fields, with the pipeline's parameters, built-ins such as `run_date`, earlier
  steps' outputs and variable libraries.
- **Starting a run:** Run now, schedules (each with a time zone and first and last day) and triggers
  (`studio/app/triggers.py`): after another pipeline, files arriving in a lakehouse folder, or events in an
  eventstream. A schedule or "after another pipeline" trigger starts nothing while a run of that pipeline is still queued (a
  busy queue doesn't pile up identical runs). An Approval step waits up to a week for an answer (`studio/app/approvals.py`); unanswered after two minutes
  (`POLDRIX_APPROVAL_HOLD_SECONDS`), the run pauses so it holds no run slot (WAITING), and the answer or the deadline continues it from that step. A failed run can
  continue from the step that broke.
- **Workspace identity:** each workspace has a Keycloak service account `ws-<project-id>` with contributor rights in
  that workspace only. Pipelines run as it, not as whoever scheduled them. Studio makes these clients through
  `studio-kc`, a realm-management service account; audiences come from the realm scopes `poldrix-aud-lakekeeper` and
  `poldrix-aud-trino`.
- **No secrets in runs:** a run's container gets only the platform's domain, its run id and a one-time code from
  Studio (valid 30 minutes); `python -m poldrix_pipelines.run` trades the code at `POST /api/v1/pipelines/redeem` for
  a 2-hour token of the workspace identity and the steps Studio stored for it. Executed notebooks are stored by Studio
  and rendered with nbconvert in a sandbox. User code runs as a separate sandbox user without the run's secrets.
- **The queue:** a run starts as a QUEUED row in Studio's database. Every 2 seconds the oldest queued runs that fit
  start: 4 runs at once on the platform (`POLDRIX_RUNS_AT_ONCE`), of them 3 batch runs (`POLDRIX_BATCH_RUNS`) and 1
  streaming Spark job (`POLDRIX_STREAMING_JOBS`), and a workspace's own limit of 1 or 2 (`runs.LIMITS`, `runs.LANES`,
  `studio/app/wslimits.py`). A run that has to wait doesn't hold up a later one that fits. `POLDRIX_RUNS_PAUSED=1`
  lets runs queue without starting any (a restore that must finish first).
- **Run sizes:** a batch run's container gets `PIPELINES_RUN_MEMORY_MB` (3584) and at most `PIPELINES_RUN_CPUS` CPUs (4;
  0 for no limit). The batch runs going at once may ask for `POLDRIX_RUNS_MEMORY_MB` together (three runs' worth by
  default); a pipeline that asks for more than that on its own fails at once instead of waiting forever. On a bigger
  server these are higher ([Sizing](operate.md#sizing)).
- **Memory that's really free:** a batch run also waits while the server hasn't the memory it's likely to use: what
  its pipeline asks for, else the most its last five runs used (all of it when one ran out of memory; at least half of
  the default), beside what the going runs are still likely to take and 1 GB. It waits 10 minutes at most, because a
  pipeline may be waiting for it (`runs.short_of_memory`), and the run's page says why it waits. If the server runs
  out all the same, the kernel ends a notebook or a run before the database or the storage (docker-guard's
  `OomScoreAdj`).
- **Schedules:** Studio fires them itself every 15 seconds, each due time once, in the schedule's time zone and within
  its first and last day. A due time missed while Studio was down fires once if it's less than 15 minutes late; older
  ones are skipped and noted on the schedule. Daylight saving time: a time in the hour skipped in spring runs once, an
  hour later on the clock (02:30 runs at 03:30); in the hour that comes twice in autumn a time runs once, the first
  time, except in schedules whose hour field is `*`, which run in both. A schedule can be switched off (`"on": false`
  in its entry; a checkbox in the pipeline's editor and on its page; audited): it keeps its settings and fires
  nothing, and switched on again it fires from then on, without catching up. The switch travels with the pipeline's
  definition (Git, workspace bundles, copies).
- **Isolation:** every run is its own container, `poldrix-run-<run id>` (labels `poldrix.role=pipeline-run` and
  `poldrix.run_id`), started through `docker-guard` on `poldrix_pipelines`, which holds only the HTTPS edge and the SQL
  databases' server. Each batch run gets at most 3.5 GB and no capabilities but the three `sudo` needs for the sandbox.
  The run posts its log lines in batches and then its end (`/api/v1/pipelines/runs/<id>/log` and `/end`, with the
  run's connection key); Studio keeps run logs 35 days. Every 15 seconds Studio looks at the containers: a run whose
  container is gone, stopped without saying how it ended, or didn't get going within 5 minutes ends as failed with the
  container's exit code and last lines; Studio removes a run's container once it has its end. Every end (canceled
  runs too) goes through the same hooks: approvals, the workspace's events, monitoring, the Observatory; triggers and
  the pipeline's notification go on success and failure only.
- **Run states:** QUEUED, STARTING, STARTED (the run has redeemed its code), SUCCESS, FAILURE, CANCELING, CANCELED. A
  run whose container exits before it redeemed its code is a failure. Cancel marks the run CANCELING and stops its
  container; it ends CANCELED once the container has stopped. If docker-guard doesn't answer or fails, the run goes
  back to the queue and starts are held for a few seconds, growing to a minute; only a refusal fails the run. Studio
  restarting loses no runs: their containers keep running and report to Studio when it's back.
- **Keeping runs:** run logs 35 days, ended runs 400 days. Run codes of runs still queued or running (a streaming job
  runs for months) are kept as long as the run.
- **Who sees which runs:** Monitor, its failure badge, the home page's recent runs and MCP `monitor_runs` show the runs
  of the workspaces a person belongs to (platform admins: all). Monitor's counts cover every run of the chosen period
  (counted in the database); the list shows them 100 at a time.
- **Admin view:** Status › Runs (`/admin/runs`) shows the running and queued runs of every workspace, how full each
  lane is, the schedules with their next run and the pipeline's latest run, however it started (or why a later due time
  started none), and cancels runs; Status › Status counts running, queued and failed runs.
- **The pipelines image** has no long-running service: a one-shot compose service (`pipelines-image`) pulls it at
  deploy, and Studio pulls it through docker-guard if it's missing.
- **Built on pipelines:** copy jobs (`studio/app/copyjobs.py`: chosen tables of a Postgres, MySQL/MariaDB or SQL
  Server database, copied whole, only new rows, or new and changed rows merged on a key; each new table checked after its
  copy, as warnings, when the job says so), Spark job definitions (a
  `.py` file run with Spark on a lakehouse), dataflows (`studio/app/dataflow.py`: steps without code compiled into one
  SQL query; files and connections are staged in `dataflow_staging` first) and mirrored databases.
- **Before a change:** a pipeline's page and editor say what starts it, which tables it writes and who reads those; saving
  asks first when a parameter, table or column that is used goes away (`studio/app/pipelineuses.py`). Variable libraries,
  functions, environments and semantic models say which pipelines, notebooks, agents and apps use them
  (`studio/app/usedby.py`). Things in workspaces the person isn't in are counted, not named.
- **Sources outside:** a Copy step reads a REST API (paged; at most 500,000 records a run) or an SFTP server
  (only new or changed files) (`images/pipelines/poldrix_pipelines/copysources.py`). An eventstream takes events from
  your own Kafka, MQTT, RabbitMQ, Amazon Kinesis or Google Pub/Sub through a pipeline that runs every minute and
  acknowledges at the source only after Studio wrote them, so a failed run loses nothing
  (`studio/app/streamsources.py`, `images/pipelines/poldrix_pipelines/sources.py`).
- **Connections from code:** `poldrix.connection("crm").query("SELECT … %s", [x])` in a notebook runs through Studio
  with the stored login, so the notebook never sees the password (`studio/app/connections.py`); every query is audited.
  A REST API or secret connection takes HTTP requests the same way: `poldrix.connection("erp-api").post("/orders", json=…)`
  (`.get`, `.request(method, path, params=, json=, data=, headers=)`) goes out from Studio with the stored credentials,
  only to the connection's own address and base path, no redirects followed, the credentials masked in the answer
  (up to 32 MB and 300 seconds; audited).
- **Shared connections:** one connection to a source system (say the ERP, kept by the platform team) can be made usable
  by other workspaces (Connections page, *Share*; MCP `share_connection`): they name it in Copy steps, copy jobs and
  mirrors like their own, each landing its own slice into its own lakehouse (a mirror's optional table list), while the
  secret stays with the owner. The owner sees who uses it and stops it.
- **Tables from outside:** a lakehouse's SQL endpoint doesn't reach outside the platform, so outside Delta and Iceberg
  tables come in as copies (a notebook's Snippets → *Copy in from outside*; [decision
  0004](decisions/0004-external-tables-and-catalogs.md)).

## Reports (Native — default)

Since `2027.01`, newly created reports use Studio's built-in **Native Reports** engine (`REPORTS_ENGINE=native`,
default in `compose.yaml` and `studio/app/config.py`). Report layouts, pages, slicers, and chart specs live in
Studio's PostgreSQL database (`studio/app/native_reports.py`) and render directly in the browser with Apache ECharts
(`studio/app/static/report-native.js`).

- **Permissions & data:** every chart executes directly against Trino (or a workspace semantic model) using the
  signed-in viewer's own Keycloak bearer token. Lakekeeper, OpenFGA, and OPA row/column rules apply automatically with
  no separate BI user sync or OAuth2 database authorization prompt.
- **Authoring & interactivity:** 14 native chart types (big number, bar, horizontal bar, line, area, scatter, bubble,
  pie, funnel, treemap, heatmap, pivot table, table, markdown/KPI text), a 0ms live Chart Inspector (number formatting
  and decimals, X-axis formatting, grouping order, dual Y-axis, conditional formatting, reference lines), drag-and-drop
  canvas with between-row drop zones, multi-page tabs (including dragging charts onto another page tab or `+`),
  slicers, cross-filtering, drill-down, auto-refresh, and automatic workspace/brand theme inheritance.
- **Subscriptions & lineage:** scheduled email reports render headless Chromium in the pipelines container against
  Studio's native report view with a short-lived one-time per-recipient ticket; `metadata-sync` pushes native reports
  and charts to OpenMetadata alongside any legacy Superset dashboards.
- **Migration & fallback:** Superset dashboards upgraded from earlier releases keep opening seamlessly inside Studio.
  Contributors can migrate any legacy report with **⋯ → Convert to Native** (or in batch with
  `scripts/migrate_reports_to_native.py`). Set `REPORTS_ENGINE=superset` in `.env` if you want newly created reports to
  use Superset instead.

## Reports (Superset — legacy & opt-in fallback)

- **Sign-in:** Keycloak. The Superset username is the Keycloak `sub`, so it matches the principal Trino takes from the
  token; people see their real names.
- **Roles:** everyone gets Gamma, `sql_lab` and `poldrix_builder` (create datasets); `poldrix-admins` also get Admin.
  Each workspace has a role `poldrix_ws_<id>` with catalog access to its lakehouses and, through dashboard RBAC, its
  dashboards (and its eventhouse in SQL Lab). A person gets it for each workspace they hold a role of viewer or higher in,
  or are the identity of (`reports.SUPERSET_ROLES`): not its readers, who'd get the eventhouse with it, and not a
  workspace Lakekeeper lists only because a table or product of it is shared with them; the 10-minute reconcile uses the
  same rule. Readers don't open the workspace's reports. Studio keeps these in step through Superset's `/poldrix/internal/sync` (shared secret
  `POLDRIX_SUPERSET_SYNC_SECRET`): at startup, on every lakehouse, report or membership change, and before it acts as
  someone.
- **Data:** one database, **Lakehouses**: Trino over HTTPS with every SQL endpoint, through Superset's per-person
  database OAuth2. Each viewer's own token is used for every chart and query, so a dashboard shows each viewer only
  what OPA allows them.
- **Studio → Superset:** Superset accepts a Studio-issued Keycloak token (`azp=studio`) as a bearer token, so Studio
  makes dashboards and datasets *as the person*. That request's queries run on Trino with that same token (it carries
  the `trino` audience, like the token Superset's own authorization gets), so an agent with someone's personal access
  token, the report page and a subscription's render need no authorization of the Lakehouses database in a browser
  first. Only for that request, only when the signed-in account is the token's `sub`, only to the platform's own Trino
  host; it's never stored. A browser without a bearer token uses Superset's stored per-person token as before (`/poldrix/go`
  gets it silently).
- **Embedding:** a report's ⋯ menu › *Embed in another site* gives an iframe for sites the platform admins allow (Configuration › Tenant
  settings, *Reports in other sites*). Viewers sign in with their own account; nothing is public.

## Real-time (Apache Kafka and RisingWave)

Each workspace gets these when it's made, or later with "Enable real-time"; its tag is the last 12 hex digits of the
project id.

- **Eventstreams:** Kafka topics prefixed `ws.<tag>.`. Clients connect to `kafka.<domain>:9093`, where Traefik
  terminates TLS, with SASL/SCRAM and a **Kafka key**: a named login per app, made by a contributor on an eventstream's
  page for that stream or all of the workspace's, its password shown once (`studio/app/kafkakeys.py`). Keys read and
  write; creating, deleting and configuring topics is Studio's. The workspace's own login `ws-<tag>` is Studio's and
  RisingWave's and never shown.
- **Broker:** Apache Kafka in KRaft mode, one node as broker and controller (`deploy/kafka.properties`).
  SASL/SCRAM-SHA-256 on both client listeners (`kafka:9092` inside, `kafka.<domain>:9093` through Traefik); ACLs with
  nothing allowed by default; the admin login is made when its data folder is first formatted
  (`KAFKA_ADMIN_PASSWORD`). Studio makes the workspaces' logins and ACLs, and at its start makes any missing ones
  again. Events are kept a week. 512 MB heap within 1 GB.
- **Eventhouse:** a RisingWave database `ws_<tag>` with two users: `ws_<tag>_rw` for contributors and admins,
  `ws_<tag>_ro` for viewers (`SELECT` only). Studio helps ingest a topic as a streaming table and stream into a
  lakehouse table: an Iceberg sink through Lakekeeper as the workspace identity, committing about once a minute.
  Studio compacts sink tables every 30 minutes (`realtime.maintain_sinks`).
- **Secrets:** the Kafka password and the workspace identity are RisingWave `SECRET`s owned by the rw user, so
  definitions never show the value. Kafka, RisingWave and the edge share an internal network (`poldrix_rt`) with no
  route to the internet, so a user-defined connector can't send a secret outside the platform.
- **Sizing:** RisingWave runs single-node with a 3 GiB budget and 64 MB SSTables (`deploy/risingwave.toml`), pinned to
  4 cores (see Limits).
- **Workspace events:** with Settings › Workspace events on, Studio sends what happens in the workspace (audit log
  changes and pipeline run ends) as JSON to the eventstream `workspace_events` (`studio/app/wsevents.py`). Events carry
  less than the audit log: no e-mail addresses, member ids, commit messages or error texts.

## Governance catalog (OpenMetadata, optional)

Studio keeps governance itself and doesn't need OpenMetadata ([governance.md](governance.md)); OpenMetadata receives
a copy (descriptions through the tables' comments, and lineage), and a table's Lineage tab adds its edges when it
answers.

- **Server:** OpenMetadata with OpenSearch as its search index (versions pinned in `compose.yaml`), storing its data in `poldrix-db`. It
  doesn't use Airflow; ingestion runs in `metadata-sync`. Its JWT keys (`openmetadata-keys`) and Fernet key
  (`OPENMETADATA_FERNET_KEY`) are generated for each installation.
- **Access:** platform admins only (the `sso` gate in Traefik); data access is governed by Lakekeeper and OPA anyway.
- **Sync:** `metadata-sync` runs every 15 minutes (`METADATA_SYNC_INTERVAL`, in seconds) as the Keycloak service account `openmetadata-sync`, which OpenMetadata
  accepts as an admin. Each round it reads the lakehouses through Trino (with `describe` only: metadata, no data),
  Studio's native reports, Superset's legacy dashboards and Kafka topics (pipelines appear through lineage).

## SQL databases

A workspace's SQL databases (`studio/app/sqldb.py`) are Postgres databases on one capped server (compose `sqldb`:
256 MB, `wal_level=logical`), on a network of its own with Studio. Contributors and up own a database, viewers read
it, readers don't connect; everyone gets a login of their own. Notebooks and pipeline runs reach it at `sqldb:5432`;
nothing outside the platform does. Over 2 GB a database turns read-only. "Mirror it" makes a mirror pipeline into a
lakehouse: everything first, then every 5 minutes the rows that changed. Studio keeps the replication slot and hands
each run the changed keys, because a replication login on this shared server could copy every database.

## Machine learning

- **MLflow** per workspace (see [Studio](#studio)).
- **Model endpoints** (`studio/app/endpoints.py`, `images/models/`): a contributor turns one on for a model version;
  predictions come from the `models` service, built on the notebook image so the libraries match. It has no network.
  Each loaded model is a process and user of its own with a memory limit; at most two are loaded, and one unused for
  30 minutes is unloaded.
- **AutoML** (`studio/app/automl.py`): writes a notebook that reads up to 500,000 rows, lets FLAML try models within a
  time limit, and registers the best one as a model of the workspace. The form ticks every column but ids, nested types and names
  the notebook can't use; a column that's left out can be ticked.

## MCP, REST API and the command line
- **MCP** (`studio/app/mcp_server.py`, streamable HTTP, stateless) at `https://<domain>/mcp` calls the same code as
  Studio's pages, as the person whose token it gets. Personal access tokens (`/tokens`) hold an offline refresh token,
  kept encrypted in Studio's database next to a hash of the `poldrix_pat_<id>_<secret>` shown once; each request
  turns it into a short-lived access token. Setup and the tool list: [mcp.md](mcp.md).
- **REST:** every MCP tool is also `POST /api/rest/<tool>` with the same token, checks and audit log
  (`studio/app/rest.py`); `/api/rest/openapi.json` describes them. Lakehouse Files stream up and down at
  `/api/rest/files/<lakehouse>/<path>` (up to 500 MB per upload).
- **Command line:** `poldrix`, one Python file (3.10+, standard library only) served at `/api/cli/poldrix.py`
  (`studio/app/clients/poldrix.py`): `login`, `workspaces`, `items`, `tables`, `sql`, `ls`, `cp`, `run`, `notebook`,
  `status`, `desktop`, `creds`, `call`, `endpoints`. `poldrix desktop <lakehouse>` sets up an rclone remote and an
  `aws` profile whose credentials (`poldrix creds`) reach only that lakehouse's `Files/`, for six hours.
- **An agent skill** that explains the tools is in `skills/poldrix/` (the Agent Skills format; it works with any MCP
  client that reads skills).

## Networks and the gateway

Services that nothing user-facing needs are on networks of their own (`compose.yaml`, `networks:`). The ones that
matter most:

| Network | On it | Why |
|---|---|---|
| `poldrix_nb` | notebook servers, JupyterHub, Traefik | user code reaches the platform only through its public names |
| `poldrix_pipelines` | pipeline runs, the SQL databases' server, Traefik | the same for pipeline runs |
| `poldrix_query` (internal) | Trino and the few services it calls | the engine holding every lakehouse's keys has no route out |
| `poldrix_rt` (internal) | Kafka, RisingWave, Studio, Traefik | connectors can't send data or secrets outside |
| `poldrix_storage` | SeaweedFS master, volume and filer; the S3 gateway, backup, Studio, Traefik | the filer has no authentication of its own |
| `poldrix_opa` (internal) | OPA, Trino, Lakekeeper, Studio, Traefik | only these ask OPA |
| `poldrix_search` (internal) | OpenSearch, OpenMetadata | OpenSearch has no authentication |

Two small services hold the Docker socket. `docker-guard` starts the notebook servers and pipeline runs for
JupyterHub and Studio, which reach it over an internal network of their own (`poldrix_docker`), and refuses anything
else; `sysmon` reads container and host numbers for Status › Status, on an internal network only Studio joins
(`poldrix_sysmon`). User code reaches neither ([security.md](security.md#the-network)).

**The host firewall** (`deploy/host/poldrix-egress.sh`, installed by `./poldrix harden`) keeps the notebook and
pipeline networks off your network and the host. User code can reach the internet. `scripts/check-egress.sh` checks
it, including the network aliases user code depends on.

**The gateway** (Configuration › Gateway, `studio/app/gateway.py`) plays the role of Microsoft Fabric's on-premises
data gateway. Studio
refuses private addresses for connections, webhooks, git servers and S3 shortcuts unless a platform admin allows a
host and TCP port there. Studio writes the allowed pairs, resolved to addresses, to `allow.txt` in the
`poldrix_gateway` volume; on the host `poldrix-egress.path` sees the change and re-applies the firewall in one atomic
`iptables-restore`, opening each pair for notebooks and pipeline runs, and writes back what it applied
(`applied.txt`). The host, its Docker networks, loopback, link-local and multicast never open. Names are resolved
again every hour.

## Configuration and startup

- **Config files:** everything a container reads at startup lives in `deploy/` (`init.sh`, the Keycloak realm, the
  Traefik, Trino, SeaweedFS, Kafka and RisingWave configs). `scripts/render_compose.py` inlines them into the stack
  file that is deployed: `*.sh` stay plain shell, other files are templates with `${VAR}`.
- **Startup order:** Traefik gets the certificate and Keycloak imports the realm. `tls-gate` waits until
  `https://auth.<domain>` answers with a valid certificate. Then Lakekeeper migrates and starts, and `poldrix-init`
  creates the bucket, bootstraps Lakekeeper, creates the warehouse and grants permissions. `poldrix-init` is
  idempotent and safe to rerun.
- **Images:** Poldrix's own images are `ghcr.io/poldrix-org/poldrix-<name>`, built from `studio/` and `images/`. The
  `notebook-image` service exists only so the notebook image is pulled, letting DockerSpawner find it locally.
- **Database migrations** of the stack's own parts run at each start; one-time upgrade steps are in
  [upgrades/](../upgrades/README.md).
- **Backups:** [backup.md](backup.md).

## Limits

- Lakehouses made outside Studio get no SQL endpoint.
- Lakehouse names are global and can't be renamed ([decision 0001](decisions/0001-tenancy-and-lakehouse-names.md)).
- Shared notebook folders have no sub-folders or checkpoints.
- Spark runs in local mode inside a notebook server or pipeline run; there is no Spark cluster.
- RisingWave's secret management is a paid feature that its built-in license enables for free on up to 4 cores, so
  RisingWave is pinned to 4 cores. A bigger RisingWave needs RisingWave's own license.
- A gateway entry opens that host and port to the user code of every workspace, not just one.
- OpenMetadata's Superset connector in database mode doesn't link charts to dashboards; dashboards arrive without them.

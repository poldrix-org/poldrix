# Security

How Poldrix keeps people, workspaces and the server apart: the model, the network, the risks that remain by design,
and how each part enforces it.

## The security model

Studio and the MCP server act **as the signed-in person**. Their Keycloak token goes to Lakekeeper (with OpenFGA),
Trino (with OPA) and Superset, and those decide. Where Studio must use its own credentials (RisingWave, Kafka's admin,
its Keycloak client, the file store, MLflow), it first checks the person's rights in Lakekeeper.

- **People** sign in through Keycloak: invite-only, a password policy, lockout after failed attempts, and a second
  factor for everyone ([onboarding.md](onboarding.md)).
- **Workspaces** are the boundary. A person reaches a workspace's data only through a role in it (admin, member,
  contributor, viewer, reader), a share, or a data product subscription.
- **Pipelines** run as a per-workspace service identity, which a run obtains with a one-time code.
- **People's code** (notebooks, pipeline runs, user data functions, apps) runs in containers kept off the internal
  services and off your network.
- **Secrets** in Studio's database are encrypted with `STUDIO_ENCRYPTION_KEY`. Notebooks and user code never get a
  connection's password.
- **Studio, MCP and the REST API** go through the same checks and write to the same audit log.

## The network

Traefik is the only way in from outside: ports 80 and 443, and 9093 for Kafka clients (TLS ends at Traefik). Every
service is a name under `<domain>`. Inside, the services sit on separate Docker networks, most without a route to the
internet:

| Network | Who is on it | Notes |
|---|---|---|
| `poldrix` | the core services | Keycloak's admin side is unreachable from every Docker network |
| `poldrix_query` | Trino and what it calls | no route out: the engine that holds every lakehouse's keys can't send them anywhere |
| `poldrix_rt` | Kafka, RisingWave, Studio | no route out: user-defined connectors can't send data outside |
| `poldrix_storage` | SeaweedFS's servers, the S3 gateway, Studio, the backup | the file servers have no sign-in of their own, so nothing user-facing is on it |
| `poldrix_sql` | the SQL databases' server and Studio | no port published; its superuser is accepted from this network only |
| `poldrix_opa`, `poldrix_search`, `poldrix_docker`, `poldrix_sysmon` | one or two services each | internal, no route out |
| `poldrix_nb`, `poldrix_pipelines` | notebook servers, pipeline runs | see below |

**People's code** runs on the two user-code networks. They reach the internet and the platform's public names, never
the internal services directly. The host firewall (installed by `./poldrix setup`, `scripts/restore.sh` and
`./poldrix harden`; setup and restore start nothing without it) keeps them off your network and off the server
itself, except for the servers a platform admin allows under Configuration › Gateway. How it works and what an entry
opens: [operate.md](operate.md#the-firewall-for-peoples-code).

**Outbound connections from Studio** (connections, webhooks, Git servers, S3 shortcuts, downloads from a URL) follow
the same gateway list:

- Private addresses are refused unless a platform admin allowed that host and port. Loopback, link-local, Studio's own
  Docker networks and the server's own addresses (its public one too, when it has one on an interface: the host
  firewall writes them to the gateway volume's `host.txt`) are always refused. The SQL databases' server is never a
  person's connection.
- They connect to the address they checked, never through a proxy from the environment; a plain-http bucket is mounted
  at that address too.
- Downloads from a URL refuse a compressed answer and end after 3 hours. A webhook's answer is read only for its
  status, within 30 seconds; logs name a webhook's host, never its path or query.
- Postgres and MySQL connections use TLS and check the server's certificate against the saved host name (in Studio and
  in pipeline runs). A connection can be saved with the check off, for a test server: the connections page, the form
  and the MCP tools say so, and the audit log records who saved it that way. Connections that existed before the
  upgrade that turned the check on were marked "certificate not checked" once, so they keep working; "Check the
  certificate" on the connections page turns the check on for one, after trying it. New connections are checked.

**The Docker socket** is held by two small services only, and user code can reach neither. `docker-guard` serves JupyterHub and Studio (pipeline runs): it allows
containers from `ghcr.io/poldrix-org/poldrix-*` images on the user-code networks with `poldrix-nb-*` volumes, and
refuses exec, privileged mode, host mounts, volume drivers, host networking and other images or networks. `sysmon`
reads container and host numbers for Status (and, from four small files next to the backups, when the last one was
stored, where, its size and the last restore test's result): a fixed list of GET requests, stripped of environments,
commands and mounts. It mounts the socket read-only, which doesn't make Docker's API read-only: its own code is what keeps it
to those requests, and it sits on an internal network (`poldrix_sysmon`) that only Studio joins, behind a shared
secret.

**Studio's internal endpoints** (for the pipelines, Superset and Trino) answer only on the Docker networks, not
through Traefik, and need a shared secret.

**Keycloak's administration** (`/admin` and the master realm; also Trino's node status) answers through Traefik only to
the addresses in `ADMIN_SOURCES`: by default `none`, so only from the server itself (an SSH tunnel). `./poldrix setup`
asks for your administrators' addresses or networks on a first install (`--admin-sources 10.8.0.0/24`, comma-separated);
`private` admits every private range. An installation from before this setting had it empty, which meant every private
range: an upgrade keeps that as `ADMIN_SOURCES=private` and warns. Behind a proxy that doesn't send the PROXY protocol,
every visitor has the proxy's private address, so keep `none` or name the addresses as the edge sees them
([install-your-way.md](install-your-way.md)).

## Accepted risks

These remain by design. Each is a trade-off a platform admin or workspace admin should know about.

- **Platform admins** can get a workspace's own access token through the notebook hub. They are trusted with it.
- **Running a colleague's notebook** means trusting them: a notebook server's token is in its kernels' environment.
- **A sign-in** ends after 7 days without use (`POLDRIX_SESSION_IDLE_DAYS`, 1-30) and after 30 days in any case ([onboarding.md](onboarding.md)).
- **A gateway entry** opens that host and port to the code of every workspace, not one. Add only servers that check
  who connects.
- **A `SECURITY DEFINER` view** runs as its maker, so its readers see what the maker sees. Views made in Studio, MCP
  and Git updates are `SECURITY INVOKER` unless they say otherwise; a view made from a notebook or a pipeline's SQL
  step takes Trino's default, `DEFINER`. The one kind Studio makes `DEFINER` itself: a data product's version views
  (below).
- **Lake views, copies, scorecards and data quality counts** are made with all rows: their makers decide who reads
  them.
- **A user data function** can do to its workspace's tables what its caller may. An approved package for functions is
  third-party code that runs with the same rights: approve only what you'd let authors write themselves.
- **Files credentials** given out stay valid until they expire (at most six hours); revoking a token stops new ones.
- **A workspace's history** keeps what was removed since; whoever can read the workspace can read it. Deleting an item
  for good takes it out of the history, not out of an external Git repository.
- **Backups** hold `.env` with every secret of the platform, protected by restic's encryption: whoever has the backup
  password and access to the target can read it ([backup.md](backup.md)).

## Reference: how each part enforces it

### Pipeline runs and notebooks

- User code in a run (notebooks, scripts) runs as a separate Linux user, with the run's environment minus database
  credentials and secrets. It can't read the run process's environment or memory, has no database login and no
  `sudo`, and can't write to the Python install.
- A run code is redeemable only by the run Studio started with it (a running run tagged for that pipeline), and only
  for its own steps. A run's container holds no database password and no Studio secret: its domain, its run id and
  the code, which the run takes out of its environment before any user code starts.
- A connection's password needs the run's **connection key** as well as its identity token. The key lives only in the
  run process's memory, so user code that finds the token still can't read a password.
- **Shared connections:** a workspace admin can let other workspaces use a database, REST, SFTP or S3 connection
  (`connection_shares`). Their pipeline runs get its password exactly as for their own (identity token, connection key,
  a step that names it), and only for Copy and Mirror steps; nothing else of theirs (notebooks, functions, SQL steps,
  `query_connection`, shortcuts) can use it, and they can't see, change or share it further. Stopping it refuses the next
  request for it; sharing and stopping are audited. A workspace deleted for good loses its grants both ways.
- **Secrets in Web steps** (`secret('<connection>')`) go only to the address stored with the secret connection:
  HTTPS, its host, its port (443 unless it was saved with another). The URL is checked as the HTTP library will send
  it (one that parsers could read two ways, with a backslash, space or control character, is refused), and the request
  follows no redirect. Plain HTTP only for a connection saved with **Plain HTTP** (an API on your own network without
  TLS: the secret then crosses that network readable), on its port (80 unless another).
- **A Web step's log** with a secret along shows only where the request went (scheme, host, port: no path or query),
  the answer's status with its standard name (not the server's own reason text), for a request that fails only what
  kind of failure (ConnectionError, Timeout: the library's message names the URL) and, for a body that isn't JSON, the
  parser's message and the character position: never the request's or the answer's text, where a secret could sit in
  a form masking doesn't recognise. Its output (status, body, parsed JSON) reaches the steps after it, but isn't
  logged and isn't stored with the run for a rerun from a failed step: the answer may hold a secret of its own (a token
  the API hands out); such a rerun sends the request again. Without a secret, the start of the answer is logged.
  Everywhere a run logs, the secrets it was given are masked, also percent-encoded or escaped in JSON, before a text
  is cut short.
- **API connections from code** (`poldrix.connection("<rest or secret connection>").request(...)`, MCP
  `call_connection_api`): the request goes out from Studio, which adds the credentials; the notebook never gets them.
  It goes only to the connection's own scheme, host and port (under a REST connection's base path: no `..`, no other
  host in the path), at the address the gateway checked, and follows no redirect. The credentials (as themselves,
  percent-encoded, escaped in JSON, and a basic login's base64) are masked in the answer's body, headers and reason, and
  errors are Studio's own words (never the library's, which quote the URL and a query's key). The workspace's own
  connections only, contributors and up (as `.query()`); each request is audited (method, path without its query, a
  JSON-RPC call's method, the status).
- Every run access (status, log, cancel) checks the run's workspace and pipeline tags; unknown runs are refused.
- **What a run produced** (its log, executed notebooks with what they printed, step outputs, the values of failed For
  each items, the Spark advisor's lines, the AI's explanation of a failure) is for the workspace's contributors,
  members and admins: a run reads as the workspace identity, which row and column rules don't limit, so its output may
  hold rows a viewer's rules hide, or any rows at all for a reader. Viewers and readers see a run's status, its times,
  its steps' states and a one-line error summary: on the run page, in Monitor, over MCP and REST (`get_run`;
  `get_run_notebook` is refused) and in the Livy API (a batch's log).
- Notebook and run containers are hardened; the Python install is read-only. JupyterHub hands out per-call,
  per-server tokens.
- **Connections from code** never give a notebook the password: Studio runs each statement with the stored login, at
  the address the gateway checked, for contributors and up, with a 60-second limit, at most 100,000 rows, and an audit
  entry with the start of the SQL.
- **REST and SFTP copies** send a connection's credentials only to its own scheme, host and port; redirects aren't
  followed. SFTP checks a pinned host key fingerprint when the connection has one.
- **Outside stream sources** are pulled by a run through the egress firewall; the run never holds the platform's Kafka
  credentials.

### Isolated runners

- **User data functions** run in the `functions` container: no network, read-only, no credentials, one process and one
  user per call, limits on memory, processor and processes. The code never gets the caller's token: Studio runs its
  queries as the caller after checking they touch only the function's own workspace. A database connection of the
  workspace reaches functions only once a workspace admin allowed it; Studio then runs their statements with the
  connection's login (values as parameters), for whoever calls, and audits each. Approved packages are installed
  as wheels only, read-only for the calls, after the image's own packages ([functions.md](functions.md#packages)).
- **SQL over Files** runs in the `filesql` container: no network, read-only, one process and one user per query, with
  15-minute credentials limited to that lakehouse's Files and the shortcuts the person may read.
- **Model endpoints**: loading a model runs its code, so the `models` service has no network and no credentials; each
  loaded model is a process under its own user in a folder only it can read.
- **Shared Spark sessions** listen on 127.0.0.1 inside the person's own notebook server only, so only their own kernels
  reach them.

### Web

- Error HTML is escaped; no template text in inline scripts; htmx is loaded with subresource integrity.
- Non-GET requests with a cookie must come from Studio's own origin. Every response sets `frame-ancestors 'self'`,
  `nosniff` and a referrer policy. Cookies are `__Host-` cookies.
- No open redirect after sign-in. Keycloak's sign-in callbacks are exact paths, never a wildcard.
- Studio signs in with PKCE (S256), and Keycloak refuses a sign-in to Studio without it: a sign-in code that leaks (a
  proxy log, a browser extension) can't be redeemed on its own.
- Everybody has a second factor (on a test site the automated test accounts are
  exempt, see below). Until
  someone has one, only Studio lets them in, to choose one; the other apps (flow `browser-apps`) refuse them on the
  sign-in form, after a directory's sign-in, and also when the browser is signed in already (Keycloak's cookie, from
  Studio): that path admits only who has a second factor (asked for at that sign-in, or set up since in that session).
- Superset runs with a strict Content-Security-Policy: scripts only from itself with a nonce, no outside image hosts,
  framing only by Studio.

### The directory and the accounts

Where people come from is one setting, `DIRECTORY_SOURCE`: Poldrix's own accounts (`builtin`), a
directory that pushes by SCIM (`scim`), or the test directory (`sim`, test sites only). How each works:
[directory.md](directory.md).

**Signing in.**

- Keycloak brokers the sign-in at the directory: the organization's OpenID Connect provider, checked by signature and
  issuer.
- Studio judges a sign-in by how it happened (Keycloak's `identity_provider` note in the token), never by the account's
  attributes.
- **Second factor**: Poldrix's own second factor is asked after the provider's sign-in (Keycloak's post-broker flow), and
  someone without one yet gets into Studio only, to choose one.
- A password sign-in while a directory is connected (the local emergency admins, `/login?local=1`) is audited and
  mailed to the platform admins, more urgently when the account is a directory account, which has no password of its
  own.
- While a directory is connected there is no *Forgot password?*, and an address the directory sends is never marked
  verified, so nobody gets a password for a directory account by mail.

**How accounts are matched.**

- Only by the directory's immutable id (`dir_id`, from the SCIM `externalId`, which is the provider's
  subject). Never joined to an existing account by e-mail or username: a clash is refused and listed for the platform
  admins.
- A sign-in never makes an account: the provider's first-sign-in flow refuses anyone the push didn't bring. Each pushed
  account is linked to its subject when it's made, and every round checks the link.
- An id found on two accounts freezes both until an admin fixes it. Linking existing accounts to a directory never
  gives an id to a second account, and never links by address or by a username that only looks the same (Unicode
  lookalikes).

**What Studio's Keycloak accounts may do.**

- Studio applies the directory's changes through a Keycloak account of its own, `studio-directory`. It has the same
  rights as Studio's everyday account (`studio-kc`) over guests, creators and the rules' groups, and it alone may
  disable, enable and sign out the accounts that came from the directory (group `poldrix-directory`), platform admins
  among them. With a directory that pushes, it also makes their accounts.
- Neither account may change who is in `poldrix-admins`: Keycloak's mappers do that at sign-in, from the role
  `Poldrix.Admin`.
- Neither may touch the local emergency admins: each deploy puts them in `poldrix-local`, which is closed to both.

**Disabling and deleting.**

- Nothing is ever deleted because the directory says so. A person deleted or disabled there is disabled here: signed
  out, tokens revoked, their schedules paused. What they own stays, with a hand-over to-do for the platform admins.
- Taking someone's platform admin role away in the directory ends their sessions, personal access tokens and offline
  tokens, as disabling does. The admin pages' proxy (oauth2-proxy) checks the session with Keycloak every minute; its
  cookie is `SameSite=Lax`.
- A directory round that fails changes nothing (a platform alert after ten minutes).

**The SCIM endpoint** (`https://<domain>/scim/v2`):

- Answers only when the directory pushes (`scim`, `sim`).
- Takes a bearer token a platform admin makes in Configuration › People › Directory: shown once, kept as a SHA-256
  hash; the previous token stays valid while the directory switches over, older ones are retired.
- Requests are capped (1 MB, 1,200 a minute) and audited.
- A person's `externalId` can't change once set (400, `mutability`): a new id would leave the old account, its sign-in
  link and its access in place. The directory deletes the person and creates them anew instead.

### Test-only parts (off in a normal installation)

Poldrix's own automated tests need a few things a real installation must not have. Each exists only on an
installation marked a test site (`POLDRIX_TEST_SITE=1`, set by `./poldrix setup --test-site`); a normal install
leaves it empty, and `grep POLDRIX_TEST_SITE .env` on the server shows which yours is.

| Part | What it weakens on a test site |
|---|---|
| The test directory (`sim`, service `directory-sim`, compose profile `test-directory`) | whoever holds its admin token decides who signs in. Both the service and Studio's `sim` setting refuse to start without the test-site mark. Its admin page is behind the platform admins' sign-in and takes changes only from itself (same origin, a form token). |
| The automated test accounts (group `poldrix-test`) | they sign in without a second factor |
| The `smoke` service account | it may create and write tables in the warehouse |
| Test helper host names (`poldrix-test-*`) | connections to them skip the private-address checks, while they resolve to Studio's own test network (`poldrix_testsrc`) |
| `POLDRIX_TEST_HUB_TOKEN` | lets the tests remove their own test users from the notebook hub |

### Tokens and secrets

- Bearer tokens are accepted only from Studio's and JupyterHub's clients and from workspace identities, and not when
  issued before their person was disabled (by an admin or the directory) or had a role taken away in the directory:
  Keycloak's sign-out can't call back an access token already out (a notebook's lives up to two hours), so Studio keeps
  the time and refuses older ones. Lakekeeper and Trino check a token's signature themselves: there, a token someone
  already holds still works until it expires (Keycloak renews nothing for a disabled account).
- Every secret in Studio's database (session tokens, workspace identity secrets, RisingWave and Kafka passwords,
  connection secrets) is encrypted with `STUDIO_ENCRYPTION_KEY`.
- RisingWave keeps the Kafka password and the workspace identity's credential as its own secrets (`CREATE SECRET`), so
  definitions only show `secret <name>`. That feature isn't under RisingWave's Apache-2.0 licence: its built-in free
  licence covers it on a cluster of at most 4 CPU cores and 20 GiB, so Poldrix pins RisingWave to four cores and
  3.5 GB (`RISINGWAVE_CPUSET`; [THIRD-PARTY.md](../THIRD-PARTY.md), "The exception").
  When a sink fails to start, RisingWave (the version pinned here) writes its settings to its log with those secrets
  filled in, and has no setting against it: so its output goes through `deploy/risingwave-run.sh`, which
  blanks the value of any setting whose name says it's a secret (credential, password, secret, token, private, API key)
  and what follows `Bearer `. (Only the host's administrators can read container logs, and they hold the keys anyway;
  the filter keeps the values out of logs that get copied or sent on.)
- Studio's Keycloak client can only register clients (plus user management for invitations). Each workspace identity
  is managed with its own registration token, which can't touch any other client.
- Trino's catalogs take S3 keys and client secrets from Trino's own environment; nothing secret is in a
  `CREATE CATALOG`. Only Studio creates or drops a catalog, with fixed properties.
- Trino's catalogs get their Lakekeeper token from Studio (`/api/v1/internal/oauth2/trino-token`), not straight from
  Keycloak. Trino's Iceberg client would otherwise ask Keycloak for a new token on every table access. Studio checks
  Trino's own client id and secret, asks Keycloak once, and hands out that token until a minute before it expires.
  The address is reachable only inside the stack: Traefik doesn't route `/api/v1/internal/`, and app addresses never
  reach Studio's routes. It isn't audited.
- The stack's containers get only the variables `compose.yaml` references, not all of `.env`.
- **Personal access tokens**: Studio keeps only a hash, and the offline refresh token encrypted ([mcp.md](mcp.md)). The
  `poldrix` command line keeps its token and Files credentials in files of mode 0600.
- **Event keys** (sending events over HTTP) are kept as a hash, can only send to their one eventstream, and go in a
  header: `Authorization: Bearer`, `X-Api-Key`, or Basic (`https://key:<key>@<domain>/api/v1/events` for a webhook
  that can't set headers). The key at the end of the address (`/api/v1/events/<key>`) still works for senders set up
  that way, but is deprecated: its answers carry `Deprecation` and `Warning` headers, and Studio's log names the key
  (by its id) once. Studio's access log masks it and Traefik's access log skips that path.
- **Kafka** (`deploy/kafka.properties`): workspace logins use SCRAM-SHA-256 on both client listeners, one user per
  workspace with ACLs on its topic prefix and nothing allowed by default. Kafka's own admin signs in with PLAIN, on the
  internal listener only; the external listener (`kafka.<domain>:9093`) offers SCRAM only. The controller listens on
  127.0.0.1 only. There is no anonymous superuser.
- **Backups**: `.env` is in the restic repository, encrypted by restic with the backup password. If another machine
  pulls the backups (an option in [backup.md](backup.md)), `.env` is encrypted with age to a key you hold instead
  (`BACKUP_AGE_PUB`).

### Workspace boundaries

- Lakehouse routes are bound to their workspace; unknown names are refused, never turned into paths.
- Studio checks Lakekeeper's `delete` before it deletes anything.
- **Superset**: one role per workspace, synced by Studio. An outsider sees no dashboard and no dataset, and can't
  query. A request Studio makes as someone runs its queries on Trino with that request's own token (Studio's, verified,
  for the signed-in account only, to the platform's Trino host only, never stored or logged), so Trino and OPA still
  see that person.
- **MLflow** has one workspace per Studio workspace. Studio's proxy sets the MLflow workspace only for workspaces the
  caller belongs to (viewers: reads only) and refuses workspace management.
- **OpenMetadata** is behind single sign-on for platform admins only.
- **Files credentials** (S3 keys, six hours) are limited to one lakehouse's `Files/` and the shortcuts the person may
  read, and are audited.
- **Sharing** a semantic model or report is read-only. Its tables are read as the person who looks, so a share reveals
  nothing they couldn't read otherwise.
- **Cross-workspace triggers** start a run in the pipeline's own workspace, as its identity. The starting workspace
  gets only the run's id and status back, and gains no read access.
- **Domain owners and stewards** edit their domain's governance metadata without being members; they never get the
  data that way.
- **Data access roles**: a reader can see table names, not their data, except what a role grants.
- **Apps** are read-only for data. An app's button can start a pipeline only when a workspace admin allowed that app
  and that pipeline, with rate limits; the run is audited with the app and the viewer.
- **Search and favorites** are built and filtered per person, at every search.
- **Workspace events** carry who did what to which item, never e-mail addresses, commit messages or error texts.
- **Admin APIs** (MCP and REST) are for platform admins only, read as the platform, show no rows of data, and are
  audited.
- **The Livy API** checks the caller's role on every route; a batch is a run of a Spark job definition, a session a
  kernel in the caller's own notebook server.

### Row and column security

Workspace admins limit which rows a workspace's viewers see of a table and mask columns. Trino asks OPA on every
query, so the rules hold in SQL, Superset, semantic models, data agents, downloads and table shortcuts. Contributors,
admins and the workspace identity are exempt; whoever isn't listed sees no rows. Spark and PyIceberg read whole
files, so the catalog refuses such a table to the people it limits.

A masked column keeps its type and shows, to those it holds for: nothing (empty), `***`, the last four characters
(phones, card numbers), the first letter and the domain of an e-mail address (`k***@example.com`), the network of
an IP address (`10.1.2.x`; IPv6: its first three groups), or the year of a date. For a column found to hold private
data, the Security tab suggests the mask that fits what was found, and offers only masks the column's type takes. The tab says when
the table was last looked at, and which data products other workspaces read it through.

A rule is for every viewer, for chosen people, or for **groups** ("Sales managers", "Finance"), and a mask can leave
out people or groups ("not for Finance"). Name groups rather than people one by one: when somebody changes job, the
group changes once and every table's rules follow.

**How groups count in rules.** Studio turns a group into its members when it works out who sees what for OPA (the
decision data names people, never groups), so the rules hold the same way everywhere: SQL, reports, models, data
agents, downloads, and Spark's all-or-nothing.

- A group gives nobody access: it only picks which of a workspace's viewers a rule is for. Nobody in it who isn't a
  viewer of the workspace gets anything.
- A change of members made in Studio holds from the next query; one made in Keycloak directly, within a minute (Studio
  reads the groups every minute).
- A group that no longer exists, or that Keycloak couldn't be read for, covers nobody: its rows stay hidden and its
  columns masked. A group a rule names can't be deleted (Configuration › Groups shows where each group is used).
- A workspace admin writing a rule sees who is in each group and which of them view the workspace. Poldrix serves one
  organization, whose people may see each other's names.

**Who changes a group.**

- A group belongs to a domain, or to none (platform-wide, changed by platform admins at Configuration › Groups, which
  also gives a group to a domain; MCP `set_group_domain`). A domain's owners make, rename and delete its groups (the
  domain's page, **Groups**; MCP `create_group` with `domain`).
- Members change by proposal: anyone in one of the domain's workspaces, or its owners and stewards, proposes adding or
  taking out a person (`add_group_member` / `remove_group_member` then answer "proposed"); the domain's owners and
  stewards get a mail, and one of them, or a platform admin, approves (the change is made at once) or declines with a
  reason (`answer_group_request`). Nobody answers their own proposal. Every step is in the audit log.
- When the groups come from the company's directory (tenant setting **Groups kept in Studio** off), Studio changes no
  members. A group brought in from a directory ([directory.md](directory.md)) follows the directory's members.
- A group made in Studio can be switched to follow a directory group, keeping its id (`adopt_directory_group`). That
  decides who gets what the group gives, so it goes as a member change does: first the plan (who would join and leave,
  and the group's workspace roles, domain roles and the row rules and masks that name it); a group that gives anything
  is switched only once someone else approves exactly that plan (`answer_adoption`: another of the domain's owners or
  stewards, or a platform admin). If the grants, the group's members or the directory group's people changed since,
  the approval is refused and the switch is proposed again.
- A group is a Keycloak group under `/poldrix-groups`. Studio's Keycloak account may manage only the groups under it
  (`deploy/init.sh` closes every other group, and every group beneath them, to it at each deploy) and put only guests
  and creators in them. Names starting with `poldrix` are refused, since a group's name is in its people's sign-in
  token.

Views made with `CREATE VIEW` in Studio run as their reader (`SECURITY INVOKER`), so the rules hold for every reader.

**A data product's views run as its workspace** (`productdefiner.py`):

- A version's views (`<lakehouse>.product_<slug>.<table>__v<M>_<m>`) are `SECURITY DEFINER`, made and owned by the
  producing workspace's identity. A subscribing workspace is granted those views only (Lakekeeper view assignments,
  given by the platform's ops identity), never the tables underneath, so left-out columns and rows can't be read.
- Inside such a view the engine applies the tables' rules for the view's owner, not the reader, so Studio restates them
  on the view by column lineage (a mask on a column the view shows unchanged, renamed or not; a row filter rewritten
  to the view's names), and OPA applies those to each reader. The product's own rules are added: both hold, and a mask
  of either applies.
- A view whose rules can't be restated isn't published: a masked column used in a calculation, or a row rule on a
  column the view doesn't show unchanged, or on rows that are aggregated, windowed, limited, unioned or read in a
  sub-query. Rules added later that can't be restated close the view (no rows for anyone the rules limit), and its
  owner is told.
- The producer's own views that a product holds are put into its view's SQL (a definer view can't read an invoker
  one) and stay invoker themselves; every other view runs as its reader.
- The private data policy judges a subscription by what the view shows (private columns reaching its columns without a
  mask on them), not by the tables underneath.
- A view is made again when the catalog says it runs as anyone but the workspace's identity as it is now, and a share
  marked as made for a subscription that no subscription needs any more is taken back.

Rules belong to a table's name: renaming a table leaves its rules behind. Credentials for a table's files that were
given out before its rules last until they expire.

### Git, history and deployments

- A workspace's history is a Git repository on Studio's volume. Git runs without the machine's configuration, hooks
  or redirects, over HTTPS only, at the address that was checked (a public one, or a private one on the gateway).
- Texts that look like a secret aren't committed until somebody says so, and aren't pushed.
- A lakehouse's definition is in the history, not its data and not its row and column security rules. Views applied
  from files are made `SECURITY INVOKER`. Applying never drops or changes a table, and runs as the person.
- Cloning a history (`/git/<workspace>.git`) needs a personal access token and read access at that moment.

### SQL databases

Each workspace database is owned by a role that can't sign in, with `CONNECT` revoked from everyone else. Each person
gets a login of their own, granted the owner or read-only role by their workspace role and dropped when they leave.
Studio holds the superuser and uses it only for administration, in sessions whose search path can't be changed by a
workspace. Mirrors use a read-only login without replication rights; Studio keeps the replication slots itself.

### The eventhouse

RisingWave's system views span the whole cluster and can't be revoked, so Studio and Superset refuse people's
eventhouse SQL that names a system view outside an allow-list.

### Downloads and the private data policy

One downloads switch and one private data policy cover every way rows leave the platform: Studio's downloads,
Superset's exports, `export_query_result`, query results to AI agents over MCP, and the OData feed Excel and Power BI
Desktop read ([excel.md](excel.md): as the token's person, every read audited).

- **Judged per person**: by the masks that hold for the person taking the rows, as the query engine applies them. A
  workspace's writers and a mask's exceptions see the raw values, so a blocking policy refuses their download of those
  columns.
- **Other tools that hand rows to an agent** count too: `describe_table`'s first rows and `quality_failing_rows` are
  left out (the rest of the answer stays) and `query_semantic_model` is refused, like their REST twins.
- **Data agents**: their queries are checked the same way, because their rows go to the AI model and, over
  `ask_data_agent`, to the client: refused under block, audited under warn. The app builder's sample rows sent to the
  model never carry a private column.
- **Views, table shortcuts and data products' views** are judged by what they read underneath: the tables' private
  columns, masks and policy (the stricter of the table's and the view's), with views looked up in the catalog at the
  moment of the download. A view whose reading can't be told counts as reading all of its workspace's private columns.
- Code inside the platform isn't covered: its results stay inside ([governance.md](governance.md)).

### Limits and supply chain

- Upload and request sizes are capped (32 MB by default, up to 520 MB on upload routes); uploads stream to the file
  store. A workspace import is at most 100 MB, 2,000 files and 500 MB unpacked.
- **Images**: Poldrix's own images are built by CI and pulled from `ghcr.io/poldrix-org/poldrix-*`: a checkout of a
  release runs that release's tag, any other checkout `:latest`; `STUDIO_TAG` in `.env` overrides it
  ([operate.md](operate.md#upgrades)). Install from a release for a reproducible install. Every third-party image is pinned to a digest
  (`scripts/pin-images.py`); `scripts/check.sh` refuses an unpinned one.
- **Every Python package is pinned**, dependencies too: each image installs with its `constraints.txt`. The notebook
  image's Maven jars are pinned by SHA-256.
- **Known vulnerabilities**: every week `scripts/check-vulnerabilities.py` compares those packages with the OSV
  database (`.github/workflows/vulnerabilities.yml`) and fails on an advisory that isn't in
  `scripts/vulnerabilities-accepted.txt`, which says for each why it stays. Every remaining High/Critical advisory has
  no upstream fix released yet (`orjson`, `lightgbm`), alongside Pillow `ImageMath` (moderate, unfixed) and one low
  advisory in Superset 6.1's `flask 2.3`.
- **OPA's policies**: Lakekeeper's are vendored in `deploy/opa-policies-lakekeeper.sh` from one Lakekeeper commit
  (`LAKEKEEPER_POLICY_COMMIT`) and checked against `LAKEKEEPER_POLICY_SHA256` before OPA starts; on a mismatch OPA
  doesn't start. `scripts/pin-opa-policies.sh <tag>` takes them from another release.
- The stack's start downloads nothing; `scripts/check.sh` fails on any `apk add`, `pip install`, `git clone` or GitHub
  download in the stack.

## Verify your installation

- `./poldrix harden` installs and checks the firewall for people's code; `scripts/check-egress.sh` checks it again.
- Sign in as a second person with no workspaces: they see none of the first person's workspaces, tables or reports.
- In a pipeline script step, print `os.getuid()` and `"POLDRIX_RUN_NONCE" in os.environ`, and try to read
  `/proc/1/environ`: the uid isn't the run's, the variable is absent and the read is refused.
- Status › Status lists every service, the backups' age and mail; it should show no problems.
- `POLDRIX_TEST_SITE` in `.env` is empty: none of the [test-only parts](#test-only-parts-off-in-a-normal-installation)
  exist.

# Development

How to change Poldrix and check the change. How the parts fit together: [architecture.md](architecture.md).
Contributing (the Contributor License Agreement, pull requests): [CONTRIBUTING.md](../CONTRIBUTING.md).

## Where things are

| Path | What |
|---|---|
| `studio/` | Studio: the portal, the API, MCP and REST (`studio/app/`), its image |
| `studio/app/web/` | Studio's pages, one router per area (`workspaces.py`, `pipelines.py`, `governance.py`…); `web/common.py` what they share (`tpl`, `page()`, the workspace checks); `main.py` only puts them together, in order |
| `studio/app/mcp_server.py` | the MCP tools (also REST, `rest.py`) |
| `images/<name>/` | Poldrix's other images: notebook, notebook-collab, jupyterhub, pipelines, superset, mlflow, models, apps, functions, filesql, metadata, sysmon, docker-guard, tools, and directory-sim (the test directory, for test sites only) |
| `compose.yaml` | the stack |
| `deploy/` | every config file a container reads at startup; `deploy/host/` the host's firewall and backup units |
| `scripts/` | operator and development scripts |
| `upgrades/` | one-time upgrade steps ([upgrades/README.md](../upgrades/README.md)) |
| `tests/` | end-to-end tests and tutorial replays; `tests/unit/` the unit tests |
| `skills/poldrix/` | the agent skill for the MCP server (works with any MCP client that reads skills) |
| `poldrix` | the installer and operator command |

## Sites

The operator scripts work on one **site**: `POLDRIX_SITE=<name>` in `.env` picks `deploy/sites/<name>/site.env`,
which says where the stack runs (this machine, or another over SSH) and how it's deployed (`scripts/lib/site.sh`
lists the settings). Without a site they work on this machine with plain `docker compose`. An installation's own names
(domains, hosts, addresses) belong in its site folder, never in the product: `scripts/check.sh` refuses them
elsewhere.

```bash
scripts/gen-env.sh                # create .env, or add missing keys with random secrets
scripts/deploy.py                 # create or update the stack; only changed services are recreated
                                  # PULL=1 re-pulls every image first (recreates the whole stack)
scripts/wait-ready.sh <epoch>     # wait until the stack was recreated after <epoch> and is healthy
scripts/install-host-firewall.sh  # the user-code firewall on the host (./poldrix harden does the same)
scripts/check-egress.sh           # check it, and the network aliases user code depends on
```

If the notebook or pipeline network is ever recreated under a running stack, compose can reattach containers without
their aliases (Traefik's public names, `jupyterhub`, `sqldb`), and notebooks then resolve the platform to an
address the firewall blocks. `scripts/check-egress.sh` reports it; recreating the affected containers fixes it.

## The loop

Pick the fastest step that covers the change:

| Change | Command | Time |
|---|---|---|
| Python in Studio, the hub's config, pipeline code, Superset's config, the metadata sync | `scripts/hotpatch.sh <studio\|jupyterhub\|pipelines\|superset\|metadata\|notebooks>`: copies the source into the running container and restarts it; gone on the next recreate | ~15 s |
| A Dockerfile or dependencies | `scripts/build-on-host.sh <image...>`: builds on the stack's host under the stack's tags, then recreates only the services whose image changed | ~25 s and up |
| `compose.yaml` or `deploy/*` | `scripts/check.sh`, then `scripts/deploy.py`: only changed services are recreated | ~1 min |
| Before deploying or a pull request | `scripts/check.sh` (below) | ~5 min |
| One area, end to end | `uv run tests/studio_e2e.py --dev --only realtime` (or `notebooks`, `reports`, `pipelines`, …) on the persistent fixture (users `poldrix-dev` and `poldrix-dev2`, workspace "E2E dev") | 15–60 s |
| Several areas side by side | `scripts/e2e-parallel.py copy_job governance rest_cli automl` (`-j` 1–4, default 3) | the slowest section |
| Before committing | `uv run tests/studio_e2e.py` (fresh users and workspace, every section, torn down) and `uv run tests/smoke.py` | minutes |
| Images from CI | `scripts/pull-on-host.sh <image...>` (or `all`): pulls the CI-built images and recreates only the services whose image changed | ~1–3 min |

Housekeeping: `scripts/logs.sh <service> [--since 10m] [--errors]`, and `scripts/reset_test_residue.py [--yes]` to find
or remove what failed test runs left behind in every subsystem (it keeps the dev fixture unless `--include-dev`).

## Tests

**`scripts/check.sh`** takes about 5 minutes and sends nothing off the machine. It renders and validates the stack
(in every certificate mode), runs shellcheck, parses the JSON and YAML configs, compiles the Python, checks that
third-party images are pinned to digests, that CI builds every image of ours the stack runs, that starting the stack
downloads nothing and that no installation's own names are in the product. Then it builds the Studio test image and
runs the unit tests (`tests/unit/`) in it with pytest. `test_routes_snapshot` keeps Studio's routes in the order FastAPI tries them
(`tests/unit/fixtures/routes.json`): a route added, renamed or moved on purpose means deleting that file and running
the test once to write it again; `test_route_order` checks that no fixed path is caught by an earlier route with a
parameter in its place.

End to end, against a running stack:

```bash
uv run tests/smoke.py              # as service account 'smoke' (test sites only): anonymous refused, PyIceberg write and read,
                                   # Trino through OPA, vended credentials scoped per table, admin action refused
uv run tests/studio_e2e.py         # two temporary users through the real Keycloak sign-in, every section:
                                   # workspace, lakehouse, SQL, notebooks, pipelines, reports, real-time,
                                   # network isolation, sharing, ...; removes everything afterwards
                                   # --dev [--only a,b]: the persistent fixture; E2E_KEEP=1 leaves it all in place
scripts/e2e-parallel.py <section>  # sections side by side (at most 4, each with its own pair of test users);
                                   # sections that change the platform for everyone run alone afterwards;
                                   # a time limit per section (--timeout, default 25 min)
                                   # --all --retry --json <file>: every section, what failed once more, the results in a file
uv run tests/schedule_check.py     # a "* * * * *" pipeline runs on its own as the workspace identity
uv run tests/governance_check.py   # a sync round, then tables, reports, topics and pipelines in OpenMetadata
uv run tests/ui_screens.py <outdir> [path ...]   # Studio pages in headless Chromium (Playwright) as poldrix-dev
uv run tests/mcp_client.py tools|catalog|call <tool> '<json>'   # a small MCP client (a token for the dev user)
```

A section ends as **passed**, **failed**, **untested** (this server lacks what it needs, such as a sample database: exit
77, with the reason after `∅`) or, with `--retry`, **flaky** (it passed the second time). A section never returns quietly when
something is missing: it raises `CantTest("what's missing")`. The sample databases are `scripts/test-fixtures.sh` and
`scripts/test-cdc.sh start`; SQL Server (`scripts/test-mssql.sh start`) asks you to accept Microsoft's licence:
once you have, `touch ~/.poldrix-mssql-licence-accepted` on the test site's server lets the nightly run start it for its sections and stop it
afterwards.

The section **`pages`** opens every kind of page a platform admin, a workspace admin and a viewer reach by its links, presses
the buttons that only a page's script answers, and times the main pages. It fails on a server or script error, a broken
link, a page wider than its window, a button that does nothing, and a page that takes longer than `E2E_SLOW_MS` (2500).

### Every night, and before a release

On a test site (`./poldrix setup --test-site`), on the server itself:

```bash
scripts/install-nightly-e2e.sh "03:00:00 Europe/Amsterdam"   # every section, every night; --remove takes it away
scripts/nightly-e2e.py                                       # the same now; --only pages,excel_odata for a few
```

It mails a report to `BACKUP_ALERT_EMAIL` when something changed since the last run: a new failure, a page that got much
slower, something that works again, or a run that didn't finish. The last report and the logs of two weeks are in
`~/.local/state/poldrix-e2e/`. The suite restarts Studio and switches features off and on: an empty file
`~/.no-nightly-e2e` skips it while somebody needs the server.

Before a release tag, deploy that very commit to the test site and run the gate there (about an hour):

```bash
scripts/pre-release-e2e.sh --accept admin_signin,coedit     # --accept: what can't be tested there, looked at and accepted
```

It ends with `scripts/release-check.py`, which also reads the results of a night's run: `latest.json` in the folder above.

And try a new installation of that commit on an empty rented server (about 30 minutes; throw the server away afterwards):

```bash
scripts/fresh-install-check.sh root@203.0.113.7
```

`release-check.py` refuses a run of another commit, of another Studio than the commit's, with sections left out, or with a failure.

### Checks that survive a redesign

The suite reads pages as people see them, so a redesign breaks checks that look for its markup. Give what a check reads a
`data-test="<what it is>"` attribute and look for that; keep the attribute when the page changes. Change a page and its checks
in the same commit: run its section before you commit (`grep -n "<words on the page>" tests/studio_e2e.py` finds it).

## Tutorial replays

Guides for each tutorial (Fabric step → Studio → MCP, checks, differences): [tutorials/](tutorials/README.md).

Microsoft's own Fabric tutorials, run end to end as the dev user (each makes or reuses its own workspace):

```bash
uv run tests/tutorial_wwi.py   # Lakehouse end-to-end (Wide World Importers): Files, Copy, Spark notebooks, SQL, report
uv run tests/tutorial_rti.py   # Real-Time Intelligence: eventstream, eventhouse, materialized view, sink, dashboard, alert
uv run tests/tutorial_ds.py    # Data Science (bank churn): environment, MLflow, registered model, batch scoring, report
uv run tests/tutorial_dw.py    # Data Warehouse: Copy steps, CTAS, time travel, clone, cross-database query, report
```

The guided tours, end to end through Studio's tour endpoints (each in a fresh workspace, deleted afterwards unless
`--keep`):

```bash
uv run tests/tours_e2e.py                  # all of them
uv run tests/tours_e2e.py medallion fraud  # some
```

The four core tutorials through the MCP server only:

```bash
uv run tests/mcp_tutorials.py                  # wwi rti ds dw; or name some
uv run tests/mcp_tutorials.py --skip-pipeline  # reuse loaded data
uv run tests/build_tutorials.py                # all four as demo workspaces, through MCP
```

## CI

`.github/workflows/images.yml` builds Poldrix's images (`studio/` and every folder under `images/`) on every push
to `main` that touches `studio/`, `images/` or the workflow, and pushes them to `ghcr.io/poldrix-org/poldrix-<name>`. Only the
images whose folder changed are rebuilt; pipelines, models and notebook-collab are built on the notebook image and
follow it. `.github/workflows/cla.yml` verifies every pull request author has signed `CLA.md`.

## Pinned versions

- Third-party images carry digests: `scripts/pin-images.py --refresh` re-resolves them for a deliberate update.
- The OPA policies are pinned to a Lakekeeper commit and sha256: `scripts/pin-opa-policies.sh <tag>`.
- Python dependencies of the images are frozen: `scripts/freeze-constraints.sh`. A direct one is pinned in its
  `Dockerfile` too: change both.
- Dependabot proposes updates of the actions, the Python packages and the base images every week.
- `scripts/check-vulnerabilities.py` lists the pinned packages with known vulnerabilities (weekly in CI). One that can't
  be fixed yet goes in `scripts/vulnerabilities-accepted.txt`, with the reason; the script says when it can go again.

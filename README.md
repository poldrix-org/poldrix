# Poldrix

**Your data platform, on your own server.** Poldrix does what teams use Microsoft Fabric for (a lakehouse, notebooks,
pipelines, SQL, reports, real-time streams, governance and AI help) as one open-source stack you run yourself: on a
server in your office, a VM in your cloud account, anywhere with Docker. Your data stays where you put it, in open
formats (Apache Iceberg, Parquet) that any other tool can read.

- **Lakehouse**: tables and files in object storage, one catalog, permissions per workspace, row and column security.
- **Notebooks** (Spark, Python, SQL) and **pipelines** (schedules, triggers, copy jobs, dataflows without code).
- **SQL endpoint** and **reports**: Trino for SQL from anything, native reports directly on Trino, semantic models.
- **Real-time**: Kafka eventstreams and a streaming-SQL eventhouse, streaming into the lakehouse.
- **Governance**: descriptions, glossary, certification, domains, lineage, data products, audit.
- **Apps and agents**: Streamlit data apps, data agents, an MCP server for AI assistants, a REST API and command line.

It runs as one Docker Compose stack that takes about 5.6 GB of memory when idle, signs people in through its own Keycloak (two-factor,
passkeys, your company's identity provider), and backs itself up, encrypted, to a folder, S3, SFTP or a restic server.

## Install

[Ask a question](https://github.com/poldrix-org/poldrix/discussions/new?category=q-a) · [Request a feature](https://github.com/poldrix-org/poldrix/issues/new?template=feature_request.yml) · [Report a bug](https://github.com/poldrix-org/poldrix/issues/new?template=bug_report.yml)

You need a Linux server with 4 CPU cores and 16 GB of memory or more (32 GB for real use by a team) and 60 GB of free disk (100 GB recommended). On Ubuntu, `scripts/setup-host.sh` installs Docker (`--auto-updates` also sets up nightly security updates); elsewhere, install Docker Engine with Compose 2.23.1 or newer yourself.

```bash
git clone https://github.com/poldrix-org/poldrix.git poldrix && cd poldrix
scripts/setup-host.sh   # Ubuntu: Docker from Docker's repository and the few tools the scripts use
./poldrix setup --try   # try it in ~10 minutes: no domain, no DNS API, no Ollama required
```

Ready for a permanent platform with your own domain, Let's Encrypt SSL, mail, AI, and backups? Run `./poldrix setup` directly (or follow [docs/going-to-production.md](docs/going-to-production.md) to move from `--try` to production).

- [docs/install.md](docs/install.md) — quick evaluation (`--try`), full production setup, certificates, mail, and troubleshooting.
- [docs/going-to-production.md](docs/going-to-production.md) — step-by-step path from `--try` to a permanent platform (domain, SSL, mail, Claude/OpenAI/MCP/Ollama, backups, directory).
- [docs/install-your-way.md](docs/install-your-way.md) — custom DNS, SMTP relays, reverse proxies, corporate directories (SCIM 2.0), and AI endpoints.
- [docs/operate.md](docs/operate.md) — health, upgrades with rollback, backups/restores, egress firewall, and admins.

Studio is then at `https://<domain>`; every other service is at `https://<service>.<domain>`.

## What's in it

- **Studio**, the portal: workspaces with members and roles, and items in them: lakehouses, shortcuts, connections,
  mirrored databases, copy jobs, notebooks, pipelines, Spark job definitions, dataflows, SQL queries, SQL databases,
  user data functions, variable libraries, environments, eventstreams, the eventhouse, alerts, reports, semantic
  models, scorecards, data agents, apps, ML experiments and models.
- **Best practices**: how to lay out workspaces and lakehouses, share as products, keep rules once, and what AI
  agents follow: [docs/best-practices.md](docs/best-practices.md).
- **Governance**: domains, owners and stewards, descriptions, glossary, certification, data access roles, row and
  column rules, health and to-dos: [docs/governance.md](docs/governance.md).
- **Data products**: what a domain publishes for other teams, with a warranty, terms, versions and subscriptions:
  [docs/data-products.md](docs/data-products.md).
- **Shortcuts**: tables and files that live elsewhere, shown in a lakehouse without copying:
  [docs/shortcuts.md](docs/shortcuts.md).
- **Semantic models**: tables, relationships and measures defined once:
  [docs/semantic-models.md](docs/semantic-models.md).
- **User data functions**: Python functions for pipelines, notebooks and the API: [docs/functions.md](docs/functions.md).
- **Apps**: Streamlit apps on a workspace's data, built with AI help, showing each viewer what they may see:
  [docs/apps.md](docs/apps.md).
- **MCP server, REST API and command line**: every Studio action for AI assistants and scripts, as the person whose
  token it gets: [docs/mcp.md](docs/mcp.md).
- **Observatory**: the whole platform live in 3D, the way its agents see it, with an AI to ask:
  [docs/observatory.md](docs/observatory.md).
- **Guided tours**: Microsoft's own Fabric tutorials, step by step on the real pages:
  [docs/tours.md](docs/tours.md) and [docs/tutorials/](docs/tutorials/README.md).
- **Security**: the model and the measures in place: [docs/security.md](docs/security.md).

## Architecture

| Fabric | Poldrix |
|---|---|
| OneLake | **SeaweedFS** (S3 API) |
| Delta tables and the OneLake catalog | **Apache Iceberg** tables in **Lakekeeper** (Iceberg REST catalog) |
| Entra ID | **Keycloak**: one sign-in for people and service accounts |
| Workspace roles, OneLake security | **OpenFGA** (Lakekeeper's permissions), enforced in Trino through **OPA** |
| Warehouse, SQL endpoint | **Trino**, one catalog per lakehouse |
| Notebooks, Spark | **JupyterHub**: a container per person with Spark, PyIceberg, DuckDB |
| Data Factory | Pipelines queued, scheduled and started by **Studio**, each run in its own container as the workspace identity |
| Power BI | **Native Reports** in Studio (Apache ECharts on Trino), every query as the viewer; Superset kept for legacy reports |
| Real-Time Intelligence | **Apache Kafka** eventstreams and a **RisingWave** eventhouse |
| Purview | Governance in **Studio**; **OpenMetadata** as an optional copy |
| Fabric portal | **Studio** (FastAPI), behind one **Traefik** TLS edge |

Every engine acts as the signed-in person, and the same permissions decide everywhere: Studio, SQL, notebooks,
reports, pipelines and MCP grant nothing of their own. User code (notebooks, pipeline runs) runs on networks of its
own and can't reach the platform's internals or your network. How each part works: [docs/architecture.md](docs/architecture.md).
Working on Poldrix itself: [docs/development.md](docs/development.md).

## Project

- **One host, Docker Compose.** Poldrix runs as one Compose stack on one Linux server.
- **Releases**: planned monthly, upgraded one release at a time, with a backup first
  (`./poldrix upgrade`, [docs/operate.md](docs/operate.md)); one-time steps live in [upgrades/](upgrades/README.md).
- **Licence**: Poldrix's own code is under the GNU AGPL-3.0-only. Every component it runs or bundles is open source, except
  one RisingWave feature that runs under RisingWave's free licence terms; they are listed with their licences in
  [THIRD-PARTY.md](THIRD-PARTY.md).
- **Contributions** are welcome under the [Contributor License Agreement](CLA.md) ([CONTRIBUTING.md](CONTRIBUTING.md)).
- **Decisions** behind the design: [docs/decisions/](docs/decisions/README.md).

## Trademarks

Microsoft, Microsoft Fabric, Power BI, OneLake, Microsoft Purview, Microsoft Entra ID, Excel, Azure and other Microsoft product names are trademarks of the Microsoft group of companies. Poldrix uses them only to say which Microsoft feature a Poldrix feature corresponds to. Poldrix is an independent project: it is not affiliated with, sponsored or endorsed by Microsoft.

## License

Copyright (C) 2026 James B. Prins and contributors.

Poldrix is free software under the GNU Affero General Public License, version 3 only (AGPL-3.0-only, [LICENSE](LICENSE)):
use it, change it, run it for others; if you offer a changed Poldrix to people over a network, offer them its source
too. Commercial licensing is available on request: ask through GitHub Discussions. The software it runs and builds
on is listed with its licenses in [THIRD-PARTY.md](THIRD-PARTY.md): all open source, except RisingWave's secret
management, which runs under RisingWave's free licence terms.

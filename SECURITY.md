# Security Policy

## Supported versions

Security fixes go into the newest monthly release (`YYYY.MM.N`, [CHANGELOG.md](CHANGELOG.md)) and `main`. Upgrade to
the newest release to get them (`./poldrix upgrade`, [docs/operate.md](docs/operate.md)).

## Reporting a vulnerability

Please **do not** open a public issue, discussion or pull request for a security problem.

Report it privately through GitHub: on the repository's **Security** tab, choose **Report a vulnerability** (GitHub's
private vulnerability reporting). Only the maintainers see it, and we can work on the fix with you there. Please
include:

- what the problem is and which part it affects (Studio, MCP, Trino/OPA, Keycloak, JupyterHub, pipelines, ...);
- the steps to reproduce it, or a minimal proof of concept;
- the Poldrix version or commit.

We aim to acknowledge a report within 3 working days, and agree with you on a fix and a disclosure date before
anything is published. We credit reporters in the advisory unless they'd rather not be named.

How Poldrix is secured (its architecture, isolation boundaries and threat model): [docs/security.md](docs/security.md).

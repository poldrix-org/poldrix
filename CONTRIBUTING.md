# Contributing to Poldrix

Thank you for helping. Poldrix is free software under the [GNU AGPL-3.0-only](LICENSE).

## Contributor License Agreement (CLA)

Before a pull request can be merged, everyone whose work is in it signs the
[Poldrix Contributor License Agreement](CLA.md): the author of each commit and each `Co-authored-by`. You keep the
copyright in your contributions and give Poldrix's maintainer permission to distribute them under the AGPL-3.0 as well
as under commercial licences.

Signing takes one comment on the pull request. The CLA check (`.github/workflows/cla.yml`) asks for it, and records
your signature once you reply with exactly:

```
I have read the CLA Document and I hereby sign the CLA
```

You sign once, for all your pull requests. Commits must carry an email address that belongs to your GitHub account
(its noreply address works), so the check can tell who wrote them.

## AI-assisted contributions

You may use AI tools. You are responsible for everything you submit, as for any contribution: you have read and
understood it, it works, and you have the right to submit it under the CLA, which covers it like any other.

## Before a pull request

- `scripts/check.sh`: the stack renders, shellcheck, configs parse, the unit tests (about 5 minutes, all local, needs
  Docker). On a fresh clone without a `.env` it checks with a throwaway one made from `.env.example`. The same check
  runs on every pull request (`.github/workflows/check.yml`). The development loop and the end-to-end tests:
  [docs/development.md](docs/development.md).
- Keep a change about one thing; say in the description what it changes for the people using Poldrix.
- Docs that describe what you changed (README, `docs/`) change in the same pull request.
- Nothing of your own installation in the product: domains, hosts, addresses belong in `deploy/sites/<yours>/`
  (`scripts/check.sh` refuses an installation's own names outside a site folder).

## Licence headers

New source files start with an SPDX licence line, as a comment after any `#!` line:

```
# SPDX-License-Identifier: AGPL-3.0-only
```

(`//` or `<!-- -->` where `#` isn't a comment.) Files from other projects keep their own licence and are listed in
[THIRD-PARTY.md](THIRD-PARTY.md). Older files get the line when they're next changed; the [LICENSE](LICENSE) covers
every file of Poldrix's own either way.

## Questions and contact

Everything goes through GitHub: [Discussions](https://github.com/poldrix-org/poldrix/discussions) for questions and
ideas, an issue for a bug (what you did, what happened, what you expected, and what `./poldrix doctor` prints: it holds no
names, addresses, settings or log lines). Looking for something to start with? Issues labelled
[good first issue](https://github.com/poldrix-org/poldrix/labels/good%20first%20issue) are small and say where to look. Security
problems: privately, as [SECURITY.md](SECURITY.md) says, never in a public issue.

## For maintainers: the CLA check

- The required status check on `main` is the commit status named **`CLA`** (the `cla / cla-check` job fails with it, and
  is run again once the last signature is in).
- Signatures are kept in `.github/cla-signatures.json` on the branch **`cla-signatures`**, which the check makes the
  first time someone signs. Keep that branch unprotected: the check writes to it with the workflow's own token.
- Exemptions (the maintainer, tool co-author addresses such as AI assistants') are in `main`'s copy of that file; bots
  are exempt by their account type.

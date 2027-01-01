#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Local checks before deploying, and on every pull request (.github/workflows/check.yml):
# stack renders + validates, shell scripts pass shellcheck, JSON/YAML configs parse,
# Python compiles and has nothing unused (ruff), Studio unit tests pass. Needs Docker; nothing of yours leaves this machine.
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
ok() { printf '✓ %s\n' "$*"; }
SHELLCHECK=koalaman/shellcheck:stable@sha256:bb596a0d169b85ddd81d8b6d3a2ff6d5baf5fca10b97f575ebc647c3dff62b3d   # ShellCheck 0.11.0
RUFF=ghcr.io/astral-sh/ruff:0.17.8@sha256:49a800f3cfca89f992186078528dc5b8d331c25256b215b598dabcaa982f98fb

# A clone without .env (CI, a first run before ./poldrix setup): the checks render with a throwaway one, made from
# .env.example like setup makes .env, with certificates over HTTP (the example's DNS provider has no credentials).
envf=.env
if [ ! -f .env ]; then
  envf=$tmp/check.env
  POLDRIX_ENV_FILE=$envf scripts/gen-env.sh >/dev/null
  sed -i 's/^TLS_MODE=.*/TLS_MODE=http/; s/^NOTEBOOKS_USER_SUBDOMAINS=.*/NOTEBOOKS_USER_SUBDOMAINS=false/' "$envf"
  ok "no .env: checking with a throwaway one from .env.example"
fi

scripts/render_compose.py --env-file "$envf" -o "$tmp/stack.yaml"
docker compose --env-file "$envf" -f "$tmp/stack.yaml" --project-directory . config -q
ok "stack renders and validates"
# every certificate mode (TLS_MODE, scripts/render_compose.py), not only ours: each must render and validate
python3 - "$tmp" "$envf" <<'PY'
import subprocess, sys
from pathlib import Path
sys.path.insert(0, "scripts")
from render_compose import dotenv, render
tmp, env = sys.argv[1], dotenv(path=Path(sys.argv[2]))
for name, extra in {"dns": {"TLS_MODE": "dns:cloudflare", "CF_DNS_API_TOKEN": "x"},
                    "http": {"TLS_MODE": "http", "NOTEBOOKS_USER_SUBDOMAINS": "false"},
                    "manual": {"TLS_MODE": "manual"},
                    "local": {"TLS_MODE": "local", "TLS_CERT_DIR": "/tmp/poldrix-eval-ca"}}.items():
    e = {**env, **extra}
    open(f"{tmp}/{name}.yaml", "w").write(render(open("compose.yaml").read(), env=e))
    open(f"{tmp}/{name}.env", "w").write("".join(f"{k}={v}\n" for k, v in e.items()))
    r = subprocess.run(["docker", "compose", "--env-file", f"{tmp}/{name}.env", "-f", f"{tmp}/{name}.yaml", "--project-directory", ".",
                        "config", "-q"], capture_output=True, text=True)
    if r.returncode:
        sys.exit(f"✗ TLS_MODE {name}: {r.stderr.strip()[:500]}")
PY
ok "every certificate mode renders and validates"

docker run --rm -v "$PWD:/src:ro" -w /src "$SHELLCHECK" -S warning -s sh deploy/db-init.sh deploy/init.sh deploy/opa-policies*.sh deploy/host/poldrix-egress.sh deploy/host/poldrix-zram.sh
docker run --rm -v "$PWD:/src:ro" -w /src "$SHELLCHECK" -S warning -s bash deploy/risingwave-run.sh
shopt -s nullglob     # (upgrades/ may have no steps)
docker run --rm -v "$PWD:/src:ro" -w /src "$SHELLCHECK" -S warning poldrix scripts/*.sh scripts/lib/*.sh upgrades/*.sh
shopt -u nullglob
ok "shellcheck"

python3 - <<'PY'
import json, pathlib, yaml
for p in pathlib.Path("deploy").iterdir():
    if p.suffix == ".json": json.loads(p.read_text())
    if p.suffix in (".yml", ".yaml"): yaml.safe_load(p.read_text())
for p in pathlib.Path(".github").rglob("*.yml"): yaml.safe_load(p.read_text())
json.loads(pathlib.Path(".github/cla-signatures.json").read_text())
PY
ok "JSON/YAML configs parse"

python3 -m compileall -q studio/app images tests scripts >/dev/null
ok "Python compiles"

# unused imports and variables, names that don't exist (ruff; the ./poldrix script is bash, tests keep imports for their effects)
docker run --rm -v "$PWD:/src:ro" -w /src "$RUFF" check --no-cache --quiet --select F401,F811,F821,F841 studio/app images scripts deploy/host
ok "ruff: nothing unused, no unknown names"

scripts/pin-images.py --check
ok "third-party images pinned to digests"
# A restore must work from the repo, the registries and a backup alone: every image of ours that the stack runs is built
# by CI and fetched by the DR scripts, and starting the stack downloads nothing.
ours=$(grep -o 'ghcr.io/poldrix-org/poldrix-[a-z-]*' compose.yaml | sed 's#.*poldrix-##' | sort -u)
ci=$(sed -n 's/^ *based="\(.*\)".*/\1/p; s/^ *all="\(.*\)"/\1/p' .github/workflows/images.yml | tr ' ' '\n' | grep -v '^\$based$' | sort -u)
for i in $ours; do
  echo "$ci" | grep -qx "$i" || { echo "✗ poldrix-$i: the stack runs it, CI doesn't build it (.github/workflows/images.yml)"; exit 1; }
  for f in scripts/pull-on-host.sh deploy/sites/*/dr-rebuild.sh; do   # (a site's own rebuild script, where there is one)
    [ -f "$f" ] || continue
    grep -E '^(IMAGES|imgs|.*imgs)=' "$f" | grep -qw "$i" || { echo "✗ poldrix-$i: not in $f's list"; exit 1; }
  done
done
# (the pipelines image takes Studio's template module from the studio-app build context: images/pipelines/Dockerfile)
grep -q 'build-contexts: studio-app=studio/app' .github/workflows/images.yml ||
  { echo "✗ images.yml doesn't give the pipelines image its studio-app build context"; exit 1; }
if grep -n -E 'apk add|apt-get install|pip install|codeload\.github|git clone' compose.yaml deploy/*.sh deploy/*.yml 2>/dev/null | grep -v -E ':\s*#'; then
  echo "✗ the stack downloads something when it starts (above): put it in an image or the repo"; exit 1
fi
ok "every image of ours is built by CI and fetched by the DR scripts; starting downloads nothing"

# Product and installation stay apart: an installation's own names (its hosts, LAN, NAS, accounts) live in its site
# folder (deploy/sites/<site>/, not in this repository), never in the product, its docs or the skill.
# Your own names (hosts, accounts, LAN range) go in a file outside the repository, one extended regex per line:
# $POLDRIX_PRIVATE_NAMES, by default ~/.config/poldrix/private-names.txt. Without that file there's nothing to look for.
ours=""
names=${POLDRIX_PRIVATE_NAMES:-$HOME/.config/poldrix/private-names.txt}
[ -f "$names" ] && while IFS= read -r p; do [ -n "$p" ] && [ "${p#\#}" = "$p" ] && ours="${ours:+$ours|}$p"; done < "$names"
if [ -n "$ours" ]; then
  leaks=$(git grep -nE "$ours" -- . ':!scripts/check.sh' ':!CLA.md' ':!.github/cla-signatures.json' || true)
  [ -z "$leaks" ] || { echo "$leaks"; echo "✗ an installation's own names in the product (above): use the site settings (scripts/lib/site.sh) or <domain>"; exit 1; }
  ok "no installation-specific names in the product"
else
  echo "· no private names file ($names): the check for an installation's own names had nothing to look for"
fi

docker build -q -t poldrix-studio-test studio >/dev/null
if [ "${COVERAGE:-0}" = "1" ] || [ -n "${DIFF_COVER_BASE:-}" ]; then
  docker run --rm -v "$PWD/tests/unit:/srv/studio/tests:ro" -v "$PWD/tests/fixtures:/srv/test-fixtures:ro" -v "$PWD/scripts:/srv/scripts:ro" -v "$PWD/upgrades:/srv/upgrades:ro" -v "$PWD/images:/srv/images:ro" -v "$PWD/docs:/srv/docs:ro" -v "$PWD/skills:/srv/skills:ro" -v "$PWD/deploy:/srv/deploy:ro" -v "$PWD/compose.yaml:/srv/compose.yaml:ro" -v "$PWD/studio/Dockerfile:/srv/studio/Dockerfile:ro" -v "$PWD/studio/constraints.txt:/srv/studio/constraints.txt:ro" -v "$PWD/THIRD-PARTY.md:/srv/THIRD-PARTY.md:ro" -v "$PWD/poldrix:/srv/poldrix:ro" -v "$PWD/.env.example:/srv/.env.example:ro" -v "$PWD/.github:/srv/.github:ro" -v "$tmp:/srv/out" -e PYTHONDONTWRITEBYTECODE=1 \
    poldrix-studio-test sh -c "apt-get update -qq >/dev/null && apt-get install -y -qq jq nodejs >/dev/null 2>&1 && pip install -q pytest==9.2.0 pytest-cov==6.1.1 aiohttp==3.14.5 pandas==2.3.3 SQLAlchemy==2.0.58 duckdb==2.0.1 >/dev/null 2>&1 && python -m pytest -q -p no:cacheprovider -rs --cov=/srv/studio/app --cov=/srv/scripts --cov=/srv/images --cov=/srv/deploy/host --cov-report=json:/srv/out/coverage.json --cov-report=term:skip-covered tests"
  if [ -n "${DIFF_COVER_BASE:-}" ]; then
    scripts/diff_cover.py --coverage-json "$tmp/coverage.json" --base "$DIFF_COVER_BASE" --min-pct "${DIFF_COVER_MIN:-80}"
  fi
else
  docker run --rm -v "$PWD/tests/unit:/srv/studio/tests:ro" -v "$PWD/tests/fixtures:/srv/test-fixtures:ro" -v "$PWD/scripts:/srv/scripts:ro" -v "$PWD/upgrades:/srv/upgrades:ro" -v "$PWD/images:/srv/images:ro" -v "$PWD/docs:/srv/docs:ro" -v "$PWD/skills:/srv/skills:ro" -v "$PWD/deploy:/srv/deploy:ro" -v "$PWD/compose.yaml:/srv/compose.yaml:ro" -v "$PWD/studio/Dockerfile:/srv/studio/Dockerfile:ro" -v "$PWD/studio/constraints.txt:/srv/studio/constraints.txt:ro" -v "$PWD/THIRD-PARTY.md:/srv/THIRD-PARTY.md:ro" -v "$PWD/poldrix:/srv/poldrix:ro" -v "$PWD/.env.example:/srv/.env.example:ro" -v "$PWD/.github:/srv/.github:ro" -e PYTHONDONTWRITEBYTECODE=1 \
    poldrix-studio-test sh -c "apt-get update -qq >/dev/null && apt-get install -y -qq jq nodejs >/dev/null 2>&1 && pip install -q pytest==9.2.0 aiohttp==3.14.5 pandas==2.3.3 SQLAlchemy==2.0.58 duckdb==2.0.1 >/dev/null 2>&1 && python -m pytest -q -p no:cacheprovider -rs tests"
fi
# (jq for init.sh's parts, Node.js for the Observatory's and the Excel add-in's scripts, pandas and SQLAlchemy for the
# notebook and Query Studio tests, DuckDB for the file-SQL ones, compose.yaml for the services' settings: without them
# those tests skip, and a skip here is a test that never ran)
ok "Studio unit tests"

scripts/test-restore-drill.sh

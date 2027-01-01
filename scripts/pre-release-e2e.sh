#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# The gate before a release tag, on the test site's own server with this very commit deployed there: the smoke test, every
# end-to-end section, every page, and then scripts/release-check.py, which refuses anything but a full pass of this commit.
#   scripts/pre-release-e2e.sh [--accept admin_signin,coedit]     # what can't be tested there, looked at and accepted
# A new installation is a check of its own: scripts/fresh-install-check.sh.
set -euo pipefail
cd "$(dirname "$0")/.."
accept=""
while [ $# -gt 0 ]; do
  case "$1" in
    --accept) accept=${2:?sections}; shift ;;
    -h|--help) sed -n '3,7p' "$0"; exit 0 ;;
    *) echo "Unknown option: $1 (every section runs now: docs/development.md)" >&2; exit 2 ;;
  esac
  shift
done
export PATH="$HOME/.local/bin:$PATH" POLDRIX_SITE=""
echo "── 1/3 smoke.py"
uv run --quiet tests/smoke.py
echo "── 2/3 every end-to-end section (about an hour)"
python3 -u scripts/nightly-e2e.py --no-mail || true      # (the check below says what failed)
echo "── 3/3 may this commit be released?"
python3 scripts/release-check.py "${E2E_STATE:-$HOME/.local/state/poldrix-e2e}/latest.json" --accept "$accept" --max-days 0.2

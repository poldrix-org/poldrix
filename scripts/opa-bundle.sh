#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Write a folder of policy files as one shell script that recreates them byte for byte (quoted here-documents), for
# deploy/opa-policies-lakekeeper.sh. Every file must be text ending in a newline, and not contain the delimiter.
#   scripts/opa-bundle.sh <policies folder> <commit>
set -euo pipefail
dir=${1:?folder}; commit=${2:?commit}
D=__POLDRIX_OPA_POLICY_EOF__
cd "$dir"
echo "# Lakekeeper's OPA bridge policies (authz/opa-bridge/policies) at commit $commit, written by scripts/pin-opa-policies.sh."
echo "# Unpacked by deploy/opa-policies.sh into the current folder, then checked against LAKEKEEPER_POLICY_SHA256. Don't edit."
echo "#"
echo "# Copyright the Lakekeeper authors (https://github.com/lakekeeper/lakekeeper). Licensed under the Apache License,"
echo "# Version 2.0: deploy/opa-policies-lakekeeper.LICENSE, or https://www.apache.org/licenses/LICENSE-2.0. Unchanged here;"
echo "# deploy/opa-policies.sh changes configuration.rego, trino/allow_catalog.rego, trino/allow_default_access.rego and"
echo "# trino/allow_table.rego when it installs them (each change is described there)."
find . -type f | LC_ALL=C sort | while read -r f; do
  [ -z "$(tail -c1 "$f")" ] || { echo "$f: doesn't end in a newline" >&2; exit 1; }
  ! grep -q "$D" "$f" || { echo "$f: contains the delimiter" >&2; exit 1; }
  ! grep -q $'\r' "$f" || { echo "$f: has carriage returns" >&2; exit 1; }
  echo "mkdir -p '$(dirname "$f")'"
  echo "cat > '$f' <<'$D'"
  cat "$f"
  echo "$D"
done

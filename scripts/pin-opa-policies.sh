#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Pin a Lakekeeper release's OPA bridge policies: print the pin (commit + files sha256) for
# LAKEKEEPER_POLICY_COMMIT / LAKEKEEPER_POLICY_SHA256 in compose.yaml, and write the policies themselves into
# deploy/opa-policies-lakekeeper.sh (a bundle the stack unpacks at start: no download, so a restore or a deploy never
# needs GitHub; see deploy/opa-policies.sh). Review its diff before committing.
#   scripts/pin-opa-policies.sh v0.15.1
set -euo pipefail
tag=${1:?usage: $0 <lakekeeper tag>}
ref=$(curl -sf "https://api.github.com/repos/lakekeeper/lakekeeper/git/ref/tags/$tag")
sha=$(python3 -c 'import json,sys; o=json.load(sys.stdin)["object"]; print(o["sha"], o["type"])' <<< "$ref")
read -r commit type <<< "$sha"
if [ "$type" = tag ]; then   # annotated tag: follow it to the commit
  commit=$(curl -sf "https://api.github.com/repos/lakekeeper/lakekeeper/git/tags/$commit" |
           python3 -c 'import json,sys; print(json.load(sys.stdin)["object"]["sha"])')
fi
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
curl -sfL "https://codeload.github.com/lakekeeper/lakekeeper/tar.gz/$commit" | tar -xz -C "$tmp"
hash=$(cd "$tmp"/*/authz/opa-bridge/policies && find . -type f | LC_ALL=C sort | xargs sha256sum | sha256sum | cut -d' ' -f1)
scripts/opa-bundle.sh "$tmp"/*/authz/opa-bridge/policies "$commit" > deploy/opa-policies-lakekeeper.sh
echo "wrote deploy/opa-policies-lakekeeper.sh"
echo "      LAKEKEEPER_POLICY_COMMIT: $commit"
echo "      LAKEKEEPER_POLICY_SHA256: $hash"
echo "Review the policy diff before bumping: https://github.com/lakekeeper/lakekeeper/compare/<old>...$commit"

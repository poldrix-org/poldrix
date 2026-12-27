# SPDX-License-Identifier: AGPL-3.0-only
# Install the Lakekeeper OPA bridge policies and make the Trino catalog -> Lakekeeper
# warehouse mapping data-driven: data.poldrix.catalogs, which Studio writes to the watched
# /opa-data volume.
#
# The policies decide who may read what, so they're pinned: a commit (the release tag's, which
# a tag move can't change) and the sha256 of their files (sorted `sha256sum` lines, hashed),
# checked before anything is installed. On a mismatch the old policies stay and OPA doesn't
# start. They're in the repo (deploy/opa-policies-lakekeeper.sh, mounted at /opa-policies-lakekeeper.sh):
# nothing is downloaded, so a deploy or a restore never needs GitHub.
# Bumping Lakekeeper: scripts/pin-opa-policies.sh <tag> prints the two values and rewrites the bundle.
set -e
c=$LAKEKEEPER_POLICY_COMMIT
want=$LAKEKEEPER_POLICY_SHA256
rm -rf /tmp/src && mkdir -p /tmp/src/lakekeeper-$c/authz/opa-bridge/policies
(cd /tmp/src/lakekeeper-$c/authz/opa-bridge/policies && sh /opa-policies-lakekeeper.sh)
src=$(echo /tmp/src/*/authz/opa-bridge/policies)
got=$(cd "$src" && find . -type f | LC_ALL=C sort | xargs sha256sum | sha256sum | cut -d' ' -f1)
if [ "$got" != "$want" ]; then
  echo "opa-policies: checksum mismatch for lakekeeper $c: got $got, want $want" >&2
  exit 1
fi
# (the files only: OPA watches the folders, and a folder that's deleted and made again isn't watched any more, so it would miss
# the next change of the policies until it restarts)
find /policies -type f -delete
cp -r "$src"/. /policies/
awk '/^trino_catalog := \[/{skip=1} !skip{print} skip && /^\]/{skip=0}' \
  /policies/configuration.rego > /tmp/c.rego
cat >> /tmp/c.rego <<'REGO'
trino_catalog := [c |
	some name
	wh := data.poldrix.catalogs[name]
	c := {"name": name, "lakekeeper_id": "default", "lakekeeper_warehouse": wh}
]
REGO
mv /tmp/c.rego /policies/configuration.rego
# Creating and dropping catalogs (SQL endpoints): only the identities Studio lists in
# data.poldrix.catalog_managers (poldrix-ops). Lakekeeper's rule lets anyone who may delete a warehouse
# do it, but CREATE CATALOG takes arbitrary connector properties (a token URL of the caller's
# choosing receives Trino's Lakekeeper secret); Studio checks the person and runs it as poldrix-ops.
awk '/^allow_catalog_management if \{/{skip=1} !skip{print} skip && /^\}/{skip=0}' \
  /policies/trino/allow_catalog.rego > /tmp/a.rego
cat >> /tmp/a.rego <<'REGO'

allow_catalog_management if {
	input.action.operation in ["CreateCatalog", "DropCatalog"]
	input.context.identity.user in object.get(data.poldrix, "catalog_managers", [])
}
REGO
grep -q 'catalog_managers' /tmp/a.rego && [ "$(grep -c '^allow_catalog_management if' /tmp/a.rego)" = 1 ] || {
  echo "opa-policies: couldn't restrict catalog management in allow_catalog.rego" >&2; exit 1; }
mv /tmp/a.rego /policies/trino/allow_catalog.rego
# Trino's system information (/v1/thread dumps, /v1/status, /metrics): admins only (Lakekeeper's
# rule allows every user).
awk '/^allow_read_system_information if \{/{skip=1} !skip{print} skip && /^\}/{skip=0}' \
  /policies/trino/allow_default_access.rego > /tmp/d.rego
cat >> /tmp/d.rego <<'REGO'

allow_read_system_information if {
	input.action.operation == "ReadSystemInformation"
	is_admin
}
REGO
[ "$(grep -c '^allow_read_system_information if' /tmp/d.rego)" = 1 ] && grep -q '^	is_admin$' /tmp/d.rego || {
  echo "opa-policies: couldn't restrict system information in allow_default_access.rego" >&2; exit 1; }
mv /tmp/d.rego /policies/trino/allow_default_access.rego
# Row and column security (deploy/opa-security.rego): filters and masks, and no metadata tables ($files, $partitions, …,
# which show values) for the people a table limits.
cp /opa-security.rego /policies/trino/security.rego
awk '/^allow_table_metadata_read if \{/{print; print "\tnot security_limited(input.action.resource.table)"; next}
     /^allow_table_rename if \{/{print; print "\tnot rename_loses_rules"; next} {print}' \
  /policies/trino/allow_table.rego > /tmp/t.rego
[ "$(grep -c 'not security_limited(input.action.resource.table)' /tmp/t.rego)" = 1 ] || {
  echo "opa-policies: couldn't restrict metadata tables in allow_table.rego" >&2; exit 1; }
[ "$(grep -c '^	not rename_loses_rules$' /tmp/t.rego)" = 1 ] || {           # (rules follow a rename: opa-security.rego)
  echo "opa-policies: couldn't keep rules on renamed tables in allow_table.rego" >&2; exit 1; }
mv /tmp/t.rego /policies/trino/allow_table.rego
# Who may ask OPA what (opa run --authorization=basic): Trino its decisions, Studio its reads of data.poldrix, and the
# health check. Nothing on the opa network may replace a policy or the data (PUT /v1/policies, /v1/data): the policies
# come from this script and the data from Studio's files in /opa-data.
cat > /policies/system_authz.rego <<'REGO'
package system.authz

import rego.v1

default allow := false

allow if {
	input.method == "POST"
	input.path[0] == "v1"
	input.path[1] == "data"
	input.path[2] == "trino"
}

allow if {
	input.method == "GET"
	input.path[0] == "v1"
	input.path[1] == "data"
	input.path[2] == "poldrix"
}

allow if {
	input.method == "GET"
	input.path == ["health"]
}
REGO
mkdir -p /opa-data/poldrix
[ -f /opa-data/poldrix/data.json ] || echo "{\"catalogs\": $STATIC_CATALOGS}" > /opa-data/poldrix/data.json
# (Studio writes the data as root; OPA and the catalog guard only read it: nobody else may change what authorizes queries)
chmod -R u+rwX,go+rX,go-w /opa-data
echo "opa-policies: installed lakekeeper policies $c (sha256 $got)"; ls /policies

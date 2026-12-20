# Lakekeeper's OPA bridge policies (authz/opa-bridge/policies) at commit 10c251cb42f17cd378d86c0d7c54b40fde21c1fc, written by scripts/pin-opa-policies.sh.
# Unpacked by deploy/opa-policies.sh into the current folder, then checked against LAKEKEEPER_POLICY_SHA256. Don't edit.
#
# Copyright the Lakekeeper authors (https://github.com/lakekeeper/lakekeeper). Licensed under the Apache License,
# Version 2.0: deploy/opa-policies-lakekeeper.LICENSE, or https://www.apache.org/licenses/LICENSE-2.0. Unchanged here;
# deploy/opa-policies.sh changes configuration.rego, trino/allow_catalog.rego, trino/allow_default_access.rego and
# trino/allow_table.rego when it installs them (each change is described there).
mkdir -p '.'
cat > './configuration.rego' <<'__POLDRIX_OPA_POLICY_EOF__'
# This file contains all configurations for the Lakekeeper OPA bridge.

# regal ignore:directory-package-mismatch
package configuration

env := opa.runtime().env

# ------------- Lakekeeper Configuration -------------
# Define lakekeeper instances.
#
# The first instance can be configured via environment variables.
# Each configuration must contain the following fields:
#
# - id: Id of this lakekeeper instance.
#       Has no relevance except as an internal OPA identifier.
#       Used to reference this instance in the `trino_catalog` configuration below.
# - url: The URL where OPA can reach the Lakekeeper instance.
# - openid_token_endpoint: The URL of the token endpoint of the identity provider.
#       Example: http://localhost:30080/realms/iceberg/protocol/openid-connect/token
# - client_id: The client ID used for authentication with the IdP (Client Credentials Flow)
# - client_secret: The client secret used for authentication with the IdP (Client Credentials Flow)
# - scope: The scope specified in the client credentials flow
# - max_batch_check_size: Maximum number of checks per batch-check request.
#       Lakekeeper server limit is 1000. Default: 1000
# - list_everything_grants_tabular_metadata: If true, a user allowed `list_everything` on a
#       warehouse or namespace sees the names and columns of all tables and views inside it
#       without a check per table or view. Set to false to check `get_metadata` on each.
#       Default: true
#
# A default project is pre-defined and can be configured via environment variables.
# Additional projects can be added below.
lakekeeper := [{
	"id": "default",
	"url": trim_right(object.get(env, "LAKEKEEPER_URL", "http://localhost:8181"), "/"),
	"openid_token_endpoint": env.LAKEKEEPER_TOKEN_ENDPOINT,
	"client_id": env.LAKEKEEPER_CLIENT_ID,
	"client_secret": env.LAKEKEEPER_CLIENT_SECRET,
	"scope": object.get(env, "LAKEKEEPER_SCOPE", "lakekeeper"),
	"max_batch_check_size": to_number(object.get(env, "LAKEKEEPER_MAX_BATCH_CHECK_SIZE", "1000")),
	"list_everything_grants_tabular_metadata": object.get(
		env,
		"LAKEKEEPER_LIST_EVERYTHING_GRANTS_TABULAR_METADATA",
		"true",
	) == "true",
}]

# ------------- Trino Configuration -------------
# Mapping of trino catalogs to Lakekeeper warehouses.
# Add additional entries for additional trino catalogs.
# Each configuration must contain the following fields:
#
# - name: The name of the catalog in Trino.
# - lakekeeper_id: Id of the Lakekeeper configuration. (Reference to "id" in the "lakekeeper" array)
# - lakekeeper_warehouse: The name of the warehouse in Lakekeeper.

# Allow access to unmanaged catalogs (catalogs not in the trino_catalog array).
# When Trino has multiple authorizers configured, ALL authorizers must allow an action for it to succeed.
# If Trino uses catalogs managed by other authorizers (not Lakekeeper), such as a connected PostgreSQL catalog,
# set this to true to allow this OPA bridge to permit access to those catalogs.
# Default: false
default trino_allow_unmanaged_catalogs := false

trino_allow_unmanaged_catalogs if {
	object.get(env, "TRINO_ALLOW_UNMANAGED_CATALOGS", "false") == "true"
}

# ------------- Trino Admin Users -------------
# Users with full access to all system schemas/tables across all catalogs,
# including FilterViewQueryOwnedBy for all users.
# Specify Trino user IDs (typically OIDC subject).
# Can be set via the TRINO_ADMIN_USERS environment variable as a comma-separated list.
default trino_admin_users := []

trino_admin_users := admin_users if {
	admin_csv := object.get(env, "TRINO_ADMIN_USERS", "")
	admin_csv != ""
	admin_users := [trimmed |
		some entry in split(admin_csv, ",")
		trimmed := trim_space(entry)
		trimmed != ""
	]
}

# A handful commonly used catalogs are pre-defined and can be configured via environment variables.
# All pre-defined catalogs use the "default" lakekeeper instance defined above.
trino_catalog := [
	{
		"name": object.get(env, "TRINO_DEV_CATALOG_NAME", "dev"),
		"lakekeeper_id": "default",
		"lakekeeper_warehouse": object.get(env, "LAKEKEEPER_DEV_WAREHOUSE", "development"),
	},
	{
		"name": object.get(env, "TRINO_PROD_CATALOG_NAME", "prod"),
		"lakekeeper_id": "default",
		"lakekeeper_warehouse": object.get(env, "LAKEKEEPER_PROD_WAREHOUSE", "production"),
	},
	{
		"name": object.get(env, "TRINO_DEMO_CATALOG_NAME", "demo"),
		"lakekeeper_id": "default",
		"lakekeeper_warehouse": object.get(env, "LAKEKEEPER_DEMO_WAREHOUSE", "demo"),
	},
	{
		"name": object.get(env, "TRINO_LAKEKEEPER_CATALOG_NAME", "lakekeeper"),
		"lakekeeper_id": "default",
		"lakekeeper_warehouse": object.get(env, "LAKEKEEPER_LAKEKEEPER_WAREHOUSE", "lakekeeper"),
	},
]
__POLDRIX_OPA_POLICY_EOF__
mkdir -p './lakekeeper'
cat > './lakekeeper/authentication.rego' <<'__POLDRIX_OPA_POLICY_EOF__'
package lakekeeper

# Retrieve an access token from the identity provider.
# Caches the token for 150 seconds.
# Token is specific to a `lakekeeper_id`.
access_token[lakekeeper_id] := access_token if {
	some lakekeeper_id, this in config_by_id
	value := http.send({
		"method": "POST",
		"headers": {"Content-type": "application/x-www-form-urlencoded"},
		"url": this.openid_token_endpoint,
		"force_cache": true,
		"force_cache_duration_seconds": 150,
		"caching_mode": "deserialized",
		"raw_body": sprintf(
			"grant_type=client_credentials&client_id=%v&client_secret=%v&scope=%v",
			[this.client_id, this.client_secret, this.scope],
		),
	}).body
	access_token := value.access_token
}

# Send an authenticated HTTP request to the lakekeeper service
authenticated_http_send(lakekeeper_id, method, path, body) := response if {
	this := config_by_id[lakekeeper_id]
	url := concat("/", [this.url, trim_left(path, "/")])
	response := http.send({
		"method": method,
		"url": url,
		"headers": {
			"Authorization": sprintf("Bearer %v", [access_token[lakekeeper_id]]),
			"Content-Type": "application/json",
		},
		"body": body,
	})
}

# Send an authenticated HTTP request with OPA force_cache enabled.
#
# `request_id` is forwarded to Lakekeeper as `X-Request-ID` — Lakekeeper's
# tracing middleware preserves the client-provided value, so Trino's queryId
# flows into Lakekeeper's audit/trace logs. It also varies OPA's http.send
# cache key (which includes headers), giving per-query consistency: each
# Trino query re-probes once, then all its fan-out waves hit the cache.
authenticated_http_send_cached(lakekeeper_id, method, path, body, request_id, cache_secs) := response if {
	this := config_by_id[lakekeeper_id]
	url := concat("/", [this.url, trim_left(path, "/")])
	response := http.send({
		"method": method,
		"url": url,
		"headers": {
			"Authorization": sprintf("Bearer %v", [access_token[lakekeeper_id]]),
			"Content-Type": "application/json",
			"X-Request-ID": request_id,
		},
		"body": body,
		"force_cache": true,
		"force_cache_duration_seconds": cache_secs,
		"caching_mode": "deserialized",
	})
}
__POLDRIX_OPA_POLICY_EOF__
mkdir -p './lakekeeper'
cat > './lakekeeper/check.rego' <<'__POLDRIX_OPA_POLICY_EOF__'
package lakekeeper

import data.configuration

# Get a lakekeeper project by its name
config_by_id[lakekeeper_id] := lakekeeper if {
	some lakekeeper in configuration.lakekeeper
	lakekeeper_id := lakekeeper.id
}

# Send one check. Holds if Lakekeeper answers with status 200 and allows it.
_single_check_allowed(lakekeeper_id, check) if {
	response := authenticated_http_send(
		lakekeeper_id,
		"POST", "/management/v1/action/batch-check",
		{
			"error-on-not-found": false,
			"checks": [check],
		},
	)
	response.status_code == 200
	count(response.body.results) == 1
	response.body.results[0].allowed == true
}

# Check access to a warehouse
require_warehouse_access_simple(lakekeeper_id, warehouse_name, user, action) if {
	_single_check_allowed(lakekeeper_id, {
		"operation": {"warehouse": {
			"action": {"action": action},
			"warehouse-id": warehouse_id_for_name(lakekeeper_id, warehouse_name),
		}},
		"identity": {"user": user},
	})
}

# Check access to a warehouse
require_warehouse_create_namespace_access(lakekeeper_id, warehouse_name, user, properties, name) if {
	_single_check_allowed(lakekeeper_id, {
		"operation": {"warehouse": {
			"action": {"action": "create_namespace", "properties": properties, "name": name},
			"warehouse-id": warehouse_id_for_name(lakekeeper_id, warehouse_name),
		}},
		"identity": {"user": user},
	})
}

# Check access to a namespace
require_namespace_access_simple(lakekeeper_id, warehouse_name, namespace_name, user, action) if {
	require_namespace_access(lakekeeper_id, warehouse_name, namespace_name, user, {"action": action})
}

# Check an action on a namespace. `action` is the action object, for example
# `{"action": "delete", "recursive": true, "purge": true}`.
require_namespace_access(lakekeeper_id, warehouse_name, namespace_name, user, action) if {
	_single_check_allowed(lakekeeper_id, {
		"operation": {"namespace": {
			"action": action,
			"warehouse-id": warehouse_id_for_name(lakekeeper_id, warehouse_name),
			"namespace": namespace_name,
		}},
		"identity": {"user": user},
	})
}

require_namespace_access_create(lakekeeper_id, warehouse_name, namespace_name, user, action, properties, name) if {
	_single_check_allowed(lakekeeper_id, {
		"operation": {"namespace": {
			"action": {"action": action, "properties": properties, "name": name},
			"warehouse-id": warehouse_id_for_name(lakekeeper_id, warehouse_name),
			"namespace": namespace_name,
		}},
		"identity": {"user": user},
	})
}

require_namespace_access_update_properties(
	lakekeeper_id,
	warehouse_name,
	namespace_name,
	user,
	removed_properties,
	updated_properties,
) if {
	_single_check_allowed(lakekeeper_id, {
		"operation": {"namespace": {
			"action": {
				"action": "update_properties",
				"removed_properties": removed_properties,
				"updated_properties": updated_properties,
			},
			"warehouse-id": warehouse_id_for_name(lakekeeper_id, warehouse_name),
			"namespace": namespace_name,
		}},
		"identity": {"user": user},
	})
}

# Check access to a table
require_table_access_simple(lakekeeper_id, warehouse_name, namespace_name, table_name, user, action) if {
	require_table_access(lakekeeper_id, warehouse_name, namespace_name, table_name, user, {"action": action})
}

# Check an action on a table. `action` is the action object, for example
# `{"action": "drop", "purge": true}`.
require_table_access(lakekeeper_id, warehouse_name, namespace_name, table_name, user, action) if {
	_single_check_allowed(lakekeeper_id, {
		"operation": {"table": {
			"action": action,
			"warehouse-id": warehouse_id_for_name(lakekeeper_id, warehouse_name),
			"namespace": namespace_name,
			"table": table_name,
		}},
		"identity": {"user": user},
	})
}

# Check access to a table
require_table_access_commit(
	lakekeeper_id, warehouse_name, namespace_name,
	table_name, user, updated_properties, removed_properties,
) if {
	_single_check_allowed(lakekeeper_id, {
		"operation": {"table": {
			"action": {
				"action": "commit",
				"updated_properties": updated_properties,
				"removed_properties": removed_properties,
			},
			"warehouse-id": warehouse_id_for_name(lakekeeper_id, warehouse_name),
			"namespace": namespace_name,
			"table": table_name,
		}},
		"identity": {"user": user},
	})
}

# Check that `user` may replace the table called `table_name`, if one exists.
# Holds if no live table has this name, or if the user may commit to it.
# Replacing a table commits a new definition and new data to it in one commit
# and moves `main` to the new snapshot. Which other updates the commit holds
# depends on the table and the Trino version, so the check asks about a commit
# of any kind. `updated_properties` are the properties of the statement.
require_table_replace_access(
	lakekeeper_id, warehouse_name, namespace_name,
	table_name, user, updated_properties,
) if {
	_require_tabular_access_if_exists(
		lakekeeper_id, warehouse_name, namespace_name, table_name, user, "table",
		{
			"action": "commit",
			"target_refs": ["main"],
			"updated_properties": updated_properties,
		},
	)
}

# Check that `user` may replace the view called `view_name`, if one exists.
# Holds if no live view has this name, or if Lakekeeper allows the replace.
# Replacing a view commits a new definition to it. Trino does not say whether
# the new definition keeps the security mode, so if the view runs as another
# user, Lakekeeper also asks whether `user` may switch its security mode. A
# server that does not know this check answers with an error, and the check
# denies.
require_view_replace_access(lakekeeper_id, warehouse_name, namespace_name, view_name, user) if {
	_require_check_if_exists(lakekeeper_id, user, "view", {"view-replace": {
		"warehouse-id": warehouse_id_for_name(lakekeeper_id, warehouse_name),
		"namespace": namespace_name,
		"table": view_name,
	}})
}

# Check that `user` may select from the view called `view_name`, if one exists.
# Holds if no live view has this name, or if the user may select from it.
require_view_select_access_if_exists(lakekeeper_id, warehouse_name, namespace_name, view_name, user) if {
	_require_tabular_access_if_exists(
		lakekeeper_id, warehouse_name, namespace_name, view_name, user, "view",
		{"action": "select"},
	)
}

# Holds if `user` may do `action` on the `kind` (table or view) called `name`,
# or if no live `kind` has this name. The check asks Lakekeeper to answer `404`
# for a name that is free, which tells a free name apart from a denied action.
# Every other answer denies. Trino asks for a create check before it creates or
# replaces the table or view, so the check sees the tables and views that exist
# at that time. For a read, Trino loads a view while it analyzes the query and
# asks for the check afterwards; a view dropped in between counts as absent.
_require_tabular_access_if_exists(lakekeeper_id, warehouse_name, namespace_name, name, user, kind, action) if {
	_require_check_if_exists(lakekeeper_id, user, kind, {kind: {
		"action": action,
		"warehouse-id": warehouse_id_for_name(lakekeeper_id, warehouse_name),
		"namespace": namespace_name,
		"table": name,
	}})
}

# Holds if Lakekeeper allows `operation` for `user`, or if no live `kind`
# (table or view) has the name that `operation` names.
_require_check_if_exists(lakekeeper_id, user, kind, operation) if {
	response := authenticated_http_send(
		lakekeeper_id,
		"POST", "/management/v1/action/batch-check",
		{
			"error-on-not-found": true,
			"checks": [{
				"operation": operation,
				"identity": {"user": user},
			}],
		},
	)
	_allowed_or_not_found(response, kind)
}

_tabular_not_found_error_type := {"table": "NoSuchTableException", "view": "NoSuchViewException"}

_allowed_or_not_found(response, _) if {
	response.status_code == 200
	count(response.body.results) == 1
	response.body.results[0].allowed == true
}

_allowed_or_not_found(response, kind) if {
	response.status_code == 404
	response.body.error.type == _tabular_not_found_error_type[kind]
}

# Execute a batch-check, automatically chunking into multiple HTTP requests
# if the number of checks exceeds the instance's max_batch_check_size.
# Returns a flat array of results in the same order as the input checks.
# Undefined unless every request answers with one result per check.
batch_check_results(lakekeeper_id, checks) := all_results if {
	count(checks) > 0
	chunks := _batch_chunks(lakekeeper_id, checks)
	chunk_results := [_batch_check_http(lakekeeper_id, chunk) | some chunk in chunks]
	all_results := _complete_results(checks, chunks, chunk_results)
}

# Like `batch_check_results` but uses OPA force_cache, keyed via the
# `X-Request-ID` header set to `request_id`. Prefer this for probes that
# repeat many times within one query's fan-out (e.g. warehouse/namespace
# list_everything checks) — pass queryId so each new query re-probes once,
# then all its waves hit the cache, and Lakekeeper's audit logs carry the
# originating Trino queryId.
batch_check_results_cached(lakekeeper_id, checks, request_id, cache_secs) := all_results if {
	count(checks) > 0
	chunks := _batch_chunks(lakekeeper_id, checks)
	chunk_results := [_batch_check_http_cached(lakekeeper_id, chunk, request_id, cache_secs) | some chunk in chunks]
	all_results := _complete_results(checks, chunks, chunk_results)
}

_batch_chunks(lakekeeper_id, checks) := chunks if {
	_raw_max := object.get(config_by_id[lakekeeper_id], "max_batch_check_size", 1000)
	max_size := max([_raw_max, 1])
	num_batches := ceil(count(checks) / max_size)
	chunks := [array.slice(checks, start, start + max_size) |
		some batch_idx in numbers.range(0, num_batches - 1)
		start := batch_idx * max_size
	]
}

# Callers match results to checks by position. A request that failed is
# missing from `chunk_results`, so the counts tell a complete answer apart.
_complete_results(checks, chunks, chunk_results) := all_results if {
	count(chunk_results) == count(chunks)
	every i, chunk in chunks {
		is_array(chunk_results[i])
		count(chunk_results[i]) == count(chunk)
	}
	all_results := [result | some results in chunk_results; some result in results]
	count(all_results) == count(checks)
}

# Send a single batch-check HTTP request.
_batch_check_http(lakekeeper_id, checks) := response.body.results if {
	response := authenticated_http_send(
		lakekeeper_id,
		"POST", "/management/v1/action/batch-check",
		{
			"error-on-not-found": false,
			"checks": checks,
		},
	)
	response.status_code == 200
}

# Cached variant of `_batch_check_http`.
_batch_check_http_cached(lakekeeper_id, checks, request_id, cache_secs) := response.body.results if {
	response := authenticated_http_send_cached(
		lakekeeper_id,
		"POST", "/management/v1/action/batch-check",
		{
			"error-on-not-found": false,
			"checks": checks,
		},
		request_id,
		cache_secs,
	)
	response.status_code == 200
}

# Build a single check object for a warehouse action
build_warehouse_check(warehouse_id, user, action) := {
	"operation": {"warehouse": {
		"action": {"action": action},
		"warehouse-id": warehouse_id,
	}},
	"identity": {"user": user},
}

# Build a single check object for a table action
build_table_check(warehouse_id, namespace_name, table_name, user, action) := {
	"operation": {"table": {
		"action": {"action": action},
		"warehouse-id": warehouse_id,
		"namespace": namespace_name,
		"table": table_name,
	}},
	"identity": {"user": user},
}

# Build a single check object for a view action
build_view_check(warehouse_id, namespace_name, view_name, user, action) := {
	"operation": {"view": {
		"action": {"action": action},
		"warehouse-id": warehouse_id,
		"namespace": namespace_name,
		"table": view_name,
	}},
	"identity": {"user": user},
}

# Build a single check object for a namespace action
build_namespace_check(warehouse_id, namespace_name, user, action) := {
	"operation": {"namespace": {
		"action": {"action": action},
		"warehouse-id": warehouse_id,
		"namespace": namespace_name,
	}},
	"identity": {"user": user},
}

# Check access to a view
require_view_access_simple(lakekeeper_id, warehouse_name, namespace_name, view_name, user, action) if {
	require_view_access(lakekeeper_id, warehouse_name, namespace_name, view_name, user, {"action": action})
}

# Check an action on a view. `action` is the action object, for example
# `{"action": "drop", "purge": true}`.
require_view_access(lakekeeper_id, warehouse_name, namespace_name, view_name, user, action) if {
	_single_check_allowed(lakekeeper_id, {
		"operation": {"view": {
			"action": action,
			"warehouse-id": warehouse_id_for_name(lakekeeper_id, warehouse_name),
			"namespace": namespace_name,
			"table": view_name,
		}},
		"identity": {"user": user},
	})
}

# Check that `user`, as the owner of a DEFINER view, may read the view called
# `view_name` inside the DEFINER view's query. Lakekeeper allows it only if
# `view_name` has an owner property of its own and `user` may select it. A server
# that does not know this check answers with an error, and the check denies.
require_view_in_definer_view_access(lakekeeper_id, warehouse_name, namespace_name, view_name, user) if {
	_single_check_allowed(lakekeeper_id, {
		"operation": {"view-in-definer-view": {
			"warehouse-id": warehouse_id_for_name(lakekeeper_id, warehouse_name),
			"namespace": namespace_name,
			"table": view_name,
		}},
		"identity": {"user": user},
	})
}

# Check a table or view move into another namespace: `move` on the tabular and
# `accept_moved_tabular` on the destination namespace. `kind` is "table" or "view".
require_tabular_move_access(
	lakekeeper_id, warehouse_name, kind, namespace_name,
	tabular_name, destination_namespace_name, user,
) if {
	warehouse_id := warehouse_id_for_name(lakekeeper_id, warehouse_name)
	results := batch_check_results(lakekeeper_id, [
		build_tabular_move_check(warehouse_id, kind, namespace_name, tabular_name, destination_namespace_name, user),
		build_accept_moved_tabular_check(warehouse_id, destination_namespace_name, namespace_name, user),
	])
	count(results) == 2
	every result in results {
		result.allowed == true
	}
}

build_tabular_move_check(warehouse_id, kind, namespace_name, tabular_name, destination_namespace_name, user) := {
	"operation": {kind: {
		"action": {"action": "move", "destination": destination_namespace_name},
		"warehouse-id": warehouse_id,
		"namespace": namespace_name,
		"table": tabular_name,
	}},
	"identity": {"user": user},
}

build_accept_moved_tabular_check(warehouse_id, namespace_name, source_namespace_name, user) := {
	"operation": {"namespace": {
		"action": {"action": "accept_moved_tabular", "source": source_namespace_name},
		"warehouse-id": warehouse_id,
		"namespace": namespace_name,
	}},
	"identity": {"user": user},
}
__POLDRIX_OPA_POLICY_EOF__
mkdir -p './lakekeeper'
cat > './lakekeeper/identifiers.rego' <<'__POLDRIX_OPA_POLICY_EOF__'
package lakekeeper

# TTL of a warehouse config lookup. The bearer token is part of OPA's cache key and rotates
# every 150s (see `access_token`), so an entry is effectively reused for at most ~150s.
warehouse_id_cache_seconds := 3600

# TTL of the retry lookup used while the primary entry holds an unusable response.
# OPA's cache key is the whole request, TTL included, so the retry gets its own entry.
warehouse_id_retry_cache_seconds := 30

# Status codes OPA's http.send stores in the inter-query cache (topdown/http.go,
# `cacheableHTTPStatusCodes`). Any other status was fetched fresh, so retrying adds nothing.
_http_send_cacheable_status_codes := {200, 203, 204, 206, 300, 301, 404, 405, 410, 414, 501}

# Translate a warehouse name to a warehouse ID.
# Resolves only from a 200 response carrying a non-empty `defaults.prefix`.
#
# http.send caches responses without inspecting them. When the primary response is cacheable
# but unusable (e.g. 200 without a prefix, or 404), the lookup is retried with
# `warehouse_id_retry_cache_seconds`, so recovery takes at most the retry TTL.
# 5xx responses and network errors are never cached: there is no retry, and every query
# calls Lakekeeper. The unusable primary entry is not replaced after recovery, so each
# replica sends 1 request per warehouse per retry TTL until the token rotates.
warehouse_id_for_name(lakekeeper_id, warehouse_name) := warehouse_id if {
	warehouse_id := _warehouse_id(_warehouse_config(lakekeeper_id, warehouse_name, warehouse_id_cache_seconds))
} else := warehouse_id if {
	_possibly_cached(_warehouse_config(lakekeeper_id, warehouse_name, warehouse_id_cache_seconds))
	warehouse_id := _warehouse_id(_warehouse_config(lakekeeper_id, warehouse_name, warehouse_id_retry_cache_seconds))
}

_possibly_cached(response) if response.status_code in _http_send_cacheable_status_codes

_warehouse_id(response) := prefix if {
	response.status_code == 200
	prefix := response.body.defaults.prefix
	is_string(prefix)
	count(prefix) > 0
}

_warehouse_config(lakekeeper_id, warehouse_name, cache_seconds) := response if {
	this := config_by_id[lakekeeper_id]
	url := concat("/", [this.url, sprintf("catalog/v1/config?warehouse=%s", [urlquery.encode(warehouse_name)])])
	response := http.send({
		"method": "GET",
		"url": url,
		"headers": {"Authorization": sprintf("Bearer %v", [access_token[lakekeeper_id]])},
		"force_cache": true,
		"force_cache_duration_seconds": cache_seconds,
		"caching_mode": "deserialized",
	})
}
__POLDRIX_OPA_POLICY_EOF__
mkdir -p './trino'
cat > './trino/allow_catalog.rego' <<'__POLDRIX_OPA_POLICY_EOF__'
package trino

allow_catalog if {
	allow_catalog_management
}

allow_catalog if {
	allow_catalog_access
}

allow_catalog_management if {
	input.action.operation in ["CreateCatalog", "DropCatalog"]
	catalog := input.action.resource.catalog.name
	require_catalog_access_simple(catalog, "delete")
}

allow_catalog_access if {
	input.action.operation in ["AccessCatalog", "FilterCatalogs"]
	catalog := input.action.resource.catalog.name
	require_catalog_access_simple(catalog, "get_config")
}
__POLDRIX_OPA_POLICY_EOF__
mkdir -p './trino'
cat > './trino/allow_default_access.rego' <<'__POLDRIX_OPA_POLICY_EOF__'
package trino

import data.configuration

# Tables allowed in information_schema across all catalogs.
# Re-used in allow_schema.rego for Lakekeeper catalogs.
allowed_information_schema_tables := ["columns", "schemata", "tables", "views"]

# System schemas in Lakekeeper catalogs (not user-created, handled separately)
lakekeeper_system_schemas := ["information_schema", "schema_discovery", "system"]

# Tables allowed in Lakekeeper catalog system schemas
allowed_schema_discovery_tables := ["discovery", "shallow_discovery"]
allowed_system_schema_tables := ["iceberg_tables"]

# Tables allowed in system.metadata - excludes *_authorization and broken_catalog_definitions
allowed_metadata_tables := [
	"analyze_properties",
	"catalogs",
	"column_properties",
	"materialized_views",
	"schema_properties",
	"table_comments",
	"table_properties",
]

# Admin check - reusable across policies
is_admin if {
	trino_user_id in configuration.trino_admin_users
}

allow_default_access if {
	allow_admin_system_access
}

allow_default_access if {
	allow_execute_query
}

allow_default_access if {
	allow_access_catalog_on_system_catalog
}

allow_default_access if {
	allow_jdbc_schema
}

allow_default_access if {
	allow_filter_catalogs_for_system_catalog
}

allow_default_access if {
	allow_show_schemas_on_system_catalog
}

allow_default_access if {
	allow_metadata_schema
}

allow_default_access if {
	allow_information_schema
}

allow_default_access if {
	allow_runtime_schema
}

allow_default_access if {
	allow_view_own_queries
}

allow_default_access if {
	allow_read_system_information
}

# Every authenticated user can execute queries.
allow_execute_query if {
	input.action.operation == "ExecuteQuery"
}

allow_access_catalog_on_system_catalog if {
	input.action.operation == "AccessCatalog"
	input.action.resource.catalog.name == "system"
}

allow_show_schemas_on_system_catalog if {
	input.action.operation == "ShowSchemas"
	input.action.resource.catalog.name == "system"
}

# Allow access for JDBC Clients, which require access to the "system.jdbc" schema
allow_jdbc_schema if {
	input.action.operation == "FilterSchemas"
	input.action.resource.schema.catalogName == "system"
	input.action.resource.schema.schemaName == "jdbc"
}

allow_jdbc_schema if {
	input.action.operation in ["SelectFromColumns", "FilterTables", "FilterColumns"]
	input.action.resource.table.catalogName == "system"
	input.action.resource.table.schemaName == "jdbc"
}

# Metadata schema used by starburst UI
allow_metadata_schema if {
	input.action.operation == "FilterSchemas"
	input.action.resource.schema.catalogName == "system"
	input.action.resource.schema.schemaName == "metadata"
}

allow_metadata_schema if {
	input.action.operation in ["SelectFromColumns", "FilterTables", "FilterColumns"]
	input.action.resource.table.catalogName == "system"
	input.action.resource.table.schemaName == "metadata"
	input.action.resource.table.tableName in allowed_metadata_tables
}

allow_information_schema if {
	input.action.operation == "FilterSchemas"
	input.action.resource.schema.catalogName == "system"
	input.action.resource.schema.schemaName == "information_schema"
}

allow_information_schema if {
	input.action.operation in ["SelectFromColumns", "FilterTables", "FilterColumns"]
	input.action.resource.table.catalogName == "system"
	input.action.resource.table.schemaName == "information_schema"
	input.action.resource.table.tableName in allowed_information_schema_tables
}

# Public access to system.runtime - only the "queries" table
allow_runtime_schema if {
	input.action.operation == "FilterSchemas"
	input.action.resource.schema.catalogName == "system"
	input.action.resource.schema.schemaName == "runtime"
}

allow_runtime_schema if {
	input.action.operation in ["SelectFromColumns", "FilterTables", "FilterColumns"]
	input.action.resource.table.catalogName == "system"
	input.action.resource.table.schemaName == "runtime"
	input.action.resource.table.tableName == "queries"
}

allow_filter_catalogs_for_system_catalog if {
	input.action.operation == "FilterCatalogs"
	input.action.resource.catalog.name == "system"
}

# ------------- Admin Access -------------
# Admins get full access to all schemas and tables in the system catalog
# (no table filtering on metadata, information_schema, etc.)
allow_admin_system_access if {
	is_admin
	input.action.operation in ["FilterSchemas", "ShowSchemas"]
	input.action.resource.schema.catalogName == "system"
}

allow_admin_system_access if {
	is_admin
	input.action.operation in ["SelectFromColumns", "FilterTables", "FilterColumns"]
	input.action.resource.table.catalogName == "system"
}

# Admins can view queries owned by any user
allow_admin_system_access if {
	is_admin
	input.action.operation in ["FilterViewQueryOwnedBy", "ViewQueryOwnedBy"]
}

# Non-admins can only view their own queries
allow_view_own_queries if {
	input.action.operation in ["FilterViewQueryOwnedBy", "ViewQueryOwnedBy"]
	input.action.resource.user.user == input.context.identity.user
}

# Allow access to ReadSystemInformation, is required
# for Trino in order to allow access to the API /metrics endpoint
# see: https://trino.io/docs/current/admin/openmetrics.html
allow_read_system_information if {
	input.action.operation == "ReadSystemInformation"
}
__POLDRIX_OPA_POLICY_EOF__
mkdir -p './trino'
cat > './trino/allow_schema.rego' <<'__POLDRIX_OPA_POLICY_EOF__'
package trino

allow_schema if {
	allow_schema_create
}

allow_schema if {
	allow_schema_drop
}

allow_schema if {
	allow_schema_rename
}

allow_schema if {
	allow_show_schemas
}

allow_schema if {
	allow_tables_in_system_schemas
}

allow_schema if {
	allow_filter_schemas
}

allow_schema if {
	allow_show_create_schemas
}

allow_schema if {
	allow_show_tables_in_schema
}

allow_schema if {
	allow_filter_system_schemas
}

allow_schema if {
	allow_admin_system_schemas
}

allow_schema_create if {
	input.action.operation == "CreateSchema"
	schema := input.action.resource.schema.schemaName
	[name] := namespace_for_schema(schema)
	catalog := input.action.resource.schema.catalogName
	properties := object.get(input.action.resource.schema, "properties", {})
	flattended_properties := flatten_properties(properties)
	require_catalog_create_namespace_access(catalog, flattended_properties, name)
}

allow_schema_create if {
	input.action.operation == "CreateSchema"
	schema := input.action.resource.schema.schemaName
	count(namespace_for_schema(schema)) > 1
	catalog := input.action.resource.schema.catalogName
	properties := object.get(input.action.resource.schema, "properties", {})
	flattended_properties := flatten_properties(properties)
	require_schema_access_create(
		catalog,
		parent_schema(schema),
		"create_namespace",
		flattended_properties,
		child_schema_name(schema),
	)
}

allow_schema_drop if {
	input.action.operation == "DropSchema"
	catalog := input.action.resource.schema.catalogName
	schema := input.action.resource.schema.schemaName
	require_schema_access_drop(catalog, schema)
}

# renameNamespace is not supported for Iceberg REST catalog in trino.
# Lakekeeper supports renaming schemas, please use the UI or management API
# to rename schemas. (namespaces)
default allow_schema_rename := false

allow_show_schemas if {
	input.action.operation == "ShowSchemas"
	catalog := input.action.resource.catalog.name
	require_catalog_access_simple(catalog, "list_namespaces")
}

allow_filter_system_schemas if {
	input.action.operation == "FilterSchemas"
	schema := input.action.resource.schema.schemaName
	schema in lakekeeper_system_schemas
	catalog := input.action.resource.schema.catalogName
	require_catalog_access_simple(catalog, "get_config")
}

# Table-level access for Lakekeeper system schemas.
# Each schema has its own allowed table list defined in allow_default_access.rego.
allow_tables_in_system_schemas if {
	input.action.operation in ["SelectFromColumns", "FilterTables", "FilterColumns"]
	input.action.resource.table.schemaName == "information_schema"
	input.action.resource.table.tableName in allowed_information_schema_tables
	catalog := input.action.resource.table.catalogName
	require_catalog_access_simple(catalog, "get_config")
}

allow_tables_in_system_schemas if {
	input.action.operation in ["SelectFromColumns", "FilterTables", "FilterColumns"]
	input.action.resource.table.schemaName == "schema_discovery"
	input.action.resource.table.tableName in allowed_schema_discovery_tables
	catalog := input.action.resource.table.catalogName
	require_catalog_access_simple(catalog, "get_config")
}

allow_tables_in_system_schemas if {
	input.action.operation in ["SelectFromColumns", "FilterTables", "FilterColumns"]
	input.action.resource.table.schemaName == "system"
	input.action.resource.table.tableName in allowed_system_schema_tables
	catalog := input.action.resource.table.catalogName
	require_catalog_access_simple(catalog, "get_config")
}

allow_filter_schemas if {
	input.action.operation == "FilterSchemas"
	schema := input.action.resource.schema.schemaName
	not schema in lakekeeper_system_schemas
	catalog := input.action.resource.schema.catalogName
	require_schema_access_simple(catalog, schema, "get_metadata")
}

allow_show_create_schemas if {
	input.action.operation == "ShowCreateSchema"
	schema := input.action.resource.schema.schemaName
	not schema in lakekeeper_system_schemas
	catalog := input.action.resource.schema.catalogName
	require_schema_access_simple(catalog, schema, "get_metadata")
}

allow_show_tables_in_schema if {
	input.action.operation == "ShowTables"
	catalog := input.action.resource.schema.catalogName
	schema := input.action.resource.schema.schemaName
	require_schema_access_simple(catalog, schema, "get_metadata")
}

# ------------- Admin Access -------------
# Admins get full access to all tables in Lakekeeper system schemas
# (no table filtering on information_schema, schema_discovery, system)
allow_admin_system_schemas if {
	is_admin
	input.action.operation == "FilterSchemas"
	input.action.resource.schema.schemaName in lakekeeper_system_schemas
}

allow_admin_system_schemas if {
	is_admin
	input.action.operation in ["SelectFromColumns", "FilterTables", "FilterColumns"]
	input.action.resource.table.schemaName in lakekeeper_system_schemas
}
__POLDRIX_OPA_POLICY_EOF__
mkdir -p './trino'
cat > './trino/allow_table.rego' <<'__POLDRIX_OPA_POLICY_EOF__'
package trino

allow_table if {
	allow_table_create
}

allow_table if {
	allow_table_drop
}

allow_table if {
	allow_table_rename
}

allow_table if {
	allow_table_modify
}

allow_table if {
	allow_table_metadata
}

allow_table if {
	allow_table_read
}

allow_table if {
	allow_table_procedure
}

allow_table if {
	allow_table_metadata_read
}

allow_table_create if {
	input.action.operation == "CreateTable"
	table := input.action.resource.table.tableName
	is_canonical_tabular_name(table)
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	properties := object.get(input.action.resource.table, "properties", {})
	flattened_properties := flatten_properties(properties)
	require_schema_access_create(catalog, schema, "create_table", flattened_properties, table)
	require_table_replace_access(catalog, schema, table, flattened_properties)
}

allow_table_drop if {
	input.action.operation == "DropTable"
	table := input.action.resource.table.tableName
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	require_table_access_drop(catalog, schema, table)
}

allow_table_rename if {
	input.action.operation == "RenameTable"
	source_table := input.action.resource.table.tableName
	source_catalog := input.action.resource.table.catalogName
	source_schema := input.action.resource.table.schemaName
	require_table_access_simple(source_catalog, source_schema, source_table, "rename")
	is_canonical_tabular_name(input.action.targetResource.table.tableName)
	target_catalog := input.action.targetResource.table.catalogName
	target_schema := input.action.targetResource.table.schemaName
	require_schema_access_simple(target_catalog, target_schema, "create_table")
	require_rename_target_access("table", source_catalog, source_schema, source_table, target_catalog, target_schema)
}

allow_table_modify if {
	input.action.operation in [
		"InsertIntoTable", "DeleteFromTable", "TruncateTable",
		"UpdateTableColumns",
	]
	table := input.action.resource.table.tableName
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	require_table_access_simple(catalog, schema, table, "write_data")
}

# Column changes add a schema, and comments and column changes can also change
# properties, such as the name mapping. The bridge cannot see which updates Trino
# will send, so it asks about a commit of any kind.
allow_table_modify if {
	input.action.operation in [
		"SetColumnComment", "AddColumn", "AlterColumn", "DropColumn", "RenameColumn",
		"SetTableComment",
	]
	table := input.action.resource.table.tableName
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	require_table_access_commit(catalog, schema, table, {}, [])
}

allow_table_modify if {
	input.action.operation == "SetTableProperties"
	table := input.action.resource.table.tableName
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	properties := object.get(input.action.resource.table, "properties", {})
	flattened_properties := flatten_properties(properties)
	require_table_access_commit(catalog, schema, table, flattened_properties, [])
}

allow_table_metadata if {
	input.action.operation in ["FilterTables", "ShowColumns", "FilterColumns", "ShowCreateTable"]
	table := input.action.resource.table.tableName
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	require_table_access_simple(catalog, schema, table, "get_metadata")
}

allow_table_read if {
	input.action.operation in ["SelectFromColumns", "CreateViewWithSelectFromColumns"]
	table := input.action.resource.table.tableName
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	require_table_access_simple(catalog, schema, table, "read_data")
}

# Metadata tables that list data files, manifests, partitions or snapshot
# summaries show values of the data, such as column bounds, partition values and
# custom snapshot properties, so reading them needs `read_data` on the base table.
# The others show history, refs and properties and need `get_metadata`. A type
# without an entry here cannot be read.
metadata_table_read_action := {
	"files": "read_data",
	"entries": "read_data",
	"all_entries": "read_data",
	"manifests": "read_data",
	"all_manifests": "read_data",
	"partitions": "read_data",
	"snapshots": "read_data",
	"history": "get_metadata",
	"refs": "get_metadata",
	"properties": "get_metadata",
	"metadata_log_entries": "get_metadata",
}

allow_table_metadata_read if {
	input.action.operation == "SelectFromColumns"
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	name := input.action.resource.table.tableName
	table := split_metadata_table_name(name)
	action := metadata_table_read_action[metadata_table_type(name)]
	require_table_access_simple(catalog, schema, table, action)
	require_metadata_table_view_access(catalog, schema, name)
}

allow_table_procedure if {
	input.action.operation == "ExecuteTableProcedure"
	input.action.resource.function.functionName in [
		"OPTIMIZE",
		"OPTIMIZE_MANIFESTS",
		"DROP_EXTENDED_STATS",
	]
	table := input.action.resource.table.tableName
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	require_table_access_simple(catalog, schema, table, "write_data")
}

# Adding files also sets the table's name mapping if it has none. Expiring snapshots
# removes history, and removing orphan files deletes files without a commit. All of
# them ask about a commit of any kind.
allow_table_procedure if {
	input.action.operation == "ExecuteTableProcedure"
	input.action.resource.function.functionName in ["ADD_FILES", "EXPIRE_SNAPSHOTS", "REMOVE_ORPHAN_FILES"]
	table := input.action.resource.table.tableName
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	require_table_access_commit(catalog, schema, table, {}, [])
}
__POLDRIX_OPA_POLICY_EOF__
mkdir -p './trino'
cat > './trino/allow_view.rego' <<'__POLDRIX_OPA_POLICY_EOF__'
package trino

allow_view if {
	allow_view_modify
}

allow_view if {
	allow_view_create
}

allow_view if {
	allow_view_rename
}

allow_view if {
	allow_view_drop
}

allow_view if {
	allow_view_metadata
}

allow_view if {
	allow_view_read
}

allow_view if {
	allow_view_read_in_definer_view
}

# Trino's Iceberg REST catalog cannot create materialized views, so a
# `CreateMaterializedView` that passes here fails in Trino. It is checked like
# `CreateView`.
allow_view_create if {
	input.action.operation in ["CreateView", "CreateMaterializedView"]
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	view := input.action.resource.table.tableName
	is_canonical_tabular_name(view)
	properties := object.get(input.action.resource.table, "properties", {})
	flattened_properties := flatten_properties(properties)
	require_schema_access_create(catalog, schema, "create_view", flattened_properties, view)
	require_view_replace_access(catalog, schema, view)
}

# Trino stores a view comment as a view property and a view column comment in a
# new view version. The bridge cannot see what Trino changes, so it asks about a
# commit of any kind. For a table, `SetColumnComment` is decided by the table rules.
allow_view_modify if {
	input.action.operation in ["SetViewComment", "SetColumnComment"]
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	view := input.action.resource.table.tableName
	require_view_access_simple(catalog, schema, view, "commit")
}

allow_view_rename if {
	input.action.operation == "RenameView"
	source_catalog := input.action.resource.table.catalogName
	source_schema := input.action.resource.table.schemaName
	source_table := input.action.resource.table.tableName
	require_view_access_simple(source_catalog, source_schema, source_table, "rename")
	is_canonical_tabular_name(input.action.targetResource.table.tableName)
	target_catalog := input.action.targetResource.table.catalogName
	target_schema := input.action.targetResource.table.schemaName
	require_schema_access_simple(target_catalog, target_schema, "create_view")
	require_rename_target_access("view", source_catalog, source_schema, source_table, target_catalog, target_schema)
}

allow_view_drop if {
	input.action.operation == "DropView"
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	table := input.action.resource.table.tableName
	require_view_access_drop(catalog, schema, table)
}

allow_view_metadata if {
	input.action.operation in ["FilterTables", "ShowColumns", "FilterColumns"]
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	table := input.action.resource.table.tableName
	require_view_access_simple(catalog, schema, table, "get_metadata")
}

allow_view_read if {
	input.action.operation == "SelectFromColumns"
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	table := input.action.resource.table.tableName
	require_view_access_simple(catalog, schema, table, "select")
}

# When a user queries a DEFINER view of another user, Trino asks
# `CreateViewWithSelectFromColumns` as the view's owner for each table and view
# that the view reads. Trino runs a view without an owner of its own as that
# owner too, so whoever may change such a view could read with the owner's
# rights. Lakekeeper allows the read of a view only if the view has an owner.
allow_view_read_in_definer_view if {
	input.action.operation == "CreateViewWithSelectFromColumns"
	catalog := input.action.resource.table.catalogName
	schema := input.action.resource.table.schemaName
	view := input.action.resource.table.tableName
	require_view_in_definer_view_access(catalog, schema, view)
}
__POLDRIX_OPA_POLICY_EOF__
mkdir -p './trino'
cat > './trino/check.rego' <<'__POLDRIX_OPA_POLICY_EOF__'
# Contains convenience wrappers around Lakekeeper functions and rules
# to reduce the number inputs required to call them
package trino

import data.configuration
import data.lakekeeper

catalog_config_by_name[catalog_name] := trino_catalog if {
	some trino_catalog in configuration.trino_catalog
	catalog_name := trino_catalog.name
}

# flatten properties by merging extra_properties into the main properties object
flatten_properties(properties) := flattened if {
	extra := object.get(properties, "extra_properties", {})
	base := object.remove(properties, ["extra_properties"])
	flattened := object.union(base, extra)
}

# Iceberg REST Namespaces are multi part identifiers (arrays).
# Trino schemas are strings separated by dots.
#
# Every check must name the namespace Trino's Iceberg REST catalog acts on, so
# `namespace_for_schema` is undefined when Trino or Lakekeeper would act on
# another name:
# - Trino drops empty parts and trims each part with Guava's
#   `CharMatcher.whitespace()`. A part must not be empty and must not begin or
#   end with a Unicode separator (`\p{Z}`), a control character (`\p{Cc}`) or
#   U+180E. This covers every character Guava trims and some it keeps.
# - The Iceberg REST client separates namespace parts with U+001F in the
#   request path, so a part must not contain U+001F.
# - Lakekeeper reads a '+' in a request path as a space, so a part must not
#   contain '+'.
namespace_for_schema(schema_name) := namespace_name if {
	namespace_name := split(schema_name, ".")
	every part in namespace_name {
		_is_canonical_namespace_part(part)
	}
}

_trimmed_part_pattern := `^[\p{Z}\p{Cc}\x{180E}]|[\p{Z}\p{Cc}\x{180E}]$`

_is_canonical_namespace_part(part) if {
	part != ""
	not regex.match(_trimmed_part_pattern, part)
	not contains(part, "\u001f")
	not contains(part, "+")
}

# Every check must name the table or view Trino acts on, so these table and view
# names are refused:
# - Lakekeeper reads a '+' in a request path as a space, so for a name with '+'
#   Trino would act on the name with a space.
# - Trino reads `$` and `@` in a name as part of a metadata table name (see
#   `is_metadata_table`). A metadata table is checked on its base table, whose
#   name has neither character.
# The rules for `CreateTable` and `CreateView` apply this to the name of the new
# table or view, and the rename rules to the new name. The name of a new child
# namespace is checked by `namespace_for_schema`.
is_canonical_tabular_name(name) if {
	name != ""
	not contains(name, "+")
	not contains(name, "$")
	not contains(name, "@")
}

parent_schema(schema_name) := parent_schema if {
	namespace_name := namespace_for_schema(schema_name)
	parent_namespace := array.slice(namespace_name, 0, count(namespace_name) - 1)
	parent_schema := concat(".", parent_namespace)
}

require_catalog_access_simple(catalog_name, action) if {
	trino_catalog := catalog_config_by_name[catalog_name]
	lakekeeper.require_warehouse_access_simple(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		lakekeeper_user_id,
		action,
	)
}

require_catalog_create_namespace_access(catalog_name, properties, name) if {
	trino_catalog := catalog_config_by_name[catalog_name]
	lakekeeper.require_warehouse_create_namespace_access(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		lakekeeper_user_id,
		properties,
		name,
	)
}

require_schema_access_simple(catalog_name, schema_name, action) if {
	trino_catalog := catalog_config_by_name[catalog_name]
	namespace_name := namespace_for_schema(schema_name)
	lakekeeper.require_namespace_access_simple(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		namespace_name,
		lakekeeper_user_id,
		action,
	)
}

# Trino's `DropSchema` request does not say whether the statement has
# `CASCADE`. With `CASCADE`, Trino drops and purges every table and view in the
# schema without checking each of them. The check describes this case for every
# drop: `recursive` and `purge`.
require_schema_access_drop(catalog_name, schema_name) if {
	trino_catalog := catalog_config_by_name[catalog_name]
	lakekeeper.require_namespace_access(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		namespace_for_schema(schema_name),
		lakekeeper_user_id,
		{"action": "delete", "recursive": true, "purge": true},
	)
}

require_schema_access_create(catalog_name, schema_name, action, properties, name) if {
	trino_catalog := catalog_config_by_name[catalog_name]
	namespace_name := namespace_for_schema(schema_name)
	lakekeeper.require_namespace_access_create(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		namespace_name,
		lakekeeper_user_id,
		action,
		properties,
		name,
	)
}

# Not used yet
require_schema_access_update_properties(catalog_name, schema_name, removed_properties, updated_properties) if {
	trino_catalog := catalog_config_by_name[catalog_name]
	namespace_name := namespace_for_schema(schema_name)
	lakekeeper.require_namespace_access_update_properties(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		namespace_name,
		lakekeeper_user_id,
		removed_properties,
		updated_properties,
	)
}

require_table_access_simple(catalog_name, schema_name, table_name, action) if {
	is_canonical_tabular_name(table_name)
	trino_catalog := catalog_config_by_name[catalog_name]
	namespace_name := namespace_for_schema(schema_name)
	lakekeeper.require_table_access_simple(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		namespace_name,
		table_name,
		lakekeeper_user_id,
		action,
	)
}

# Trino drops a table through the Iceberg REST catalog with
# `purgeRequested=true`, so the check describes a drop with purge, as
# Lakekeeper authorizes it.
require_table_access_drop(catalog_name, schema_name, table_name) if {
	is_canonical_tabular_name(table_name)
	trino_catalog := catalog_config_by_name[catalog_name]
	lakekeeper.require_table_access(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		namespace_for_schema(schema_name),
		table_name,
		lakekeeper_user_id,
		{"action": "drop", "purge": true},
	)
}

require_table_access_commit(catalog_name, schema_name, table_name, updated_properties, removed_properties) if {
	is_canonical_tabular_name(table_name)
	trino_catalog := catalog_config_by_name[catalog_name]
	namespace_name := namespace_for_schema(schema_name)
	lakekeeper.require_table_access_commit(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		namespace_name,
		table_name,
		lakekeeper_user_id,
		updated_properties,
		removed_properties,
	)
}

require_view_access_simple(catalog_name, schema_name, view_name, action) if {
	is_canonical_tabular_name(view_name)
	trino_catalog := catalog_config_by_name[catalog_name]
	namespace_name := namespace_for_schema(schema_name)
	lakekeeper.require_view_access_simple(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		namespace_name,
		view_name,
		lakekeeper_user_id,
		action,
	)
}

require_view_in_definer_view_access(catalog_name, schema_name, view_name) if {
	is_canonical_tabular_name(view_name)
	trino_catalog := catalog_config_by_name[catalog_name]
	lakekeeper.require_view_in_definer_view_access(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		namespace_for_schema(schema_name),
		view_name,
		lakekeeper_user_id,
	)
}

# Trino drops a view through the Iceberg REST catalog without
# `purgeRequested`, and Lakekeeper then drops with purge. The check describes
# the drop as Lakekeeper authorizes it.
require_view_access_drop(catalog_name, schema_name, view_name) if {
	is_canonical_tabular_name(view_name)
	trino_catalog := catalog_config_by_name[catalog_name]
	lakekeeper.require_view_access(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		namespace_for_schema(schema_name),
		view_name,
		lakekeeper_user_id,
		{"action": "drop", "purge": true},
	)
}

# A rename into another schema moves the table or view: it also needs `move` on
# the source and `accept_moved_tabular` on the target schema. `kind` is "table"
# or "view". A rename into another catalog is refused.
require_rename_target_access(_, source_catalog, source_schema, _, target_catalog, target_schema) if {
	source_catalog == target_catalog
	source_schema == target_schema
}

require_rename_target_access(kind, source_catalog, source_schema, name, target_catalog, target_schema) if {
	source_catalog == target_catalog
	source_schema != target_schema
	is_canonical_tabular_name(name)
	trino_catalog := catalog_config_by_name[source_catalog]
	lakekeeper.require_tabular_move_access(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		kind,
		namespace_for_schema(source_schema),
		name,
		namespace_for_schema(target_schema),
		lakekeeper_user_id,
	)
}

# Trino asks the same `CreateTable` for `CREATE TABLE` and for
# `CREATE OR REPLACE TABLE`, which replaces a table that already has the name.
# So creating a table also needs `commit` on a live table with that name.
require_table_replace_access(catalog_name, schema_name, table_name, updated_properties) if {
	is_canonical_tabular_name(table_name)
	trino_catalog := catalog_config_by_name[catalog_name]
	lakekeeper.require_table_replace_access(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		namespace_for_schema(schema_name),
		table_name,
		lakekeeper_user_id,
		updated_properties,
	)
}

# The same holds for `CreateView` and `CREATE OR REPLACE VIEW`: creating a view
# also needs Lakekeeper to allow replacing a live view with that name. That is
# `commit`, and for a view that runs as another user also
# `change_security_mode`.
require_view_replace_access(catalog_name, schema_name, view_name) if {
	is_canonical_tabular_name(view_name)
	trino_catalog := catalog_config_by_name[catalog_name]
	lakekeeper.require_view_replace_access(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		namespace_for_schema(schema_name),
		view_name,
		lakekeeper_user_id,
	)
}

# Trino before 484 reads a view with a metadata table name, such as
# `orders$files`, if it does not find the base table while it plans the query,
# or if it does not know the type (`$all_manifests` before 467, `$entries` and
# `$all_entries` before 469). Trino asks for this check after it planned the
# query, so the base table can exist by then. On older or unknown Trino
# versions, reading a metadata table also needs `select` on a live view with
# this name, if one exists. Trino 484 and later never read such a view.
require_metadata_table_view_access(_, _, _) if {
	_trino_reads_metadata_tables_before_views
}

require_metadata_table_view_access(catalog_name, schema_name, name) if {
	not _trino_reads_metadata_tables_before_views
	_require_view_select_access_if_exists(catalog_name, schema_name, name)
}

_require_view_select_access_if_exists(catalog_name, schema_name, name) if {
	is_metadata_table(name)
	trino_catalog := catalog_config_by_name[catalog_name]
	lakekeeper.require_view_select_access_if_exists(
		trino_catalog.lakekeeper_id,
		trino_catalog.lakekeeper_warehouse,
		namespace_for_schema(schema_name),
		name,
		lakekeeper_user_id,
	)
}

# The Trino version is the leading number of `softwareStack.trinoVersion`, for
# example 484 for "484-SNAPSHOT" or 476 for "476-e.1". A version without a
# leading number counts as older than 484.
_trino_reads_metadata_tables_before_views if {
	version := regex.find_all_string_submatch_n(`^([0-9]+)`, input.context.softwareStack.trinoVersion, 1)
	to_number(version[0][1]) >= 484
}

child_schema_name(schema_name) := child_name if {
	parts := namespace_for_schema(schema_name)
	child_name := parts[count(parts) - 1]
}

# Trino's Iceberg connector reads `<table>$<type>` as the metadata table `<type>`
# of the table `<table>`. Trino before 484 can read a view with this name (see
# `require_metadata_table_view_access`). The pattern is
# `IcebergTableName.TABLE_PATTERN` of Trino 484: the base name has neither `$`
# nor `@`. The type is one of Trino's `TableType` except `DATA` and
# `MATERIALIZED_VIEW_STORAGE`, because Trino's REST catalog has no materialized
# views. Java's `(?i)` ignores only ASCII case, so the type must be ASCII before
# it is compared in lower case. `allow_table_metadata_read` checks the base
# table. Table and view rules refuse every name with `$` or `@` (see
# `is_canonical_tabular_name`), so a type that is not listed here, also one that
# a later Trino version adds, is denied, not checked on another object.
_metadata_table_types := {
	"history", "metadata_log_entries", "snapshots", "all_manifests", "manifests",
	"partitions", "files", "all_entries", "entries", "properties", "refs",
}

is_metadata_table(table_name) if {
	regex.match(`^[^$@]+\$[A-Za-z_]+$`, table_name)
	lower(split(table_name, "$")[1]) in _metadata_table_types
} else := false

split_metadata_table_name(table_name) := base_table_name if {
	is_metadata_table(table_name)
	base_table_name := split(table_name, "$")[0]
}

# The type of a metadata table in lower case, for example `files` for `orders$FILES`.
metadata_table_type(table_name) := lower(split(table_name, "$")[1]) if {
	is_metadata_table(table_name)
}
__POLDRIX_OPA_POLICY_EOF__
mkdir -p './trino'
cat > './trino/check_batch.rego' <<'__POLDRIX_OPA_POLICY_EOF__'
# Optimized batch filtering for Lakekeeper-managed catalogs.
# Instead of calling `allow` per resource (which makes 1+ HTTP calls each),
# this collects all checks into a single Lakekeeper batch-check HTTP request.
#
# Fast path: when the principal has `list_everything` on the warehouse or on
# individual namespaces, the per-table batch-check is skipped entirely for the
# covered resources. The coarse check is cached per-query (via the queryId
# salt on the cached batch-check helper), so queries that fan out across many
# tables (information_schema, SHOW TABLES, etc.) only pay the cost once per
# query.
package trino

import data.lakekeeper

# Lakekeeper action for each Trino batch operation
_batch_lakekeeper_actions := {
	"FilterTables": "get_metadata",
	"FilterColumns": "get_metadata",
	"SelectFromColumns": "read_data",
}

# Cache TTL for broad-access (list_everything) checks. Short enough to respect
# permission revocations quickly; the cache is also keyed per queryId so the
# practical staleness window is bounded by the duration of one query.
_broad_access_cache_secs := 30

# Request ID forwarded to Lakekeeper as X-Request-ID on broad-access probes.
# Uses the Trino queryId so each new query re-probes once (all waves share
# the result), and Lakekeeper's audit/trace logs correlate to the query.
# Falls back to empty string if queryId is absent — broad-access probes
# then share a cache key across queries (acceptable fallback, not expected
# from Trino).
_broad_access_request_id := object.get(input.context, "queryId", "")

# Schemas always use the fast path: Lakekeeper itself lists every namespace of a
# warehouse to a caller allowed `list_everything` on it. Tables and views use it
# unless `list_everything_grants_tabular_metadata` is false for the instance.
_fast_path_enabled(_) if input.action.operation == "FilterSchemas"

_fast_path_enabled(lakekeeper_id) if {
	object.get(lakekeeper.config_by_id[lakekeeper_id], "list_everything_grants_tabular_metadata", true) == true
}

# --- Fast path: warehouse-level `list_everything` ---
#
# Short-circuits FilterTables/FilterColumns/FilterSchemas. SelectFromColumns
# needs `read_data`, which `list_everything` never implies, and must stay on
# the slow path.
_warehouse_broad contains catalog_name if {
	some catalog_name in _managed_catalog_names
	trino_catalog := catalog_config_by_name[catalog_name]
	_fast_path_enabled(trino_catalog.lakekeeper_id)
	warehouse_id := lakekeeper.warehouse_id_for_name(trino_catalog.lakekeeper_id, trino_catalog.lakekeeper_warehouse)
	check := lakekeeper.build_warehouse_check(warehouse_id, lakekeeper_user_id, "list_everything")
	results := lakekeeper.batch_check_results_cached(
		trino_catalog.lakekeeper_id,
		[check],
		_broad_access_request_id,
		_broad_access_cache_secs,
	)
	results[0].allowed == true
}

# --- Fast path: namespace-level `list_everything` ---
#
# Only evaluated when the warehouse-level path doesn't apply. One cached
# batch-check per catalog containing all distinct namespaces in the batch.
# regal ignore:rule-length
_namespace_broad[catalog_name] := allowed_names if {
	some catalog_name in _managed_catalog_names
	not catalog_name in _warehouse_broad
	trino_catalog := catalog_config_by_name[catalog_name]
	_fast_path_enabled(trino_catalog.lakekeeper_id)
	warehouse_id := lakekeeper.warehouse_id_for_name(trino_catalog.lakekeeper_id, trino_catalog.lakekeeper_warehouse)
	schema_set := _distinct_schemas_for(catalog_name)
	count(schema_set) > 0

	# Sort the set into a deterministic list so `checks[i]` aligns with
	# `schema_names[i]` when mapping results back to allowed names. Every name
	# has a namespace (see `_distinct_schemas_for`), so none is skipped.
	schema_names := sort(schema_set)
	checks := [
	lakekeeper.build_namespace_check(warehouse_id, namespace_for_schema(name), lakekeeper_user_id, "list_everything") |
		some name in schema_names
	]
	results := lakekeeper.batch_check_results_cached(
		trino_catalog.lakekeeper_id,
		checks,
		_broad_access_request_id,
		_broad_access_cache_secs,
	)
	allowed_names := {name |
		some i, name in schema_names
		results[i].allowed == true
	}
}

# Helper: distinct schema names appearing in the batch for one catalog.
# Set comprehension dedups — a single FilterTables batch can contain thousands
# of rows sharing the same schema, and we want one namespace check per schema.
# Only resources whose names checks can use are included.
_distinct_schemas_for(catalog_name) := names if {
	input.action.operation in ["FilterTables", "FilterColumns", "SelectFromColumns"]
	names := {r.table.schemaName |
		some r in input.action.filterResources
		r.table.catalogName == catalog_name
		not r.table.schemaName in lakekeeper_system_schemas
		_is_canonical_table_resource(r)
	}
} else := names if {
	input.action.operation == "FilterSchemas"
	names := {r.schema.schemaName |
		some r in input.action.filterResources
		r.schema.catalogName == catalog_name
		not r.schema.schemaName in lakekeeper_system_schemas
		_is_canonical_schema_resource(r)
	}
} else := set()

# A resource is excluded from the Lakekeeper batch checks when a check cannot
# use its names as they are (see `namespace_for_schema` and
# `is_canonical_tabular_name`).
# Metadata tables are decided one by one in `main.rego`.
_is_canonical_table_resource(raw_resource) if {
	namespace_for_schema(raw_resource.table.schemaName)
	is_canonical_tabular_name(raw_resource.table.tableName)
}

_is_canonical_schema_resource(raw_resource) if {
	namespace_for_schema(raw_resource.schema.schemaName)
}

# Helper: does the fast path cover this table resource? Used to exclude
# such resources from the per-table slow path. Applies only to the describe-
# level operations — SelectFromColumns intentionally never hits this.
_fast_path_covers_table(raw_resource) if {
	input.action.operation in ["FilterTables", "FilterColumns"]
	raw_resource.table.catalogName in _warehouse_broad
}

_fast_path_covers_table(raw_resource) if {
	input.action.operation in ["FilterTables", "FilterColumns"]
	catalog := raw_resource.table.catalogName
	not catalog in _warehouse_broad
	raw_resource.table.schemaName in object.get(_namespace_broad, catalog, set())
}

# Helper: does the fast path cover this schema resource?
_fast_path_covers_schema(raw_resource) if {
	input.action.operation == "FilterSchemas"
	raw_resource.schema.catalogName in _warehouse_broad
}

_fast_path_covers_schema(raw_resource) if {
	input.action.operation == "FilterSchemas"
	catalog := raw_resource.schema.catalogName
	not catalog in _warehouse_broad
	raw_resource.schema.schemaName in object.get(_namespace_broad, catalog, set())
}

# _managed_catalog_names is defined in main.rego

# --- Table/View batch (slow path) ---

# Collect non-system-schema table resource indices for managed catalogs,
# excluding anything already covered by the fast path.
_lakekeeper_batch_table_indices contains i if {
	input.action.operation in ["FilterTables", "FilterColumns", "SelectFromColumns"]
	some i, raw_resource in input.action.filterResources
	raw_resource.table.catalogName in _managed_catalog_names
	not raw_resource.table.schemaName in lakekeeper_system_schemas
	_is_canonical_table_resource(raw_resource)
	not _fast_path_covers_table(raw_resource)
}

# Build checks, execute batch-check, and return allowed indices per catalog.
# Each resource generates two checks (table + view) since Trino doesn't distinguish.
# Checks are automatically chunked to stay within Lakekeeper's batch-check limit.
# regal ignore:rule-length
_lakekeeper_batch_allowed[catalog_name] := allowed_indices if {
	input.action.operation in ["FilterTables", "FilterColumns", "SelectFromColumns"]
	some catalog_name in _managed_catalog_names
	action := _batch_lakekeeper_actions[input.action.operation]
	trino_catalog := catalog_config_by_name[catalog_name]
	warehouse_id := lakekeeper.warehouse_id_for_name(trino_catalog.lakekeeper_id, trino_catalog.lakekeeper_warehouse)

	# Build an ordered list of (index, resource) from the input array (deterministic order).
	# Sets are unordered in Rego, so we iterate the array directly to guarantee
	# that checks and ordered_indices are aligned. Every resource in
	# `_lakekeeper_batch_table_indices` has a namespace, so each yields two checks.
	catalog_resources := [{"idx": i, "res": raw_resource} |
		some i, raw_resource in input.action.filterResources
		i in _lakekeeper_batch_table_indices
		raw_resource.table.catalogName == catalog_name
	]

	checks := [check |
		some entry in catalog_resources
		namespace := namespace_for_schema(entry.res.table.schemaName)
		some check in [
			lakekeeper.build_table_check(warehouse_id, namespace, entry.res.table.tableName, lakekeeper_user_id, action),
			lakekeeper.build_view_check(warehouse_id, namespace, entry.res.table.tableName, lakekeeper_user_id, action),
		]
	]

	count(checks) > 0

	ordered_indices := [entry.idx |
		some entry in catalog_resources
		some _ in [0, 1] # two checks per resource (table + view)
	]

	results := lakekeeper.batch_check_results(trino_catalog.lakekeeper_id, checks)

	# A resource is allowed if ANY of its checks (table or view) returned true.
	# Each resource has two consecutive checks (table at j, view at j+1).
	allowed_indices := {idx |
		some j, idx in ordered_indices
		j % 2 == 0 # only process even positions (first of each pair)
		some type_offset in [0, 1]
		results[j + type_offset].allowed == true
	}
}

# --- Schema batch (slow path) ---

_lakekeeper_batch_schema_indices contains i if {
	input.action.operation == "FilterSchemas"
	some i, raw_resource in input.action.filterResources
	raw_resource.schema.catalogName in _managed_catalog_names
	not raw_resource.schema.schemaName in lakekeeper_system_schemas
	_is_canonical_schema_resource(raw_resource)
	not _fast_path_covers_schema(raw_resource)
}

# regal ignore:rule-length
_lakekeeper_batch_schema_allowed[catalog_name] := allowed_indices if {
	input.action.operation == "FilterSchemas"
	some catalog_name in _managed_catalog_names
	trino_catalog := catalog_config_by_name[catalog_name]
	warehouse_id := lakekeeper.warehouse_id_for_name(trino_catalog.lakekeeper_id, trino_catalog.lakekeeper_warehouse)

	catalog_resources := [{"idx": i, "res": raw_resource} |
		some i, raw_resource in input.action.filterResources
		i in _lakekeeper_batch_schema_indices
		raw_resource.schema.catalogName == catalog_name
	]

	checks := [check |
		some entry in catalog_resources
		namespace := namespace_for_schema(entry.res.schema.schemaName)
		check := lakekeeper.build_namespace_check(warehouse_id, namespace, lakekeeper_user_id, "get_metadata")
	]

	count(checks) > 0

	ordered_indices := [entry.idx |
		some entry in catalog_resources
	]

	results := lakekeeper.batch_check_results(trino_catalog.lakekeeper_id, checks)

	allowed_indices := {idx |
		some j, idx in ordered_indices
		results[j].allowed == true
	}
}

# --- Batch rules ---

# Slow-path results.
batch contains i if {
	some catalog_name in _managed_catalog_names
	some i in _lakekeeper_batch_allowed[catalog_name]
}

batch contains i if {
	some catalog_name in _managed_catalog_names
	some i in _lakekeeper_batch_schema_allowed[catalog_name]
}

# Fast-path: warehouse-level broad access → allow all qualifying table indices.
batch contains i if {
	input.action.operation in ["FilterTables", "FilterColumns"]
	some i, raw_resource in input.action.filterResources
	raw_resource.table.catalogName in _warehouse_broad
	not raw_resource.table.schemaName in lakekeeper_system_schemas
	_is_canonical_table_resource(raw_resource)
}

# Fast-path: namespace-level broad access → allow table indices in those namespaces.
batch contains i if {
	input.action.operation in ["FilterTables", "FilterColumns"]
	some i, raw_resource in input.action.filterResources
	catalog := raw_resource.table.catalogName
	not catalog in _warehouse_broad
	not raw_resource.table.schemaName in lakekeeper_system_schemas
	_is_canonical_table_resource(raw_resource)
	raw_resource.table.schemaName in object.get(_namespace_broad, catalog, set())
}

# Fast-path for FilterSchemas: warehouse broad → all schema indices.
batch contains i if {
	input.action.operation == "FilterSchemas"
	some i, raw_resource in input.action.filterResources
	raw_resource.schema.catalogName in _warehouse_broad
	not raw_resource.schema.schemaName in lakekeeper_system_schemas
	_is_canonical_schema_resource(raw_resource)
}

# Fast-path for FilterSchemas: namespace broad → matching schema indices.
batch contains i if {
	input.action.operation == "FilterSchemas"
	some i, raw_resource in input.action.filterResources
	catalog := raw_resource.schema.catalogName
	not catalog in _warehouse_broad
	not raw_resource.schema.schemaName in lakekeeper_system_schemas
	_is_canonical_schema_resource(raw_resource)
	raw_resource.schema.schemaName in object.get(_namespace_broad, catalog, set())
}

# FilterColumns with a single table + columns array on a managed catalog:
# Lakekeeper authorizes at table level, so we check the table once via the
# batch path and return all column indices if allowed — no per-column evaluation.
batch contains i if {
	input.action.operation == "FilterColumns"
	count(input.action.filterResources) == 1
	raw_resource := input.action.filterResources[0]
	count(raw_resource.table.columns) > 0
	raw_resource.table.catalogName in _managed_catalog_names
	not raw_resource.table.schemaName in lakekeeper_system_schemas
	_is_canonical_table_resource(raw_resource)
	_single_table_filter_columns_allowed(raw_resource)
	some i in numbers.range(0, count(raw_resource.table.columns) - 1)
}

# Single-resource FilterColumns is allowed if any of the paths say so.
_single_table_filter_columns_allowed(raw_resource) if {
	raw_resource.table.catalogName in _warehouse_broad
}

_single_table_filter_columns_allowed(raw_resource) if {
	catalog := raw_resource.table.catalogName
	raw_resource.table.schemaName in object.get(_namespace_broad, catalog, set())
}

_single_table_filter_columns_allowed(raw_resource) if {
	0 in _lakekeeper_batch_allowed[raw_resource.table.catalogName]
}
__POLDRIX_OPA_POLICY_EOF__
mkdir -p './trino'
cat > './trino/main.rego' <<'__POLDRIX_OPA_POLICY_EOF__'
package trino

import data.configuration

# METADATA
# entrypoint: true
default allow := false

default allow_managed := false

default allow_unmanaged := false

# Blanket allow for unmanaged catalogs when enabled via env var or configuration.
# This is useful when Trino has multiple authorizers and this OPA bridge
# should not block access to catalogs managed by other authorizers.
# It leaves out reads inside a DEFINER view (`CreateViewWithSelectFromColumns`):
# the bridge cannot find out whether such an object is a view without an owner,
# which Trino would run with the DEFINER view owner's rights.
allow_unmanaged if {
	configuration.trino_allow_unmanaged_catalogs == true
	_blanket_allowed_operation
	_resource_catalog_name
	not _resource_catalog_name in _managed_catalog_names
}

_blanket_allowed_operation if {
	input.action.operation != "CreateViewWithSelectFromColumns"
}

# Trino's built-in `system` catalog cannot hold views.
_blanket_allowed_operation if {
	input.action.resource.table.catalogName == "system"
}

# Extract catalog name from the current resource (works for all resource types)
_resource_catalog_name := input.action.resource.catalog.name
_resource_catalog_name := input.action.resource.table.catalogName
_resource_catalog_name := input.action.resource.schema.catalogName
_resource_catalog_name := input.action.resource.function.catalogName

# Pre-compute managed catalog names (evaluated once)
_managed_catalog_names contains cat.name if {
	some cat in configuration.trino_catalog
}

# --- allow rules ---

# Default access (system catalog, ExecuteQuery, etc.) - always applies
# regal ignore:messy-rule
allow if {
	allow_default_access
}

# Managed catalog rules (Lakekeeper)
allow if {
	allow_catalog
}

allow if {
	allow_schema
}

allow if {
	allow_table
}

allow if {
	allow_view
}

# Extension point for managed catalogs.
# Create policies/trino/allow_managed.rego with rules that set allow_managed to true.
allow if {
	allow_managed
}

# Extension point for catalogs not listed in configuration.trino_catalog.
# Create policies/trino/allow_unmanaged.rego with rules that set allow_unmanaged to true.
# When TRINO_ALLOW_UNMANAGED_CATALOGS=true, all access to unmanaged catalogs is permitted.
allow if {
	allow_unmanaged
}

# --- batch rules ---

# Operations with dedicated batch handling via check_batch.rego
_batch_operations := {"FilterTables", "FilterColumns", "SelectFromColumns", "FilterSchemas"}

# Extract catalog name from a batch resource
_batch_resource_catalog(raw_resource) := raw_resource.table.catalogName
_batch_resource_catalog(raw_resource) := raw_resource.schema.catalogName
_batch_resource_catalog(raw_resource) := raw_resource.catalog.name

# Extract schema name from a batch resource
_batch_resource_schema(raw_resource) := raw_resource.table.schemaName
_batch_resource_schema(raw_resource) := raw_resource.schema.schemaName

# Unique unmanaged catalog names in this batch request.
_batch_unmanaged_catalogs contains name if {
	some raw_resource in input.action.filterResources
	name := _batch_resource_catalog(raw_resource)
	not name in _managed_catalog_names
}

# Catalogs blanket-allowed via allow_unmanaged, evaluated once per unique
# catalog (not per resource). allow_unmanaged's decision depends on
# configuration.trino_allow_unmanaged_catalogs, the catalog name and the
# operation, which all resources of a batch share, so one evaluation per catalog
# suffices — avoids re-running the rule for every filterResource in a large batch.
_allowed_unmanaged_batch_catalogs contains catalog_name if {
	some catalog_name in _batch_unmanaged_catalogs
	representative := [r |
		some r in input.action.filterResources
		_batch_resource_catalog(r) == catalog_name
	][0]

	# regal ignore:with-outside-test-context
	allow_unmanaged with input.action.resource as representative
}

# Unmanaged catalogs allowed by allow_unmanaged: one membership check per resource.
batch contains i if {
	input.action.operation in _batch_operations
	some i, raw_resource in input.action.filterResources
	_batch_resource_catalog(raw_resource) in _allowed_unmanaged_batch_catalogs
}

# Unmanaged catalogs not blanket-allowed: fall back to per-resource
# allow_default_access (depends on operation/schema specifics like
# ExecuteQuery or information_schema, so can't be collapsed per-catalog).
batch contains i if {
	input.action.operation in _batch_operations
	some i, raw_resource in input.action.filterResources
	not _batch_resource_catalog(raw_resource) in _managed_catalog_names
	not _batch_resource_catalog(raw_resource) in _allowed_unmanaged_batch_catalogs

	# regal ignore:with-outside-test-context
	allow_default_access with input.action.resource as raw_resource
}

# System schema resources in managed catalogs still need per-resource evaluation
# (information_schema, schema_discovery, system are excluded from Lakekeeper batch)
batch contains i if {
	input.action.operation in _batch_operations
	some i, raw_resource in input.action.filterResources
	_batch_resource_catalog(raw_resource) in _managed_catalog_names
	_batch_resource_schema(raw_resource) in lakekeeper_system_schemas

	# regal ignore:with-outside-test-context
	allow with input.action.resource as raw_resource
}

# Metadata tables in managed catalogs are decided one by one: reading one is
# checked on its base table and, on Trino before 484, on a view with its name.
batch contains i if {
	input.action.operation in {"FilterTables", "FilterColumns", "SelectFromColumns"}
	some i, raw_resource in input.action.filterResources
	_batch_resource_catalog(raw_resource) in _managed_catalog_names
	not _batch_resource_schema(raw_resource) in lakekeeper_system_schemas
	is_metadata_table(raw_resource.table.tableName)

	# regal ignore:with-outside-test-context
	allow with input.action.resource as raw_resource
}

# Non-batch operations: per-resource allow evaluation as before
batch contains i if {
	not input.action.operation in _batch_operations
	some i, raw_resource in input.action.filterResources

	# regal ignore:with-outside-test-context
	allow with input.action.resource as raw_resource
}

# Corner case: filtering columns is done with a single table item, and many columns inside
# We cannot use our normal logic in other parts of the policy as they are based on sets
# and we need to retain order
batch contains i if {
	input.action.operation == "FilterColumns"
	count(input.action.filterResources) == 1
	raw_resource := input.action.filterResources[0]
	count(raw_resource.table.columns) > 0

	# Skip when check_batch.rego already handles this case (managed catalog,
	# non-system schema, non-metadata table). That rule short-circuits via
	# warehouse/namespace broad access or a single per-table batch-check —
	# running per-column `allow` here would duplicate Lakekeeper calls.
	not _single_filter_columns_handled_by_batch
	new_resources := [
	object.union(raw_resource, {"table": object.union(raw_resource.table, {"column": column_name})}) |
		some column_name in raw_resource.table.columns
	]
	some i, resource in new_resources

	# regal ignore:with-outside-test-context
	allow with input.action.resource as resource
}

# True when single-resource FilterColumns is fully handled by check_batch.rego,
# i.e. catalog is managed, schema is not a Lakekeeper system schema, and the
# table is not an iceberg metadata-table ($history, $snapshots, ...).
_single_filter_columns_handled_by_batch if {
	raw_resource := input.action.filterResources[0]
	raw_resource.table.catalogName in _managed_catalog_names
	not raw_resource.table.schemaName in lakekeeper_system_schemas
	not is_metadata_table(raw_resource.table.tableName)
}
__POLDRIX_OPA_POLICY_EOF__
mkdir -p './trino'
cat > './trino/user.rego' <<'__POLDRIX_OPA_POLICY_EOF__'
package trino

# regal ignore:rule-name-repeats-package
trino_user_id := input.context.identity.user
lakekeeper_user_id := concat("", ["oidc~", trino_user_id])
__POLDRIX_OPA_POLICY_EOF__

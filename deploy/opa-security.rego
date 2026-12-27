# Row and column security of lakehouse tables (Studio: tablesecurity.py writes data.poldrix.security). Added to
# Lakekeeper's policies by opa-policies.sh. Who a table limits: everyone it doesn't list as exempt.
package trino

_security_entry(t) := data.poldrix.security[t.catalogName][t.schemaName][split(t.tableName, "\u0024")[0]]

security_limited(t) if {
	e := _security_entry(t)
	not trino_user_id in e.exempt
}

_security_rights(t) := object.get(e.users, trino_user_id, e["default"]) if e := _security_entry(t)

# METADATA
# entrypoint: true
rowFilters contains {"expression": f} if {
	t := input.action.resource.table
	security_limited(t)
	not contains(t.tableName, "\u0024")
	some f in _security_rights(t).rows
}

# (metadata tables are refused anyway: allow_table.rego, patched)
rowFilters contains {"expression": "false"} if {
	t := input.action.resource.table
	security_limited(t)
	contains(t.tableName, "\u0024")
}

# (rights that can't be read: no rows)
rowFilters contains {"expression": "false"} if {
	t := input.action.resource.table
	security_limited(t)
	not _security_rights(t).rows
}

# A table with rules is renamed only to a name the rules are on already (Studio puts them there first:
# tablesecurity.rename_with_rules, schema moves, hand-overs); a plain ALTER TABLE … RENAME would leave the new name open.
# (opa-policies.sh adds `not rename_loses_rules` to Lakekeeper's allow_table_rename.)
rename_loses_rules if {
	input.action.operation == "RenameTable"
	_security_entry(input.action.resource.table)
	not _security_entry(input.action.targetResource.table)
}

# METADATA
# entrypoint: true
batchColumnMasks contains {"index": i, "viewExpression": {"expression": m}} if {
	some i, r in input.action.filterResources
	security_limited(r.column)
	m := _security_rights(r.column).masks[r.column.columnName]
}

# The two session settings a query may change, both about how it writes: the number of writers (one lets Studio's nightly compaction
# of a table with many partitions fit its memory; a query's memory limit holds whatever the number), and the rows in a file's block
# (Studio's compaction fits it to the notebooks' memory). See maintenance.maintain. Only for the workspaces' own identities, which
# the compaction runs as (data.poldrix.upkeep, written by Studio): nobody else needs them.
writes_as_upkeep if input.context.identity.user in object.get(data.poldrix, "upkeep", [])

allow_default_access if {
	writes_as_upkeep
	input.action.operation == "SetSystemSessionProperty"
	input.action.resource.systemSessionProperty.name == "task_max_writer_count"
}

allow_default_access if {
	writes_as_upkeep
	input.action.operation == "SetCatalogSessionProperty"
	input.action.resource.catalogSessionProperty.propertyName == "parquet_writer_row_group_max_row_count"
}

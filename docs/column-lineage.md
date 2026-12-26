# Column-Level Lineage & Upstream Schema Blast-Radius (`poldrix impact`)

When an application or ETL migration drops, renames, or retypes a column, `poldrix impact` traces its downstream blast radius across:

1. **Materialized Lake Views** (multi-hop Trino & Spark SQL ASTs, CTEs, aliases, and wildcards)
2. **OpenLineage Table Consumers** (notebooks, Spark, and PyIceberg writes)
3. **Semantic Models** (measures, dimensions, and join relationships)
4. **Published Data Products** (contract impact and certification status)
5. **Data Quality Checks** (column, `WHERE`, and expression rules)
6. **Data Agents** (direct tables and linked semantic models)

A column counts as used when a view shows it, and also when it only filters, joins, groups or sorts by it (kind `filter`,
on the view as a whole). The severity counts everything that depends on the column; things in workspaces you can't open
are left out by name and given as a number (`hidden`). What it can't follow, it says: views whose SQL couldn't be read and
notebooks count as table-level consumers ("review"), and code outside Poldrix isn't seen at all.

## CLI Usage

```bash
# Download the single-file CLI from your Studio instance
curl -fsSL https://<your-domain>/api/cli/poldrix.py -o poldrix && chmod +x poldrix

# Check a single column before merging a database migration
./poldrix impact sales.bronze.orders.amount

# Emit a PR-ready Markdown table and fail CI (exit code 2) on breaking contract impact
./poldrix impact sales.bronze.orders.amount --markdown --fail-on-breaking
```

## GitHub Actions PR Gate Example

```yaml
name: Poldrix Schema Impact Check
on: [pull_request]
jobs:
  schema-impact:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: Check downstream analytics blast radius
        env:
          POLDRIX_URL: ${{ secrets.POLDRIX_URL }}
          POLDRIX_TOKEN: ${{ secrets.POLDRIX_TOKEN }}
        run: |
          curl -fsSL "$POLDRIX_URL/api/cli/poldrix.py" -o poldrix.py
          python3 poldrix.py impact sales.bronze.orders.amount --markdown --fail-on-breaking
```

## REST & MCP Endpoints

- **MCP tools:** `column_impact(target, max_depth=10)` and `column_lineage(target, max_depth=10)`
- **REST API:** `POST /api/rest/column_impact` and `POST /api/rest/column_lineage`

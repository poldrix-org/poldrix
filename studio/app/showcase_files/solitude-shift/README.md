# The Solitude Shift

How many waking hours Americans of each age spend alone, from two decades of time diaries. 252 thousand diaries, 31 MB to download.

**Source:** [U.S. Bureau of Labor Statistics, American Time Use Survey](https://www.bls.gov/tus/datafiles-0324.htm), Public domain. Keep this credit when you show the charts.

**In Studio:** Tours > Showcases > Import. It makes a workspace of your own, loads the data from the source and opens the report.

**With an AI agent** connected to Poldrix's MCP server: `import_showcase(slug="solitude-shift")`, then `get_run` until the run is done. Or ask: "Import the The Solitude Shift showcase and tell me what stands out."

| What | Where |
|---|---|
| Pipeline | [`pipelines/pl_bronze_atus.json`](pipelines/pl_bronze_atus.json) |
| Notebook | [`notebooks/ingest_bls_atus_solitude.ipynb`](notebooks/ingest_bls_atus_solitude.ipynb) |
| Table `bls_atus.atus.solitude_age_year` | [`tables/bls_atus.atus.solitude_age_year.sql`](tables/bls_atus.atus.solitude_age_year.sql) |
| Table `bls_atus.atus.solitude_trends` | [`tables/bls_atus.atus.solitude_trends.sql`](tables/bls_atus.atus.solitude_trends.sql) |
| Report | [`reports/`](reports/) |

These are a workspace's own files, as Poldrix keeps them in Git: linking a workspace to a repository with this folder works too.

# Book the 6 AM Flight

When U.S. flights run late, by month and departure hour, and how one late plane delays the next. 7 million rows, 340 MB to download.

**Source:** [U.S. Bureau of Transportation Statistics, On-Time Performance](https://www.transtats.bts.gov/), Public domain. Keep this credit when you show the charts.

**In Studio:** Tours > Showcases > Import. It makes a workspace of your own, loads the data from the source and opens the report.

**With an AI agent** connected to Poldrix's MCP server: `import_showcase(slug="book-the-6-am-flight")`, then `get_run` until the run is done. Or ask: "Import the Book the 6 AM Flight showcase and tell me what stands out."

| What | Where |
|---|---|
| Pipeline | [`pipelines/pl_bronze_bts.json`](pipelines/pl_bronze_bts.json) |
| Notebook | [`notebooks/ingest_bts_flights_2025.ipynb`](notebooks/ingest_bts_flights_2025.ipynb) |
| Table `bts_flights.bts.carrier_summary` | [`tables/bts_flights.bts.carrier_summary.sql`](tables/bts_flights.bts.carrier_summary.sql) |
| Table `bts_flights.bts.delay_by_month_hour` | [`tables/bts_flights.bts.delay_by_month_hour.sql`](tables/bts_flights.bts.delay_by_month_hour.sql) |
| Table `bts_flights.bts.delay_causes_by_hour` | [`tables/bts_flights.bts.delay_causes_by_hour.sql`](tables/bts_flights.bts.delay_causes_by_hour.sql) |
| Report | [`reports/`](reports/) |

These are a workspace's own files, as Poldrix keeps them in Git: linking a workspace to a repository with this folder works too.

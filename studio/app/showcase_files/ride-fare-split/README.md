# Where Your Uber & Lyft Fare Goes

What riders pay and what drivers get, for every app-hailed ride in New York City in 2025. 243 million rows, 5.6 GB to download, best on a server with 32 GB of memory.

**Source:** [NYC Taxi & Limousine Commission, High Volume For-Hire Vehicle trips](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), NYC.gov terms of use. Keep this credit when you show the charts.

**In Studio:** Tours > Showcases > Import. It makes a workspace of your own, loads the data from the source and opens the report.

**With an AI agent** connected to Poldrix's MCP server: `import_showcase(slug="ride-fare-split")`, then `get_run` until the run is done. Or ask: "Import the Where Your Uber & Lyft Fare Goes showcase and tell me what stands out."

| What | Where |
|---|---|
| Pipeline | [`pipelines/pl_bronze_tlc.json`](pipelines/pl_bronze_tlc.json) |
| Notebook | [`notebooks/ingest_nyc_tlc_2025.ipynb`](notebooks/ingest_nyc_tlc_2025.ipynb) |
| Table `nyc_rides.tlc.fare_split_monthly` | [`tables/nyc_rides.tlc.fare_split_monthly.sql`](tables/nyc_rides.tlc.fare_split_monthly.sql) |
| Table `nyc_rides.tlc.hourly_surge_profile` | [`tables/nyc_rides.tlc.hourly_surge_profile.sql`](tables/nyc_rides.tlc.hourly_surge_profile.sql) |
| Table `nyc_rides.tlc.monthly_economics` | [`tables/nyc_rides.tlc.monthly_economics.sql`](tables/nyc_rides.tlc.monthly_economics.sql) |
| Report | [`reports/`](reports/) |

These are a workspace's own files, as Poldrix keeps them in Git: linking a workspace to a repository with this folder works too.

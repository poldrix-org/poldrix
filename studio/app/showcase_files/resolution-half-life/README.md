# Half-Life of New Year's Resolutions

Which good intentions fade by February, told by five years of Wikipedia page views. 44 thousand rows, 3 MB to download.

**Source:** [Wikimedia Pageviews API](https://wikimedia.org/api/rest_v1/), CC0. Keep this credit when you show the charts.

**In Studio:** Tours > Showcases > Import. It makes a workspace of your own, loads the data from the source and opens the report.

**With an AI agent** connected to Poldrix's MCP server: `import_showcase(slug="resolution-half-life")`, then `get_run` until the run is done. Or ask: "Import the Half-Life of New Year's Resolutions showcase and tell me what stands out."

| What | Where |
|---|---|
| Pipeline | [`pipelines/pl_bronze_wiki.json`](pipelines/pl_bronze_wiki.json) |
| Notebook | [`notebooks/ingest_wiki_resolutions.ipynb`](notebooks/ingest_wiki_resolutions.ipynb) |
| Table `wiki_resolutions.wiki.daily_pageviews` | [`tables/wiki_resolutions.wiki.daily_pageviews.sql`](tables/wiki_resolutions.wiki.daily_pageviews.sql) |
| Table `wiki_resolutions.wiki.jan_mar_decay` | [`tables/wiki_resolutions.wiki.jan_mar_decay.sql`](tables/wiki_resolutions.wiki.jan_mar_decay.sql) |
| Table `wiki_resolutions.wiki.weekly_zscore` | [`tables/wiki_resolutions.wiki.weekly_zscore.sql`](tables/wiki_resolutions.wiki.weekly_zscore.sql) |
| Report | [`reports/`](reports/) |

These are a workspace's own files, as Poldrix keeps them in Git: linking a workspace to a repository with this folder works too.

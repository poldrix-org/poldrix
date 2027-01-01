# Orbital Chokepoint

Every object tracked in orbit since 1957, and how crowded each altitude has become. 69 thousand rows, 32 MB to download.

**Source:** [Jonathan McDowell's General Catalog of Artificial Space Objects](https://planet4589.org/space/gcat/), CC BY 4.0. Keep this credit when you show the charts.

**In Studio:** Tours > Showcases > Import. It makes a workspace of your own, loads the data from the source and opens the report.

**With an AI agent** connected to Poldrix's MCP server: `import_showcase(slug="orbital-chokepoint")`, then `get_run` until the run is done. Or ask: "Import the Orbital Chokepoint showcase and tell me what stands out."

| What | Where |
|---|---|
| Pipeline | [`pipelines/pl_bronze_gcat.json`](pipelines/pl_bronze_gcat.json) |
| Notebook | [`notebooks/nb_bronze_gcat.ipynb`](notebooks/nb_bronze_gcat.ipynb) |
| Table `orbital_catalog.bronze_gcat.currentcat` | [`tables/orbital_catalog.bronze_gcat.currentcat.sql`](tables/orbital_catalog.bronze_gcat.currentcat.sql) |
| Table `orbital_catalog.bronze_gcat.satcat` | [`tables/orbital_catalog.bronze_gcat.satcat.sql`](tables/orbital_catalog.bronze_gcat.satcat.sql) |
| Table `orbital_catalog.gold_orbital.objects` | [`tables/orbital_catalog.gold_orbital.objects.sql`](tables/orbital_catalog.gold_orbital.objects.sql) |
| Report | [`reports/`](reports/) |

These are a workspace's own files, as Poldrix keeps them in Git: linking a workspace to a repository with this folder works too.

# Global Grid Rewiring

The 30 largest power grids and how far each moved to clean electricity between 2015 and 2025. Over 100 thousand rows, 25 MB to download.

**Source:** [Ember, Yearly Electricity Data](https://ember-energy.org/data/yearly-electricity-data/), CC BY 4.0. Keep this credit when you show the charts.

**In Studio:** Tours > Showcases > Import. It makes a workspace of your own, loads the data from the source and opens the report.

**With an AI agent** connected to Poldrix's MCP server: `import_showcase(slug="global-grid-rewiring")`, then `get_run` until the run is done. Or ask: "Import the Global Grid Rewiring showcase and tell me what stands out."

| What | Where |
|---|---|
| Pipeline | [`pipelines/pl_bronze_ember.json`](pipelines/pl_bronze_ember.json) |
| Table `ember_energy.bronze_ember.generation_yearly` | [`tables/ember_energy.bronze_ember.generation_yearly.sql`](tables/ember_energy.bronze_ember.generation_yearly.sql) |
| Table `ember_energy.gold_ember.grid_shift_2015_2025` | [`tables/ember_energy.gold_ember.grid_shift_2015_2025.sql`](tables/ember_energy.gold_ember.grid_shift_2015_2025.sql) |
| Table `ember_energy.gold_ember.world_power_mix` | [`tables/ember_energy.gold_ember.world_power_mix.sql`](tables/ember_energy.gold_ember.world_power_mix.sql) |
| Report | [`reports/`](reports/) |

These are a workspace's own files, as Poldrix keeps them in Git: linking a workspace to a repository with this folder works too.

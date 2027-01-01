# Showcases

Six finished examples on public data, each with its pipeline, tables, quality checks and report. Import one in Studio (Tours > Showcases)
or through the MCP server (`list_showcases`, `import_showcase`). Nothing is bundled: the data comes from its public source, in full.

| Showcase | Size | Source and license |
|---|---|---|
| [Orbital Chokepoint](../../studio/app/showcase_files/orbital-chokepoint/) | 69 thousand rows, light | [Jonathan McDowell's General Catalog of Artificial Space Objects](https://planet4589.org/space/gcat/), CC BY 4.0 |
| [The Solitude Shift](../../studio/app/showcase_files/solitude-shift/) | 252 thousand diaries, light | [U.S. Bureau of Labor Statistics, American Time Use Survey](https://www.bls.gov/tus/datafiles-0324.htm), Public domain |
| [Half-Life of New Year's Resolutions](../../studio/app/showcase_files/resolution-half-life/) | 44 thousand rows, light | [Wikimedia Pageviews API](https://wikimedia.org/api/rest_v1/), CC0 |
| [Global Grid Rewiring](../../studio/app/showcase_files/global-grid-rewiring/) | Over 100 thousand rows, light | [Ember, Yearly Electricity Data](https://ember-energy.org/data/yearly-electricity-data/), CC BY 4.0 |
| [Book the 6 AM Flight](../../studio/app/showcase_files/book-the-6-am-flight/) | 7 million rows, medium | [U.S. Bureau of Transportation Statistics, On-Time Performance](https://www.transtats.bts.gov/), Public domain |
| [Where Your Uber & Lyft Fare Goes](../../studio/app/showcase_files/ride-fare-split/) | 243 million rows, heavy | [NYC Taxi & Limousine Commission, High Volume For-Hire Vehicle trips](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), NYC.gov terms of use |

The files are in `studio/app/showcase_files/`, because they ship inside Studio's image. On a closed network
(`POLDRIX_EXTERNAL_LINKS=off`) the gallery is hidden, as the sources can't be reached.

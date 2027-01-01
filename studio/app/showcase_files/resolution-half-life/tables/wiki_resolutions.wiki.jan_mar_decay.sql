-- table
CREATE TABLE wiki_resolutions.wiki.jan_mar_decay (
   day_of_year integer,
   day_label varchar,
   topic varchar,
   index_vs_median double
)
WITH (
   format = 'PARQUET'
)

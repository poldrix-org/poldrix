-- table
CREATE TABLE wiki_resolutions.wiki.weekly_zscore (
   topic varchar,
   week_label varchar,
   week_num integer,
   z_score double,
   jan_spike_rank double
)
WITH (
   format = 'PARQUET'
)

-- table
CREATE TABLE wiki_resolutions.wiki.daily_pageviews (
   topic varchar,
   category varchar,
   view_date varchar,
   year integer,
   month integer,
   day integer,
   week_num integer,
   day_of_year integer,
   views integer
)
WITH (
   format = 'PARQUET'
)

-- table
CREATE TABLE bts_flights.bts.delay_causes_by_hour (
   dep_hour integer,
   hour_label varchar,
   delay_cause varchar,
   delay_hours double,
   cause_share_pct double
)
WITH (
   format = 'PARQUET'
)

-- table
CREATE TABLE nyc_rides.tlc.fare_split_monthly (
   month varchar,
   fare_component varchar,
   avg_usd double
)
WITH (
   format = 'PARQUET'
)

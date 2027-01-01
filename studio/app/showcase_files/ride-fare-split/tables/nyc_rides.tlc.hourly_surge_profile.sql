-- table
CREATE TABLE nyc_rides.tlc.hourly_surge_profile (
   dow_num integer,
   day_name varchar,
   hour_num integer,
   hour_label varchar,
   trips bigint,
   avg_base_fare double,
   avg_driver_pay double,
   take_rate_pct double
)
WITH (
   format = 'PARQUET'
)

-- table
CREATE TABLE nyc_rides.tlc.monthly_economics (
   month varchar,
   month_num integer,
   platform varchar,
   trips bigint,
   avg_base_fare double,
   avg_driver_pay double,
   avg_platform_cut double,
   avg_fees_taxes double,
   avg_tips double,
   avg_rider_total double,
   take_rate_pct double,
   tip_rate_pct double
)
WITH (
   format = 'PARQUET'
)

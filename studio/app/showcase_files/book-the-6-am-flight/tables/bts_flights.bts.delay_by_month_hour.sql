-- table
CREATE TABLE bts_flights.bts.delay_by_month_hour (
   month_num integer,
   month_label varchar,
   dep_hour integer,
   hour_label varchar,
   flights integer,
   delayed_flights integer,
   delay_risk_pct double,
   avg_delay_min double
)
WITH (
   format = 'PARQUET'
)

-- table
CREATE TABLE bts_flights.bts.carrier_summary (
   carrier_code varchar,
   carrier_name varchar,
   flights integer,
   delay_risk_pct double,
   avg_delay_min double
)
WITH (
   format = 'PARQUET'
)

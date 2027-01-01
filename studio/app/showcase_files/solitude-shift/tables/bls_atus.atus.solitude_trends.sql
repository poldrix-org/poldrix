-- table
CREATE TABLE bls_atus.atus.solitude_trends (
   year integer,
   age_cohort varchar,
   hours_alone double,
   diaries integer
)
WITH (
   format = 'PARQUET'
)

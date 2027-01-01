-- table
CREATE TABLE bls_atus.atus.solitude_age_year (
   year integer,
   year_label varchar,
   age_idx integer,
   age_band varchar,
   hours_alone double,
   diaries integer
)
WITH (
   format = 'PARQUET'
)

-- table
CREATE TABLE orbital_catalog.bronze_gcat.currentcat (
   jcat varchar,
   status varchar,
   perigee_km double,
   apogee_km double
)
WITH (
   format = 'PARQUET'
)

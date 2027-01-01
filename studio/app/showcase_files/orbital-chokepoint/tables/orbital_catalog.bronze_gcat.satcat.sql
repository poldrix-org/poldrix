-- table
CREATE TABLE orbital_catalog.bronze_gcat.satcat (
   jcat varchar,
   satcat varchar,
   name varchar,
   object_type varchar,
   status varchar,
   active_flag varchar,
   state varchar,
   owner varchar,
   ldate_raw varchar,
   sdate_raw varchar,
   launch_year integer,
   launch_frac double,
   status_frac double,
   perigee_km double,
   apogee_km double,
   mass_kg double,
   dry_mass_kg double,
   total_mass_kg double,
   mass_flag varchar
)
WITH (
   format = 'PARQUET'
)

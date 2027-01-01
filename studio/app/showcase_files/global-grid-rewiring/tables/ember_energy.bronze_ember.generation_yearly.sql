-- table
CREATE TABLE ember_energy.bronze_ember.generation_yearly (
   area varchar,
   iso_3_code varchar,
   year bigint,
   area_type varchar,
   electricity_source varchar,
   is_aggregated_source boolean,
   generation_twh double,
   generation_yoy_change_twh double,
   generation_yoy_change double,
   share_of_generation double,
   share_of_generation_yoy_change_points double,
   capacity_gw double,
   emissions_mtco2e double,
   emissions_yoy_change_mtco2e double,
   emissions_yoy_change double,
   share_of_emissions double,
   emissions_intensity_gco2e_kwh double,
   continent varchar,
   ember_region varchar,
   eu_member boolean,
   oecd_member boolean,
   g20_member boolean,
   g7_member boolean,
   asean_member boolean
)
WITH (
   format = 'PARQUET'
)

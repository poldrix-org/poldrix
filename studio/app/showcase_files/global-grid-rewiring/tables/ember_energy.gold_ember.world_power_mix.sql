-- materialized lake view
-- dialect: trino
CREATE OR REPLACE MATERIALIZED LAKE VIEW gold_ember.world_power_mix
COMMENT 'Clean yearly power generation mix by area and source (Ember CC-BY-4.0)'
AS
SELECT
  area,
  iso_3_code AS iso3,
  area_type,
  CAST(year AS INTEGER) AS year,
  electricity_source AS source,
  generation_twh,
  share_of_generation AS share_pct,
  emissions_intensity_gco2e_kwh AS emissions_intensity,
  continent,
  g20_member AS is_g20
FROM ember_energy.bronze_ember.generation_yearly

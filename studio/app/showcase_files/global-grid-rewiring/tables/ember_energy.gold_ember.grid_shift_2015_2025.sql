-- materialized lake view
-- dialect: trino
CREATE OR REPLACE MATERIALIZED LAKE VIEW gold_ember.grid_shift_2015_2025
COMMENT 'Top 30 power grids by 2025 generation with 2015 vs 2025 Clean electricity share (Ember CC-BY-4.0)'
AS
WITH clean_by_yr AS (
  SELECT area, year, share_of_generation AS clean_pct
  FROM ember_energy.bronze_ember.generation_yearly
  WHERE area_type = 'Country or economy'
    AND electricity_source = 'Clean'
    AND year IN (2015, 2025)
    AND share_of_generation IS NOT NULL
),
tot_2025 AS (
  SELECT area, generation_twh AS generation_2025_twh
  FROM ember_energy.bronze_ember.generation_yearly
  WHERE area_type = 'Country or economy'
    AND electricity_source = 'Total generation'
    AND year = 2025
    AND generation_twh IS NOT NULL
),
joined AS (
  SELECT
    t.generation_2025_twh,
    CASE t.area
      WHEN 'United States of America' THEN 'United States'
      WHEN 'Russian Federation' THEN 'Russia'
      WHEN 'Viet Nam' THEN 'Vietnam'
      WHEN 'Iran (Islamic Republic of)' THEN 'Iran'
      WHEN 'Taiwan (Province of China)' THEN 'Taiwan'
      ELSE t.area
    END AS country,
    ROUND(c15.clean_pct, 1) AS clean_2015_pct,
    ROUND(c25.clean_pct, 1) AS clean_2025_pct,
    ROUND(c25.clean_pct - c15.clean_pct, 1) AS delta_pp,
    ROW_NUMBER() OVER (ORDER BY t.generation_2025_twh DESC) AS rn
  FROM tot_2025 t
  JOIN clean_by_yr c15 ON t.area = c15.area AND c15.year = 2015
  JOIN clean_by_yr c25 ON t.area = c25.area AND c25.year = 2025
)
SELECT generation_2025_twh, country, clean_2015_pct, clean_2025_pct, delta_pp
FROM joined
WHERE rn <= 30
ORDER BY clean_2025_pct DESC

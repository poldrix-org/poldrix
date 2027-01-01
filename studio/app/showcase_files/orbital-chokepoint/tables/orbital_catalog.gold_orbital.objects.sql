-- materialized lake view
-- dialect: trino
CREATE OR REPLACE MATERIALIZED LAKE VIEW gold_orbital.objects
COMMENT 'Every tracked orbital object (1957-2026) joined with live operational orbits and 4-tier classification (GCAT)'
AS
WITH cur AS (
  SELECT jcat, status, perigee_km, apogee_km
  FROM (
    SELECT jcat, status, perigee_km, apogee_km,
           ROW_NUMBER() OVER (PARTITION BY jcat ORDER BY jcat) AS rn
    FROM orbital_catalog.bronze_gcat.currentcat
  )
  WHERE rn = 1
)
SELECT
  s.jcat,
  s.satcat,
  s.name,
  s.object_type,
  CASE
    WHEN UPPER(COALESCE(s.object_type, '')) LIKE 'D%'
      OR UPPER(COALESCE(s.object_type, '')) LIKE 'C%'
      OR UPPER(COALESCE(s.object_type, '')) LIKE 'Z%' THEN 'Fragmentation & Debris'
    WHEN UPPER(COALESCE(s.object_type, '')) LIKE 'R%' THEN 'Derelict Rocket Bodies'
    WHEN UPPER(COALESCE(s.object_type, '')) LIKE 'P%'
      AND REGEXP_LIKE(COALESCE(s.name, ''), '(?i)(STARLINK|ONEWEB|KUIPER|QIANFAN|G60|GUOWANG|HULIANWANG|SPACEMOBILE|IRIDIUM NEXT)')
      THEN 'Megaconstellations'
    ELSE 'Other Satellites & Payloads'
  END AS category,
  COALESCE(c.status, s.status) AS status,
  (c.jcat IS NOT NULL) AS in_orbit,
  s.active_flag,
  s.state,
  s.owner,
  s.launch_year,
  CASE
    WHEN s.status_frac IS NOT NULL AND s.status_frac >= s.launch_frac THEN s.status_frac
    ELSE s.launch_frac
  END AS event_year,
  CASE WHEN c.jcat IS NOT NULL THEN c.perigee_km ELSE s.perigee_km END AS perigee_km,
  CASE WHEN c.jcat IS NOT NULL THEN c.apogee_km ELSE s.apogee_km END AS apogee_km,
  CASE
    WHEN (CASE WHEN c.jcat IS NOT NULL THEN c.perigee_km ELSE s.perigee_km END) IS NOT NULL
     AND (CASE WHEN c.jcat IS NOT NULL THEN c.apogee_km ELSE s.apogee_km END) IS NOT NULL
    THEN ROUND(((CASE WHEN c.jcat IS NOT NULL THEN c.perigee_km ELSE s.perigee_km END)
              + (CASE WHEN c.jcat IS NOT NULL THEN c.apogee_km ELSE s.apogee_km END)) / 2.0, 1)
    ELSE NULL
  END AS mean_alt_km,
  s.mass_kg,
  s.dry_mass_kg,
  s.total_mass_kg,
  (s.mass_kg IS NOT NULL AND s.mass_flag = '?') AS mass_estimated,
  (UPPER(COALESCE(s.object_type, '')) LIKE 'PH%') AS crewed
FROM orbital_catalog.bronze_gcat.satcat s
LEFT JOIN cur c ON s.jcat = c.jcat
WHERE s.launch_year IS NOT NULL

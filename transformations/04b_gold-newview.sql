CREATE OR REFRESH MATERIALIZED VIEW gold.encounters_by_member_county_asof AS
SELECT h.county                              AS member_county_at_service,
       date_trunc('MONTH', e.encounter_date) AS service_month,
       COUNT(*)                              AS encounters
FROM silver.encounters e
JOIN silver.members_history h
  ON  e.member_id = h.member_id
  AND e.encounter_date >= h.__START_AT
  AND (h.__END_AT IS NULL OR e.encounter_date < h.__END_AT)
GROUP BY ALL;
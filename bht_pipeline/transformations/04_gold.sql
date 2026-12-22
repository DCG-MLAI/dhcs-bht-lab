-- GOLD: a materialized view is recomputed from silver on every update,
-- so late-arriving rows on either side are picked up automatically.
CREATE OR REFRESH MATERIALIZED VIEW gold.encounters_by_member_county AS
SELECT m.county                              AS member_county,
       date_trunc('MONTH', e.encounter_date) AS service_month,
       e.service_category,
       COUNT(DISTINCT e.member_id)           AS members_served,
       COUNT(*)                              AS encounters,
       SUM(e.units)                          AS units
FROM silver.encounters e
JOIN silver.members_current m ON e.member_id = m.member_id
GROUP BY ALL;

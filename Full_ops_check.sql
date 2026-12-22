

-- Row rules (expectations)
-- PURPOSE: Show what each row rule did on each pipeline run.
-- failed_records means warned rows for warn rules, and dropped rows for DROP ROW rules.
SELECT ev.timestamp, e.dataset, e.name AS expectation, e.passed_records, e.failed_records
FROM (
  SELECT timestamp,
         from_json(details:flow_progress:data_quality:expectations,
           'array<struct<name:string,dataset:string,passed_records:long,failed_records:long>>') AS exps
  FROM event_log(TABLE(dhcs_bht_serverless.silver.encounters))
  WHERE event_type = 'flow_progress' AND details:flow_progress:data_quality IS NOT NULL
) ev
LATERAL VIEW explode(ev.exps) x AS e
ORDER BY ev.timestamp DESC, e.dataset, e.name;


-- Quarantine
-- PURPOSE: The data steward's work list.
SELECT source_file, quarantine_reason, COUNT(*) AS rows_held, MIN(quarantined_at) AS first_held
FROM dhcs_bht_serverless.silver.encounters_quarantine
GROUP BY ALL ORDER BY source_file;
-- Expect 3 rows held from encounters_01.csv (missing or invalid service date).

-- Table Level Checks
-- PURPOSE: Rules across rows, which no single-row rule can see:
SELECT * FROM dhcs_bht_serverless.ops.dq_checks;
-- Expect 0 duplicate encounter IDs, 0 duplicate members, 9 unmatched encounters.


-- Reconciliation and control totals
-- PURPOSE: Latest status of every check. The 5-minute window keeps only checks from the
-- latest run of recon.sql, so names left over from old drills don't show up.
SELECT feed, check_name, expected, actual, difference, status
FROM dhcs_bht_serverless.ops.recon_results
WHERE run_ts >= (SELECT MAX(run_ts) FROM dhcs_bht_serverless.ops.recon_results) - INTERVAL 5 MINUTES
QUALIFY ROW_NUMBER() OVER (PARTITION BY feed, check_name ORDER BY run_ts DESC) = 1
ORDER BY feed, check_name;


-- Freshness & Volume
-- PURPOSE: Compare rows loaded in the last 24 hours with the daily average over the prior 30 days.
-- Under half the usual volume is flagged. (Lab loads come in bursts, so treat the result as a demo.)
WITH daily AS (
  SELECT date_trunc('DAY', ingested_at) AS load_day, COUNT(*) AS rows_loaded
  FROM dhcs_bht_serverless.bronze.encounters_raw GROUP BY ALL)
SELECT
  (SELECT COALESCE(SUM(rows_loaded), 0) FROM daily
    WHERE load_day >= date_trunc('DAY', current_timestamp() - INTERVAL 1 DAY))  AS last_24h,
  (SELECT AVG(rows_loaded) FROM daily
    WHERE load_day <  date_trunc('DAY', current_timestamp() - INTERVAL 1 DAY)
      AND load_day >= current_timestamp() - INTERVAL 30 DAYS)                   AS avg_prior_30d;



-- Run History
-- PURPOSE: The pipeline's own record of each update: started, completed, failed.
SELECT timestamp, details:update_progress:state AS state
FROM event_log(TABLE(dhcs_bht_serverless.silver.encounters))
WHERE event_type = 'update_progress'
ORDER BY timestamp DESC
LIMIT 20;


-- Join loses rows
-- PURPOSE: Compare an inner join (what gold uses) with a left join (keeps every encounter).
-- The difference is the rows gold leaves out, which check 03 requires you to account for.
SELECT
  (SELECT COUNT(*) FROM dhcs_bht_serverless.silver.encounters)                      AS silver_rows,
  (SELECT COUNT(*) FROM dhcs_bht_serverless.silver.encounters e
     JOIN dhcs_bht_serverless.silver.members_current m ON e.member_id = m.member_id)      AS inner_join_rows,
  (SELECT COUNT(*) FROM dhcs_bht_serverless.silver.encounters e
     LEFT JOIN dhcs_bht_serverless.silver.members_current m ON e.member_id = m.member_id) AS left_join_rows;
-- Expect 2,107 / 2,098 / 2,107. The 9 missing rows are the known unmatched encounters.


-- Logic change
-- PURPOSE: Save a baseline of gold BEFORE a logic change.
CREATE OR REPLACE TABLE dhcs_bht_serverless.ops.gold_baseline AS
SELECT current_timestamp() AS captured_at, member_county AS county, SUM(encounters) AS encounters
FROM dhcs_bht_serverless.gold.encounters_by_member_county
GROUP BY member_county;

-- PURPOSE: Compare the new logic against the baseline, county by county.
SELECT COALESCE(b.county, a.county) AS county,
       b.encounters AS before_change, a.encounters AS after_change,
       a.encounters - b.encounters AS difference
FROM dhcs_bht_serverless.ops.gold_baseline b
FULL OUTER JOIN (
  SELECT member_county_at_service AS county, SUM(encounters) AS encounters
  FROM dhcs_bht_serverless.gold.encounters_by_member_county_asof
  GROUP BY member_county_at_service) a
  ON b.county = a.county
ORDER BY ABS(a.encounters - b.encounters) DESC;
-- Expect San Diego +9, Santa Clara -8, Riverside -7, and a total that's 20 lower.


-- Late data is reflected in the right period
-- PURPOSE: Reconcile by month. A streaming aggregate would miss late rows for past months;
-- a materialized view picks them up, and this proves it.
WITH s AS (
  SELECT date_trunc('MONTH', e.encounter_date) AS month, COUNT(*) AS silver_matched
  FROM dhcs_bht_serverless.silver.encounters e
  JOIN dhcs_bht_serverless.silver.members_current m ON e.member_id = m.member_id
  GROUP BY ALL),
g AS (
  SELECT service_month AS month, SUM(encounters) AS gold
  FROM dhcs_bht_serverless.gold.encounters_by_member_county
  GROUP BY ALL)
SELECT COALESCE(s.month, g.month) AS month, silver_matched, gold,
       CASE WHEN silver_matched = gold THEN 'PASS' ELSE 'FAIL' END AS status
FROM s FULL OUTER JOIN g ON s.month = g.month
ORDER BY month;
-- Expect October 794, November 735, December 569, all PASS.


-- Rescued Data
SELECT source_file, COUNT(*) AS rows_with_rescued_data
FROM dhcs_bht_serverless.bronze.encounters_raw
WHERE _rescued_data IS NOT NULL
GROUP BY source_file;
-- Expect no rows at the baseline.


-- Health Report
-- PURPOSE: One status per layer of protection, from the latest checks.
WITH latest AS (
  -- Latest result per check, from the most recent recon.sql run only.
  SELECT * FROM dhcs_bht_serverless.ops.recon_results
  WHERE run_ts >= (SELECT MAX(run_ts) FROM dhcs_bht_serverless.ops.recon_results) - INTERVAL 5 MINUTES
  QUALIFY ROW_NUMBER() OVER (PARTITION BY feed, check_name ORDER BY run_ts DESC) = 1),
recon AS (
  -- Sort each check into its layer by its name.
  SELECT CASE
           WHEN check_name LIKE '%hours since%'                                 THEN '5. Freshness'
           WHEN check_name LIKE '%06 control%' OR check_name LIKE '%07 control%' THEN '4b. Control totals'
           WHEN check_name LIKE '%08 unreadable%'                               THEN '1. Row rules (format)'
           WHEN check_name LIKE '%09 quarantine%'                               THEN '2. Quarantine rate'
           ELSE '4. Reconciliation' END AS layer,
         status
  FROM latest),
dq AS (
  -- The table-level checks, graded against the same rules as their expectations.
  SELECT '3. Table-level checks' AS layer,
         CASE WHEN duplicate_encounter_ids = 0 AND duplicate_members = 0
                   AND unmatched_encounters <= 20 THEN 'PASS' ELSE 'FAIL' END AS status
  FROM dhcs_bht_serverless.ops.dq_checks)
SELECT layer,
       COUNT(*)                    AS checks,
       COUNT_IF(status = 'FAIL')   AS failing,
       CASE WHEN COUNT_IF(status = 'FAIL') = 0 THEN 'HEALTHY' ELSE 'ATTENTION' END AS layer_status
FROM (SELECT * FROM recon UNION ALL SELECT * FROM dq)
GROUP BY layer
ORDER BY layer;
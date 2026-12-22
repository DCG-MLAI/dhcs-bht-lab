-- =====================================================================================
-- FILE: recon.sql (run by the bht_daily job after the pipeline; not part of the pipeline)
-- PURPOSE: Prove every row is accounted for at each layer, and record PASS/FAIL results.
-- =====================================================================================

-- 0. ONE TIMESTAMP FOR THE WHOLE RUN
-- Capture the time once, at the start, and stamp every result with it.
-- v_run_ts is a session variable: it lasts until the end of this run.
DECLARE OR REPLACE VARIABLE v_run_ts TIMESTAMP DEFAULT current_timestamp();

-- -------------------------------------------------------------------------------------
-- 1. ENCOUNTERS: count rows at every layer, then compare neighbouring layers.
-- Each WITH block (CTE) produces one number or one small row of numbers.
-- -------------------------------------------------------------------------------------
INSERT INTO dhcs_bht_serverless.ops.recon_results
WITH
-- Rows in the raw files themselves. read_files without STREAM re-reads every file in the volume,
-- so this is independent of anything the pipeline did.
files     AS (SELECT COUNT(*) AS n FROM read_files('/Volumes/dhcs_bht_serverless/bronze/encounter_landing/',
                                                   format => 'csv', header => true)),
-- Rows the pipeline landed in bronze.
bronze    AS (SELECT COUNT(*) AS n FROM dhcs_bht_serverless.bronze.encounters_raw),
-- Rows that passed the silver rules, distinct encounter IDs, and total units.
silver    AS (SELECT COUNT(*) AS n, COUNT(DISTINCT encounter_id) AS ids, SUM(units) AS units
              FROM dhcs_bht_serverless.silver.encounters),
-- Rows silver rejected and quarantine kept.
quar      AS (SELECT COUNT(*) AS n FROM dhcs_bht_serverless.silver.encounters_quarantine),
-- Silver encounters with no matching member: these are expected to be missing from gold.
unmatched AS (SELECT COUNT(*) AS n, COALESCE(SUM(e.units), 0) AS units
              FROM dhcs_bht_serverless.silver.encounters e
              LEFT ANTI JOIN dhcs_bht_serverless.silver.members_current m ON e.member_id = m.member_id),
-- What gold reports: total encounters and units across all counties, months and categories.
gold      AS (SELECT SUM(encounters) AS n, SUM(units) AS units
              FROM dhcs_bht_serverless.gold.encounters_by_member_county),
-- One row per check: what we expected vs what we found. The comma-separated FROM lists
-- combine one-row CTEs, so each check can reference several numbers at once.
checks AS (
  -- Did bronze land every row that was in the files?
  SELECT '01files = bronze' AS check_name, f.n AS expected, b.n AS actual FROM files f, bronze b
  -- Did every bronze row end up in either silver or quarantine? (Nothing silently dropped.)
  UNION ALL SELECT '02bronze = silver + quarantine', b.n, s.n + q.n FROM bronze b, silver s, quar q
  -- Did every silver row reach gold, apart from the known unmatched ones?
  UNION ALL SELECT '03silver = gold + unmatched (rows)', s.n, g.n + u.n FROM silver s, gold g, unmatched u
  -- Same test on a business total (units), which catches rows that changed, not just rows that vanished.
  UNION ALL SELECT '04silver = gold + unmatched (units)', s.units, g.units + u.units FROM silver s, gold g, unmatched u
  -- Every encounter appears once: row count must equal distinct IDs. Catches resent files.
  UNION ALL SELECT '05encounter_id is unique', s.n, s.ids FROM silver s
)
-- Stamp the time, compute the difference, and grade each check.
SELECT v_run_ts, 'encounters', check_name, expected, actual, actual - expected,
       CASE WHEN expected = actual THEN 'PASS' ELSE 'FAIL' END
FROM checks;

-- -------------------------------------------------------------------------------------
-- 2. ENROLLMENT: every change event accounted for, and one current row per member.
-- -------------------------------------------------------------------------------------
INSERT INTO dhcs_bht_serverless.ops.recon_results
WITH
bronze AS (SELECT COUNT(*) AS n FROM dhcs_bht_serverless.bronze.enrollment_changes_raw),        -- raw change events
silver AS (SELECT COUNT(*) AS n FROM dhcs_bht_serverless.silver.enrollment_changes),            -- events that passed the rules
quar   AS (SELECT COUNT(*) AS n FROM dhcs_bht_serverless.silver.enrollment_changes_quarantine), -- events held back
cur    AS (SELECT COUNT(*) AS n, COUNT(DISTINCT member_id) AS ids                               -- AUTO CDC's current table
           FROM dhcs_bht_serverless.silver.members_current),
checks AS (
  -- Every raw event is either in silver or in quarantine.
  SELECT '02bronze = silver + quarantine' AS check_name, b.n AS expected, s.n + q.n AS actual
  FROM bronze b, silver s, quar q
  -- CDC must leave exactly one current row per member.
  UNION ALL SELECT 'member_id is unique in current', c.n, c.ids FROM cur c
)
SELECT v_run_ts, 'enrollment', check_name, expected, actual, actual - expected,
       CASE WHEN expected = actual THEN 'PASS' ELSE 'FAIL' END
FROM checks;

-- -------------------------------------------------------------------------------------
-- 3. FRESHNESS: has new encounter data arrived recently?
-- A pipeline that runs successfully but loads nothing looks healthy. This catches it.
-- 26 hours = the SLO for a daily feed (24 hours plus a 2-hour grace period).
-- Here 'expected' holds the threshold and 'actual' holds the hours since the last new data.
-- -------------------------------------------------------------------------------------
INSERT INTO dhcs_bht_serverless.ops.recon_results
SELECT v_run_ts, 'encounters', 'hours since new data (SLO 26)',
       26, hrs, hrs - 26, CASE WHEN hrs <= 26 THEN 'PASS' ELSE 'FAIL' END
FROM (SELECT timestampdiff(HOUR, MAX(ingested_at), v_run_ts) AS hrs  -- hours since the newest bronze row
      FROM dhcs_bht_serverless.bronze.encounters_raw);

-- -------------------------------------------------------------------------------------
-- 4. CONTROL TOTALS: did each file arrive complete, as the source said it sent it?
-- Compares each control file with the rows and units actually landed in bronze.
-- Bronze holds the data exactly as received, so this tests the delivery, not our cleanup.
-- A FULL OUTER JOIN also catches a data file with no control file, and a control file
-- whose data file never arrived.
-- -------------------------------------------------------------------------------------
INSERT INTO dhcs_bht_serverless.ops.recon_results
WITH
ctl  AS (SELECT data_file_name, record_count, total_units
         FROM dhcs_bht_serverless.bronze.encounter_controls),
recv AS (SELECT source_file AS data_file_name,
                COUNT(*)                                   AS got_rows,
                COALESCE(SUM(try_cast(units AS INT)), 0)   AS got_units  -- units that read as numbers
         FROM dhcs_bht_serverless.bronze.encounters_raw
         GROUP BY source_file),
j    AS (SELECT COALESCE(c.data_file_name, r.data_file_name) AS f,
                c.record_count, c.total_units, r.got_rows, r.got_units
         FROM ctl c FULL OUTER JOIN recv r ON c.data_file_name = r.data_file_name)
-- Rows: did every record arrive?
SELECT v_run_ts, 'encounters', concat('06 control bronze rows: ', f),
       record_count, got_rows, got_rows - record_count,
       CASE WHEN record_count IS NULL OR got_rows IS NULL THEN 'FAIL'   -- one side is missing
            WHEN record_count = got_rows THEN 'PASS' ELSE 'FAIL' END
FROM j
UNION ALL
-- Units: did the values arrive intact? Catches truncation AND values that can't be read.
SELECT v_run_ts, 'encounters', concat('07 control bronze units: ', f),
       total_units, got_units, got_units - total_units,
       CASE WHEN total_units IS NULL OR got_units IS NULL THEN 'FAIL'
            WHEN total_units = got_units THEN 'PASS' ELSE 'FAIL' END
FROM j;

-- -------------------------------------------------------------------------------------
-- 5. FORMAT CHECK: units that couldn't be read as a number, by file.
-- try_cast in silver turns unreadable values into NULL without failing, so rows stay
-- in silver and quietly lose their units. Expected = 0 unreadable values.
-- -------------------------------------------------------------------------------------
INSERT INTO dhcs_bht_serverless.ops.recon_results
SELECT v_run_ts, 'encounters', concat('08 unreadable silver units: ', source_file),
       0, COUNT_IF(units IS NULL), COUNT_IF(units IS NULL),
       CASE WHEN COUNT_IF(units IS NULL) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM dhcs_bht_serverless.silver.encounters
GROUP BY source_file;

-- -------------------------------------------------------------------------------------
-- 6. QUARANTINE RATE: share of each file's rows set aside, against a 2% ceiling.
-- Quarantine accounts for every bad row, so totals still balance; this check catches
-- a file that is much worse than normal. Expected = the most rows allowed (2% of the file).
-- -------------------------------------------------------------------------------------
INSERT INTO dhcs_bht_serverless.ops.recon_results
WITH
b AS (SELECT source_file, COUNT(*) AS n FROM dhcs_bht_serverless.bronze.encounters_raw GROUP BY source_file),
q AS (SELECT source_file, COUNT(*) AS n FROM dhcs_bht_serverless.silver.encounters_quarantine GROUP BY source_file)
SELECT v_run_ts, 'encounters', concat('09 quarantine rate (max 2%): ', b.source_file),
       CAST(FLOOR(b.n * 0.02) AS BIGINT)                    AS allowed_rows,
       COALESCE(q.n, 0)                                     AS quarantined_rows,
       COALESCE(q.n, 0) - CAST(FLOOR(b.n * 0.02) AS BIGINT) AS difference,
       CASE WHEN COALESCE(q.n, 0) <= b.n * 0.02 THEN 'PASS' ELSE 'FAIL' END
FROM b LEFT JOIN q ON b.source_file = q.source_file;
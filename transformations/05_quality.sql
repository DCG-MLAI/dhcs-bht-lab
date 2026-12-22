-- =====================================================================================
-- FILE: 05_quality.sql (pipeline transformation file)
-- PURPOSE: Keep every row that silver rejects, and run checks that span many rows.
-- =====================================================================================

-- -------------------------------------------------------------------------------------
-- 1. ENCOUNTER QUARANTINE
-- Silver drops encounters with no member ID or no valid service date. Expectations count
-- those drops but don't keep the rows. This table keeps them, with the reason, so a data
-- steward can fix and resubmit them.
-- -------------------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE silver.encounters_quarantine AS
SELECT *,                                              -- every raw column, plus source_file and ingested_at
  CASE WHEN NULLIF(member_id, '') IS NULL              -- blank text counts as missing
       THEN 'missing member_id'
       ELSE 'missing or invalid service date' END AS quarantine_reason,
  current_timestamp() AS quarantined_at                 -- when the row was set aside
FROM STREAM bronze.encounters_raw                       -- STREAM = read only rows not yet processed
WHERE NULLIF(member_id, '') IS NULL                     -- same rule as silver's has_member_id
   OR try_cast(encounter_date AS DATE) IS NULL;         -- same rule as silver's has_service_date
                                                        -- (try_cast returns NULL instead of failing)

-- -------------------------------------------------------------------------------------
-- 2. ENROLLMENT QUARANTINE
-- Same idea for the enrollment change feed: keep rows with no member ID or an operation
-- other than INSERT, UPDATE or DELETE (such as the planted 'UPSERT').
-- -------------------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE silver.enrollment_changes_quarantine AS
SELECT *,
  CASE WHEN NULLIF(member_id, '') IS NULL
       THEN 'missing member_id'
       ELSE 'unknown operation' END AS quarantine_reason,
  current_timestamp() AS quarantined_at
FROM STREAM bronze.enrollment_changes_raw
WHERE NULLIF(member_id, '') IS NULL                     -- same rule as silver's has_member_id
   OR operation IS NULL                                 -- same rule as silver's known_operation
   OR operation NOT IN ('INSERT', 'UPDATE', 'DELETE');

-- -------------------------------------------------------------------------------------
-- 3. TABLE-LEVEL CHECKS
-- Expectations look at one row at a time, so they can't see duplicates or orphans.
-- This materialized view computes those numbers as a single row, then puts expectations
-- on that row. It recomputes on every pipeline run. No ON VIOLATION clause = warn only:
-- the pipeline keeps running, and the warning is recorded in the event log.
-- -------------------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW ops.dq_checks (
  CONSTRAINT unique_encounter_ids     EXPECT (duplicate_encounter_ids = 0),   -- no encounter loaded twice
  CONSTRAINT one_row_per_member       EXPECT (duplicate_members = 0),         -- CDC kept one current row per member
  CONSTRAINT few_unmatched_encounters EXPECT (unmatched_encounters <= 20)     -- tolerance for encounters with no member yet
) AS
SELECT
  -- Rows minus distinct IDs: anything above 0 means an encounter appears more than once.
  (SELECT COUNT(*) - COUNT(DISTINCT encounter_id) FROM silver.encounters)      AS duplicate_encounter_ids,
  -- Same test on the current-member table built by AUTO CDC.
  (SELECT COUNT(*) - COUNT(DISTINCT member_id)    FROM silver.members_current) AS duplicate_members,
  -- LEFT ANTI JOIN returns encounters with NO matching member: the rows gold's inner join leaves out.
  (SELECT COUNT(*) FROM silver.encounters e
     LEFT ANTI JOIN silver.members_current m ON e.member_id = m.member_id)      AS unmatched_encounters,
  current_timestamp()                                                          AS checked_at;
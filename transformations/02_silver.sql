-- SILVER: typed, validated change events. One row per change.
CREATE OR REFRESH STREAMING TABLE silver.enrollment_changes (
  CONSTRAINT has_member_id   EXPECT (member_id IS NOT NULL)                    ON VIOLATION DROP ROW,
  CONSTRAINT known_operation EXPECT (operation IN ('INSERT','UPDATE','DELETE')) ON VIOLATION DROP ROW,
  CONSTRAINT has_change_ts   EXPECT (change_ts IS NOT NULL)                     ON VIOLATION FAIL UPDATE
)
AS SELECT
  NULLIF(member_id, '')                  AS member_id,
  operation,
  try_cast(change_ts AS TIMESTAMP)       AS change_ts,
  county, aid_category, plan_name, enrollment_status,
  try_cast(eligibility_start AS DATE)    AS eligibility_start,
  try_cast(eligibility_end AS DATE)      AS eligibility_end,
  source_file
FROM STREAM bronze.enrollment_changes_raw;

CREATE OR REFRESH STREAMING TABLE silver.encounters (
  CONSTRAINT has_member_id    EXPECT (member_id IS NOT NULL)      ON VIOLATION DROP ROW,
  CONSTRAINT has_service_date EXPECT (encounter_date IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT units_in_range   EXPECT (units BETWEEN 1 AND 100)
)
AS SELECT
  encounter_id,
  NULLIF(member_id, '')                  AS member_id,
  county                                 AS service_county,
  provider_id,
  try_cast(encounter_date AS DATE)       AS encounter_date,
  service_category, encounter_type,
  try_cast(units AS INT)                 AS units,
  source_file
FROM STREAM bronze.encounters_raw;
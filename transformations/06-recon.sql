--testing
-- PURPOSE: Load each source's control file: one row per data file, stating what was sent.
-- data_file_name must match the data file's name exactly, because that's how they're paired.
CREATE OR REFRESH STREAMING TABLE bronze.encounter_controls AS
SELECT data_file_name,
       CAST(record_count AS BIGINT) AS record_count,   -- rows the source says it sent
       CAST(total_units  AS BIGINT) AS total_units,    -- sum of units the source says it sent
       created_ts,                                     -- when the source produced the file
       _metadata.file_name          AS control_file,   -- which control file this came from
       current_timestamp()          AS ingested_at
FROM STREAM read_files('/Volumes/dhcs_bht_serverless/bronze/control_landing/',
                       format => 'csv', header => true,
                        -- Schema is declared so the table can be built even when the landing
                        -- volume is empty (CF_EMPTY_DIR_FOR_SCHEMA_INFERENCE), instead of
                        -- relying on inference from files that may not have arrived yet.
                        schema => 'data_file_name STRING, record_count BIGINT, total_units BIGINT, created_ts TIMESTAMP');
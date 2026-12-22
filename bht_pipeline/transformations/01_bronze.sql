-- BRONZE: land each feed exactly as it arrives, plus where and when it came from.
CREATE OR REFRESH STREAMING TABLE bronze.enrollment_changes_raw
AS SELECT *, _metadata.file_name AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files('/Volumes/dhcs_bht_serverless/bronze/enrollment_landing/',
                       format => 'csv', header => true);

CREATE OR REFRESH STREAMING TABLE bronze.encounters_raw
AS SELECT *, _metadata.file_name AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files('/Volumes/dhcs_bht_serverless/bronze/encounter_landing/',
                       format => 'csv', header => true);
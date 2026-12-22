-- SCD TYPE 1: one current row per member. Updates overwrite; DELETE removes.
CREATE OR REFRESH STREAMING TABLE silver.members_current;

CREATE FLOW members_current_cdc AS AUTO CDC INTO silver.members_current
FROM STREAM(silver.enrollment_changes)
KEYS (member_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY change_ts
COLUMNS * EXCEPT (operation, source_file)
STORED AS SCD TYPE 1;

-- SCD TYPE 2: every version kept, with __START_AT and __END_AT columns.
CREATE OR REFRESH STREAMING TABLE silver.members_history;

CREATE FLOW members_history_cdc AS AUTO CDC INTO silver.members_history
FROM STREAM(silver.enrollment_changes)
KEYS (member_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY change_ts
COLUMNS * EXCEPT (operation, source_file)
STORED AS SCD TYPE 2;
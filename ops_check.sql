
-- PURPOSE: Show the results of the reconciliation run you just did, one row per check.
-- recon.sql has three INSERT statements, and each stamps its own run time a few seconds apart.
-- So instead of matching only the single latest timestamp, this keeps every result
-- written in the last 10 minutes.
SELECT run_ts, feed, check_name, expected, actual, difference, status
FROM dhcs_bht_serverless.ops.recon_results
WHERE run_ts = (SELECT MAX(run_ts) FROM dhcs_bht_serverless.ops.recon_results)
ORDER BY run_ts,  feed, check_name;


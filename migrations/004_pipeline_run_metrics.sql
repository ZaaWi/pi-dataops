BEGIN;

ALTER TABLE dataops.pipeline_runs
  ADD COLUMN duration_ms bigint CHECK (duration_ms >= 0),
  ADD COLUMN rows_processed bigint CHECK (rows_processed >= 0),
  ADD COLUMN error_summary text CHECK (length(error_summary) <= 512);

COMMIT;

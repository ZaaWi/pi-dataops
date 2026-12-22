BEGIN;
CREATE TABLE dataops.quality_checks (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  dataset_id text NOT NULL REFERENCES dataops.datasets(id),
  projection text NOT NULL,
  check_name text NOT NULL,
  kind text NOT NULL CHECK (kind IN ('freshness_lag', 'non_null', 'timestamp_monotonicity', 'rollup_lag_ceiling', 'duplicate')),
  UNIQUE (dataset_id, projection, check_name)
);

CREATE TABLE dataops.pipeline_runs (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  pipeline_name text NOT NULL,
  window_start timestamptz NOT NULL,
  window_end timestamptz NOT NULL CHECK (window_end > window_start),
  contract_revision text NOT NULL,
  attempt integer NOT NULL CHECK (attempt > 0),
  status text NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'cancelled')),
  started_at timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz CHECK (finished_at >= started_at),
  CHECK ((status = 'running') = (finished_at IS NULL)),
  UNIQUE (pipeline_name, window_start, window_end, contract_revision, attempt)
);

CREATE UNIQUE INDEX pipeline_one_running_attempt
  ON dataops.pipeline_runs (pipeline_name, window_start, window_end, contract_revision)
  WHERE status = 'running';

CREATE TABLE dataops.quality_results (
  check_id bigint NOT NULL REFERENCES dataops.quality_checks(id),
  run_id bigint NOT NULL REFERENCES dataops.pipeline_runs(id),
  observed_at timestamptz NOT NULL,
  status text NOT NULL CHECK (status IN ('healthy', 'stale', 'degraded', 'unavailable')),
  measured_value double precision,
  observation_count bigint CHECK (observation_count >= 0),
  CHECK (status <> 'unavailable' OR measured_value IS NULL),
  PRIMARY KEY (check_id, run_id)
);

CREATE INDEX quality_results_history ON dataops.quality_results (check_id, observed_at DESC);
COMMIT;

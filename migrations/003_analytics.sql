BEGIN;
CREATE TABLE dataops.feature_rollups (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  dataset_id text NOT NULL REFERENCES dataops.datasets(id),
  run_id bigint NOT NULL REFERENCES dataops.pipeline_runs(id),
  feature_name text NOT NULL,
  bucket_at timestamptz NOT NULL,
  bucket_width_seconds integer NOT NULL CHECK (bucket_width_seconds > 0),
  sample_count bigint NOT NULL CHECK (sample_count > 0),
  value double precision NOT NULL,
  UNIQUE (run_id, dataset_id, feature_name, bucket_at, bucket_width_seconds)
);

CREATE TABLE dataops.correlations (
  run_id bigint NOT NULL REFERENCES dataops.pipeline_runs(id),
  left_feature_id bigint NOT NULL REFERENCES dataops.feature_rollups(id),
  right_feature_id bigint NOT NULL REFERENCES dataops.feature_rollups(id),
  sample_count bigint NOT NULL CHECK (sample_count > 1),
  coefficient double precision NOT NULL CHECK (coefficient BETWEEN -1 AND 1),
  CHECK (left_feature_id < right_feature_id),
  PRIMARY KEY (run_id, left_feature_id, right_feature_id)
);

CREATE TABLE dataops.anomalies (
  run_id bigint NOT NULL REFERENCES dataops.pipeline_runs(id),
  feature_id bigint NOT NULL REFERENCES dataops.feature_rollups(id),
  method text NOT NULL,
  observed_at timestamptz NOT NULL,
  score double precision NOT NULL CHECK (score >= 0),
  PRIMARY KEY (run_id, feature_id, method)
);

CREATE TABLE dataops.forecasts (
  run_id bigint NOT NULL REFERENCES dataops.pipeline_runs(id),
  feature_id bigint NOT NULL REFERENCES dataops.feature_rollups(id),
  model_version text NOT NULL,
  issued_at timestamptz NOT NULL,
  target_at timestamptz NOT NULL CHECK (target_at > issued_at),
  estimate double precision NOT NULL,
  lower_bound double precision NOT NULL,
  upper_bound double precision NOT NULL,
  CHECK (lower_bound <= estimate AND estimate <= upper_bound),
  PRIMARY KEY (run_id, feature_id, model_version, target_at)
);
COMMIT;

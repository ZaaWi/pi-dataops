BEGIN;
CREATE SCHEMA IF NOT EXISTS dataops;
REVOKE ALL ON SCHEMA dataops FROM PUBLIC;

CREATE TABLE dataops.datasets (
  id text PRIMARY KEY,
  owner text NOT NULL,
  source_type text NOT NULL CHECK (source_type IN ('postgres_view', 'prometheus', 'http')),
  classification text NOT NULL CHECK (classification IN ('private', 'household', 'ops', 'public')),
  ops_mart_eligible boolean NOT NULL CHECK (NOT ops_mart_eligible OR classification IN ('ops', 'public')),
  freshness_sla_seconds bigint NOT NULL CHECK (freshness_sla_seconds > 0),
  artifact_retention_days integer NOT NULL CHECK (artifact_retention_days > 0),
  contract_revision text NOT NULL
);

CREATE TABLE dataops.dataset_columns (
  dataset_id text NOT NULL REFERENCES dataops.datasets(id),
  projection text NOT NULL,
  column_name text NOT NULL,
  data_type text NOT NULL CHECK (data_type IN ('timestamp', 'timestamp_utc', 'integer', 'number', 'text', 'boolean')),
  nullable boolean NOT NULL,
  PRIMARY KEY (dataset_id, projection, column_name)
);

CREATE TABLE dataops.lineage_edges (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  dataset_id text NOT NULL REFERENCES dataops.datasets(id),
  upstream_dataset_id text REFERENCES dataops.datasets(id),
  upstream_asset text,
  classification text NOT NULL CHECK (classification IN ('private', 'household', 'ops', 'public')),
  CHECK ((upstream_dataset_id IS NULL) <> (upstream_asset IS NULL)),
  CHECK (upstream_dataset_id IS DISTINCT FROM dataset_id),
  UNIQUE (dataset_id, upstream_dataset_id),
  UNIQUE (dataset_id, upstream_asset)
);
COMMIT;

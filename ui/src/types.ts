export type QualityStatus = 'healthy' | 'stale' | 'degraded' | 'unavailable';

export interface Collection<T> {
  status: 'available' | 'unavailable';
  items: T[];
  next_offset?: number;
}

export interface Dataset {
  id: string;
  classification: 'ops' | 'public';
  owner?: string;
  source_type: string;
  freshness_sla_seconds: number;
  projections: {
    name: string;
    timestamp_column: string;
    fields: { name: string; type: string; nullable: boolean }[];
  }[];
  upstream_lineage: { upstream: string; classification: 'ops' | 'public' }[];
}

export interface QualitySuite {
  dataset_id: string;
  projection: string;
  run_id?: number;
  observed_at: string | null;
  status: QualityStatus;
  checks: {
    id: string;
    status: QualityStatus;
    measured_value?: number;
    observation_count?: number;
  }[];
}

export interface PipelineRun {
  id: number;
  pipeline_name: string;
  attempt: number;
  status: 'running' | 'succeeded' | 'failed' | 'cancelled';
  started_at: string;
  finished_at: string | null;
  duration_ms: number | null;
  rows_processed: number | null;
  error_summary?: string;
}

export interface Feature {
  dataset_id: string;
  name: string;
}

export interface Correlation {
  left: Feature;
  right: Feature;
  status: 'available' | 'insufficient_data';
  coefficient: number | null;
  lag_buckets: number;
  sample_count: number;
}

export interface Anomaly {
  feature: Feature;
  method: 'z_score' | 'mad';
  observed_at: string;
  severity: 'warning' | 'critical';
  baseline_value: number;
  observed_value: number;
  score: number;
}

export interface Forecast {
  feature: Feature;
  issued_at: string;
  target_at: string;
  estimate: number;
  lower_bound: number;
  upper_bound: number;
}

# DataOps

DataOps defines how operational data is cataloged, checked, and served across PostgreSQL and Prometheus. Source systems retain their data. DataOps owns contracts, lineage, quality results, execution history, and compact derived artifacts.

The DataOps Portal serves the catalog, quality results, pipeline history, and analytics. In scheduled mode, a single in-process worker reads configured sources and publishes each completed batch to the API.

## Local checks

Use Go 1.25 or newer. Run from the repository root.

```sh
go run ./cmd/dataops
go vet ./...
go test -race -count=1 ./...
```

Use `-contracts DIR` to validate another contract directory. The command exits nonzero on invalid YAML, invalid schemas or checks, privacy violations, or cyclic lineage. It reads local files and opens no source connections.

## Local serving

To rebuild the frontend after editing its source, run `npm ci` and `npm run build` in `ui/`. Commit the resulting `ui/dist` so Go can embed it from a fresh checkout without Node.js.

Set `DATAOPS_LISTEN` to the desired local bind address and port, then run the relevant command.

```sh
go run ./cmd/dataops validate
go run ./cmd/dataops serve -listen "$DATAOPS_LISTEN"
go run ./cmd/dataops serve -listen "$DATAOPS_LISTEN" -snapshot path/to/results.json
```

The server loads the catalog and restores a results snapshot when the configured file exists. It stops scheduled work on SIGINT or SIGTERM. Open the bind address in a browser to use the portal.

### Runtime configuration

Set `DATAOPS_QUERY_TIMEOUT` and `DATAOPS_MAX_HISTORY_RUNS` before serving without a saved configuration. A positive `DATAOPS_PIPELINE_INTERVAL` or `DATAOPS_RUN_ON_START=true` enables scheduled collection by default. Set `DATAOPS_PIPELINE_ENABLED` to override that behavior. Every upstream is optional. A nonempty source URL enables the source by default on bootstrap. Set `DATAOPS_<SOURCE>_ENABLED=false` to keep a configured URL disabled.

| Variable | Setting |
| --- | --- |
| `DATAOPS_PIPELINE_INTERVAL` | Time between ticks as a whole-second Go duration. Use zero or 60–86400 seconds. |
| `DATAOPS_QUERY_TIMEOUT` | Deadline for each configured source read as a whole-second Go duration from 5–120 seconds |
| `DATAOPS_HTTP_TIMEOUT` | Optional timeout for inbound HTTP and graceful HTTP shutdown |
| `DATAOPS_CONFIG_PATH` | Optional path in a writable directory. Successful configuration updates are saved by atomic rename. |
| `DATAOPS_OPS_TOKEN` | Optional bearer credential for the operations listener. Unset credentials make the operations API return HTTP 503. |
| `DATAOPS_SNAPSHOT_PATH` | Optional path in an existing writable directory. Each completed batch is written by atomic rename. `-snapshot` overrides this setting. |
| `DATAOPS_MAX_HISTORY_RUNS` | Cap on retained runs from 10–500 |
| `DATAOPS_PG_DSN_PI_MIX`, `DATAOPS_PG_DSN_HOME_KEEP`, `DATAOPS_PG_DSN_APPDB`, `DATAOPS_PG_DSN_AI_CONTROL`, `DATAOPS_PG_DSN_LITELLM` | PostgreSQL URI DSNs with explicit hosts and the `dataops_ops_ro` role |
| `DATAOPS_PROMETHEUS_URL` | Prometheus base URL. Also set `DATAOPS_PROMETHEUS_QUERY` to an approved unlabeled scrape availability ratio and `DATAOPS_PROMETHEUS_STEP` to the range query step. |
| `DATAOPS_IOT_API_URL`, `DATAOPS_LABOPS_URL`, `DATAOPS_DIMORA_URL`, `DATAOPS_AI_CONTROL_URL` | Base URLs for the rollup health, status summary, alert summary, and AI run summary endpoints |
| `DATAOPS_<SOURCE>_TOKEN` | Optional bearer token for any HTTP source. Use the same prefix as its URL variable. DataOps sends the token only to that bootstrap URL. |

Scheduled collection requires a query timeout, history limit, and the analytics settings below. These values are an example to set in the environment alongside the chosen source settings.

```sh
export DATAOPS_PIPELINE_INTERVAL=5m
export DATAOPS_QUERY_TIMEOUT=5s
export DATAOPS_HTTP_TIMEOUT=10s
export DATAOPS_MAX_HISTORY_RUNS=100
export DATAOPS_LOOKBACK=72h
export DATAOPS_BUCKET_WIDTH=1h
export DATAOPS_CORRELATION_LAGS=0
export DATAOPS_CORRELATION_MIN_SAMPLES=6
export DATAOPS_ANOMALY_METHOD=mad
export DATAOPS_ANOMALY_WINDOW=24
export DATAOPS_ANOMALY_MIN_SAMPLES=6
export DATAOPS_ANOMALY_THRESHOLD=3
export DATAOPS_ANOMALY_CRITICAL_THRESHOLD=6
export DATAOPS_FORECAST_HORIZON=6
export DATAOPS_FORECAST_MIN_SAMPLES=6
export DATAOPS_FORECAST_BAND_MULTIPLIER=1.96
```

The lookback uses whole buckets and must fit the bounded source window. Bucket width selects hourly or daily UTC analytics. Correlation lags are a comma-separated list in buckets. The anomaly method accepts `mad` or `z_score`. Forecast horizon is in buckets. Quality thresholds come from the catalog and assertion YAML files.

| Route | Response |
| --- | --- |
| `/`, `/#/catalog`, `/#/quality`, `/#/pipelines`, `/#/analytics` | Embedded portal and hash-routed workspaces |
| `/healthz`, `/readyz` | Process and serving readiness |
| `/api/v1/config` | Active runtime settings and source URLs, configured source names, snapshot-path flag, and last completed run timestamp |
| `/api/v1/catalog` | Public and ops datasets, source types, logical owner names, schemas, freshness SLAs, and upstream DAG edges |
| `/api/v1/quality` | Latest observation per approved suite with per-check status and evidence |
| `/api/v1/pipelines/runs` | Redacted execution ledger, newest run first |
| `/api/v1/analytics/correlations`, `/api/v1/analytics/anomalies`, `/api/v1/analytics/forecasts` | Derived insights over approved datasets |

List responses have `status`, `items`, and `next_offset` when another page exists. Use `limit` from 1 to 100 (default 50) and a zero-based `offset`. Configured runs publish quality only for the projections they attempted. A source failure produces unavailable checks for that projection and the batch still publishes results from the other sources. Suite status precedence is degraded, stale, unavailable, then healthy.

The snapshot is an object with optional `quality`, `runs`, `correlations`, `anomalies`, and `forecasts` arrays. See the JSON tags on `httpapi.Snapshot` and its record types for the field names. A trusted publisher supplies the full dataset provenance for every item, including every dataset touched by each ledger run. The server filters restored and newly published snapshots against the catalog. The snapshot format carries identifiers, timestamps, status, and numeric evidence.

The pipeline response derives a fixed `error_summary` for failed and cancelled runs from their statuses.

### Operations API

Start `serve` with `-internal-listen` to enable a separate operations listener. In Kubernetes, LabOps reaches it through the `dataops-internal` ClusterIP Service on port 8080 in the DataOps namespace. Send `Authorization: Bearer <DATAOPS_OPS_TOKEN>` with each request. Requests carrying an `Origin` header receive HTTP 403.

| Route | Operation |
| --- | --- |
| `GET /api/internal/config` | Read the current runtime settings and version |
| `PUT /api/internal/config` | Replace runtime settings using the version from GET. A stale version returns HTTP 409. |
| `POST /api/internal/pipelines/run` | Queue a collection immediately, including when periodic scheduling is disabled. Returns HTTP 202, or HTTP 409 while another run is queued or active. |

Use the GET response as the PUT body and edit the desired settings. DataOps advances `version` and assigns `updated_at` after a successful update. A saved configuration takes precedence over the mutable bootstrap environment on restart. The scheduler resets its ticker on update, and the next collection uses the current settings. `run_on_start` applies at process startup. Credentials and filesystem paths are process settings.

### Analytics

Align a bounded hourly or daily UTC window before computing analytics. Use means for gauges and durations, and sums for additive observations such as interval bytes or spend. Choose the aggregation appropriate to the normalized input cadence. Gaps are NaN internally and excluded from sample counts. Correlation ranks distinct dataset pairs by absolute Pearson coefficient using overlapping pairs. A positive lag means the right series follows the left. The rolling anomaly baseline uses preceding buckets only. Linear forecasts retain the original bucket time axis and derive prediction bands from fit residuals.

The records include the columns used by migration 003. Callers can attach existing rollup IDs before computing results. For correlation, the latest usable pair of rollup IDs anchors the record. Lag, insufficient-data status, and anomaly context are available in the Go and snapshot records. The serving process uses read-only source transactions. Scheduled history and derived results are stored in memory and optionally in the configured snapshot file.

## Repository layout

| Path | Contents |
| --- | --- |
| `contracts/datasets/` | Ownership, projections, privacy, freshness, retention, and upstream lineage |
| `contracts/quality/` | Assertions and status rules per projection |
| `cmd/dataops/`, `internal/catalog/` | CLI and catalog library |
| `internal/analytics/`, `internal/httpapi/` | UTC analytics and read-only HTTP serving |
| `ui/` | Preact portal source and embedded production build |
| `internal/connectors/` | Bounded read-only source clients |
| `internal/quality/`, `internal/pipelines/` | Assertion evaluation, batch scheduling, and execution ledger |
| `sql/views/` | Source-side PostgreSQL role and approved projections |
| `migrations/` | DataOps-owned metadata and derived artifact tables |
| `docs/ARCHITECTURE.md` | Plane boundaries, quality semantics, and database preflight |

## Database ownership

The source side uses a dedicated read role limited to seven approved views. The DataOps metadata database has a separate owner and writer identity. The standalone PostgreSQL ledger requires the numbered metadata migrations. The in-process schedule uses the snapshot for its run history. See the [database prerequisites](docs/ARCHITECTURE.md#postgresql-boundary).

# DataOps

DataOps defines how operational data is cataloged, checked, and served across PostgreSQL and Prometheus. Source systems retain their data. DataOps owns contracts, lineage, quality results, execution history, and compact derived artifacts.

Pass 2 adds read-only PostgreSQL, Prometheus, and HTTP connectors, a contract-driven quality engine, and a batch runner with a PostgreSQL execution ledger. Pass 3 adds bounded UTC analytics and a read-only HTTP API for approved catalog metadata and local results snapshots. Pass 4 embeds the DataOps Portal for browsing the catalog, quality suites, pipeline runs, and analytics.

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

The server loads the catalog and optional JSON snapshot at startup and shuts down on SIGINT or SIGTERM. Open the bind address in a browser to use the portal. Bind it only to an interface with the intended operator access.

| Route | Response |
| --- | --- |
| `/`, `/#/catalog`, `/#/quality`, `/#/pipelines`, `/#/analytics` | Embedded portal and hash-routed workspaces |
| `/healthz`, `/readyz` | Process and serving readiness |
| `/api/v1/catalog` | Public and ops datasets, source types, logical owner names, schemas, freshness SLAs, and upstream DAG edges |
| `/api/v1/quality` | Latest observation per approved suite with per-check status and evidence |
| `/api/v1/pipelines/runs` | Redacted execution ledger, newest run first |
| `/api/v1/analytics/correlations`, `/api/v1/analytics/anomalies`, `/api/v1/analytics/forecasts` | Derived insights over approved datasets |

List responses have `status`, `items`, and `next_offset` when another page exists. Use `limit` from 1 to 100 (default 50) and a zero-based `offset`. Without a snapshot, result collections report `unavailable` and quality lists each approved suite with unavailable checks. Suite status precedence is degraded, stale, unavailable, then healthy.

The snapshot is an object with optional `quality`, `runs`, `correlations`, `anomalies`, and `forecasts` arrays. See the JSON tags on `httpapi.Snapshot` and its record types for the field names. A trusted publisher supplies the full dataset provenance for every item, including every dataset touched by each ledger run. The server filters snapshots against the catalog on startup. The snapshot format carries identifiers, timestamps, status, and numeric evidence. The server opens no database or source connections.

The pipeline response derives a fixed `error_summary` for failed and cancelled runs from their statuses.

### Analytics

Align a bounded hourly or daily UTC window before computing analytics. Use means for gauges and durations, and sums for additive observations such as interval bytes or spend. Choose the aggregation appropriate to the normalized input cadence. Gaps are NaN internally and excluded from sample counts. Correlation ranks distinct dataset pairs by absolute Pearson coefficient using overlapping pairs. A positive lag means the right series follows the left. The rolling anomaly baseline uses preceding buckets only. Linear forecasts retain the original bucket time axis and derive prediction bands from fit residuals.

The records include the columns used by migration 003. Callers can attach existing rollup IDs before computing results. For correlation, the latest usable pair of rollup IDs anchors the record. Lag, insufficient-data status, and anomaly context are available in the Go and snapshot records. The serving process performs no writes.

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

The source side uses a dedicated read role limited to seven approved views. The DataOps metadata database has a separate owner and writer identity. Apply the numbered metadata migrations to use the PostgreSQL ledger. See the [database prerequisites](docs/ARCHITECTURE.md#postgresql-boundary).

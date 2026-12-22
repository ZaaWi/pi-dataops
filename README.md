# DataOps

DataOps defines how operational data is cataloged, checked, and served across PostgreSQL and Prometheus. Source systems retain their data. DataOps owns contracts, lineage, quality results, execution history, and compact derived artifacts.

Pass 2 adds read-only PostgreSQL, Prometheus, and HTTP connectors, a contract-driven quality engine, and a batch runner with a PostgreSQL execution ledger. The CLI validates contracts offline.

## Local checks

Use Go 1.25 or newer. Run from the repository root.

```sh
go run ./cmd/dataops
go vet ./...
go test -race -count=1 ./...
```

Use `-contracts DIR` to validate another contract directory. The command exits nonzero on invalid YAML, invalid schemas or checks, privacy violations, or cyclic lineage. It reads local files and opens no source connections.

## Repository layout

| Path | Contents |
| --- | --- |
| `contracts/datasets/` | Ownership, projections, privacy, freshness, retention, and upstream lineage |
| `contracts/quality/` | Assertions and status rules per projection |
| `cmd/dataops/`, `internal/catalog/` | Validator CLI and catalog library |
| `internal/connectors/` | Bounded read-only source clients |
| `internal/quality/`, `internal/pipelines/` | Assertion evaluation, batch scheduling, and execution ledger |
| `sql/views/` | Source-side PostgreSQL role and approved projections |
| `migrations/` | DataOps-owned metadata and derived artifact tables |
| `docs/ARCHITECTURE.md` | Plane boundaries, quality semantics, and database preflight |

## Database ownership

The source side uses a dedicated read role limited to seven approved views. The DataOps metadata database has a separate owner and writer identity. Apply the numbered metadata migrations to use the PostgreSQL ledger. See the [database prerequisites](docs/ARCHITECTURE.md#postgresql-boundary).

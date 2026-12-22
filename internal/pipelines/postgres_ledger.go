package pipelines

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresLedger uses a separately configured pool for the DataOps-owned
// metadata database. The caller owns the pool and applies the migrations.
type PostgresLedger struct {
	pool *pgxpool.Pool
}

func NewPostgresLedger(pool *pgxpool.Pool) (*PostgresLedger, error) {
	if pool == nil || pool.Config().ConnConfig.User == "dataops_ops_ro" {
		return nil, errors.New("pipeline ledger requires a separate DataOps writer pool")
	}
	return &PostgresLedger{pool: pool}, nil
}

func (p *PostgresLedger) Start(ctx context.Context, run Run) (int64, error) {
	var id int64
	err := p.pool.QueryRow(ctx, `
		INSERT INTO dataops.pipeline_runs
			(pipeline_name, window_start, window_end, contract_revision, attempt, status, started_at)
		SELECT $1, $2, $3, $4, COALESCE(MAX(attempt), 0) + 1, 'running', $5
		FROM dataops.pipeline_runs
		WHERE pipeline_name = $1 AND window_start = $2 AND window_end = $3 AND contract_revision = $4
		RETURNING id`, run.Pipeline, run.Window.Start, run.Window.End, run.ContractRevision, run.StartedAt).Scan(&id)
	if err != nil {
		var conflict *pgconn.PgError
		if errors.As(err, &conflict) && conflict.Code == "23505" {
			return 0, ErrRunning
		}
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, errors.New("could not start pipeline ledger record")
	}
	return id, nil
}

func (p *PostgresLedger) Finish(ctx context.Context, run Run) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE dataops.pipeline_runs
		SET status = $2, finished_at = GREATEST(started_at, $3),
			duration_ms = $4, rows_processed = $5, error_summary = NULLIF($6, '')
		WHERE id = $1 AND status = 'running'`,
		run.ID, string(run.Status), run.FinishedAt, run.Duration.Milliseconds(), run.Rows, run.ErrorSummary)
	if err != nil {
		return errors.New("could not finish pipeline ledger record")
	}
	if tag.RowsAffected() != 1 {
		return errors.New("pipeline ledger record is no longer running")
	}
	return nil
}

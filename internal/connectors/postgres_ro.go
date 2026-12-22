package connectors

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	MaxWindow = 31 * 24 * time.Hour
	maxRows   = 10000
)

type view struct {
	database  string
	name      string
	timestamp string
	columns   string
}

var approvedViews = map[string]view{
	"pi_mix.v_ops_cudy_wan_hourly":       {"pi_mix", "v_ops_cudy_wan_hourly", "bucket_at", "bucket_at, rx_bytes, tx_bytes, total_bytes, sample_count, reset_count, firmware_total_delta_bytes"},
	"pi_mix.v_ops_cudy_radio_metrics":    {"pi_mix", "v_ops_cudy_radio_metrics", "bucket_at", "bucket_at, metric, value"},
	"home_keep.v_ops_cassetto_sync_runs": {"home_keep", "v_ops_cassetto_sync_runs", "started_at", "started_at, status, duration_seconds, items_synced, bytes_synced"},
	"appdb.v_ops_backup_runs":            {"appdb", "v_ops_backup_runs", "started_at", "started_at, status, duration_seconds, raw_bytes, added_bytes, verified"},
	"appdb.v_ops_audit_activity":         {"appdb", "v_ops_audit_activity", "bucket_at", "bucket_at, change_count"},
	"ai_control.v_ops_task_runs":         {"ai_control", "v_ops_task_runs", "created_at", "run_id, created_at, status, duration_seconds"},
	"litellm.v_ops_daily_spend":          {"litellm", "v_ops_daily_spend", "spend_day_at", "spend_day_at, spend_family, spend, request_count, last_updated_at"},
}

type PostgresRO struct {
	pools   map[string]*pgxpool.Pool
	timeout time.Duration
}

// NewPostgresRO creates one lazy pool per configured database. Omitted
// databases return unavailable. DSNs are supplied by the caller and discarded
// from diagnostics. Call Close once all reads have completed.
func NewPostgresRO(ctx context.Context, dsns map[string]string, timeout time.Duration) (*PostgresRO, error) {
	client := &PostgresRO{timeout: timeout, pools: make(map[string]*pgxpool.Pool, len(dsns))}
	for database, dsn := range dsns {
		if dsn == "" {
			continue
		}
		config, err := postgresConfig(database, dsn, timeout)
		if err != nil {
			client.Close()
			return nil, err
		}
		pool, err := pgxpool.NewWithConfig(ctx, config)
		if err != nil {
			client.Close()
			return nil, errors.New("could not initialize PostgreSQL source pool")
		}
		client.pools[database] = pool
	}
	return client, nil
}

func postgresConfig(database, dsn string, timeout time.Duration) (*pgxpool.Config, error) {
	switch database {
	case "pi_mix", "home_keep", "appdb", "ai_control", "litellm":
	default:
		return nil, errors.New("unapproved PostgreSQL source database")
	}
	endpoint, err := url.Parse(dsn)
	if err != nil || (endpoint.Scheme != "postgres" && endpoint.Scheme != "postgresql") || timeout <= 0 {
		return nil, fmt.Errorf("invalid PostgreSQL reader configuration for %s", database)
	}
	hosts := endpoint.Host
	if override, ok := endpoint.Query()["host"]; ok {
		hosts = override[len(override)-1]
	}
	for host := range strings.SplitSeq(hosts, ",") {
		if strings.TrimSpace(host) == "" || (hosts == endpoint.Host && strings.HasPrefix(host, ":")) {
			return nil, fmt.Errorf("PostgreSQL reader configuration requires an explicit host for %s", database)
		}
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil || config.ConnConfig.User != "dataops_ops_ro" {
		return nil, fmt.Errorf("invalid PostgreSQL reader configuration for %s", database)
	}
	config.MaxConns = 2
	config.MinConns = 0
	config.MinIdleConns = 0
	config.ConnConfig.Database = database
	config.ConnConfig.ConnectTimeout = timeout
	config.ConnConfig.DialFunc = (&net.Dialer{Timeout: timeout}).DialContext
	config.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	config.ConnConfig.RuntimeParams["search_path"] = "pg_catalog"
	config.ConnConfig.RuntimeParams["TimeZone"] = "UTC"
	config.ConnConfig.RuntimeParams["statement_timeout"] = strconv.FormatInt(max(1, timeout.Milliseconds()), 10)
	config.AfterConnect = func(_ context.Context, conn *pgx.Conn) error {
		conn.TypeMap().RegisterType(&pgtype.Type{
			Name: "timestamp", OID: pgtype.TimestampOID,
			Codec: &pgtype.TimestampCodec{ScanLocation: time.UTC},
		})
		return nil
	}
	return config, nil
}

func (p *PostgresRO) Configured(projection string) bool {
	return p.pools[approvedViews[projection].database] != nil
}

func (p *PostgresRO) Close() {
	for _, pool := range p.pools {
		pool.Close()
	}
}

func (p *PostgresRO) Read(ctx context.Context, projection string, start, end time.Time) Result[[]Row] {
	v, ok := approvedViews[projection]
	if !ok {
		return failure[[]Row](Error, "unapproved PostgreSQL view")
	}
	if !end.After(start) || end.Sub(start) > MaxWindow {
		return failure[[]Row](Error, "invalid PostgreSQL source window")
	}
	pool := p.pools[v.database]
	if pool == nil {
		return failure[[]Row](Unavailable, "PostgreSQL source is unconfigured")
	}
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return failure[[]Row](Unavailable, "PostgreSQL read connection unavailable")
	}
	defer func() {
		// pgx closes the connection if rollback cannot complete with this context.
		_ = tx.Rollback(ctx)
	}()

	// All identifiers come from approvedViews. Include null timestamps so
	// a missing required key is visible to the quality runner.
	query := fmt.Sprintf("SELECT %s FROM public.%s WHERE (%s >= $1 AND %s < $2) OR %s IS NULL LIMIT %d",
		v.columns, v.name, v.timestamp, v.timestamp, v.timestamp, maxRows+1)
	rows, err := tx.Query(ctx, query, start.UTC(), end.UTC())
	if err != nil {
		return postgresReadError(ctx, err)
	}
	defer rows.Close()
	fields := rows.FieldDescriptions()
	var result []Row
	for rows.Next() {
		if len(result) == maxRows {
			return failure[[]Row](Unavailable, "PostgreSQL source window exceeds row limit")
		}
		values, err := rows.Values()
		if err != nil {
			return failure[[]Row](Error, "PostgreSQL row decoding failed")
		}
		row := make(Row, len(fields))
		for i, field := range fields {
			row[field.Name] = values[i]
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return postgresReadError(ctx, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return postgresReadError(ctx, err)
	}
	return available(result)
}

func postgresReadError(ctx context.Context, err error) Result[[]Row] {
	var pgErr *pgconn.PgError
	if ctx.Err() != nil || (errors.As(err, &pgErr) && pgErr.Code == "57014") {
		return failure[[]Row](Unavailable, "PostgreSQL read cancelled or timed out")
	}
	return failure[[]Row](Error, "PostgreSQL read failed")
}

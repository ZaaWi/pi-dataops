package live

import (
	"context"
	"math"
	"time"

	"dataops/internal/analytics"
	"dataops/internal/config"
	"dataops/internal/connectors"
	"dataops/internal/httpapi"
	"dataops/internal/pipelines"

	"github.com/jackc/pgx/v5/pgtype"
)

type measure struct {
	column      string
	name        string
	aggregation analytics.Aggregation
	filterKey   string
	filterValue string
}

var measures = map[string]measure{
	"pi_mix.v_ops_cudy_wan_hourly":       {column: "total_bytes", aggregation: analytics.Sum},
	"pi_mix.v_ops_cudy_radio_metrics":    {column: "value", name: "rsrp", filterKey: "metric", filterValue: "rsrp"},
	"home_keep.v_ops_cassetto_sync_runs": {column: "duration_seconds"},
	"appdb.v_ops_backup_runs":            {column: "duration_seconds"},
	"appdb.v_ops_audit_activity":         {column: "change_count", aggregation: analytics.Sum},
	"ai_control.v_ops_task_runs":         {column: "duration_seconds"},
	"litellm.v_ops_daily_spend":          {column: "request_count", aggregation: analytics.Sum, filterKey: "spend_family", filterValue: "gateway"},
	"infra_scrape_availability":          {column: "scrape_success_ratio"},
	"iot_rollup_health":                  {column: "oldest_dirty_lag_seconds"},
	"labops_status_summary":              {column: "node_count"},
	"dimora_alert_summary":               {column: "returned_alerts"},
	"ai_control_run_summary":             {column: "duration_seconds"},
}

func featureInput(source projection, rows []connectors.Row, start, end time.Time) analytics.Input {
	metric := measures[source.schema.Source]
	if metric.name == "" {
		metric.name = metric.column
	}
	if metric.aggregation == "" {
		metric.aggregation = analytics.Mean
	}
	input := analytics.Input{
		Feature: analytics.Feature{DatasetID: source.dataset, Name: metric.name}, Aggregation: metric.aggregation,
	}
	for _, row := range rows {
		if metric.filterKey != "" && row[metric.filterKey] != metric.filterValue {
			continue
		}
		at, ok := row[source.schema.TimestampColumn].(time.Time)
		if !ok || at.Before(start) || !at.Before(end) {
			continue
		}
		if value := numeric(row[metric.column]); !math.IsNaN(value) && !math.IsInf(value, 0) {
			input.Points = append(input.Points, analytics.Point{At: at, Value: value})
		}
	}
	return input
}

func numeric(value any) float64 {
	switch n := value.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case int64:
		return float64(n)
	case int32:
		return float64(n)
	case int16:
		return float64(n)
	case int:
		return float64(n)
	case pgtype.Numeric:
		if number, err := n.Float64Value(); err == nil && number.Valid {
			return number.Float64
		}
	}
	return math.NaN()
}

func computeAnalytics(ctx context.Context, cfg config.CollectionConfig, window pipelines.Window, inputs []analytics.Input, snapshot *httpapi.Snapshot) error {
	series, err := analytics.Align(window.Start, window.End.Truncate(cfg.BucketWidth), cfg.BucketWidth, inputs)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	correlations, err := analytics.Correlate(0, series, cfg.Correlation)
	if err != nil {
		return err
	}
	snapshot.Correlations = correlations
	for _, item := range series {
		if err := ctx.Err(); err != nil {
			return err
		}
		anomalies, err := analytics.DetectAnomalies(0, item, cfg.Anomaly)
		if err != nil {
			return err
		}
		forecast, err := analytics.ForecastTrend(0, item, cfg.Forecast)
		if err != nil {
			return err
		}
		snapshot.Anomalies = append(snapshot.Anomalies, anomalies...)
		snapshot.Forecasts = append(snapshot.Forecasts, forecast.Forecasts...)
	}
	return nil
}

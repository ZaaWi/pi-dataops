package live

import (
	"context"
	"time"

	"dataops/internal/catalog"
	"dataops/internal/config"
	"dataops/internal/connectors"
	"dataops/internal/pipelines"
)

type readSource func(context.Context, pipelines.Window) connectors.Result[[]connectors.Row]

type projection struct {
	dataset string
	schema  catalog.Projection
	read    readSource
}

func planSources(contracts *catalog.Catalog, cfg config.CollectionConfig, pg *connectors.PostgresRO) ([]projection, error) {
	httpConfig := func(endpoint config.Endpoint) connectors.HTTPSourceConfig {
		return connectors.HTTPSourceConfig{BaseURL: endpoint.URL, BearerToken: endpoint.Token}
	}
	http, err := connectors.NewHTTPSources(connectors.HTTPConfig{
		Timeout: cfg.QueryTimeout, PiMix: httpConfig(cfg.IoTAPI), LabOps: httpConfig(cfg.LabOps),
		Dimora: httpConfig(cfg.Dimora), AIControl: httpConfig(cfg.AIControl),
	})
	if err != nil {
		return nil, err
	}

	sources := make(map[string]readSource)
	if cfg.Prometheus.URL != "" {
		prom, err := connectors.NewPrometheus(cfg.Prometheus.URL, cfg.Prometheus.Token, cfg.QueryTimeout)
		if err != nil {
			return nil, err
		}
		sources["infra_scrape_availability"] = func(ctx context.Context, w pipelines.Window) connectors.Result[[]connectors.Row] {
			return prom.ScrapeAvailability(ctx, cfg.PrometheusQuery, w.Start, w.End, cfg.PrometheusStep)
		}
	}
	if cfg.IoTAPI.URL != "" {
		sources["iot_rollup_health"] = projectHTTP(http.RollupHealth, func(value connectors.RollupHealth, at time.Time) []connectors.Row {
			return []connectors.Row{{"observed_at": at, "dirty_series_count": *value.DirtySeriesCount,
				"oldest_dirty_lag_seconds": *value.OldestDirtyLagSeconds}}
		})
	}
	if cfg.LabOps.URL != "" {
		sources["labops_status_summary"] = projectHTTP(http.LabOpsSummary, func(value connectors.LabOpsSummary, _ time.Time) []connectors.Row {
			row := connectors.Row{"sampled_at": time.Unix(*value.SampledAt, 0).UTC()}
			if value.Nodes != nil {
				row["node_count"] = len(value.Nodes)
			}
			return []connectors.Row{row}
		})
	}
	if cfg.Dimora.URL != "" {
		sources["dimora_alert_summary"] = projectHTTP(http.DimoraAlerts, func(value connectors.AlertSummary, at time.Time) []connectors.Row {
			return []connectors.Row{{"observed_at": at, "returned_alerts": value.ReturnedAlerts}}
		})
	}
	if cfg.AIControl.URL != "" {
		sources["ai_control_run_summary"] = projectHTTP(http.AIRuns, func(values []connectors.AIRun, _ time.Time) []connectors.Row {
			rows := make([]connectors.Row, 0, len(values))
			for _, run := range values {
				row := connectors.Row{"run_id": *run.ID, "created_at": run.CreatedAt.UTC(), "status": run.Status}
				if run.StartedAt != nil && run.FinishedAt != nil && !run.FinishedAt.Before(*run.StartedAt) {
					row["duration_seconds"] = run.FinishedAt.Sub(*run.StartedAt).Seconds()
				}
				rows = append(rows, row)
			}
			return rows
		})
	}

	var plan []projection
	for _, dataset := range contracts.Datasets {
		if !*dataset.OpsMartEligible || (dataset.Classification != "ops" && dataset.Classification != "public") {
			continue
		}
		for _, schema := range append([]catalog.Projection{dataset.Projection}, dataset.Additional...) {
			var read readSource
			switch {
			case dataset.SourceType == "postgres_view" && pg.Configured(schema.Source):
				read = func(ctx context.Context, w pipelines.Window) connectors.Result[[]connectors.Row] {
					return pg.Read(ctx, schema.Source, w.Start, w.End)
				}
			case dataset.SourceType == "http" || dataset.SourceType == "prometheus":
				read = sources[schema.Source]
			}
			if read != nil {
				plan = append(plan, projection{dataset.ID, schema, read})
			}
		}
	}
	return plan, nil
}

func projectHTTP[T any](read func(context.Context) connectors.Result[T], project func(T, time.Time) []connectors.Row) readSource {
	return func(ctx context.Context, _ pipelines.Window) connectors.Result[[]connectors.Row] {
		result := read(ctx)
		output := connectors.Result[[]connectors.Row]{State: result.State, Err: result.Err}
		if result.State == connectors.Available && result.Err == nil {
			output.Data = project(result.Data, time.Now().UTC())
		}
		return output
	}
}

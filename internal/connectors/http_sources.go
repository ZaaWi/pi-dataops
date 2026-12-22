package connectors

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"time"
)

type HTTPSourceConfig struct {
	BaseURL     string
	BearerToken string
}

type HTTPConfig struct {
	Timeout                                    time.Duration
	PiMix, LabOps, Dimora, Cassetto, AIControl HTTPSourceConfig
}

type HTTPSources struct {
	piMix, labOps, dimora, cassetto, aiControl endpoint
}

func NewHTTPSources(config HTTPConfig) (*HTTPSources, error) {
	sources := new(HTTPSources)
	for _, source := range []struct {
		name   string
		config HTTPSourceConfig
		target *endpoint
	}{
		{"pi-mix", config.PiMix, &sources.piMix},
		{"labops", config.LabOps, &sources.labOps},
		{"dimora", config.Dimora, &sources.dimora},
		{"cassetto", config.Cassetto, &sources.cassetto},
		{"ai-control", config.AIControl, &sources.aiControl},
	} {
		if source.config.BaseURL == "" {
			continue
		}
		configured, err := newEndpoint(source.config.BaseURL, source.config.BearerToken, config.Timeout)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", source.name, err)
		}
		*source.target = configured
	}
	return sources, nil
}

type RollupHealth struct {
	OldestDirtyLagSeconds *int64 `json:"oldest_dirty_lag_sec"`
	DirtySeriesCount      *int64 `json:"dirty_series_count"`
}

func (s *HTTPSources) RollupHealth(ctx context.Context) Result[RollupHealth] {
	result := getJSON[RollupHealth](ctx, s.piMix, "/api/internal/rollup-health", nil)
	if result.State == Available && (result.Data.OldestDirtyLagSeconds == nil || result.Data.DirtySeriesCount == nil) {
		return failure[RollupHealth](Unavailable, "rollup health measurements are absent")
	}
	return result
}

type LabOpsSummary struct {
	SampledAt  *int64       `json:"sampled_at"`
	AgeSeconds *int64       `json:"age_sec"`
	Nodes      []NodeStatus `json:"nodes"`
}

type NodeStatus struct {
	Name       string   `json:"name"`
	CPUPercent *float64 `json:"cpu_pct"`
	Load1      *float64 `json:"load1"`
	Ready      *bool    `json:"ready"`
}

func (s *HTTPSources) LabOpsSummary(ctx context.Context) Result[LabOpsSummary] {
	result := getJSON[LabOpsSummary](ctx, s.labOps, "/api/status/summary", nil)
	if result.State == Available && (result.Data.SampledAt == nil || *result.Data.SampledAt <= 0) {
		return failure[LabOpsSummary](Unavailable, "labops has not sampled status")
	}
	return result
}

type AlertSummary struct {
	GeneratedAt    *int64
	ReturnedAlerts int
}

func (s *HTTPSources) DimoraAlerts(ctx context.Context) Result[AlertSummary] {
	type feed struct {
		GeneratedAt *int64            `json:"generated_at"`
		Alerts      []json.RawMessage `json:"alerts"`
	}
	result := getJSON[feed](ctx, s.dimora, "/api/alerts", nil)
	if result.State != Available {
		return propagate[feed, AlertSummary](result)
	}
	if result.Data.Alerts == nil {
		return failure[AlertSummary](Unavailable, "Dimora alert collection is absent")
	}
	return available(AlertSummary{GeneratedAt: result.Data.GeneratedAt, ReturnedAlerts: len(result.Data.Alerts)})
}

type CassettoStatus struct {
	CloudConnected     *bool      `json:"cloud_connected"`
	SyncEnabled        *bool      `json:"sync_enabled"`
	Staged             *int64     `json:"staged"`
	Errors             *int64     `json:"errors"`
	PVCTotalBytes      *int64     `json:"pvc_total_bytes"`
	PVCFreeBytes       *int64     `json:"pvc_free_bytes"`
	LastSyncStatus     string     `json:"last_sync_status"`
	LastSyncStartedAt  *time.Time `json:"last_sync_started_at"`
	LastSyncFinishedAt *time.Time `json:"last_sync_finished_at"`
}

func (s *HTTPSources) CassettoStatus(ctx context.Context) Result[CassettoStatus] {
	result := getJSON[CassettoStatus](ctx, s.cassetto, "/api/internal/cassetto/status", nil)
	if result.State == Available && result.Data.CloudConnected == nil {
		return failure[CassettoStatus](Unavailable, "Cassetto connection status is absent")
	}
	if result.State == Available {
		result.Data.LastSyncStatus = knownStatus(result.Data.LastSyncStatus, "idle", "running", "ok", "error", "paused")
	}
	return result
}

type AIRun struct {
	ID         *int64     `json:"id"`
	Status     string     `json:"status"`
	CreatedAt  *time.Time `json:"created_at"`
	StartedAt  *time.Time `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at"`
}

func (s *HTTPSources) AIRuns(ctx context.Context) Result[[]AIRun] {
	result := getJSON[[]AIRun](ctx, s.aiControl, "/v1/runs", url.Values{"summary": {"true"}})
	if result.State != Available {
		return result
	}
	for i := range result.Data {
		if result.Data[i].ID == nil || result.Data[i].CreatedAt == nil || result.Data[i].Status == "" {
			return failure[[]AIRun](Unavailable, "AI run summary fields are absent")
		}
		result.Data[i].Status = knownStatus(result.Data[i].Status, "queued", "running", "succeeded", "failed", "cancelled", "timed_out", "interrupted")
	}
	return result
}

func knownStatus(value string, allowed ...string) string {
	if value == "" {
		return value
	}
	for _, status := range allowed {
		if value == status {
			return status
		}
	}
	return "unknown"
}

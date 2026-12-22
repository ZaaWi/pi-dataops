package live

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"dataops/internal/analytics"
	"dataops/internal/catalog"
	"dataops/internal/config"
	"dataops/internal/httpapi"
	"dataops/internal/pipelines"
	"dataops/internal/quality"
)

func shippedCatalog(t *testing.T) *catalog.Catalog {
	t.Helper()
	contracts, err := catalog.Load("../../contracts")
	if err != nil {
		t.Fatal(err)
	}
	return contracts
}

func TestUnconfiguredSourcesAreSkipped(t *testing.T) {
	contracts := shippedCatalog(t)
	cfg := config.RuntimeConfig{PipelineInterval: time.Millisecond, RunOnStart: true}
	pipeline, err := New(t.Context(), cfg, contracts)
	if err != nil {
		t.Fatal(err)
	}
	defer pipeline.Close()
	provider, err := httpapi.OpenSnapshotProvider(contracts, httpapi.ConfigView{}, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := pipeline.Schedule(t.Context(), provider); err != nil {
		t.Fatal(err)
	}
	if len(pipeline.plan) != 0 || len(provider.History()) != 0 {
		t.Fatal("unconfigured sources produced a run")
	}
	result := get(t, provider, "/api/v1/quality")
	if result != `{"status":"available","items":[]}` {
		t.Fatalf("unconfigured sources produced quality warnings: %s", result)
	}
}

func TestBootCollectionPublishesQualityAndAnalytics(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/internal/rollup-health":
			if r.Header.Get("Authorization") != "Bearer test-secret" {
				t.Error("expected configured bearer token")
			}
			fmt.Fprint(w, `{"oldest_dirty_lag_sec":0,"dirty_series_count":0}`)
		case "/api/v1/query_range":
			start, err := time.Parse(time.RFC3339Nano, r.URL.Query().Get("start"))
			if err != nil {
				t.Error(err)
			}
			var samples [][]any
			for i := range 4 {
				samples = append(samples, []any{start.Add(time.Duration(i) * time.Hour).Unix(), strconv.FormatFloat(float64(i)/4, 'f', -1, 64)})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data": map[string]any{"resultType": "matrix", "result": []any{
					map[string]any{"metric": map[string]string{}, "values": samples},
				}},
			})
		default:
			t.Errorf("unexpected source request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()

	cfg := config.RuntimeConfig{
		PipelineInterval: time.Hour, RunOnStart: true, QueryTimeout: time.Second, MaxHistoryRuns: 2,
		Lookback: 4 * time.Hour, BucketWidth: time.Hour, PrometheusStep: time.Hour, PrometheusQuery: "avg(up)",
		IoTAPI: config.Endpoint{URL: upstream.URL, Token: "test-secret"}, Prometheus: config.Endpoint{URL: upstream.URL},
		Correlation: analytics.CorrelationConfig{Lags: []int{0}, MinSamples: 2},
		Anomaly:     analytics.AnomalyConfig{Method: analytics.ZScore, Window: 3, MinSamples: 2, Threshold: 3, CriticalThreshold: 6},
		Forecast:    analytics.ForecastConfig{Horizon: 2, MinSamples: 3, BandMultiplier: 1.96},
	}
	contracts := shippedCatalog(t)
	pipeline, err := New(t.Context(), cfg, contracts)
	if err != nil {
		t.Fatal(err)
	}
	defer pipeline.Close()
	path := filepath.Join(t.TempDir(), "snapshot.json")
	view := httpapi.ConfigView{PipelineInterval: cfg.PipelineInterval.String(), EnabledSources: cfg.EnabledSources()}
	provider, err := httpapi.OpenSnapshotProvider(contracts, view, path, cfg.MaxHistoryRuns)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	done := make(chan error, 1)
	go func() { done <- pipeline.Schedule(ctx, provider) }()
	defer func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			t.Error(err)
		}
	}()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for len(provider.History()) == 0 {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("boot run never published")
		}
	}
	run := provider.History()[0]
	if run.Status != pipelines.Succeeded || *run.RowsProcessed != 5 || len(run.DatasetIDs) != 2 {
		t.Fatalf("unexpected run record: %+v", run)
	}
	var result struct{ Items []httpapi.QualitySuite }
	if err := json.Unmarshal([]byte(get(t, provider, "/api/v1/quality")), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Items) != 2 || result.Items[0].DatasetID != "iot_rollup_health" ||
		result.Items[0].Status != quality.Healthy || result.Items[0].RunID != run.ID {
		t.Fatalf("unexpected configured suites: %+v", result.Items)
	}
	var forecasts struct{ Items []analytics.Forecast }
	if err := json.Unmarshal([]byte(get(t, provider, "/api/v1/analytics/forecasts")), &forecasts); err != nil {
		t.Fatal(err)
	}
	if len(forecasts.Items) != 2 || forecasts.Items[0].RunID != run.ID {
		t.Fatalf("unexpected analytics: %+v", forecasts.Items)
	}
	body := get(t, provider, "/api/v1/config")
	for _, secret := range []string{upstream.URL, path, "test-secret", "avg(up)"} {
		if strings.Contains(body, secret) {
			t.Fatalf("config response leaked private settings: %s", body)
		}
	}
}

func get(t *testing.T, provider *httpapi.SnapshotProvider, path string) string {
	t.Helper()
	handler, err := provider.Handler()
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("GET %s = %d: %s", path, recorder.Code, recorder.Body.String())
	}
	return recorder.Body.String()
}

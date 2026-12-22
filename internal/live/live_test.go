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

	path := filepath.Join(t.TempDir(), "snapshot.json")
	for key, value := range map[string]string{
		"PIPELINE_INTERVAL": "1h", "PIPELINE_ENABLED": "true", "RUN_ON_START": "true",
		"QUERY_TIMEOUT": "5s", "MAX_HISTORY_RUNS": "20", "CONFIG_PATH": "",
		"SNAPSHOT_PATH": path, "OPS_TOKEN": "test-ops-token",
		"LOOKBACK": "4h", "BUCKET_WIDTH": "1h", "PROMETHEUS_STEP": "1h", "PROMETHEUS_QUERY": "avg(up)",
		"IOT_API_URL": upstream.URL, "IOT_API_TOKEN": "test-secret", "PROMETHEUS_URL": upstream.URL,
		"CORRELATION_LAGS": "0", "CORRELATION_MIN_SAMPLES": "2",
		"ANOMALY_METHOD": "z_score", "ANOMALY_WINDOW": "3", "ANOMALY_MIN_SAMPLES": "2",
		"ANOMALY_THRESHOLD": "3", "ANOMALY_CRITICAL_THRESHOLD": "6",
		"FORECAST_HORIZON": "2", "FORECAST_MIN_SAMPLES": "3", "FORECAST_BAND_MULTIPLIER": "1.96",
	} {
		t.Setenv("DATAOPS_"+key, value)
	}
	bootstrap, err := config.LoadBootstrap()
	if err != nil {
		t.Fatal(err)
	}
	store, err := config.OpenStore(bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	contracts := shippedCatalog(t)
	provider, err := httpapi.OpenRuntimeSnapshotProvider(contracts, bootstrap, store)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cycle, closeCycle, err := NewCollectionCycle(ctx, bootstrap, store.Current(), contracts, provider)
	if err != nil {
		t.Fatal(err)
	}
	defer closeCycle()
	scheduler := pipelines.NewScheduler(ctx)
	done := make(chan error, 1)
	go func() { done <- scheduler.Run(store, cycle) }()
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
	for _, secret := range []string{path, "test-secret", "test-ops-token", "avg(up)"} {
		if strings.Contains(body, secret) {
			t.Fatalf("config response leaked private settings: %s", body)
		}
	}
	next := store.Current()
	next.Sources.Prometheus.Enabled = false
	next.PipelineEnabled = false
	next, err = store.Update(next)
	if err != nil {
		t.Fatal(err)
	}
	for {
		if err := scheduler.Trigger(); err == nil {
			break
		} else if !errors.Is(err, pipelines.ErrRunning) {
			t.Fatal(err)
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("manual run never queued")
		}
	}
	for len(provider.History()) < 2 {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("manual run never published")
		}
	}
	reloaded := provider.History()[0]
	if reloaded.ID <= run.ID || *reloaded.RowsProcessed != 1 || len(reloaded.DatasetIDs) != 1 {
		t.Fatalf("manual run did not use reloaded sources: %+v", reloaded)
	}
	var active httpapi.ConfigView
	if err := json.Unmarshal([]byte(get(t, provider, "/api/v1/config")), &active); err != nil ||
		active.RuntimeSettings == nil || *active.RuntimeSettings != next || len(active.EnabledSources) != 1 || active.LastRunAt == nil {
		t.Fatalf("public configuration did not reflect the active version: %+v, %v", active, err)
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

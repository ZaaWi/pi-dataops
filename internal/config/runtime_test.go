package config

import (
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestRuntimeEnvironment(t *testing.T) {
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "DATAOPS_") {
			t.Setenv(key, "")
		}
	}
	unset, err := Load()
	if err != nil || unset.PipelineInterval != 0 || unset.QueryTimeout != 0 || len(unset.EnabledSources()) != 0 {
		t.Fatalf("empty environment unexpectedly enabled scheduled collection: %v", err)
	}

	for key, value := range map[string]string{
		"PIPELINE_INTERVAL": "10m", "RUN_ON_START": "true", "QUERY_TIMEOUT": "2s",
		"SNAPSHOT_PATH": "/tmp/results snapshot", "MAX_HISTORY_RUNS": "20",
		"PG_DSN_APPDB":   "postgres://dataops_ops_ro:example@db.invalid/appdb",
		"PROMETHEUS_URL": "https://metrics.invalid", "PROMETHEUS_QUERY": "avg(up)", "PROMETHEUS_STEP": "5m",
		"IOT_API_URL": "https://iot.invalid", "IOT_API_TOKEN": "sample-token", "LABOPS_URL": " ",
		"LOOKBACK": "72h", "BUCKET_WIDTH": "1h", "CORRELATION_LAGS": "-1, 0, 1", "CORRELATION_MIN_SAMPLES": "6",
		"ANOMALY_METHOD": "mad", "ANOMALY_WINDOW": "24", "ANOMALY_MIN_SAMPLES": "6",
		"ANOMALY_THRESHOLD": "3", "ANOMALY_CRITICAL_THRESHOLD": "6",
		"FORECAST_HORIZON": "6", "FORECAST_MIN_SAMPLES": "6", "FORECAST_BAND_MULTIPLIER": "1.96",
	} {
		t.Setenv("DATAOPS_"+key, value)
	}
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PipelineInterval != 10*time.Minute || cfg.QueryTimeout != 2*time.Second || !cfg.RunOnStart ||
		cfg.SnapshotPath != "/tmp/results snapshot" || cfg.MaxHistoryRuns != 20 || cfg.IoTAPI.Token != "sample-token" ||
		!slices.Equal(cfg.EnabledSources(), []string{"iot_api", "postgres.appdb", "prometheus"}) {
		t.Fatal("configured runtime settings were not loaded")
	}
	t.Setenv("DATAOPS_QUERY_TIMEOUT", "invalid-private-value")
	if _, err := Load(); err == nil || err.Error() != "invalid DATAOPS_QUERY_TIMEOUT" {
		t.Fatalf("unexpected diagnostic for invalid duration: %v", err)
	}
}

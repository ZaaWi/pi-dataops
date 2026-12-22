package config

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

func runtimeEnv(t *testing.T) {
	t.Helper()
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "DATAOPS_") {
			t.Setenv(key, "")
		}
	}
	t.Setenv("DATAOPS_QUERY_TIMEOUT", "5s")
	t.Setenv("DATAOPS_MAX_HISTORY_RUNS", "20")
}

func TestRuntimeEnvironment(t *testing.T) {
	runtimeEnv(t)
	store, err := OpenStore(BootstrapSettings{})
	if err != nil {
		t.Fatal(err)
	}
	if active := store.Current(); active.PipelineEnabled || active.Interval() != 0 || active.QueryTimeoutSeconds != 5 {
		t.Fatalf("unexpected default settings: %+v", active)
	}

	for key, value := range map[string]string{
		"PIPELINE_INTERVAL": "10m", "RUN_ON_START": "true",
		"SNAPSHOT_PATH": "/tmp/results snapshot", "OPS_TOKEN": "sample-ops",
		"PG_DSN_APPDB":   "postgres://dataops_ops_ro:example@db.invalid/appdb",
		"PROMETHEUS_URL": "https://metrics.invalid", "PROMETHEUS_QUERY": "avg(up)", "PROMETHEUS_STEP": "5m",
		"IOT_API_URL": "https://iot.invalid", "IOT_API_TOKEN": "sample-token", "LABOPS_URL": " ",
		"DIMORA_URL": "https://dimora.invalid", "DIMORA_ENABLED": "false",
		"LOOKBACK": "72h", "BUCKET_WIDTH": "1h", "CORRELATION_LAGS": "-1, 0, 1", "CORRELATION_MIN_SAMPLES": "6",
		"ANOMALY_METHOD": "mad", "ANOMALY_WINDOW": "24", "ANOMALY_MIN_SAMPLES": "6",
		"ANOMALY_THRESHOLD": "3", "ANOMALY_CRITICAL_THRESHOLD": "6",
		"FORECAST_HORIZON": "6", "FORECAST_MIN_SAMPLES": "6", "FORECAST_BAND_MULTIPLIER": "1.96",
	} {
		t.Setenv("DATAOPS_"+key, value)
	}
	b, err := LoadBootstrap()
	if err != nil {
		t.Fatal(err)
	}
	store, err = OpenStore(b)
	if err != nil {
		t.Fatal(err)
	}
	cfg := store.Current()
	if cfg.PipelineIntervalSeconds != 600 || !cfg.PipelineEnabled || !cfg.RunOnStart || cfg.MaxHistoryRuns != 20 ||
		b.SnapshotPath != "/tmp/results snapshot" || b.OpsToken != "sample-ops" || b.Collection(cfg).IoTAPI.Token != "sample-token" ||
		!slices.Equal(b.EnabledSources(cfg), []string{"iot_api", "postgres.appdb", "prometheus"}) {
		t.Fatal("configured runtime settings were not loaded")
	}
	cfg.Sources.IoTAPI.URL = "https://replacement.invalid"
	if b.Collection(cfg).IoTAPI.Token != "" {
		t.Fatal("source credential followed a changed URL")
	}
	t.Setenv("DATAOPS_QUERY_TIMEOUT", "invalid-private-value")
	if _, err := OpenStore(b); err == nil || err.Error() != "invalid DATAOPS_QUERY_TIMEOUT" {
		t.Fatalf("unexpected diagnostic for invalid duration: %v", err)
	}
}

func TestStoreCASAndAtomicPersistence(t *testing.T) {
	runtimeEnv(t)
	path := filepath.Join(t.TempDir(), "runtime.json")
	b := BootstrapSettings{ConfigPath: path, OpsToken: "sample-ops"}
	store, err := OpenStore(b)
	if err != nil {
		t.Fatal(err)
	}
	updates, unsubscribe := store.Subscribe()
	defer unsubscribe()
	start := store.Current()
	next := start
	next.PipelineIntervalSeconds = 300
	first, err := store.Update(next)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-updates:
	default:
		t.Fatal("successful update produced no notification")
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	next = first
	next.MaxHistoryRuns = 40
	results := make(chan error, 8)
	var writers sync.WaitGroup
	for range cap(results) {
		writers.Go(func() {
			_, err := store.Update(next)
			results <- err
		})
	}
	writers.Wait()
	close(results)
	var wins int
	for err := range results {
		if err == nil {
			wins++
		} else if !errors.Is(err, ErrVersionConflict) {
			t.Fatal(err)
		}
	}
	active := store.Current()
	if wins != 1 || active.Version != first.Version+1 || active.UpdatedAt.Before(first.UpdatedAt) {
		t.Fatalf("concurrent writers produced %d wins and active settings %+v", wins, active)
	}

	var old RuntimeSettings
	if err := json.NewDecoder(file).Decode(&old); err != nil || old != first {
		t.Fatalf("open file was modified in place: %+v, %v", old, err)
	}
	t.Setenv("DATAOPS_QUERY_TIMEOUT", "invalid-after-bootstrap")
	reopened, err := OpenStore(b)
	if err != nil || reopened.Current() != active {
		t.Fatalf("restart did not restore the committed version: %v", err)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 1 || entries[0].Name() != "runtime.json" {
		t.Fatalf("unexpected config directory contents: %v, %v", entries, err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("unexpected persisted file permissions: %v, %v", info, err)
	}
}

func TestFailedPersistenceLeavesActiveSettingsAndSubscribersAlone(t *testing.T) {
	runtimeEnv(t)
	path := filepath.Join(t.TempDir(), "runtime.json")
	store, err := OpenStore(BootstrapSettings{ConfigPath: path})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	updates, unsubscribe := store.Subscribe()
	defer unsubscribe()
	initial := store.Current()
	next := initial
	next.RunOnStart = true
	if _, err := store.Update(next); err == nil || store.Current() != initial {
		t.Fatalf("failed rename changed active settings: %v", err)
	}
	select {
	case <-updates:
		t.Fatal("failed update notified a subscriber")
	default:
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 1 || !entries[0].IsDir() {
		t.Fatalf("temporary file was left behind: %v, %v", entries, err)
	}
}

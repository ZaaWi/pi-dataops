package httpapi

import (
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"dataops/internal/pipelines"
	"dataops/internal/quality"
)

func TestSnapshotProviderConcurrentPublication(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot.json")
	provider, err := OpenSnapshotProvider(testCatalog(t), ConfigView{
		PipelineInterval: "3m", EnabledSources: []string{"postgres.appdb"},
	}, path, 1)
	if err != nil {
		t.Fatal(err)
	}
	api, err := provider.Handler()
	if err != nil {
		t.Fatal(err)
	}
	assertConfig := func() ConfigView {
		return decode[ConfigView](t, request(t, api, http.MethodGet, "/api/v1/config", 200))
	}
	if config := assertConfig(); config.LastRunAt != nil || !config.SnapshotPathConfigured ||
		config.PipelineInterval != "3m" || len(config.EnabledSources) != 1 {
		t.Fatalf("unexpected initial configuration: %+v", config)
	}

	start := time.Now().UTC()
	snapshot := func(id int64) Snapshot {
		at := start.Add(time.Duration(id) * time.Second)
		measured := float64(id)
		return Snapshot{
			Runs: []PipelineRun{{
				ID: id, Pipeline: "scheduled", ContractRevision: "test", DatasetIDs: []string{"appdb_audit"},
				Attempt: 1, Status: pipelines.Succeeded, WindowStart: start, WindowEnd: at,
				StartedAt: at, FinishedAt: &at,
			}},
			Quality: []QualitySuite{{
				DatasetID: "appdb_audit", Projection: "appdb.v_ops_audit_activity", RunID: id, ObservedAt: &at,
				Checks: []CheckResult{{ID: "freshness", Status: quality.Healthy, MeasuredValue: &measured}},
			}},
		}
	}
	if err := provider.Publish(t.Context(), snapshot(1)); err != nil {
		t.Fatal(err)
	}

	var group sync.WaitGroup
	for range 4 {
		group.Go(func() {
			for range 30 {
				state := provider.read()
				if state.snapshot.Quality[0].RunID != state.runs[0].ID ||
					!state.lastRun.Equal(*state.snapshot.Quality[0].ObservedAt) {
					t.Error("reader observed a partially published snapshot")
					return
				}
				file, err := os.Open(path)
				if err != nil {
					t.Error(err)
					return
				}
				disk, err := DecodeSnapshot(file)
				_ = file.Close()
				if err != nil || disk.Quality[0].RunID != disk.Runs[0].ID {
					t.Errorf("reader observed a partially written file: %v", err)
					return
				}
			}
		})
	}
	for id := int64(2); id <= 20; id++ {
		next := snapshot(id)
		next.Runs = append(next.Runs, snapshot(id-1).Runs...)
		if err := provider.Publish(t.Context(), next); err != nil {
			t.Error(err)
			break
		}
		next.Quality[0].RunID = -1
		*next.Quality[0].Checks[0].MeasuredValue = -1
	}
	group.Wait()

	runs := decode[collection[PipelineRun]](t, request(t, api, http.MethodGet, "/api/v1/pipelines/runs", 200))
	if len(runs.Items) != 1 || runs.Items[0].ID != 20 {
		t.Fatalf("history limit or publication failed: %+v", runs.Items)
	}
	q := decode[collection[QualitySuite]](t, request(t, api, http.MethodGet, "/api/v1/quality", 200))
	if len(q.Items) != 1 || q.Items[0].RunID != 20 || *q.Items[0].Checks[0].MeasuredValue != 20 {
		t.Fatalf("bad published quality: %+v", q.Items)
	}
	if config := assertConfig(); config.LastRunAt == nil || !config.LastRunAt.Equal(*runs.Items[0].FinishedAt) {
		t.Fatalf("last run time was not updated: %+v", config)
	}
	restored, err := OpenSnapshotProvider(testCatalog(t), ConfigView{}, path, 1)
	if err != nil || restored.History()[0].ID != 20 {
		t.Fatalf("could not restore published run: %v", err)
	}
}

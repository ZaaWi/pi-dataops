package quality

import (
	"errors"
	"testing"
	"time"

	"dataops/internal/catalog"
	"dataops/internal/connectors"
)

func qualityRunner(t *testing.T) *Runner {
	t.Helper()
	contracts, err := catalog.Load("../../contracts")
	if err != nil {
		t.Fatal(err)
	}
	runner, err := New(contracts)
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func TestWANQualityTransitions(t *testing.T) {
	runner := qualityRunner(t)
	at := time.Date(2026, 1, 2, 3, 15, 0, 0, time.UTC)
	const dataset = "pi_mix_wan_radio"
	const projection = "pi_mix.v_ops_cudy_wan_hourly"
	for _, tc := range []struct {
		name  string
		input connectors.Result[[]connectors.Row]
		want  []Status
	}{
		{"closed plus open buckets", observed(
			connectors.Row{"bucket_at": at.Add(-75 * time.Minute)},
			connectors.Row{"bucket_at": at.Add(-15 * time.Minute)},
		), []Status{Healthy, Healthy, Healthy, Healthy}},
		{"only open bucket", observed(connectors.Row{"bucket_at": at.Add(-15 * time.Minute)}),
			[]Status{Healthy, Healthy, Healthy, Unavailable}},
		{"late closed bucket", observed(connectors.Row{"bucket_at": at.Add(-24 * time.Hour)}),
			[]Status{Stale, Healthy, Healthy, Stale}},
		{"future timestamp", observed(connectors.Row{"bucket_at": at.Add(time.Second)}),
			[]Status{Degraded, Healthy, Healthy, Degraded}},
		{"duplicate bucket", observed(
			connectors.Row{"bucket_at": at.Add(-75 * time.Minute)},
			connectors.Row{"bucket_at": at.Add(-75 * time.Minute).In(time.FixedZone("west", -3600))},
		), []Status{Healthy, Healthy, Degraded, Healthy}},
		{"missing timestamp", observed(connectors.Row{}),
			[]Status{Unavailable, Degraded, Unavailable, Unavailable}},
		{"empty window", observed(), []Status{Unavailable, Unavailable, Unavailable, Unavailable}},
		{"source error", connectors.Result[[]connectors.Row]{State: connectors.Error, Err: errors.New("failed")},
			[]Status{Unavailable, Unavailable, Unavailable, Unavailable}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			results, err := runner.Evaluate(dataset, projection, at, tc.input)
			if err != nil || len(results) != len(tc.want) {
				t.Fatalf("evaluate = %+v, %v", results, err)
			}
			for i, result := range results {
				if result.Status != tc.want[i] || !result.ObservedAt.Equal(at) {
					t.Errorf("%s = %+v, want %s", result.CheckID, result, tc.want[i])
				}
				if result.Status == Unavailable && result.MeasuredValue != nil {
					t.Errorf("unavailable %s contains a measurement", result.CheckID)
				}
				if tc.input.State != connectors.Available && result.ObservationCount != nil {
					t.Errorf("unreachable source has a row count: %s", result.CheckID)
				}
			}
			if tc.name == "closed plus open buckets" && (results[3].MeasuredValue == nil || *results[3].MeasuredValue != 900) {
				t.Errorf("rollup lag = %+v, want 900 seconds", results[3])
			}
		})
	}
}

func TestTimestampMonotonicityUsesDeclaredSequence(t *testing.T) {
	runner := qualityRunner(t)
	at := time.Date(2026, 1, 2, 3, 15, 0, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		olderID int64
		newerID int64
		older   time.Time
		want    Status
	}{
		{"sort by run ID", 2, 10, at.Add(-time.Minute), Healthy},
		{"allow timestamp ties", 2, 10, at, Healthy},
		{"clock regression", 10, 2, at.Add(-time.Minute), Degraded},
		{"unresolved ordering tie", 2, 2, at.Add(-time.Minute), Unavailable},
		{"large distinct IDs", 1 << 60, 1<<60 + 1, at.Add(-time.Minute), Healthy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := observed(
				connectors.Row{"run_id": tc.newerID, "created_at": at, "status": "succeeded"},
				connectors.Row{"run_id": tc.olderID, "created_at": tc.older, "status": "succeeded"},
			)
			results, err := runner.Evaluate("ai_control_runs", "ai_control.v_ops_task_runs", at, input)
			if err != nil {
				t.Fatal(err)
			}
			if got := results[3]; got.CheckID != "event_order" || got.Status != tc.want {
				t.Fatalf("order = %+v, want %s", got, tc.want)
			}
		})
	}
}

func observed(rows ...connectors.Row) connectors.Result[[]connectors.Row] {
	return connectors.Result[[]connectors.Row]{State: connectors.Available, Data: rows}
}

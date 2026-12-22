package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"dataops/internal/analytics"
	"dataops/internal/catalog"
	"dataops/internal/pipelines"
	"dataops/internal/quality"
)

func testCatalog(t *testing.T) *catalog.Catalog {
	t.Helper()
	contracts, err := catalog.Load("../../contracts")
	if err != nil {
		t.Fatal(err)
	}
	contracts.Datasets[0].UpstreamLineage = append(contracts.Datasets[0].UpstreamLineage,
		catalog.Upstream{Asset: "dataset:prometheus_infra", Classification: "ops"},
		catalog.Upstream{Asset: "/unapproved/asset/path", Classification: "ops"},
	)
	for _, d := range contracts.Datasets {
		if d.ID == "prometheus_infra" {
			d.ID, d.Classification, d.Source = "restricted_fixture", "private", "restricted_projection"
			eligible := false
			d.OpsMartEligible = &eligible
			d.UpstreamLineage = []catalog.Upstream{{Asset: "restricted_asset", Classification: "private"}}
			contracts.Datasets = append(contracts.Datasets, d)
			break
		}
	}
	for _, q := range contracts.Quality {
		if q.DatasetID == "prometheus_infra" {
			q.DatasetID, q.Projection = "restricted_fixture", "restricted_projection"
			contracts.Quality = append(contracts.Quality, q)
			break
		}
	}
	return contracts
}

func request(t *testing.T, api http.Handler, method, target string, status int) *httptest.ResponseRecorder {
	t.Helper()
	response := httptest.NewRecorder()
	api.ServeHTTP(response, httptest.NewRequest(method, target, nil))
	if response.Code != status || response.Header().Get("Content-Type") != "application/json" ||
		response.Header().Get("Cache-Control") != "no-store" || !json.Valid(response.Body.Bytes()) {
		t.Fatalf("%s %s returned %d, %s", method, target, response.Code, response.Body.String())
	}
	for _, forbidden := range []string{"restricted_fixture", "restricted_projection", "restricted_asset", "excluded_upstream", "ai_verified", "/unapproved/asset/path"} {
		if strings.Contains(response.Body.String(), forbidden) {
			t.Fatalf("response exposes %q: %s", forbidden, response.Body.String())
		}
	}
	return response
}

func decode[T any](t *testing.T, response *httptest.ResponseRecorder) T {
	t.Helper()
	var result T
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestRoutesServeApprovedSnapshot(t *testing.T) {
	contracts := testCatalog(t)
	at := time.Date(2026, 1, 4, 2, 0, 0, 0, time.UTC)
	earlier := at.Add(-time.Hour)
	later := at.Add(time.Hour)
	approved := analytics.Feature{DatasetID: "prometheus_infra", Name: "scrape_success_ratio"}
	other := analytics.Feature{DatasetID: "appdb_backups", Name: "raw_bytes"}
	restricted := analytics.Feature{DatasetID: "restricted_fixture", Name: "scrape_success_ratio"}
	coefficient := 0.75
	snapshot := &Snapshot{
		Correlations: []analytics.Correlation{
			{Left: approved, Right: other, Coefficient: &coefficient, SampleCount: 12, Status: analytics.Available},
			{Left: other, Right: approved, SampleCount: 1, Status: analytics.InsufficientData},
			{Left: approved, Right: restricted, Coefficient: &coefficient, SampleCount: 12, Status: analytics.Available},
		},
		Anomalies: []analytics.Anomaly{
			{Feature: approved, ObservedAt: at, Method: analytics.MAD, Severity: analytics.Critical, Score: 8},
			{Feature: restricted, ObservedAt: at, Method: analytics.MAD, Severity: analytics.Warning, Score: 3},
		},
		Forecasts: []analytics.Forecast{
			{Feature: approved, ModelVersion: analytics.LinearTrend, IssuedAt: at, TargetAt: later, Estimate: 2, LowerBound: 1, UpperBound: 3},
			{Feature: restricted, ModelVersion: analytics.LinearTrend, IssuedAt: at, TargetAt: later, Estimate: 2, LowerBound: 1, UpperBound: 3},
		},
		Runs: []PipelineRun{
			{ID: 1, Pipeline: "quality", DatasetIDs: []string{approved.DatasetID}, ContractRevision: "rev1", Attempt: 1,
				Status: pipelines.Running, WindowStart: earlier, WindowEnd: at, StartedAt: at},
			{ID: 2, Pipeline: "quality", DatasetIDs: []string{approved.DatasetID, restricted.DatasetID}, ContractRevision: "rev1", Attempt: 1,
				Status: pipelines.Succeeded, WindowStart: earlier, WindowEnd: at, StartedAt: at, FinishedAt: &later},
		},
	}
	for _, suite := range contracts.Quality {
		var status quality.Status
		switch suite.DatasetID {
		case approved.DatasetID, restricted.DatasetID:
			status = quality.Healthy
		case other.DatasetID:
			status = quality.Stale
		case "appdb_audit":
			status = quality.Degraded
		default:
			continue
		}
		checks, older := []CheckResult{}, []CheckResult{}
		for _, check := range suite.Checks {
			checks = append(checks, CheckResult{ID: check.ID, Status: status})
			older = append(older, CheckResult{ID: check.ID, Status: quality.Unavailable})
		}
		snapshot.Quality = append(snapshot.Quality,
			QualitySuite{DatasetID: suite.DatasetID, Projection: suite.Projection, ObservedAt: &at, RunID: 2, Checks: checks},
			QualitySuite{DatasetID: suite.DatasetID, Projection: suite.Projection, ObservedAt: &earlier, RunID: 1, Checks: older},
		)
	}
	api, err := New(contracts, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/healthz", "/readyz"} {
		result := decode[map[string]string](t, request(t, api, http.MethodGet, path, 200))
		if len(result) != 1 || result["status"] != "healthy" {
			t.Fatalf("%s returned %+v", path, result)
		}
	}
	pageOne := decode[collection[dataset]](t, request(t, api, http.MethodGet, "/api/v1/catalog?limit=1", 200))
	if len(pageOne.Items) != 1 || pageOne.NextOffset == nil || *pageOne.NextOffset != 1 {
		t.Fatalf("unexpected first catalog page: %+v", pageOne)
	}
	first := pageOne.Items[0]
	if first.Classification != "ops" || first.FreshnessSLASeconds == 0 || len(first.Projections[0].Fields) == 0 ||
		!slices.Contains(first.UpstreamLineage, lineageEdge{"dataset:prometheus_infra", "ops"}) {
		t.Fatalf("missing catalog metadata: %+v", first)
	}
	remainder := decode[collection[dataset]](t, request(t, api, http.MethodGet, "/api/v1/catalog?offset=1&limit=100", 200))
	if len(remainder.Items) != 6 || remainder.NextOffset != nil {
		t.Fatalf("unexpected remaining catalog page: %+v", remainder)
	}
	q := decode[collection[QualitySuite]](t, request(t, api, http.MethodGet, "/api/v1/quality", 200))
	if len(q.Items) != 8 {
		t.Fatalf("unexpected suite count: %d", len(q.Items))
	}
	expected := map[string]quality.Status{approved.DatasetID: quality.Healthy, other.DatasetID: quality.Stale, "appdb_audit": quality.Degraded}
	for _, suite := range q.Items {
		if want, ok := expected[suite.DatasetID]; ok {
			if suite.Status != want || suite.RunID != 2 || suite.ObservedAt == nil || !suite.ObservedAt.Equal(at) {
				t.Fatalf("did not select latest suite: %+v", suite)
			}
		} else if suite.Status != quality.Unavailable || suite.ObservedAt != nil {
			t.Fatalf("missing suite lacks unavailable state: %+v", suite)
		}
	}
	runs := decode[collection[PipelineRun]](t, request(t, api, http.MethodGet, "/api/v1/pipelines/runs", 200))
	if len(runs.Items) != 1 || runs.Items[0].ID != 1 || runs.Items[0].Status != pipelines.Running {
		t.Fatalf("unexpected execution ledger: %+v", runs)
	}
	correlations := decode[collection[analytics.Correlation]](t, request(t, api, http.MethodGet, "/api/v1/analytics/correlations", 200))
	if len(correlations.Items) != 2 || correlations.Items[0].Coefficient == nil ||
		*correlations.Items[0].Coefficient != coefficient || correlations.Items[1].Coefficient != nil {
		t.Fatalf("unexpected correlations: %+v", correlations)
	}
	anomalies := decode[collection[analytics.Anomaly]](t, request(t, api, http.MethodGet, "/api/v1/analytics/anomalies", 200))
	if len(anomalies.Items) != 1 || anomalies.Items[0].Score != 8 {
		t.Fatalf("unexpected anomalies: %+v", anomalies)
	}
	forecasts := decode[collection[analytics.Forecast]](t, request(t, api, http.MethodGet, "/api/v1/analytics/forecasts", 200))
	if len(forecasts.Items) != 1 || forecasts.Items[0].Estimate != 2 {
		t.Fatalf("unexpected forecasts: %+v", forecasts)
	}
}

func TestReadOnlyMethodsPaginationAndUnavailable(t *testing.T) {
	api, err := New(testCatalog(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{
		"/healthz", "/readyz", "/api/v1/catalog", "/api/v1/quality", "/api/v1/pipelines/runs",
		"/api/v1/analytics/correlations", "/api/v1/analytics/anomalies", "/api/v1/analytics/forecasts",
	} {
		for _, method := range []string{http.MethodPost, http.MethodHead, http.MethodPut, http.MethodDelete, http.MethodOptions} {
			result := request(t, api, method, path, 405)
			if result.Header().Get("Allow") != "GET" || decode[map[string]string](t, result)["error"] != "method_not_allowed" {
				t.Fatalf("bad method rejection: %s", result.Body.String())
			}
		}
	}
	for _, query := range []string{"limit=0", "limit=101", "limit=1&limit=2", "limit=abc", "offset=-1", "offset=%zz", "extra=2"} {
		r := request(t, api, http.MethodGet, "/api/v1/quality?"+query, 400)
		if decode[map[string]string](t, r)["error"] != "invalid_pagination" {
			t.Fatalf("unexpected pagination error: %s", r.Body.String())
		}
	}
	request(t, api, http.MethodGet, "/api/v1/missing", 404)
	unavailable := decode[collection[PipelineRun]](t, request(t, api, http.MethodGet, "/api/v1/pipelines/runs", 200))
	if unavailable.Status != "unavailable" || unavailable.Items == nil || len(unavailable.Items) != 0 {
		t.Fatalf("empty ledger is not explicit: %+v", unavailable)
	}
}

func TestDecodeSnapshotRejectsUnknownAndOversizedInput(t *testing.T) {
	for _, input := range []string{
		"null", "{} {}", `{"runs":[{"error_summary":"discard"}]}`,
		"{}" + strings.Repeat(" ", maxSnapshotBytes),
	} {
		if _, err := DecodeSnapshot(strings.NewReader(input)); err == nil {
			t.Fatal("accepted invalid snapshot")
		}
	}
	if _, err := DecodeSnapshot(strings.NewReader(`{"runs":[]}`)); err != nil {
		t.Fatal(err)
	}
}

package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"dataops/internal/config"
	"dataops/internal/pipelines"
)

func testRuntimeStore(t *testing.T, bootstrap config.BootstrapSettings) *config.ConfigStore {
	t.Helper()
	t.Setenv("DATAOPS_QUERY_TIMEOUT", "5s")
	t.Setenv("DATAOPS_MAX_HISTORY_RUNS", "10")
	store, err := config.OpenStore(bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func opsRequest(t *testing.T, h http.Handler, method, path, token string, origin *string, body string, want int) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", token)
	}
	if origin != nil {
		req.Header.Set("Origin", *origin)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != want {
		t.Fatalf("%s %s returned %d, want %d: %s", method, path, rec.Code, want, rec.Body.String())
	}
	return rec
}

func TestInternalAuthAndManualRequests(t *testing.T) {
	const cfg = "/api/internal/config"
	const run = "/api/internal/pipelines/run"
	const bearer = "Bearer sample-ops-token"
	store := testRuntimeStore(t, config.BootstrapSettings{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	scheduler := pipelines.NewScheduler(ctx)
	disabled := InternalHandler(store, "", scheduler.Trigger)
	ops := InternalHandler(store, "sample-ops-token", scheduler.Trigger)
	origin, emptyOrigin := "https://browser.invalid", ""

	for _, endpoint := range []struct{ method, path string }{
		{http.MethodGet, cfg}, {http.MethodPut, cfg}, {http.MethodPost, run},
	} {
		opsRequest(t, disabled, endpoint.method, endpoint.path, bearer, nil, "", http.StatusServiceUnavailable)
		opsRequest(t, ops, endpoint.method, endpoint.path, bearer, &origin, "", http.StatusForbidden)
		opsRequest(t, ops, endpoint.method, endpoint.path, bearer, &emptyOrigin, "", http.StatusForbidden)
		for _, header := range []string{"", "Basic sample-ops-token", "Bearer sample-ops-tokeN", "Bearer short", bearer + " "} {
			opsRequest(t, ops, endpoint.method, endpoint.path, header, nil, "", http.StatusUnauthorized)
		}
	}
	opsRequest(t, ops, http.MethodGet, cfg, bearer, nil, "", http.StatusOK)
	opsRequest(t, ops, http.MethodGet, run, bearer, nil, "", http.StatusMethodNotAllowed)
	opsRequest(t, ops, http.MethodPost, run, bearer, nil, "", http.StatusAccepted)
	opsRequest(t, ops, http.MethodPost, run, bearer, nil, "", http.StatusConflict)
	cancel()
	opsRequest(t, ops, http.MethodPost, run, bearer, nil, "", http.StatusServiceUnavailable)
}

func TestRuntimeConfigPUTAndPublicIsolation(t *testing.T) {
	const path = "/api/internal/config"
	const token = "sample-ops-token"
	const bearer = "Bearer " + token
	b := config.BootstrapSettings{OpsToken: token, ConfigPath: filepath.Join(t.TempDir(), "runtime.json")}
	store := testRuntimeStore(t, b)
	ops := InternalHandler(store, b.OpsToken, func() error { return nil })
	provider, err := OpenRuntimeSnapshotProvider(testCatalog(t), b, store)
	if err != nil {
		t.Fatal(err)
	}
	public, err := provider.Handler()
	if err != nil {
		t.Fatal(err)
	}
	original := opsRequest(t, ops, http.MethodGet, path, bearer, nil, "", http.StatusOK)
	initial := decode[config.RuntimeSettings](t, original)
	for _, body := range []string{
		"null", original.Body.String() + " {}", `{"DATAOPS_PG_DSN_APPDB":"private-dsn"}`,
		`{"sources":{"iot_api":{"enabled":true,"url":"https://iot.invalid","token":"private-token"}}}`,
		`{"sources":{"unknown_source":{"enabled":true,"url":"https://iot.invalid"}}}`,
	} {
		response := opsRequest(t, ops, http.MethodPut, path, bearer, nil, body, http.StatusBadRequest)
		if strings.Contains(response.Body.String(), "private-") {
			t.Fatalf("validation response echoed user-supplied data: %s", response.Body)
		}
	}
	for _, change := range []func(*config.RuntimeSettings){
		func(s *config.RuntimeSettings) { s.PipelineIntervalSeconds = 59 },
		func(s *config.RuntimeSettings) { s.PipelineIntervalSeconds = 86401 },
		func(s *config.RuntimeSettings) { s.QueryTimeoutSeconds = 4 },
		func(s *config.RuntimeSettings) { s.QueryTimeoutSeconds = 121 },
		func(s *config.RuntimeSettings) { s.MaxHistoryRuns = 9 },
		func(s *config.RuntimeSettings) { s.MaxHistoryRuns = 501 },
		func(s *config.RuntimeSettings) { s.Sources.IoTAPI = config.SourceSettings{Enabled: true} },
		func(s *config.RuntimeSettings) { s.Sources.IoTAPI.URL = "https://user:password@iot.invalid" },
		func(s *config.RuntimeSettings) { s.Sources.IoTAPI.URL = "postgres://localhost" },
		func(s *config.RuntimeSettings) { s.Sources.IoTAPI.URL = "http:///missing-host" },
	} {
		next := initial
		change(&next)
		body, err := json.Marshal(next)
		if err != nil {
			t.Fatal(err)
		}
		opsRequest(t, ops, http.MethodPut, path, bearer, nil, string(body), http.StatusBadRequest)
	}
	opsRequest(t, public, http.MethodPut, path, bearer, nil, original.Body.String(), http.StatusMethodNotAllowed)
	opsRequest(t, public, http.MethodPost, "/api/internal/pipelines/run", bearer, nil, "", http.StatusMethodNotAllowed)
	opsRequest(t, public, http.MethodGet, path, bearer, nil, "", http.StatusNotFound)
	if store.Current() != initial {
		t.Fatal("invalid requests changed the active configuration")
	}
	next := initial
	next.PipelineEnabled = true
	next.PipelineIntervalSeconds = 60
	payload, err := json.Marshal(next)
	if err != nil {
		t.Fatal(err)
	}
	ok := opsRequest(t, ops, http.MethodPut, path, bearer, nil, string(payload), http.StatusOK)
	active := decode[config.RuntimeSettings](t, ok)
	if active.Version != initial.Version+1 || active.PipelineIntervalSeconds != 60 || active.UpdatedAt.Before(initial.UpdatedAt) {
		t.Fatalf("unexpected successful update response: %s", ok.Body)
	}
	opsRequest(t, ops, http.MethodPut, path, bearer, nil, string(payload), http.StatusConflict)
	status := opsRequest(t, public, http.MethodGet, "/api/v1/config", "", nil, "", http.StatusOK)
	view := decode[ConfigView](t, status)
	if view.RuntimeSettings == nil || *view.RuntimeSettings != active || view.PipelineInterval != "1m0s" {
		t.Fatalf("public config did not reflect the successful update: %s", status.Body)
	}
	for _, response := range []string{original.Body.String(), ok.Body.String(), status.Body.String()} {
		if strings.Contains(response, token) || strings.Contains(response, b.ConfigPath) {
			t.Fatalf("response contained bootstrap settings: %s", response)
		}
	}
}

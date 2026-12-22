package connectors

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHTTPSourceRoutesAndProjections(t *testing.T) {
	routes := map[string]string{
		"/api/internal/rollup-health":   `{"oldest_dirty_lag_sec":0,"dirty_series_count":0,"streams":{"private":{}}}`,
		"/api/status/summary":           `{"sampled_at":100,"age_sec":0,"nodes":[{"name":"bear","cpu_pct":0}],"sensors":{"temp_c":20}}`,
		"/api/alerts":                   `{"alerts":[],"generated_at":110}`,
		"/api/internal/cassetto/status": `{"cloud_connected":false,"staged":0,"last_sync_error":"private"}`,
		"/v1/runs?summary=true":         `[{"id":42,"status":"queued","created_at":"2026-01-01T00:00:00Z","prompt":"private"}]`,
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, ok := routes[r.URL.RequestURI()]
		if r.Method != http.MethodGet || !ok || r.Header.Get("Authorization") != "Bearer mock-token" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.RequestURI())
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		fmt.Fprint(w, body)
	}))
	defer server.Close()
	config := HTTPSourceConfig{BaseURL: server.URL, BearerToken: "mock-token"}
	sources, err := NewHTTPSources(HTTPConfig{PiMix: config, LabOps: config, Dimora: config, Cassetto: config, AIControl: config})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	health := sources.RollupHealth(ctx)
	if health.State != Available || health.Data.DirtySeriesCount == nil || *health.Data.DirtySeriesCount != 0 {
		t.Fatalf("rollup health = %+v", health)
	}
	lab := sources.LabOpsSummary(ctx)
	if lab.State != Available || len(lab.Data.Nodes) != 1 || lab.Data.Nodes[0].CPUPercent == nil ||
		*lab.Data.Nodes[0].CPUPercent != 0 || lab.Data.Nodes[0].Load1 != nil {
		t.Fatalf("LabOps summary = %+v", lab)
	}
	alerts := sources.DimoraAlerts(ctx)
	if alerts.State != Available || alerts.Data.ReturnedAlerts != 0 || alerts.Data.GeneratedAt == nil {
		t.Fatalf("alerts = %+v", alerts)
	}
	cassetto := sources.CassettoStatus(ctx)
	if cassetto.State != Available || cassetto.Data.CloudConnected == nil || *cassetto.Data.CloudConnected ||
		cassetto.Data.Staged == nil || *cassetto.Data.Staged != 0 || cassetto.Data.Errors != nil {
		t.Fatalf("Cassetto status = %+v", cassetto)
	}
	ai := sources.AIRuns(ctx)
	if ai.State != Available || len(ai.Data) != 1 || *ai.Data[0].ID != 42 || ai.Data[0].StartedAt != nil {
		t.Fatalf("AI runs = %+v", ai)
	}
}

func TestHTTPSourceFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   State
	}{
		{"missing measurements", 200, `{}`, Unavailable},
		{"null", 200, `null`, Unavailable},
		{"no content", 204, "", Unavailable},
		{"unreachable upstream", 503, "private response", Unavailable},
		{"malformed", 200, `{"oldest_dirty_lag_sec":`, Error},
		{"denied", 403, "private response", Error},
		{"trailing JSON", 200, `{}{}`, Error},
		{"oversized streamed body", 200, strings.Repeat(" ", maxResponseBytes+1), Error},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				w.(http.Flusher).Flush()
				io.WriteString(w, tc.body)
			}))
			defer server.Close()
			sources, err := NewHTTPSources(HTTPConfig{PiMix: HTTPSourceConfig{BaseURL: server.URL}})
			if err != nil {
				t.Fatal(err)
			}
			result := sources.RollupHealth(t.Context())
			if result.State != tc.want || result.Err == nil || strings.Contains(result.Err.Error(), "private response") ||
				result.Data.DirtySeriesCount != nil || result.Data.OldestDirtyLagSeconds != nil {
				t.Fatalf("result = %+v, want %s with absent data", result, tc.want)
			}
		})
	}
	t.Run("unconfigured", func(t *testing.T) {
		sources, err := NewHTTPSources(HTTPConfig{})
		if err != nil {
			t.Fatal(err)
		}
		if got := sources.DimoraAlerts(t.Context()); got.State != Unavailable || got.Err == nil {
			t.Fatalf("result = %+v", got)
		}
	})
}

func TestHTTPRedirectAndCancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect/api/internal/rollup-health" {
			http.Redirect(w, r, "/unexpected", http.StatusFound)
			return
		}
		if r.URL.Path == "/unexpected" {
			t.Error("followed source redirect")
			return
		}
		<-r.Context().Done()
	}))
	defer server.Close()
	makeSources := func(base string) *HTTPSources {
		t.Helper()
		sources, err := NewHTTPSources(HTTPConfig{PiMix: HTTPSourceConfig{BaseURL: base}})
		if err != nil {
			t.Fatal(err)
		}
		return sources
	}
	if got := makeSources(server.URL + "/redirect").RollupHealth(t.Context()); got.State != Error {
		t.Fatalf("redirect result = %+v", got)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if got := makeSources(server.URL).RollupHealth(ctx); got.State != Unavailable {
		t.Fatalf("cancelled request = %+v", got)
	}
}

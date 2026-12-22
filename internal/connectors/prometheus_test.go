package connectors

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestPrometheusInstantAndRange(t *testing.T) {
	at := time.Unix(1760000000, 125000000).UTC()
	expression := `avg(up{job="infra"})`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		if r.Method != http.MethodGet || query.Get("query") != expression || query.Get("timeout") != "5s" {
			t.Errorf("unexpected Prometheus request: %s %s", r.Method, r.URL)
		}
		switch r.URL.Path {
		case "/api/v1/query":
			if query.Get("time") != at.Format(time.RFC3339Nano) {
				t.Error("incorrect instant evaluation time")
			}
			fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1760000000.125,"0"]}]}}`)
		case "/api/v1/query_range":
			if query.Get("start") != at.Add(-time.Minute).Format(time.RFC3339Nano) ||
				query.Get("end") != at.Format(time.RFC3339Nano) || query.Get("step") != "30" {
				t.Error("incorrect range bounds")
			}
			fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1759999940.125,"NaN"],[1759999970.125,"0"],[1760000000.125,"1"]]}]}}`)
		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer server.Close()
	prom, err := NewPrometheus(server.URL, "", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	instant := prom.Instant(t.Context(), expression, at)
	if instant.State != Available || len(instant.Data) != 1 || len(instant.Data[0].Samples) != 1 {
		t.Fatalf("instant = %+v", instant)
	}
	sample := instant.Data[0].Samples[0]
	if sample.Value == nil || *sample.Value != 0 || !sample.At.Equal(at) {
		t.Fatalf("sample = %+v", sample)
	}
	window := prom.Range(t.Context(), expression, at.Add(-time.Minute), at, 30*time.Second)
	if window.State != Available || len(window.Data) != 1 || len(window.Data[0].Samples) != 3 || window.Data[0].Samples[0].Value != nil {
		t.Fatalf("range = %+v", window)
	}
	projected := prom.ScrapeAvailability(t.Context(), expression, at.Add(-time.Minute), at, 30*time.Second)
	if projected.State != Available || len(projected.Data) != 2 || projected.Data[0]["scrape_success_ratio"] != float64(0) {
		t.Fatalf("availability = %+v", projected)
	}
}

func TestPrometheusNoEvidence(t *testing.T) {
	for _, tc := range []struct {
		body string
		want State
	}{
		{`{"status":"success","data":{"resultType":"vector","result":[]}}`, Unavailable},
		{`{"status":"success","data":{"resultType":"scalar","result":[0,"NaN"]}}`, Unavailable},
		{`{"status":"success","data":{"resultType":"scalar","result":[0,"bad"]}}`, Error},
		{`{"status":"error","errorType":"timeout"}`, Unavailable},
		{`{"status":"error","errorType":"bad_data"}`, Error},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, tc.body)
		}))
		prom, err := NewPrometheus(server.URL, "", 5*time.Second)
		if err != nil {
			server.Close()
			t.Fatal(err)
		}
		got := prom.Instant(t.Context(), "up", time.Now())
		server.Close()
		if got.State != tc.want || got.Data != nil || got.Err == nil {
			t.Errorf("response %s: %+v, want %s", tc.body, got, tc.want)
		}
	}
}

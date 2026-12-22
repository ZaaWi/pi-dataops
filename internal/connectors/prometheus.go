package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type Prometheus struct {
	source  endpoint
	timeout time.Duration
}

type Sample struct {
	At    time.Time
	Value *float64
}

type Series struct {
	Labels  map[string]string
	Samples []Sample
}

func NewPrometheus(baseURL, bearerToken string, timeout time.Duration) (*Prometheus, error) {
	source, err := newEndpoint(baseURL, bearerToken, timeout)
	if err != nil {
		return nil, err
	}
	return &Prometheus{source: source, timeout: timeout}, nil
}

func (p *Prometheus) Instant(ctx context.Context, expression string, at time.Time) Result[[]Series] {
	if at.IsZero() {
		return failure[[]Series](Error, "Prometheus instant query requires an evaluation time")
	}
	return p.query(ctx, "/api/v1/query", expression, url.Values{"time": {at.UTC().Format(time.RFC3339Nano)}})
}

func (p *Prometheus) Range(ctx context.Context, expression string, start, end time.Time, step time.Duration) Result[[]Series] {
	if err := ValidatePrometheusRange(end.Sub(start), step); err != nil {
		return Result[[]Series]{State: Error, Err: err}
	}
	return p.query(ctx, "/api/v1/query_range", expression, url.Values{
		"start": {start.UTC().Format(time.RFC3339Nano)},
		"end":   {end.UTC().Format(time.RFC3339Nano)},
		"step":  {strconv.FormatFloat(step.Seconds(), 'f', -1, 64)},
	})
}

func ValidatePrometheusRange(window, step time.Duration) error {
	if window <= 0 || window > MaxWindow || step < time.Millisecond || window/step >= 10000 {
		return errors.New("invalid Prometheus range window or step")
	}
	return nil
}

type promResponse struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Data      struct {
		Type   string          `json:"resultType"`
		Result json.RawMessage `json:"result"`
	} `json:"data"`
}

type promSeries struct {
	Metric map[string]string `json:"metric"`
	Value  json.RawMessage   `json:"value"`
	Values []json.RawMessage `json:"values"`
}

func (p *Prometheus) query(ctx context.Context, path, expression string, params url.Values) Result[[]Series] {
	if strings.TrimSpace(expression) == "" || len(expression) > 8192 {
		return failure[[]Series](Error, "invalid Prometheus expression length")
	}
	params.Set("query", expression)
	if p.timeout > 0 {
		params.Set("timeout", p.timeout.String())
	}
	received := getJSON[promResponse](ctx, p.source, path, params)
	if received.State != Available {
		return propagate[promResponse, []Series](received)
	}
	response := received.Data
	if response.Status != "success" {
		if response.ErrorType == "timeout" || response.ErrorType == "canceled" {
			return failure[[]Series](Unavailable, "Prometheus query timed out or was cancelled")
		}
		return failure[[]Series](Error, "Prometheus query failed")
	}
	if len(response.Data.Result) == 0 || string(response.Data.Result) == "null" {
		return failure[[]Series](Unavailable, "Prometheus result is absent")
	}

	var raw []promSeries
	switch {
	case path == "/api/v1/query" && response.Data.Type == "scalar":
		raw = []promSeries{{Value: response.Data.Result}}
	case path == "/api/v1/query" && response.Data.Type == "vector",
		path == "/api/v1/query_range" && response.Data.Type == "matrix":
		if err := json.Unmarshal(response.Data.Result, &raw); err != nil {
			return failure[[]Series](Error, "invalid Prometheus series")
		}
	default:
		return failure[[]Series](Error, "unsupported Prometheus result type")
	}
	result := make([]Series, 0, len(raw))
	hasEvidence := false
	for _, item := range raw {
		pairs := item.Values
		if response.Data.Type != "matrix" {
			pairs = []json.RawMessage{item.Value}
		}
		series := Series{Labels: item.Metric}
		for _, pair := range pairs {
			if len(pair) == 0 || string(pair) == "null" {
				continue
			}
			sample, ok := decodeSample(pair)
			if !ok {
				return failure[[]Series](Error, "invalid Prometheus sample")
			}
			hasEvidence = hasEvidence || sample.Value != nil
			series.Samples = append(series.Samples, sample)
		}
		result = append(result, series)
	}
	if !hasEvidence {
		return failure[[]Series](Unavailable, "Prometheus result contains no finite samples")
	}
	return available(result)
}

func decodeSample(raw json.RawMessage) (Sample, bool) {
	var pair []json.RawMessage
	var at *float64
	var text *string
	if json.Unmarshal(raw, &pair) != nil || len(pair) != 2 ||
		json.Unmarshal(pair[0], &at) != nil || at == nil ||
		*at < -62135596800 || *at >= 253402300800 ||
		json.Unmarshal(pair[1], &text) != nil {
		return Sample{}, false
	}
	sec, fraction := math.Modf(*at)
	sample := Sample{At: time.Unix(int64(sec), int64(math.Round(fraction*1e9))).UTC()}
	if text == nil {
		return sample, true
	}
	value, err := strconv.ParseFloat(*text, 64)
	if err != nil {
		return Sample{}, false
	}
	if !math.IsNaN(value) && !math.IsInf(value, 0) {
		sample.Value = &value
	}
	return sample, true
}

// ScrapeAvailability projects a range of a configured aggregate ratio query.
// Require a single unlabelled series so per-target values cannot enter quality.
func (p *Prometheus) ScrapeAvailability(ctx context.Context, expression string, start, end time.Time, step time.Duration) Result[[]Row] {
	received := p.Range(ctx, expression, start, end, step)
	if received.State != Available {
		return propagate[[]Series, []Row](received)
	}
	if len(received.Data) != 1 || len(received.Data[0].Labels) != 0 {
		return failure[[]Row](Error, "scrape availability query must return one aggregate series")
	}
	var rows []Row
	for _, sample := range received.Data[0].Samples {
		if sample.Value == nil {
			continue
		}
		if *sample.Value < 0 || *sample.Value > 1 {
			return failure[[]Row](Error, "scrape availability ratio is out of range")
		}
		rows = append(rows, Row{"observed_at": sample.At, "scrape_success_ratio": *sample.Value})
	}
	return available(rows)
}

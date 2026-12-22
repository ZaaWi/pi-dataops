package analytics

import (
	"encoding/json"
	"math"
	"testing"
	"time"
)

var start = time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC)

func aligned(t *testing.T, values ...[]float64) []Series {
	t.Helper()
	inputs := make([]Input, 0, len(values))
	for i, row := range values {
		input := Input{Feature: Feature{DatasetID: []string{"backup", "wan", "spend"}[i], Name: "metric"}}
		for j, value := range row {
			input.Points = append(input.Points, Point{At: start.Add(time.Duration(j) * time.Hour), Value: value})
		}
		inputs = append(inputs, input)
	}
	result, err := Align(start, start.Add(time.Duration(len(values[0]))*time.Hour), time.Hour, inputs)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestAlignUTCAndGaps(t *testing.T) {
	local := start.In(time.FixedZone("offset", 2*60*60))
	input := Input{Feature: Feature{"backup", "bytes"}, Points: []Point{
		{local.Add(3 * time.Hour), 99},
		{local.Add(20 * time.Minute), 2},
		{local.Add(-time.Nanosecond), 99},
		{local, 6},
		{local.Add(time.Hour), math.NaN()},
		{local.Add(2 * time.Hour), 0},
	}}
	series, err := Align(local, local.Add(3*time.Hour), time.Hour, []Input{input})
	if err != nil {
		t.Fatal(err)
	}
	got := series[0].Buckets
	if got[0].At != start || got[0].Value != 4 || got[0].SampleCount != 2 ||
		got[1].SampleCount != 0 || !math.IsNaN(got[1].Value) ||
		got[2].SampleCount != 1 || got[2].Value != 0 {
		t.Fatalf("unexpected hourly buckets: %+v", got)
	}
	input.Aggregation = Sum
	series, err = Align(local, local.Add(48*time.Hour), 24*time.Hour, []Input{input})
	if err != nil || series[0].Buckets[0].Value != 107 || !math.IsNaN(series[0].Buckets[1].Value) {
		t.Fatalf("unexpected daily aggregation: %+v, %v", series, err)
	}
	if _, err := Align(start, start.Add((maxBuckets+1)*time.Hour), time.Hour, nil); err == nil {
		t.Fatal("oversized grid accepted")
	}
}

func TestPearsonUsesOverlapAndGuardsSamples(t *testing.T) {
	gap := math.NaN()
	series := aligned(t, []float64{1, 100, 2, gap, 4}, []float64{9, gap, 7, 100, 3})
	result, err := Correlate(9, series, CorrelationConfig{MinSamples: 4})
	if err != nil || len(result) != 1 || result[0].Status != InsufficientData ||
		result[0].SampleCount != 3 || result[0].Coefficient != nil {
		t.Fatalf("unexpected insufficient result: %+v, %v", result, err)
	}
	body, err := json.Marshal(result[0])
	var fields map[string]any
	if err != nil || json.Unmarshal(body, &fields) != nil || fields["coefficient"] != nil {
		t.Fatalf("expected JSON null coefficient: %s, %v", body, err)
	}
	result, err = Correlate(9, series, CorrelationConfig{MinSamples: 3})
	if err != nil || result[0].Status != Available || math.Abs(*result[0].Coefficient+1) > 1e-12 {
		t.Fatalf("unexpected negative correlation: %+v, %v", result, err)
	}
	constant := aligned(t, []float64{1, 1, 1}, []float64{1, 2, 3})
	result, err = Correlate(9, constant, CorrelationConfig{MinSamples: 3})
	if err != nil || result[0].Coefficient != nil {
		t.Fatalf("constant series has a coefficient: %+v, %v", result, err)
	}
}

func TestLagDiscoveryRanksStrongestCrossDomainPair(t *testing.T) {
	gap := math.NaN()
	series := aligned(t, []float64{2, 8, 3, 6, 1, 5, 0}, []float64{gap, gap, 4, 16, 6, 12, 2}, []float64{5, 6, 1, 4, 8, 5, 2})
	series[0].Buckets[4].RollupID = 20
	series[1].Buckets[6].RollupID = 10
	result, err := Correlate(9, series, CorrelationConfig{Lags: []int{-2, -1, 0, 1, 2}, MinSamples: 4, Limit: 1})
	if err != nil || len(result) != 1 {
		t.Fatalf("unexpected ranked results: %+v, %v", result, err)
	}
	best := result[0]
	if best.Left.DatasetID != "wan" || best.Right.DatasetID != "backup" || best.Lag != -2 ||
		best.LeftFeatureID != 10 || best.RightFeatureID != 20 || best.RunID != 9 ||
		best.SampleCount != 5 || best.Coefficient == nil || math.Abs(*best.Coefficient-1) > 1e-12 {
		t.Fatalf("unexpected lag or rollup references: %+v", best)
	}
}

func TestAnomaliesUsePriorWindowAndIgnoreGaps(t *testing.T) {
	for _, method := range []AnomalyMethod{ZScore, MAD} {
		t.Run(string(method), func(t *testing.T) {
			series := aligned(t, []float64{99, 10, 10, math.NaN(), 10, 90})
			series[0].Buckets[5].RollupID = 8
			result, err := DetectAnomalies(7, series[0], AnomalyConfig{Method: method, Window: 4, MinSamples: 3, Threshold: 3, CriticalThreshold: 6})
			if err != nil || len(result) != 1 {
				t.Fatalf("unexpected anomalies: %+v, %v", result, err)
			}
			got := result[0]
			if got.RunID != 7 || got.FeatureID != 8 || got.Method != method || got.Severity != Critical ||
				got.SampleCount != 3 || got.BaselineValue != 10 || got.ObservedValue != 90 || !finite(got.Score) ||
				!got.ObservedAt.Equal(start.Add(5*time.Hour)) {
				t.Fatalf("unexpected anomaly: %+v", got)
			}
		})
	}
}

func TestForecastKeepsTimeGapsAndBounds(t *testing.T) {
	series := aligned(t, []float64{10, 12, math.NaN(), 16, 18, math.NaN()})
	series[0].Buckets[4].RollupID = 20
	config := ForecastConfig{Horizon: 3, MinSamples: 4, BandMultiplier: 1.96}
	result, err := ForecastTrend(11, series[0], config)
	if err != nil || result.Status != Available || len(result.Forecasts) != 3 || result.SampleCount != 4 {
		t.Fatalf("unexpected trend: %+v, %v", result, err)
	}
	for i, f := range result.Forecasts {
		if math.Abs(f.Estimate-float64(22+2*i)) > 1e-12 || f.LowerBound > f.Estimate || f.Estimate > f.UpperBound ||
			!f.TargetAt.Equal(start.Add(time.Duration(6+i)*time.Hour)) || !f.IssuedAt.Equal(start.Add(5*time.Hour)) ||
			f.FeatureID != 20 || f.RunID != 11 || f.ModelVersion != LinearTrend {
			t.Fatalf("unexpected forecast: %+v", f)
		}
	}
	noisy := aligned(t, []float64{10, 13, 13, 18, 17, math.NaN()})
	result, err = ForecastTrend(11, noisy[0], config)
	if err != nil || len(result.Forecasts) != 3 {
		t.Fatalf("unexpected noisy forecasts: %+v, %v", result, err)
	}
	first, last := result.Forecasts[0], result.Forecasts[2]
	if first.UpperBound <= first.Estimate || first.LowerBound >= first.Estimate ||
		last.UpperBound-last.LowerBound <= first.UpperBound-first.LowerBound {
		t.Fatalf("expected nonzero, widening intervals: %+v", result.Forecasts)
	}
	config.MinSamples = 6
	result, err = ForecastTrend(11, noisy[0], config)
	if err != nil || result.Status != InsufficientData || len(result.Forecasts) != 0 {
		t.Fatalf("unexpected insufficient forecast: %+v, %v", result, err)
	}
}

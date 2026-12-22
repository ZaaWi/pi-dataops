package analytics

import (
	"errors"
	"math"
	"slices"
	"time"
)

type AnomalyMethod string

const (
	ZScore AnomalyMethod = "z_score"
	MAD    AnomalyMethod = "mad"
)

type Severity string

const (
	Warning  Severity = "warning"
	Critical Severity = "critical"
)

type Anomaly struct {
	RunID         int64         `json:"run_id,omitempty"`
	FeatureID     int64         `json:"feature_id,omitempty"`
	Feature       Feature       `json:"feature"`
	Method        AnomalyMethod `json:"method"`
	ObservedAt    time.Time     `json:"observed_at"`
	Severity      Severity      `json:"severity"`
	BaselineValue float64       `json:"baseline_value"`
	ObservedValue float64       `json:"observed_value"`
	Score         float64       `json:"score"`
	SampleCount   int           `json:"sample_count"`
}

type AnomalyConfig struct {
	Method            AnomalyMethod
	Window            int // Number of preceding buckets, including gaps.
	MinSamples        int
	Threshold         float64
	CriticalThreshold float64
}

const maxAnomalyWindow = 256

// DetectAnomalies scores each observed bucket against its prior window. A
// departure from a flat baseline receives the largest finite score.
func DetectAnomalies(runID int64, series Series, config AnomalyConfig) ([]Anomaly, error) {
	if err := series.validate(); err != nil {
		return nil, err
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if runID < 0 {
		return nil, errors.New("invalid anomaly run ID")
	}
	scratch := make([]float64, 0, config.Window)
	output := make([]Anomaly, 0)
	for i, current := range series.Buckets {
		if current.SampleCount == 0 {
			continue
		}
		values := scratch[:0]
		scale := math.Abs(current.Value)
		for _, prior := range series.Buckets[max(0, i-config.Window):i] {
			if prior.SampleCount > 0 {
				values = append(values, prior.Value)
				scale = max(scale, math.Abs(prior.Value))
			}
		}
		if len(values) < config.MinSamples || scale == 0 {
			continue
		}
		for j := range values {
			values[j] /= scale
		}
		center, spread := anomalyBaseline(config.Method, values)
		difference := math.Abs(current.Value/scale - center)
		if difference == 0 {
			continue
		}
		score := min(math.MaxFloat64, difference/spread)
		if score < config.Threshold {
			continue
		}
		severity := Warning
		if score >= config.CriticalThreshold {
			severity = Critical
		}
		output = append(output, Anomaly{
			RunID: runID, FeatureID: current.RollupID, Feature: series.Feature, Method: config.Method,
			ObservedAt: current.At.UTC(), Severity: severity, BaselineValue: center * scale,
			ObservedValue: current.Value, Score: score, SampleCount: len(values),
		})
	}
	return output, nil
}

func anomalyBaseline(method AnomalyMethod, values []float64) (center, spread float64) {
	if method == MAD {
		slices.Sort(values)
		center = median(values)
		for i, value := range values {
			values[i] = math.Abs(value - center)
		}
		slices.Sort(values)
		return center, 1.4826 * median(values)
	}
	var variance float64
	for i, value := range values {
		delta := value - center
		center += delta / float64(i+1)
		variance += delta * (value - center)
	}
	return center, math.Sqrt(max(0, variance) / float64(len(values)-1))
}

func median(sorted []float64) float64 {
	n := len(sorted)
	return (sorted[(n-1)/2] + sorted[n/2]) / 2
}

func (c AnomalyConfig) Validate() error {
	if c.Window > maxAnomalyWindow || c.MinSamples < 2 || c.MinSamples > c.Window ||
		!finite(c.Threshold) || c.Threshold <= 0 || !finite(c.CriticalThreshold) || c.CriticalThreshold <= c.Threshold ||
		(c.Method != ZScore && c.Method != MAD) {
		return errors.New("invalid anomaly configuration")
	}
	return nil
}

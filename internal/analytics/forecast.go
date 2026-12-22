package analytics

import (
	"errors"
	"math"
	"time"
)

const (
	LinearTrend = "linear_trend_v1"
	maxHorizon  = 366
)

type Forecast struct {
	RunID        int64     `json:"run_id,omitempty"`
	FeatureID    int64     `json:"feature_id,omitempty"`
	Feature      Feature   `json:"feature"`
	ModelVersion string    `json:"model_version"`
	IssuedAt     time.Time `json:"issued_at"`
	TargetAt     time.Time `json:"target_at"`
	Estimate     float64   `json:"estimate"`
	LowerBound   float64   `json:"lower_bound"`
	UpperBound   float64   `json:"upper_bound"`
}

type ForecastConfig struct {
	Horizon        int
	MinSamples     int
	BandMultiplier float64 // For example, 1.96 for approximate 95% normal prediction bands.
}

type ForecastResult struct {
	Status      EvidenceStatus
	SampleCount int
	Forecasts   []Forecast
}

// ForecastTrend fits least squares against elapsed bucket indices, retaining
// gaps in the time axis. The final grid timestamp is the model's issue time.
// Prediction bands use residual variance and widen with distance from the fit.
func ForecastTrend(runID int64, series Series, config ForecastConfig) (ForecastResult, error) {
	if err := series.validate(); err != nil {
		return ForecastResult{}, err
	}
	if err := config.Validate(); err != nil {
		return ForecastResult{}, err
	}
	if runID < 0 {
		return ForecastResult{}, errors.New("invalid forecast run ID")
	}
	result := ForecastResult{Status: InsufficientData, Forecasts: []Forecast{}}
	var scale float64
	var featureID int64
	for _, bucket := range series.Buckets {
		if bucket.SampleCount > 0 {
			result.SampleCount++
			scale = max(scale, math.Abs(bucket.Value))
			featureID = bucket.RollupID
		}
	}
	if result.SampleCount < config.MinSamples {
		return result, nil
	}
	if scale == 0 {
		scale = 1
	}
	var mx, my, xx, xy, n float64
	for i, bucket := range series.Buckets {
		if bucket.SampleCount == 0 {
			continue
		}
		x, y := float64(i), bucket.Value/scale
		n++
		dx, dy := x-mx, y-my
		mx += dx / n
		my += dy / n
		xx += dx * (x - mx)
		xy += dx * (y - my)
	}
	slope := xy / xx
	var squaredResiduals float64
	for i, bucket := range series.Buckets {
		if bucket.SampleCount > 0 {
			residual := bucket.Value/scale - (my + slope*(float64(i)-mx))
			squaredResiduals += residual * residual
		}
	}
	residualSD := math.Sqrt(squaredResiduals / (n - 2))
	last := len(series.Buckets) - 1
	issued := series.Buckets[last].At.UTC()
	result.Forecasts = make([]Forecast, 0, config.Horizon)
	for step := 1; step <= config.Horizon; step++ {
		offset := float64(last+step) - mx
		estimate := my + slope*offset
		margin := residualSD * config.BandMultiplier * math.Sqrt(1+1/n+offset*offset/xx)
		f := Forecast{
			RunID: runID, FeatureID: featureID, Feature: series.Feature, ModelVersion: LinearTrend,
			IssuedAt: issued, TargetAt: issued.Add(time.Duration(step) * series.Width),
			Estimate: estimate * scale, LowerBound: (estimate - margin) * scale, UpperBound: (estimate + margin) * scale,
		}
		if !finite(f.Estimate) || !finite(f.LowerBound) || !finite(f.UpperBound) {
			return ForecastResult{}, errors.New("forecast overflow")
		}
		result.Forecasts = append(result.Forecasts, f)
	}
	result.Status = Available
	return result, nil
}

func (c ForecastConfig) Validate() error {
	if c.Horizon < 1 || c.Horizon > maxHorizon || c.MinSamples < 3 || c.MinSamples > maxBuckets ||
		!finite(c.BandMultiplier) || c.BandMultiplier <= 0 {
		return errors.New("invalid forecast configuration")
	}
	return nil
}

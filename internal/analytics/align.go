// Package analytics computes bounded analytics over normalized scalar series.
package analytics

import (
	"errors"
	"math"
	"time"
)

const (
	maxBuckets = 4096
	maxSeries  = 32
	maxPoints  = 1_000_000
)

type Feature struct {
	DatasetID string `json:"dataset_id"`
	Name      string `json:"name"`
}

// Point is a normalized scalar observation. NaN marks unavailable evidence.
type Point struct {
	At    time.Time
	Value float64
}

type Aggregation string

const (
	Mean Aggregation = "mean"
	Sum  Aggregation = "sum"
)

type Input struct {
	Feature     Feature
	Aggregation Aggregation // Defaults to Mean.
	Points      []Point
}

type Bucket struct {
	At          time.Time
	Value       float64
	SampleCount int64
	// RollupID can be assigned by a caller with an existing feature_rollups row.
	RollupID int64
}

type Series struct {
	Feature Feature
	Width   time.Duration
	Buckets []Bucket
}

// Align builds a common UTC grid over [start, end). Bounds must lie on the
// grid. NaNs and points outside the window are skipped. Empty buckets are NaN.
func Align(start, end time.Time, width time.Duration, inputs []Input) ([]Series, error) {
	start, end = start.UTC(), end.UTC()
	if !validWidth(width) || start.IsZero() || !start.Equal(start.Truncate(width)) ||
		!end.Equal(end.Truncate(width)) || !end.After(start) || end.Sub(start) > maxBuckets*width ||
		len(inputs) > maxSeries {
		return nil, errors.New("invalid or oversized alignment grid")
	}
	output := make([]Series, 0, len(inputs))
	seen := make(map[Feature]bool)
	points := 0
	for _, input := range inputs {
		if !validFeature(input.Feature) || seen[input.Feature] || len(input.Points) > maxPoints-points ||
			(input.Aggregation != "" && input.Aggregation != Mean && input.Aggregation != Sum) {
			return nil, errors.New("invalid or oversized feature input")
		}
		seen[input.Feature] = true
		points += len(input.Points)
		buckets := make([]Bucket, int(end.Sub(start)/width))
		for i := range buckets {
			buckets[i].At = start.Add(time.Duration(i) * width)
			buckets[i].Value = math.NaN()
		}
		for _, point := range input.Points {
			if point.At.Before(start) || !point.At.Before(end) || math.IsNaN(point.Value) {
				continue
			}
			if !finite(point.Value) {
				return nil, errors.New("non-finite feature observation")
			}
			b := &buckets[int(point.At.Sub(start)/width)]
			b.SampleCount++
			switch {
			case b.SampleCount == 1:
				b.Value = point.Value
			case input.Aggregation == Sum:
				b.Value += point.Value
			default:
				n := float64(b.SampleCount)
				if math.Signbit(b.Value) == math.Signbit(point.Value) {
					b.Value += (point.Value - b.Value) / n
				} else {
					b.Value = b.Value*((n-1)/n) + point.Value/n
				}
			}
			if !finite(b.Value) {
				return nil, errors.New("feature aggregate overflow")
			}
		}
		output = append(output, Series{Feature: input.Feature, Width: width, Buckets: buckets})
	}
	return output, nil
}

func validWidth(width time.Duration) bool {
	return width == time.Hour || width == 24*time.Hour
}

func validFeature(feature Feature) bool {
	return feature.DatasetID != "" && feature.Name != ""
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func (s Series) validate() error {
	if !validFeature(s.Feature) || !validWidth(s.Width) || len(s.Buckets) == 0 || len(s.Buckets) > maxBuckets {
		return errors.New("invalid aligned series")
	}
	start := s.Buckets[0].At
	if start.IsZero() || !start.Equal(start.Truncate(s.Width)) {
		return errors.New("invalid aligned series start")
	}
	for i, b := range s.Buckets {
		if !b.At.Equal(start.Add(time.Duration(i)*s.Width)) || b.SampleCount < 0 || b.RollupID < 0 ||
			(b.SampleCount == 0 && (!math.IsNaN(b.Value) || b.RollupID != 0)) ||
			(b.SampleCount > 0 && !finite(b.Value)) {
			return errors.New("invalid aligned bucket")
		}
	}
	return nil
}

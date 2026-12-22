package analytics

import (
	"cmp"
	"errors"
	"math"
	"slices"
)

type EvidenceStatus string

const (
	Available        EvidenceStatus = "available"
	InsufficientData EvidenceStatus = "insufficient_data"
)

type Correlation struct {
	RunID          int64          `json:"run_id,omitempty"`
	LeftFeatureID  int64          `json:"left_feature_id,omitempty"`
	RightFeatureID int64          `json:"right_feature_id,omitempty"`
	Left           Feature        `json:"left"`
	Right          Feature        `json:"right"`
	SampleCount    int64          `json:"sample_count"`
	Coefficient    *float64       `json:"coefficient"`
	Lag            int            `json:"lag_buckets"`
	Status         EvidenceStatus `json:"status"`
}

type CorrelationConfig struct {
	Lags       []int // Defaults to {0}. Positive lag compares left[t] with right[t+lag].
	MinSamples int
	Limit      int // Defaults to the number of distinct cross-dataset pairs.
}

const (
	maxLag             = 168
	maxCorrelationWork = 25_000_000 // Maximum pairs of buckets inspected per pass.
)

// Correlate ranks one result per cross-dataset feature pair by absolute Pearson
// coefficient. The strongest tested lag wins, with evidence count and proximity
// to zero breaking ties. A constant series has no defined coefficient.
func Correlate(runID int64, series []Series, config CorrelationConfig) ([]Correlation, error) {
	lags := config.Lags
	if len(lags) == 0 {
		lags = []int{0}
	}
	if runID < 0 || config.MinSamples < 2 || config.MinSamples > maxBuckets ||
		config.Limit < 0 || len(series) > maxSeries || len(lags) > 2*maxLag+1 {
		return nil, errors.New("invalid correlation configuration")
	}
	seenLags := make(map[int]bool)
	for _, lag := range lags {
		if lag < -maxLag || lag > maxLag || seenLags[lag] {
			return nil, errors.New("invalid or duplicate correlation lag")
		}
		seenLags[lag] = true
	}
	seen := make(map[Feature]bool)
	for _, s := range series {
		if err := s.validate(); err != nil {
			return nil, err
		}
		first := series[0]
		if seen[s.Feature] || s.Width != first.Width || len(s.Buckets) != len(first.Buckets) ||
			!s.Buckets[0].At.Equal(first.Buckets[0].At) {
			return nil, errors.New("correlation requires distinct features on a common grid")
		}
		seen[s.Feature] = true
	}
	// Sort a copy so tied results and lag orientation are reproducible.
	series = slices.Clone(series)
	slices.SortFunc(series, func(a, b Series) int {
		if order := cmp.Compare(a.Feature.DatasetID, b.Feature.DatasetID); order != 0 {
			return order
		}
		return cmp.Compare(a.Feature.Name, b.Feature.Name)
	})
	work := 0
	results := make([]Correlation, 0)
	for i, left := range series {
		for _, right := range series[i+1:] {
			if left.Feature.DatasetID == right.Feature.DatasetID {
				continue
			}
			work += len(lags) * len(left.Buckets)
			if work > maxCorrelationWork {
				return nil, errors.New("correlation work limit exceeded")
			}
			best := correlateLag(runID, left, right, lags[0], config.MinSamples)
			for _, lag := range lags[1:] {
				candidate := correlateLag(runID, left, right, lag, config.MinSamples)
				if compareCorrelations(candidate, best) < 0 {
					best = candidate
				}
			}
			// A persisted record references the latest overlapping pair that has
			// both rollup IDs. Canonicalize the SQL key and its lag together.
			if best.LeftFeatureID > best.RightFeatureID {
				best.LeftFeatureID, best.RightFeatureID = best.RightFeatureID, best.LeftFeatureID
				best.Left, best.Right = best.Right, best.Left
				best.Lag = -best.Lag
			}
			results = append(results, best)
		}
	}
	slices.SortStableFunc(results, compareCorrelations)
	if config.Limit > 0 && config.Limit < len(results) {
		results = results[:config.Limit]
	}
	return results, nil
}

func correlateLag(runID int64, left, right Series, lag, minSamples int) Correlation {
	result := Correlation{RunID: runID, Left: left.Feature, Right: right.Feature, Lag: lag, Status: InsufficientData}
	start, end := max(0, -lag), min(len(left.Buckets), len(right.Buckets)-lag)
	var sx, sy float64
	for i := start; i < end; i++ {
		a, b := left.Buckets[i], right.Buckets[i+lag]
		if a.SampleCount == 0 || b.SampleCount == 0 {
			continue
		}
		result.SampleCount++
		sx, sy = max(sx, math.Abs(a.Value)), max(sy, math.Abs(b.Value))
		if a.RollupID > 0 && b.RollupID > 0 && a.RollupID != b.RollupID {
			result.LeftFeatureID, result.RightFeatureID = a.RollupID, b.RollupID
		}
	}
	if result.SampleCount < int64(minSamples) || sx == 0 || sy == 0 {
		return result
	}
	var mx, my, xx, yy, xy, n float64
	for i := start; i < end; i++ {
		a, b := left.Buckets[i], right.Buckets[i+lag]
		if a.SampleCount == 0 || b.SampleCount == 0 {
			continue
		}
		x, y := a.Value/sx, b.Value/sy
		n++
		dx, dy := x-mx, y-my
		mx += dx / n
		my += dy / n
		xx += dx * (x - mx)
		yy += dy * (y - my)
		xy += dx * (y - my)
	}
	if xx > 0 && yy > 0 {
		coefficient := min(1.0, max(-1.0, xy/(math.Sqrt(xx)*math.Sqrt(yy))))
		result.Status, result.Coefficient = Available, &coefficient
	}
	return result
}

func compareCorrelations(a, b Correlation) int {
	strength := func(c Correlation) float64 {
		if c.Coefficient == nil {
			return -1
		}
		return math.Abs(*c.Coefficient)
	}
	if order := cmp.Compare(strength(b), strength(a)); order != 0 {
		return order
	}
	if order := cmp.Compare(b.SampleCount, a.SampleCount); order != 0 {
		return order
	}
	if order := cmp.Compare(absLag(a.Lag), absLag(b.Lag)); order != 0 {
		return order
	}
	return cmp.Compare(a.Lag, b.Lag)
}

func absLag(lag int) int {
	return max(lag, -lag)
}

// Package quality evaluates catalog assertions against bounded observations.
package quality

import (
	"cmp"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"dataops/internal/catalog"
	"dataops/internal/connectors"
)

type Status string

const (
	Healthy     Status = "healthy"
	Stale       Status = "stale"
	Degraded    Status = "degraded"
	Unavailable Status = "unavailable"
)

type QualityResult struct {
	DatasetID        string
	Projection       string
	CheckID          string
	Kind             string
	ObservedAt       time.Time
	Status           Status
	MeasuredValue    *float64
	ObservationCount *int64
}

type suite struct {
	contract         catalog.Quality
	freshnessSeconds int64
	types            map[string]string
}

type Runner struct {
	suites map[[2]string]suite
}

func New(contracts *catalog.Catalog) (*Runner, error) {
	if contracts == nil {
		return nil, errors.New("quality runner requires a catalog")
	}
	if err := contracts.Validate(); err != nil {
		return nil, err
	}
	runner := &Runner{suites: make(map[[2]string]suite)}
	for _, dataset := range contracts.Datasets {
		for _, projection := range append([]catalog.Projection{dataset.Projection}, dataset.Additional...) {
			fields := make(map[string]string, len(projection.SchemaFields))
			for _, field := range projection.SchemaFields {
				fields[field.Name] = field.Type
			}
			runner.suites[[2]string{dataset.ID, projection.Source}] = suite{
				freshnessSeconds: dataset.FreshnessSLASeconds, types: fields,
			}
		}
	}
	for _, contract := range contracts.Quality {
		key := [2]string{contract.DatasetID, contract.Projection}
		projected := runner.suites[key]
		projected.contract = contract
		runner.suites[key] = projected
	}
	return runner, nil
}

// Evaluate emits one result per declared check. Source failures become
// unavailable quality results with absent numeric evidence.
func (r *Runner) Evaluate(datasetID, projection string, at time.Time, input connectors.Result[[]connectors.Row]) ([]QualityResult, error) {
	s, ok := r.suites[[2]string{datasetID, projection}]
	if !ok || at.IsZero() {
		return nil, errors.New("unknown quality suite or missing evaluation time")
	}
	results := make([]QualityResult, 0, len(s.contract.Checks))
	for _, check := range s.contract.Checks {
		result := QualityResult{
			DatasetID: datasetID, Projection: projection, CheckID: check.ID,
			Kind: check.Kind, ObservedAt: at.UTC(), Status: Unavailable,
		}
		if input.State == connectors.Available && input.Err == nil {
			count := int64(len(input.Data))
			result.ObservationCount = &count
			if count > 0 {
				result.Status, result.MeasuredValue = s.evaluate(check, at, input.Data)
			}
		}
		results = append(results, result)
	}
	return results, nil
}

func (s suite) evaluate(check catalog.Check, at time.Time, rows []connectors.Row) (Status, *float64) {
	switch check.Kind {
	case "freshness_lag":
		return timing(rows, check.Columns[0], at, 0, s.freshnessSeconds)
	case "rollup_lag_ceiling":
		return timing(rows, check.Columns[0], at, *check.BucketWidthSeconds, *check.MaxLagSeconds)
	case "non_null":
		var missing float64
		for _, row := range rows {
			for _, column := range check.Columns {
				if row[column] == nil {
					missing++
					break
				}
			}
		}
		return violations(missing)
	case "duplicate":
		return s.duplicates(rows, check.Columns)
	case "timestamp_monotonicity":
		return s.monotonicity(rows, check, at)
	default:
		return Unavailable, nil
	}
}

func timing(rows []connectors.Row, column string, at time.Time, width, ceiling int64) (Status, *float64) {
	var minimumLag *float64
	var invalid float64
	for _, row := range rows {
		if row[column] == nil {
			continue
		}
		stamp, ok := row[column].(time.Time)
		if !ok || stamp.IsZero() || stamp.After(at) {
			invalid++
			continue
		}
		lag := float64(at.Unix()-stamp.Unix()) + float64(at.Nanosecond()-stamp.Nanosecond())/1e9 - float64(width)
		if lag >= 0 && (minimumLag == nil || lag < *minimumLag) {
			minimumLag = &lag
		}
	}
	switch {
	case invalid > 0:
		return Degraded, nil
	case minimumLag == nil:
		return Unavailable, nil
	case *minimumLag > float64(ceiling):
		return Stale, minimumLag
	default:
		return Healthy, minimumLag
	}
}

func violations(count float64) (Status, *float64) {
	if count > 0 {
		return Degraded, &count
	}
	return Healthy, &count
}

func (s suite) duplicates(rows []connectors.Row, columns []string) (Status, *float64) {
	seen := make(map[string]struct{}, len(rows))
	var duplicates float64
	for _, row := range rows {
		key, ok := s.key(row, columns)
		if !ok {
			continue
		}
		encoded, err := json.Marshal(key)
		if err != nil {
			return Unavailable, nil
		}
		if _, exists := seen[string(encoded)]; exists {
			duplicates++
		}
		seen[string(encoded)] = struct{}{}
	}
	if len(seen) == 0 || (duplicates == 0 && len(seen) != len(rows)) {
		return Unavailable, nil
	}
	return violations(duplicates)
}

func (s suite) monotonicity(rows []connectors.Row, check catalog.Check, at time.Time) (Status, *float64) {
	type orderedRow struct {
		key []any
		at  time.Time
	}
	ordered := make([]orderedRow, 0, len(rows))
	for _, row := range rows {
		key, ok := s.key(row, check.OrderBy)
		if !ok || row[check.Columns[0]] == nil {
			return Unavailable, nil
		}
		stamp, ok := row[check.Columns[0]].(time.Time)
		if !ok || stamp.IsZero() || stamp.After(at) {
			return Degraded, nil
		}
		ordered = append(ordered, orderedRow{key, stamp})
	}
	if len(ordered) < 2 {
		return Unavailable, nil
	}
	slices.SortFunc(ordered, func(a, b orderedRow) int { return compareKeys(a.key, b.key) })
	var regressions float64
	for i := 1; i < len(ordered); i++ {
		previous, current := ordered[i-1], ordered[i]
		if compareKeys(previous.key, current.key) == 0 {
			return Unavailable, nil
		}
		if current.at.Before(previous.at) {
			regressions++
		}
	}
	return violations(regressions)
}

func (s suite) key(row connectors.Row, columns []string) ([]any, bool) {
	key := make([]any, 0, len(columns))
	for _, column := range columns {
		value, ok := keyValue(s.types[column], row[column])
		if !ok {
			return nil, false
		}
		key = append(key, value)
	}
	return key, true
}

func keyValue(kind string, value any) (any, bool) {
	switch kind {
	case "timestamp", "timestamp_utc":
		v, ok := value.(time.Time)
		return v.UTC(), ok && !v.IsZero()
	case "integer":
		switch v := value.(type) {
		case int:
			return int64(v), true
		case int16:
			return int64(v), true
		case int32:
			return int64(v), true
		case int64:
			return v, true
		}
	case "number":
		v, ok := value.(float64)
		return v + 0, ok && !math.IsNaN(v) && !math.IsInf(v, 0)
	case "text":
		v, ok := value.(string)
		return v, ok
	case "boolean":
		if v, ok := value.(bool); ok {
			if v {
				return int64(1), true
			}
			return int64(0), true
		}
	}
	return nil, false
}

// Keys are normalized by contract type before sorting.
func compareKeys(a, b []any) int {
	for i, value := range a {
		var order int
		switch v := value.(type) {
		case time.Time:
			order = v.Compare(b[i].(time.Time))
		case int64:
			order = cmp.Compare(v, b[i].(int64))
		case float64:
			order = cmp.Compare(v, b[i].(float64))
		case string:
			order = cmp.Compare(v, b[i].(string))
		}
		if order != 0 {
			return order
		}
	}
	return 0
}

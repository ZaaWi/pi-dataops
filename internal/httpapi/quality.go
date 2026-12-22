package httpapi

import (
	"cmp"
	"slices"

	"dataops/internal/catalog"
	"dataops/internal/quality"
)

func latestQuality(contracts *catalog.Catalog, allowed map[string]bool, results []QualitySuite, includeMissing bool) []QualitySuite {
	latest := make(map[[2]string]QualitySuite)
	for _, result := range results {
		if !allowed[result.DatasetID] || result.ObservedAt == nil || result.ObservedAt.IsZero() || result.RunID < 0 {
			continue
		}
		key := [2]string{result.DatasetID, result.Projection}
		previous, exists := latest[key]
		if !exists || result.ObservedAt.After(*previous.ObservedAt) ||
			(result.ObservedAt.Equal(*previous.ObservedAt) && result.RunID > previous.RunID) {
			latest[key] = result
		}
	}
	output := make([]QualitySuite, 0)
	for _, contract := range contracts.Quality {
		if !allowed[contract.DatasetID] {
			continue
		}
		input, exists := latest[[2]string{contract.DatasetID, contract.Projection}]
		if !exists && !includeMissing {
			continue
		}
		suite := QualitySuite{
			DatasetID: contract.DatasetID, Projection: contract.Projection, RunID: input.RunID,
			Status: quality.Healthy, Checks: make([]CheckResult, 0, len(contract.Checks)),
		}
		if input.ObservedAt != nil {
			suite.ObservedAt = utc(input.ObservedAt)
		}
		checks := make(map[string]CheckResult, len(input.Checks))
		duplicates := make(map[string]bool)
		for _, check := range input.Checks {
			_, exists := checks[check.ID]
			duplicates[check.ID] = duplicates[check.ID] || exists
			checks[check.ID] = check
		}
		for _, contractCheck := range contract.Checks {
			check, exists := checks[contractCheck.ID]
			if !exists || duplicates[contractCheck.ID] || qualityRank(check.Status) < 0 {
				check = CheckResult{ID: contractCheck.ID, Status: quality.Unavailable}
			}
			if check.Status == quality.Unavailable || (check.MeasuredValue != nil && !finite(*check.MeasuredValue)) {
				check.MeasuredValue = nil
			} else if check.MeasuredValue != nil {
				value := *check.MeasuredValue
				check.MeasuredValue = &value
			}
			if nonnegative(check.ObservationCount) {
				check.ObservationCount = cloneInt(check.ObservationCount)
			} else {
				check.ObservationCount = nil
			}
			if qualityRank(check.Status) > qualityRank(suite.Status) {
				suite.Status = check.Status
			}
			suite.Checks = append(suite.Checks, check)
		}
		output = append(output, suite)
	}
	slices.SortFunc(output, func(a, b QualitySuite) int {
		if order := cmp.Compare(a.DatasetID, b.DatasetID); order != 0 {
			return order
		}
		return cmp.Compare(a.Projection, b.Projection)
	})
	return output
}

func qualityRank(status quality.Status) int {
	switch status {
	case quality.Healthy:
		return 0
	case quality.Unavailable:
		return 1
	case quality.Stale:
		return 2
	case quality.Degraded:
		return 3
	default:
		return -1
	}
}

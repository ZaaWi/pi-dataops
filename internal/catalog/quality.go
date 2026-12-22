package catalog

import "fmt"

func validateSuites(suites []Quality, projections map[string]map[string]Projection) error {
	status := StatusRules{Pass: "healthy", TimingBreach: "stale", DataBreach: "degraded", NoEvidence: "unavailable"}
	seen := make(map[[2]string]bool)
	for _, suite := range suites {
		projection, exists := projections[suite.DatasetID][suite.Projection]
		key := [2]string{suite.DatasetID, suite.Projection}
		if !exists || seen[key] {
			return fmt.Errorf("quality suite for %q/%q: unknown or duplicate projection", key[0], key[1])
		}
		seen[key] = true
		if suite.StatusRules != status {
			return fmt.Errorf("quality suite for %q/%q: invalid status_rules", key[0], key[1])
		}
		if err := validateChecks(suite.Checks, projection); err != nil {
			return fmt.Errorf("quality suite for %q/%q: %w", key[0], key[1], err)
		}
	}
	for dataset, sources := range projections {
		for source := range sources {
			if !seen[[2]string{dataset, source}] {
				return fmt.Errorf("dataset %q projection %q has no quality suite", dataset, source)
			}
		}
	}
	return nil
}

func validateChecks(checks []Check, projection Projection) error {
	fields := make(map[string]Field)
	for _, field := range projection.SchemaFields {
		fields[field.Name] = field
	}
	ids := make(map[string]bool)
	hasFreshness := false
	for _, check := range checks {
		if !identifier.MatchString(check.ID) || ids[check.ID] {
			return fmt.Errorf("invalid or duplicate quality check id %q", check.ID)
		}
		ids[check.ID] = true
		for _, columns := range [][]string{check.Columns, check.OrderBy} {
			seen := make(map[string]bool)
			for _, column := range columns {
				if _, exists := fields[column]; !exists || seen[column] {
					return fmt.Errorf("check %q: unknown or duplicate column %q", check.ID, column)
				}
				seen[column] = true
			}
		}
		if err := check.validate(projection.TimestampColumn); err != nil {
			return fmt.Errorf("check %q: %w", check.ID, err)
		}
		if check.Kind == "freshness_lag" {
			hasFreshness = true
		}
	}
	if !hasFreshness {
		return fmt.Errorf("freshness_lag check is required")
	}
	return nil
}

func (c Check) validate(timestampColumn string) error {
	timestampOnly := len(c.Columns) == 1 && c.Columns[0] == timestampColumn
	valid := false
	switch c.Kind {
	case "freshness_lag":
		valid = timestampOnly && len(c.OrderBy) == 0 && c.MaxLagSeconds == nil && c.BucketWidthSeconds == nil
	case "non_null", "duplicate":
		valid = len(c.Columns) > 0 && len(c.OrderBy) == 0 && c.MaxLagSeconds == nil && c.BucketWidthSeconds == nil
	case "timestamp_monotonicity":
		valid = timestampOnly && len(c.OrderBy) > 0 && c.MaxLagSeconds == nil && c.BucketWidthSeconds == nil
		for _, column := range c.OrderBy {
			valid = valid && column != timestampColumn
		}
	case "rollup_lag_ceiling":
		valid = timestampOnly && len(c.OrderBy) == 0 && c.MaxLagSeconds != nil && *c.MaxLagSeconds > 0 &&
			c.BucketWidthSeconds != nil && *c.BucketWidthSeconds > 0
	default:
		return fmt.Errorf("unknown assertion kind %q", c.Kind)
	}
	if !valid {
		return fmt.Errorf("invalid parameters for %s", c.Kind)
	}
	return nil
}

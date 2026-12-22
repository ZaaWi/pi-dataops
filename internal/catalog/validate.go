package catalog

import (
	"fmt"
	"path"
	"regexp"
	"strings"
)

var (
	identifier = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	relation   = regexp.MustCompile(`^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$`)
	opsView    = regexp.MustCompile(`^[a-z][a-z0-9_]*\.v_ops_[a-z0-9_]+$`)
)

func (c *Catalog) Validate() error {
	if len(c.Datasets) == 0 {
		return fmt.Errorf("catalog has no datasets")
	}
	datasets := make(map[string]Dataset)
	projections := make(map[string]map[string]Projection)
	for _, dataset := range c.Datasets {
		if err := dataset.validate(); err != nil {
			return fmt.Errorf("dataset %q: %w", dataset.ID, err)
		}
		if _, exists := datasets[dataset.ID]; exists {
			return fmt.Errorf("duplicate dataset %q", dataset.ID)
		}
		datasets[dataset.ID] = dataset
		projections[dataset.ID] = make(map[string]Projection)
		for _, projection := range append([]Projection{dataset.Projection}, dataset.Additional...) {
			if _, exists := projections[dataset.ID][projection.Source]; exists {
				return fmt.Errorf("dataset %q: duplicate projection %q", dataset.ID, projection.Source)
			}
			if err := projection.validate(dataset); err != nil {
				return fmt.Errorf("dataset %q projection %q: %w", dataset.ID, projection.Source, err)
			}
			projections[dataset.ID][projection.Source] = projection
		}
	}
	if err := validateLineage(c.Datasets, datasets); err != nil {
		return err
	}
	return validateSuites(c.Quality, projections)
}

func (d Dataset) validate() error {
	if !identifier.MatchString(d.ID) || strings.TrimSpace(d.Owner) == "" {
		return fmt.Errorf("valid id and owner are required")
	}
	switch d.SourceType {
	case "postgres_view", "prometheus", "http":
	default:
		return fmt.Errorf("unknown source_type %q", d.SourceType)
	}
	if classificationRank(d.Classification) == -1 {
		return fmt.Errorf("unknown classification %q", d.Classification)
	}
	if d.OpsMartEligible == nil {
		return fmt.Errorf("ops_mart_eligible is required")
	}
	if *d.OpsMartEligible && classificationRank(d.Classification) > classificationRank("ops") {
		return fmt.Errorf("%s datasets cannot be eligible for ops marts", d.Classification)
	}
	if d.FreshnessSLASeconds <= 0 {
		return fmt.Errorf("freshness_sla_seconds must be positive")
	}
	if d.Retention.SourcePolicy != "upstream_managed" || d.Retention.ArtifactDays <= 0 {
		return fmt.Errorf("retention requires upstream_managed source policy and positive artifact_days")
	}
	if len(d.UpstreamLineage) == 0 {
		return fmt.Errorf("upstream_lineage is required")
	}
	return nil
}

func classificationRank(tier string) int {
	switch tier {
	case "public":
		return 0
	case "ops":
		return 1
	case "household":
		return 2
	case "private":
		return 3
	default:
		return -1
	}
}

func (p Projection) validate(d Dataset) error {
	switch d.SourceType {
	case "postgres_view":
		if !relation.MatchString(p.Source) {
			return fmt.Errorf("source must identify a schema-qualified view")
		}
		if opsView.MatchString(p.Source) && classificationRank(d.Classification) > classificationRank("ops") {
			return fmt.Errorf("ops views cannot serve %s datasets", d.Classification)
		}
		if *d.OpsMartEligible && !opsView.MatchString(p.Source) {
			return fmt.Errorf("ops marts require a v_ops_ view")
		}
	case "prometheus", "http":
		if !identifier.MatchString(p.Source) {
			return fmt.Errorf("source must be a logical configuration identifier")
		}
	}
	fields := make(map[string]Field)
	for _, field := range p.SchemaFields {
		if !identifier.MatchString(field.Name) || field.Nullable == nil {
			return fmt.Errorf("schema field %q requires a valid name and explicit nullable flag", field.Name)
		}
		switch field.Type {
		case "timestamp", "timestamp_utc", "integer", "number", "text", "boolean":
		default:
			return fmt.Errorf("field %q has unknown type %q", field.Name, field.Type)
		}
		if _, exists := fields[field.Name]; exists {
			return fmt.Errorf("duplicate schema field %q", field.Name)
		}
		fields[field.Name] = field
	}
	timestamp, exists := fields[p.TimestampColumn]
	if !exists || *timestamp.Nullable || (timestamp.Type != "timestamp" && timestamp.Type != "timestamp_utc") {
		return fmt.Errorf("timestamp_column must reference a non-null timestamp field")
	}
	return nil
}

func validateLineage(ordered []Dataset, datasets map[string]Dataset) error {
	external := make(map[string]string)
	for _, dataset := range ordered {
		for _, entry := range dataset.ExcludedUpstream {
			if entry.Classification != "private" || strings.TrimSpace(entry.Asset) == "" || strings.HasPrefix(entry.Asset, "dataset:") {
				return fmt.Errorf("dataset %q: excluded_upstream requires private external assets", dataset.ID)
			}
			if _, err := path.Match(entry.Asset, entry.Asset); err != nil {
				return fmt.Errorf("dataset %q: invalid excluded asset pattern %q", dataset.ID, entry.Asset)
			}
		}
		seen := make(map[string]bool)
		for _, entry := range dataset.UpstreamLineage {
			if strings.TrimSpace(entry.Asset) == "" || classificationRank(entry.Classification) == -1 || seen[entry.Asset] {
				return fmt.Errorf("dataset %q: invalid or duplicate upstream %q", dataset.ID, entry.Asset)
			}
			seen[entry.Asset] = true
			id, isDataset := strings.CutPrefix(entry.Asset, "dataset:")
			if isDataset {
				upstream, exists := datasets[id]
				if !exists || upstream.Classification != entry.Classification {
					return fmt.Errorf("dataset %q: unknown or misclassified upstream dataset %q", dataset.ID, id)
				}
			} else {
				if previous, exists := external[entry.Asset]; exists && previous != entry.Classification {
					return fmt.Errorf("dataset %q: conflicting classifications for upstream %q", dataset.ID, entry.Asset)
				}
				external[entry.Asset] = entry.Classification
			}
			if classificationRank(entry.Classification) > classificationRank(dataset.Classification) {
				return fmt.Errorf("dataset %q: upstream %q has stricter classification", dataset.ID, entry.Asset)
			}
		}
	}
	// Exclusions are catalog-wide, so copying an excluded source to a new contract also fails.
	for _, dataset := range ordered {
		for _, exclusion := range dataset.ExcludedUpstream {
			for _, candidate := range ordered {
				for _, entry := range candidate.UpstreamLineage {
					matches, _ := path.Match(exclusion.Asset, entry.Asset)
					if (matches || strings.HasPrefix(entry.Asset, exclusion.Asset+".")) && classificationRank(candidate.Classification) < classificationRank("private") {
						return fmt.Errorf("dataset %q: upstream %q matches private exclusion %q", candidate.ID, entry.Asset, exclusion.Asset)
					}
				}
			}
		}
	}
	return validateDAG(ordered, datasets)
}

func validateDAG(ordered []Dataset, datasets map[string]Dataset) error {
	const (
		visiting = 1
		visited  = 2
	)
	state := make(map[string]int)
	var stack []string
	var visit func(string) error
	visit = func(id string) error {
		switch state[id] {
		case visiting:
			return fmt.Errorf("lineage cycle: %s -> %s", strings.Join(stack, " -> "), id)
		case visited:
			return nil
		}
		state[id] = visiting
		stack = append(stack, id)
		for _, entry := range datasets[id].UpstreamLineage {
			if upstream, ok := strings.CutPrefix(entry.Asset, "dataset:"); ok {
				if err := visit(upstream); err != nil {
					return err
				}
			}
		}
		stack = stack[:len(stack)-1]
		state[id] = visited
		return nil
	}
	for _, dataset := range ordered {
		if err := visit(dataset.ID); err != nil {
			return err
		}
	}
	return nil
}

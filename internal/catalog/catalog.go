// Package catalog loads dataset contracts and validates their serving and lineage rules.
package catalog

import (
	"fmt"
	"io"
	"os"
	"path/filepath"

	"gopkg.in/yaml.v3"
)

type Dataset struct {
	ID                  string    `yaml:"id"`
	Owner               string    `yaml:"owner"`
	SourceType          string    `yaml:"source_type"`
	Classification      string    `yaml:"classification"`
	OpsMartEligible     *bool     `yaml:"ops_mart_eligible"`
	FreshnessSLASeconds int64     `yaml:"freshness_sla_seconds"`
	Retention           Retention `yaml:"retention"`
	Projection          `yaml:",inline"`
	Additional          []Projection `yaml:"additional_projections"`
	UpstreamLineage     []Upstream   `yaml:"upstream_lineage"`
	ExcludedUpstream    []Upstream   `yaml:"excluded_upstream"`
}

type Projection struct {
	Source          string  `yaml:"source"`
	TimestampColumn string  `yaml:"timestamp_column"`
	SchemaFields    []Field `yaml:"schema_fields"`
}

type Retention struct {
	SourcePolicy string `yaml:"source_policy"`
	ArtifactDays int    `yaml:"artifact_days"`
}

type Field struct {
	Name     string `yaml:"name"`
	Type     string `yaml:"type"`
	Nullable *bool  `yaml:"nullable"`
}

// Upstream refers to either an external asset or another catalog dataset.
type Upstream struct {
	Asset          string `yaml:"asset"`
	Classification string `yaml:"classification"`
}

type Quality struct {
	DatasetID   string      `yaml:"dataset_id"`
	Projection  string      `yaml:"projection"`
	StatusRules StatusRules `yaml:"status_rules"`
	Checks      []Check     `yaml:"checks"`
}

type StatusRules struct {
	Pass         string `yaml:"pass"`
	TimingBreach string `yaml:"timing_breach"`
	DataBreach   string `yaml:"data_breach"`
	NoEvidence   string `yaml:"no_evidence"`
}

type Check struct {
	ID                 string   `yaml:"id"`
	Kind               string   `yaml:"kind"`
	Columns            []string `yaml:"columns"`
	OrderBy            []string `yaml:"order_by"`
	MaxLagSeconds      *int64   `yaml:"max_lag_seconds"`
	BucketWidthSeconds *int64   `yaml:"bucket_width_seconds"`
}

type Catalog struct {
	Datasets []Dataset
	Quality  []Quality
}

func Load(root string) (*Catalog, error) {
	datasets, err := loadFiles[Dataset](filepath.Join(root, "datasets"))
	if err != nil {
		return nil, err
	}
	quality, err := loadFiles[Quality](filepath.Join(root, "quality"))
	if err != nil {
		return nil, err
	}
	catalog := &Catalog{Datasets: datasets, Quality: quality}
	if err := catalog.Validate(); err != nil {
		return nil, err
	}
	return catalog, nil
}

func loadFiles[T any](dir string) ([]T, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var contracts []T
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) != ".yaml" {
			continue
		}
		if !entry.Type().IsRegular() {
			return nil, fmt.Errorf("%s: expected regular YAML file", filepath.Join(dir, entry.Name()))
		}
		path := filepath.Join(dir, entry.Name())
		contract, err := decodeFile[T](path)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		contracts = append(contracts, contract)
	}
	if len(contracts) == 0 {
		return nil, fmt.Errorf("%s: no YAML contracts", dir)
	}
	return contracts, nil
}

func decodeFile[T any](path string) (T, error) {
	var contract T
	f, err := os.Open(path)
	if err != nil {
		return contract, err
	}
	defer f.Close()
	decoder := yaml.NewDecoder(f)
	decoder.KnownFields(true)
	if err := decoder.Decode(&contract); err != nil {
		return contract, err
	}
	var extra yaml.Node
	if err := decoder.Decode(&extra); err != io.EOF {
		if err != nil {
			return contract, err
		}
		return contract, fmt.Errorf("expected exactly one YAML document")
	}
	return contract, nil
}

package catalog

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const shippedContracts = "../../contracts"

func TestShippedContracts(t *testing.T) {
	got, err := Load(shippedContracts)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Datasets) != 11 || len(got.Quality) != 12 {
		t.Fatalf("got %d datasets and %d quality suites", len(got.Datasets), len(got.Quality))
	}
}

func TestStrictYAML(t *testing.T) {
	for _, test := range []struct {
		name string
		yaml string
		want string
	}{
		{"unknown dataset key", "unknown_key: true\n", "field unknown_key not found"},
		{"duplicate key", "id: a\nid: b\n", "already defined"},
		{"multiple documents", "id: a\n---\nid: b\n", "exactly one YAML document"},
	} {
		t.Run(test.name, func(t *testing.T) {
			filename := filepath.Join(t.TempDir(), "contract.yaml")
			if err := os.WriteFile(filename, []byte(test.yaml), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := decodeFile[Dataset](filename)
			requireError(t, err, test.want)
		})
	}
	t.Run("unknown nested quality key", func(t *testing.T) {
		filename := filepath.Join(t.TempDir(), "quality.yaml")
		if err := os.WriteFile(filename, []byte("checks:\n  - id: test\n    misspelled_column: value\n"), 0600); err != nil {
			t.Fatal(err)
		}
		_, err := decodeFile[Quality](filename)
		requireError(t, err, "field misspelled_column not found")
	})
}

func TestContractValidation(t *testing.T) {
	for _, test := range []struct {
		name string
		edit func(*Catalog)
		want string
	}{
		{"unknown classification", func(c *Catalog) { c.Datasets[0].Classification = "internal" }, "unknown classification"},
		{"missing SLA", func(c *Catalog) { c.Datasets[0].FreshnessSLASeconds = 0 }, "freshness_sla_seconds"},
		{"private ops mart", func(c *Catalog) { c.Datasets[0].Classification = "private" }, "cannot be eligible for ops marts"},
		{"household ops mart", func(c *Catalog) { c.Datasets[0].Classification = "household" }, "cannot be eligible for ops marts"},
		{"private ops view", func(c *Catalog) {
			ineligible := false
			c.Datasets[0].Classification = "private"
			c.Datasets[0].OpsMartEligible = &ineligible
		}, "ops views cannot serve private datasets"},
		{"private upstream", func(c *Catalog) { c.Datasets[0].UpstreamLineage[0].Classification = "private" }, "stricter classification"},
		{"excluded asset relabeled ops", func(c *Catalog) {
			c.Datasets[0].UpstreamLineage[0].Asset = "home_keep.vitals_example"
		}, "matches private exclusion"},
		{"excluded table field relabeled ops", func(c *Catalog) {
			c.Datasets[0].UpstreamLineage[0].Asset = "home_keep.cassetto_items.id"
		}, "matches private exclusion"},
		{"missing declared upstream", func(c *Catalog) {
			c.Datasets[0].UpstreamLineage = []Upstream{{Asset: "dataset:no_such_dataset", Classification: "ops"}}
		}, "unknown or misclassified upstream dataset"},
		{"misspelled timestamp column", func(c *Catalog) { c.Datasets[0].TimestampColumn = "missing_at" }, "non-null timestamp field"},
		{"missing quality suite", func(c *Catalog) { c.Quality = c.Quality[1:] }, "has no quality suite"},
		{"missing evidence marked healthy", func(c *Catalog) { c.Quality[0].StatusRules.NoEvidence = "healthy" }, "invalid status_rules"},
		{"unknown quality column", func(c *Catalog) { c.Quality[0].Checks[0].Columns = []string{"missing_at"} }, "unknown or duplicate column"},
		{"timestamp order tautology", func(c *Catalog) {
			for i := range c.Quality[0].Checks {
				if c.Quality[0].Checks[i].Kind == "timestamp_monotonicity" {
					c.Quality[0].Checks[i].OrderBy = []string{c.Quality[0].Checks[i].Columns[0]}
				}
			}
		}, "invalid parameters for timestamp_monotonicity"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, err := Load(shippedContracts)
			if err != nil {
				t.Fatal(err)
			}
			test.edit(c)
			requireError(t, c.Validate(), test.want)
		})
	}
}

func TestLineageDAG(t *testing.T) {
	for _, test := range []struct {
		name  string
		edges map[string][]string
		want  string
	}{
		{"diamond", map[string][]string{"a": {"b", "c"}, "b": {"d"}, "c": {"d"}}, ""},
		{"three-node cycle", map[string][]string{"a": {"b"}, "b": {"c"}, "c": {"a"}}, "a -> b -> c -> a"},
		{"self cycle", map[string][]string{"a": {"a"}}, "a -> a"},
	} {
		t.Run(test.name, func(t *testing.T) {
			datasets := make(map[string]Dataset)
			var ordered []Dataset
			for _, id := range []string{"a", "b", "c", "d"} {
				dataset := Dataset{ID: id, Classification: "ops"}
				for _, upstream := range test.edges[id] {
					dataset.UpstreamLineage = append(dataset.UpstreamLineage, Upstream{
						Asset: "dataset:" + upstream, Classification: "ops",
					})
				}
				ordered = append(ordered, dataset)
				datasets[id] = dataset
			}
			err := validateLineage(ordered, datasets)
			if test.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			requireError(t, err, test.want)
		})
	}
}

func requireError(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("got %v, want error containing %q", err, want)
	}
}

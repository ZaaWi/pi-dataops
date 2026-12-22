package httpapi

import (
	"cmp"
	"regexp"
	"slices"
	"strings"

	"dataops/internal/catalog"
)

var logicalName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]{0,63}(\.[A-Za-z][A-Za-z0-9_-]{0,63}){0,7}$`)

type field struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable bool   `json:"nullable"`
}

type projection struct {
	Name            string  `json:"name"`
	TimestampColumn string  `json:"timestamp_column"`
	Fields          []field `json:"fields"`
}

type lineageEdge struct {
	Upstream       string `json:"upstream"`
	Classification string `json:"classification"`
}

type dataset struct {
	ID                  string        `json:"id"`
	Classification      string        `json:"classification"`
	FreshnessSLASeconds int64         `json:"freshness_sla_seconds"`
	Projections         []projection  `json:"projections"`
	UpstreamLineage     []lineageEdge `json:"upstream_lineage"`
}

func visible(tier string) bool {
	return tier == "ops" || tier == "public"
}

func projectCatalog(contracts *catalog.Catalog) ([]dataset, map[string]bool) {
	allowed := make(map[string]bool)
	for _, contract := range contracts.Datasets {
		if visible(contract.Classification) {
			allowed[contract.ID] = true
		}
	}
	datasets := make([]dataset, 0, len(allowed))
	for _, contract := range contracts.Datasets {
		if !allowed[contract.ID] {
			continue
		}
		entry := dataset{
			ID: contract.ID, Classification: contract.Classification,
			FreshnessSLASeconds: contract.FreshnessSLASeconds, UpstreamLineage: []lineageEdge{},
		}
		for _, schema := range append([]catalog.Projection{contract.Projection}, contract.Additional...) {
			p := projection{Name: schema.Source, TimestampColumn: schema.TimestampColumn}
			for _, f := range schema.SchemaFields {
				p.Fields = append(p.Fields, field{Name: f.Name, Type: f.Type, Nullable: *f.Nullable})
			}
			entry.Projections = append(entry.Projections, p)
		}
		for _, upstream := range contract.UpstreamLineage {
			if !visible(upstream.Classification) {
				continue
			}
			id, internal := strings.CutPrefix(upstream.Asset, "dataset:")
			if (internal && allowed[id]) || (!internal && logicalName.MatchString(id)) {
				entry.UpstreamLineage = append(entry.UpstreamLineage, lineageEdge{upstream.Asset, upstream.Classification})
			}
		}
		datasets = append(datasets, entry)
	}
	slices.SortFunc(datasets, func(a, b dataset) int { return cmp.Compare(a.ID, b.ID) })
	return datasets, allowed
}

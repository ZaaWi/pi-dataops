package connectors

import (
	"slices"
	"strings"
	"testing"
	"time"

	"dataops/internal/catalog"
)

func TestApprovedPostgresViewsMatchCatalog(t *testing.T) {
	contracts, err := catalog.Load("../../contracts")
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, dataset := range contracts.Datasets {
		if dataset.SourceType != "postgres_view" {
			continue
		}
		for _, projection := range append([]catalog.Projection{dataset.Projection}, dataset.Additional...) {
			count++
			v, ok := approvedViews[projection.Source]
			var want []string
			for _, column := range projection.SchemaFields {
				want = append(want, column.Name)
			}
			if !ok || v.database+"."+v.name != projection.Source || v.timestamp != projection.TimestampColumn ||
				!slices.Equal(strings.Split(v.columns, ", "), want) {
				t.Errorf("projection %s does not match approved view %+v", projection.Source, v)
			}
		}
	}
	if count != 7 || len(approvedViews) != count {
		t.Fatalf("catalog views = %d, approved views = %d", count, len(approvedViews))
	}
}

func TestPostgresReadOnlyConfiguration(t *testing.T) {
	config, err := postgresConfig("home_keep", "postgres://dataops_ops_ro@loopback.invalid/postgres?pool_max_conns=50&default_transaction_read_only=off")
	if err != nil {
		t.Fatal(err)
	}
	if config.MaxConns != 2 || config.ConnConfig.Database != "home_keep" ||
		config.ConnConfig.RuntimeParams["default_transaction_read_only"] != "on" ||
		config.ConnConfig.ConnectTimeout != sourceTimeout {
		t.Fatalf("unexpected connection bounds")
	}
	if _, err := postgresConfig("home_keep", "postgres://appuser@loopback.invalid/postgres"); err == nil {
		t.Fatal("accepted non-reader role")
	}
	client, err := NewPostgresRO(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	now := time.Now()
	view := "home_keep.v_ops_cassetto_sync_runs"
	if got := client.Read(t.Context(), view, now.Add(-time.Hour), now); got.State != Unavailable || got.Data != nil {
		t.Fatalf("unconfigured read = %+v", got)
	}
	if got := client.Read(t.Context(), "home_keep.users", now.Add(-time.Hour), now); got.State != Error {
		t.Fatalf("unapproved view read = %+v", got)
	}
	if got := client.Read(t.Context(), view, now.Add(-32*24*time.Hour), now); got.State != Error {
		t.Fatalf("unbounded window read = %+v", got)
	}
}

// Package live wires the scheduled read-only collection and the serving snapshot.
package live

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"math"
	"slices"
	"time"

	"dataops/internal/analytics"
	"dataops/internal/catalog"
	"dataops/internal/config"
	"dataops/internal/connectors"
	"dataops/internal/httpapi"
	"dataops/internal/pipelines"
	"dataops/internal/quality"
)

type collection struct {
	config   config.CollectionConfig
	postgres *connectors.PostgresRO
	quality  *quality.Runner
	plan     []projection
	datasets []string
}

func newCollection(ctx context.Context, cfg config.CollectionConfig, contracts *catalog.Catalog, checks *quality.Runner) (*collection, error) {
	p := &collection{config: cfg, quality: checks}
	var err error
	p.postgres, err = connectors.NewPostgresRO(ctx, cfg.PostgresDSNs, cfg.QueryTimeout)
	if err != nil {
		return nil, err
	}
	p.plan, err = planSources(contracts, cfg, p.postgres)
	if err != nil {
		p.postgres.Close()
		return nil, err
	}
	for _, source := range p.plan {
		p.datasets = append(p.datasets, source.dataset)
	}
	slices.Sort(p.datasets)
	p.datasets = slices.Compact(p.datasets)
	return p, nil
}

// NewCollectionCycle prepares collection and returns a callback for the scheduler
// and a cleanup function to call after the scheduler has stopped.
func NewCollectionCycle(ctx context.Context, bootstrap config.BootstrapSettings, initial config.RuntimeSettings,
	contracts *catalog.Catalog, provider *httpapi.SnapshotProvider,
) (func(context.Context, time.Time, config.RuntimeSettings), func(), error) {
	checks, err := quality.New(contracts)
	if err != nil {
		return nil, nil, err
	}
	encoded, err := json.Marshal(contracts)
	if err != nil {
		return nil, nil, errors.New("could not determine contract revision")
	}
	hash := sha256.Sum256(encoded)
	revision := hex.EncodeToString(hash[:])
	var ledger sequence
	for _, run := range provider.History() {
		ledger.last = max(ledger.last, run.ID)
	}

	active, err := newCollection(ctx, bootstrap.Collection(initial), contracts, checks)
	if err != nil {
		return nil, nil, err
	}
	applied := initial
	cycle := func(ctx context.Context, tick time.Time, settings config.RuntimeSettings) {
		if applied.QueryTimeoutSeconds != settings.QueryTimeoutSeconds || applied.Sources != settings.Sources {
			next, err := newCollection(ctx, bootstrap.Collection(settings), contracts, checks)
			if err != nil {
				if ctx.Err() == nil {
					log.Print(err)
				}
				return
			}
			active.postgres.Close()
			active, applied = next, settings
		}
		if len(active.plan) > 0 {
			active.run(ctx, tick, revision, &ledger, provider)
		}
	}
	return cycle, func() { active.postgres.Close() }, nil
}

func (p *collection) run(ctx context.Context, tick time.Time, revision string, ledger *sequence, provider *httpapi.SnapshotProvider) {
	runner, err := pipelines.New(ledger, 1, p.config.QueryTimeout)
	if err != nil {
		log.Print(err)
		return
	}
	var snapshot httpapi.Snapshot
	window := pipelines.Window{Start: tick.Truncate(p.config.BucketWidth).Add(-p.config.Lookback), End: tick}
	batch := pipelines.Batch{Name: "operational_sources", ContractRevision: revision, Tasks: []pipelines.Task{
		func(ctx context.Context, w pipelines.Window) (int64, error) {
			return p.collect(ctx, w, &snapshot)
		},
	}}
	run, runErr := runner.Run(ctx, batch, window)
	if ctx.Err() != nil {
		return
	}
	if run.ID == 0 {
		log.Print("could not start DataOps run")
		return
	}
	if runErr != nil {
		log.Print("DataOps run completed with source or analytics failures")
	}
	stampRun(&snapshot, run, p.datasets)
	history := provider.History()
	snapshot.Runs = append(snapshot.Runs, history...)
	if err := provider.Publish(ctx, snapshot); err != nil && ctx.Err() == nil {
		log.Print(err)
	}
}

func (p *collection) collect(ctx context.Context, window pipelines.Window, snapshot *httpapi.Snapshot) (int64, error) {
	var rows int64
	var inputs []analytics.Input
	var failed bool
	for _, source := range p.plan {
		if err := ctx.Err(); err != nil {
			return rows, err
		}
		readCtx, cancel := context.WithTimeout(ctx, p.config.QueryTimeout)
		result := source.read(readCtx, window)
		cancel()
		if err := ctx.Err(); err != nil {
			return rows, err
		}
		at := time.Now().UTC()
		results, err := p.quality.Evaluate(source.dataset, source.schema.Source, at, result)
		if err != nil {
			return rows, err
		}
		suite := httpapi.QualitySuite{DatasetID: source.dataset, Projection: source.schema.Source, ObservedAt: &at}
		for _, check := range results {
			suite.Checks = append(suite.Checks, httpapi.CheckResult{
				ID: check.CheckID, Status: check.Status, MeasuredValue: check.MeasuredValue, ObservationCount: check.ObservationCount,
			})
		}
		snapshot.Quality = append(snapshot.Quality, suite)
		if result.State != connectors.Available || result.Err != nil {
			failed = true
			continue
		}
		rows += int64(len(result.Data))
		input := featureInput(source, result.Data, window.Start, window.End.Truncate(p.config.BucketWidth))
		if len(input.Points) > 0 {
			inputs = append(inputs, input)
		}
	}
	if err := computeAnalytics(ctx, p.config, window, inputs, snapshot); err != nil {
		return rows, err
	}
	if failed {
		return rows, errors.New("one or more configured sources failed")
	}
	return rows, nil
}

func stampRun(snapshot *httpapi.Snapshot, run pipelines.Run, datasets []string) {
	duration := run.Duration.Milliseconds()
	snapshot.Runs = []httpapi.PipelineRun{{
		ID: run.ID, Pipeline: run.Pipeline, DatasetIDs: datasets, ContractRevision: run.ContractRevision,
		Attempt: 1, Status: run.Status, WindowStart: run.Window.Start, WindowEnd: run.Window.End,
		StartedAt: run.StartedAt, FinishedAt: &run.FinishedAt, DurationMS: &duration, RowsProcessed: &run.Rows,
	}}
	for i := range snapshot.Quality {
		snapshot.Quality[i].RunID = run.ID
	}
	for i := range snapshot.Correlations {
		snapshot.Correlations[i].RunID = run.ID
	}
	for i := range snapshot.Anomalies {
		snapshot.Anomalies[i].RunID = run.ID
	}
	for i := range snapshot.Forecasts {
		snapshot.Forecasts[i].RunID = run.ID
	}
}

// sequence allocates run IDs above the restored history. The snapshot is the ledger.
type sequence struct{ last int64 }

func (s *sequence) Start(context.Context, pipelines.Run) (int64, error) {
	if s.last == math.MaxInt64 {
		return 0, errors.New("pipeline run IDs exhausted")
	}
	s.last++
	return s.last, nil
}

func (*sequence) Finish(context.Context, pipelines.Run) error { return nil }

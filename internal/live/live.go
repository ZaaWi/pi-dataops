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
	"sync/atomic"
	"time"

	"dataops/internal/analytics"
	"dataops/internal/catalog"
	"dataops/internal/config"
	"dataops/internal/connectors"
	"dataops/internal/httpapi"
	"dataops/internal/pipelines"
	"dataops/internal/quality"
)

type Pipeline struct {
	config    config.RuntimeConfig
	postgres  *connectors.PostgresRO
	quality   *quality.Runner
	plan      []projection
	datasets  []string
	revision  string
	scheduled atomic.Bool
}

func New(ctx context.Context, cfg config.RuntimeConfig, contracts *catalog.Catalog) (*Pipeline, error) {
	p := &Pipeline{config: cfg}
	if cfg.PipelineInterval == 0 || len(cfg.EnabledSources()) == 0 {
		return p, nil
	}
	if err := cfg.ValidateSources(); err != nil {
		return nil, err
	}
	var err error
	p.quality, err = quality.New(contracts)
	if err != nil {
		return nil, err
	}
	p.postgres, err = connectors.NewPostgresRO(ctx, cfg.PostgresDSNs, cfg.QueryTimeout)
	if err != nil {
		return nil, err
	}
	p.plan, err = planSources(contracts, cfg, p.postgres)
	if err != nil {
		p.Close()
		return nil, err
	}
	for _, source := range p.plan {
		p.datasets = append(p.datasets, source.dataset)
	}
	slices.Sort(p.datasets)
	p.datasets = slices.Compact(p.datasets)
	encoded, err := json.Marshal(contracts)
	if err != nil {
		p.Close()
		return nil, errors.New("could not determine contract revision")
	}
	revision := sha256.Sum256(encoded)
	p.revision = hex.EncodeToString(revision[:])
	return p, nil
}

func (p *Pipeline) Close() {
	if p.postgres != nil {
		p.postgres.Close()
	}
}

// Schedule runs until cancellation. Configurations without a source plan are idle.
func (p *Pipeline) Schedule(ctx context.Context, provider *httpapi.SnapshotProvider) error {
	if len(p.plan) == 0 {
		return nil
	}
	if !p.scheduled.CompareAndSwap(false, true) {
		return pipelines.ErrRunning
	}
	defer p.scheduled.Store(false)

	history := provider.History()
	var ledger sequence
	for _, run := range history {
		ledger.last = max(ledger.last, run.ID)
	}
	runner, err := pipelines.New(&ledger, 1, p.config.QueryTimeout)
	if err != nil {
		return err
	}
	return pipelines.Schedule(ctx, p.config.PipelineInterval, p.config.RunOnStart, func(tick time.Time) {
		var snapshot httpapi.Snapshot
		window := pipelines.Window{Start: tick.Truncate(p.config.BucketWidth).Add(-p.config.Lookback), End: tick}
		batch := pipelines.Batch{Name: "operational_sources", ContractRevision: p.revision, Tasks: []pipelines.Task{
			func(ctx context.Context, w pipelines.Window) (int64, error) {
				return p.collect(ctx, w, &snapshot)
			},
		}}
		run, runErr := runner.Run(ctx, batch, window)
		if ctx.Err() != nil {
			return
		}
		if run.ID == 0 {
			log.Print("could not start scheduled DataOps run")
			return
		}
		if runErr != nil {
			log.Print("scheduled DataOps run completed with source or analytics failures")
		}
		stampRun(&snapshot, run, p.datasets)
		snapshot.Runs = append(snapshot.Runs, history[:min(len(history), p.config.MaxHistoryRuns-1)]...)
		if err := provider.Publish(ctx, snapshot); err != nil {
			if ctx.Err() == nil {
				log.Print(err)
			}
			return
		}
		history = snapshot.Runs
	})
}

func (p *Pipeline) collect(ctx context.Context, window pipelines.Window, snapshot *httpapi.Snapshot) (int64, error) {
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

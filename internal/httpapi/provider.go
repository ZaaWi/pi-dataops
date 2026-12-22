package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"dataops/internal/analytics"
	"dataops/internal/catalog"
	"dataops/internal/config"
)

type ConfigView struct {
	*config.RuntimeSettings
	PipelineInterval       string     `json:"pipeline_interval"`
	EnabledSources         []string   `json:"enabled_sources"`
	SnapshotPathConfigured bool       `json:"snapshot_path_configured"`
	LastRunAt              *time.Time `json:"last_run_at"`
}

type SnapshotProvider struct {
	mu             sync.RWMutex
	publishMu      sync.Mutex
	current        *servingSnapshot
	contracts      *catalog.Catalog
	datasets       []dataset
	allowed        map[string]bool
	config         ConfigView
	store          *config.ConfigStore
	enabledSources func(config.RuntimeSettings) []string
	path           string
	maxHistory     int
	includeMissing bool
}

type servingSnapshot struct {
	snapshot Snapshot
	runs     []servedRun
	status   string
	lastRun  *time.Time
}

// OpenSnapshotProvider restores the optional snapshot before accepting requests.
func OpenSnapshotProvider(contracts *catalog.Catalog, view ConfigView, path string, maxHistory int) (*SnapshotProvider, error) {
	var initial *Snapshot
	if path != "" {
		file, err := os.Open(path)
		switch {
		case errors.Is(err, os.ErrNotExist):
		case err != nil:
			return nil, errors.New("could not open results snapshot")
		default:
			defer file.Close()
			initial, err = DecodeSnapshot(file)
			if err != nil {
				return nil, err
			}
		}
	}
	if initial == nil && len(view.EnabledSources) == 0 {
		initial = &Snapshot{}
	}
	view.SnapshotPathConfigured = path != ""
	return newProvider(contracts, initial, view, path, maxHistory, false)
}

// OpenRuntimeSnapshotProvider serves config and history limits from the live store.
func OpenRuntimeSnapshotProvider(contracts *catalog.Catalog, bootstrap config.BootstrapSettings, store *config.ConfigStore) (*SnapshotProvider, error) {
	view := ConfigView{EnabledSources: bootstrap.EnabledSources(store.Current())}
	p, err := OpenSnapshotProvider(contracts, view, bootstrap.SnapshotPath, 0)
	if err != nil {
		return nil, err
	}
	p.store, p.enabledSources = store, bootstrap.EnabledSources
	return p, nil
}

// New serves an optional snapshot supplied by an existing caller.
func New(contracts *catalog.Catalog, snapshot *Snapshot) (http.Handler, error) {
	provider, err := newProvider(contracts, snapshot, ConfigView{}, "", 0, true)
	if err != nil {
		return nil, err
	}
	return provider.Handler()
}

func newProvider(contracts *catalog.Catalog, initial *Snapshot, view ConfigView, path string, maxHistory int, includeMissing bool) (*SnapshotProvider, error) {
	if contracts == nil {
		return nil, errors.New("serving requires a catalog")
	}
	if err := contracts.Validate(); err != nil {
		return nil, err
	}
	datasets, allowed := projectCatalog(contracts)
	view.EnabledSources = append([]string{}, view.EnabledSources...)
	p := &SnapshotProvider{
		contracts: contracts, datasets: datasets, allowed: allowed,
		config: view, path: path, maxHistory: maxHistory, includeMissing: includeMissing,
	}
	p.current = p.prepare(initial)
	return p, nil
}

func (p *SnapshotProvider) prepare(input *Snapshot) *servingSnapshot {
	status := "available"
	if input == nil {
		status, input = "unavailable", &Snapshot{}
	}
	snapshot := admitSnapshot(input, p.allowed)
	snapshot.Quality = latestQuality(p.contracts, p.allowed, input.Quality, p.includeMissing)
	limit := p.maxHistory
	if p.store != nil {
		limit = p.store.Current().MaxHistoryRuns
	}
	if limit > 0 && len(snapshot.Runs) > limit {
		snapshot.Runs = slices.Clone(snapshot.Runs[:limit])
	}
	var lastRun *time.Time
	for _, run := range snapshot.Runs {
		if run.FinishedAt != nil && (lastRun == nil || run.FinishedAt.After(*lastRun)) {
			lastRun = run.FinishedAt
		}
	}
	return &servingSnapshot{snapshot, projectRuns(snapshot.Runs), status, lastRun}
}

func (p *SnapshotProvider) read() *servingSnapshot {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.current
}

// History returns a private copy of the admitted run records.
func (p *SnapshotProvider) History() []PipelineRun {
	runs := p.read().snapshot.Runs
	return admitSnapshot(&Snapshot{Runs: runs}, p.allowed).Runs
}

// Publish validates and copies the batch, then replaces the serving snapshot.
// When persistence is configured, readers advance only after the rename succeeds.
func (p *SnapshotProvider) Publish(ctx context.Context, snapshot Snapshot) error {
	p.publishMu.Lock()
	defer p.publishMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	next := p.prepare(&snapshot)
	if p.path != "" {
		if err := persistSnapshot(ctx, p.path, next.snapshot); err != nil {
			return err
		}
	} else if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	p.current = next
	p.mu.Unlock()
	return nil
}

func persistSnapshot(ctx context.Context, path string, snapshot Snapshot) error {
	body, err := json.Marshal(snapshot)
	if err != nil || len(body) > maxSnapshotBytes {
		return errors.New("invalid or oversized results snapshot")
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".dataops-snapshot-*")
	if err != nil {
		return errors.New("could not create temporary results snapshot")
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(body)
	syncErr := file.Sync()
	closeErr := file.Close()
	if writeErr != nil || syncErr != nil || closeErr != nil {
		return errors.New("could not write results snapshot")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return errors.New("could not replace results snapshot")
	}
	return nil
}

func snapshotRoute[T any](p *SnapshotProvider, items func(*servingSnapshot) []T) func(page) any {
	return func(page page) any {
		current := p.read()
		return list(items(current), current.status)(page)
	}
}

func (p *SnapshotProvider) Handler() (http.Handler, error) {
	return withPortal(handler{
		config: func() ConfigView {
			view := p.config
			if p.store != nil {
				active := p.store.Current()
				view.RuntimeSettings = &active
				view.EnabledSources = p.enabledSources(active)
				if active.Interval() > 0 {
					view.PipelineInterval = active.Interval().String()
				}
			}
			view.LastRunAt = p.read().lastRun
			return view
		},
		routes: map[string]func(page) any{
			"/api/v1/catalog": list(p.datasets, "available"),
			"/api/v1/quality": snapshotRoute(p, func(s *servingSnapshot) []QualitySuite { return s.snapshot.Quality }),
			"/api/v1/pipelines/runs": snapshotRoute(p, func(s *servingSnapshot) []servedRun {
				if p.store != nil {
					return s.runs[:min(len(s.runs), p.store.Current().MaxHistoryRuns)]
				}
				return s.runs
			}),
			"/api/v1/analytics/correlations": snapshotRoute(p, func(s *servingSnapshot) []analytics.Correlation { return s.snapshot.Correlations }),
			"/api/v1/analytics/anomalies":    snapshotRoute(p, func(s *servingSnapshot) []analytics.Anomaly { return s.snapshot.Anomalies }),
			"/api/v1/analytics/forecasts":    snapshotRoute(p, func(s *servingSnapshot) []analytics.Forecast { return s.snapshot.Forecasts }),
		},
	})
}

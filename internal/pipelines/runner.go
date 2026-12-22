// Package pipelines runs cancellable batches and records their execution.
package pipelines

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
)

type Status string

const (
	Running   Status = "running"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
	Cancelled Status = "cancelled"
)

var ErrRunning = errors.New("pipeline is already running")
var errTaskFailed = errors.New("pipeline task failed")

type Window struct {
	Start, End time.Time
}

type Run struct {
	ID               int64
	Pipeline         string
	ContractRevision string
	Window           Window
	Status           Status
	StartedAt        time.Time
	FinishedAt       time.Time
	Duration         time.Duration
	Rows             int64
	ErrorSummary     string
}

type Ledger interface {
	Start(context.Context, Run) (int64, error)
	Finish(context.Context, Run) error
}

// Task returns the number of rows processed, including any partial count when
// it fails. Tasks must stop when their context is cancelled.
type Task func(context.Context, Window) (int64, error)

type Batch struct {
	Name             string
	ContractRevision string
	Tasks            []Task
}

type Runner struct {
	ledger        Ledger
	ledgerTimeout time.Duration
	slots         chan struct{}
	mu            sync.Mutex
	running       map[string]bool
}

func New(ledger Ledger, concurrency int, ledgerTimeout time.Duration) (*Runner, error) {
	if ledger == nil || concurrency <= 0 || ledgerTimeout <= 0 {
		return nil, errors.New("pipeline runner requires a ledger, positive concurrency, and a positive ledger timeout")
	}
	return &Runner{ledger: ledger, ledgerTimeout: ledgerTimeout, slots: make(chan struct{}, concurrency), running: make(map[string]bool)}, nil
}

// Run executes a batch on demand. An overlapping run of the same pipeline is
// rejected, and the concurrency limit is shared across pipelines.
func (r *Runner) Run(ctx context.Context, batch Batch, window Window) (Run, error) {
	if err := batch.validate(); err != nil {
		return Run{}, err
	}
	if !window.End.After(window.Start) {
		return Run{}, errors.New("pipeline window must end after its start")
	}
	if err := ctx.Err(); err != nil {
		return Run{}, err
	}
	r.mu.Lock()
	if r.running[batch.Name] {
		r.mu.Unlock()
		return Run{}, ErrRunning
	}
	r.running[batch.Name] = true
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.running, batch.Name)
		r.mu.Unlock()
	}()

	started := time.Now()
	run := Run{
		Pipeline: batch.Name, ContractRevision: batch.ContractRevision,
		Window:    Window{Start: window.Start.UTC(), End: window.End.UTC()},
		StartedAt: started.UTC(), Status: Running,
	}
	// Finish the ledger write even if cancellation arrives during insertion.
	startCtx, stopStart := context.WithTimeout(context.WithoutCancel(ctx), r.ledgerTimeout)
	id, err := r.ledger.Start(startCtx, run)
	stopStart()
	if err != nil {
		return Run{}, err
	}
	run.ID = id
	run.Rows, err = r.execute(ctx, batch.Tasks, run.Window)
	run.Status = Succeeded
	switch {
	case ctx.Err() != nil:
		err = ctx.Err()
		run.Status, run.ErrorSummary = Cancelled, "pipeline context cancelled or expired"
	case err != nil:
		run.Status, run.ErrorSummary = Failed, errTaskFailed.Error()
	}
	run.Duration = time.Since(started)
	run.FinishedAt = run.StartedAt.Add(run.Duration)
	// The ledger must be closed out even when the work context was cancelled.
	finishCtx, stopFinish := context.WithTimeout(context.WithoutCancel(ctx), r.ledgerTimeout)
	defer stopFinish()
	return run, errors.Join(err, r.ledger.Finish(finishCtx, run))
}

func (b Batch) validate() error {
	if strings.TrimSpace(b.Name) == "" || strings.TrimSpace(b.ContractRevision) == "" || len(b.Tasks) == 0 {
		return errors.New("pipeline name, contract revision, and tasks are required")
	}
	for _, task := range b.Tasks {
		if task == nil {
			return errors.New("pipeline task is missing")
		}
	}
	return nil
}

func (r *Runner) execute(ctx context.Context, tasks []Task, window Window) (int64, error) {
	group, workCtx := errgroup.WithContext(ctx)
	group.SetLimit(cap(r.slots))
	var rows atomic.Int64
	for _, task := range tasks {
		if workCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			select {
			case r.slots <- struct{}{}:
				defer func() { <-r.slots }()
			case <-workCtx.Done():
				return workCtx.Err()
			}
			if err := workCtx.Err(); err != nil {
				return err
			}
			n, err := task(workCtx, window)
			if n < 0 {
				return errTaskFailed
			}
			for {
				total := rows.Load()
				if n > math.MaxInt64-total {
					return errTaskFailed
				}
				if rows.CompareAndSwap(total, total+n) {
					break
				}
			}
			if err != nil {
				return errTaskFailed
			}
			return nil
		})
	}
	err := group.Wait()
	return rows.Load(), err
}

// Schedule runs one batch per tick with a window ending at the tick, until
// cancellation. The optional observer receives completed records and errors.
func (r *Runner) Schedule(ctx context.Context, batch Batch, interval, lookback time.Duration, observe func(Run, error)) error {
	if err := batch.validate(); err != nil {
		return err
	}
	if interval <= 0 || lookback <= 0 {
		return errors.New("pipeline schedule requires positive interval and lookback")
	}
	return Schedule(ctx, interval, false, func(tick time.Time) {
		run, err := r.Run(ctx, batch, Window{Start: tick.Add(-lookback), End: tick})
		if observe != nil && !errors.Is(err, ErrRunning) {
			observe(run, err)
		}
	})
}

// Schedule invokes tick serially until cancellation. Tick must honor ctx.
func Schedule(ctx context.Context, interval time.Duration, runOnStart bool, tick func(time.Time)) error {
	if interval <= 0 {
		return errors.New("pipeline schedule requires a positive interval")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	if runOnStart && ctx.Err() == nil {
		tick(time.Now().UTC())
	}
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case at := <-ticker.C:
			if ctx.Err() == nil {
				tick(at.UTC())
			}
		}
	}
	return ctx.Err()
}

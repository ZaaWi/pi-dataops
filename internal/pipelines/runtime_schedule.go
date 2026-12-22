package pipelines

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"dataops/internal/config"
)

// Scheduler coordinates periodic and manual collection for one process.
type Scheduler struct {
	ctx      context.Context
	requests chan time.Time
	started  atomic.Bool
	inFlight atomic.Bool
}

func NewScheduler(ctx context.Context) *Scheduler {
	return &Scheduler{ctx: ctx, requests: make(chan time.Time, 1)}
}

func (s *Scheduler) Trigger() error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if !s.inFlight.CompareAndSwap(false, true) {
		return ErrRunning
	}
	s.requests <- time.Now().UTC()
	return nil
}

// Run uses one immutable settings snapshot per cycle and waits for active work
// on cancellation. A periodic tick is skipped when a cycle already owns the slot.
func (s *Scheduler) Run(store *config.ConfigStore, collect func(context.Context, time.Time, config.RuntimeSettings)) error {
	if !s.started.CompareAndSwap(false, true) {
		return errors.New("runtime scheduler has already started")
	}
	reload, unsubscribe := store.Subscribe()
	defer unsubscribe()

	var ticker *time.Ticker
	var ticks <-chan time.Time
	var version int64
	reset := func(settings config.RuntimeSettings) {
		if settings.Version == version {
			return
		}
		version = settings.Version
		if ticker != nil {
			ticker.Stop()
			ticker, ticks = nil, nil
		}
		if settings.PipelineEnabled && settings.Interval() > 0 {
			ticker = time.NewTicker(settings.Interval())
			ticks = ticker.C
		}
	}
	defer func() {
		if ticker != nil {
			ticker.Stop()
		}
	}()
	var work sync.WaitGroup
	defer work.Wait()
	start := func(at time.Time, settings config.RuntimeSettings) {
		work.Go(func() {
			defer s.inFlight.Store(false)
			if s.ctx.Err() == nil {
				collect(s.ctx, at, settings)
			}
		})
	}

	initial := store.Current()
	reset(initial)
	if initial.PipelineEnabled && initial.RunOnStart && s.inFlight.CompareAndSwap(false, true) {
		start(time.Now().UTC(), initial)
	}
	for s.ctx.Err() == nil {
		select {
		case <-s.ctx.Done():
		case <-reload:
			reset(store.Current())
		case at := <-ticks:
			settings := store.Current()
			if settings.Version != version {
				reset(settings)
				continue
			}
			if s.inFlight.CompareAndSwap(false, true) {
				start(at.UTC(), settings)
			}
		case at := <-s.requests:
			start(at, store.Current())
		}
	}
	return s.ctx.Err()
}

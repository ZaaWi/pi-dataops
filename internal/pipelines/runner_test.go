package pipelines

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type memoryLedger struct {
	mu       sync.Mutex
	started  []Run
	finished []Run
}

func (l *memoryLedger) Start(ctx context.Context, run Run) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	run.ID = int64(len(l.started) + 1)
	l.started = append(l.started, run)
	return run.ID, nil
}

func (l *memoryLedger) Finish(ctx context.Context, run Run) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	l.finished = append(l.finished, run)
	return nil
}

func TestSingleFlightAndCancellationLedger(t *testing.T) {
	ledger := new(memoryLedger)
	runner, err := New(ledger, 2, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{})
	task := func(ctx context.Context, window Window) (int64, error) {
		close(started)
		<-ctx.Done()
		return 3, ctx.Err()
	}
	window := testWindow()
	batch := Batch{Name: "quality", ContractRevision: "test", Tasks: []Task{task}}
	done := make(chan error, 1)
	go func() {
		_, err := runner.Run(ctx, batch, window)
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("pipeline did not start")
	}
	otherWindow := Window{Start: window.End, End: window.End.Add(time.Hour)}
	if _, err := runner.Run(t.Context(), batch, otherWindow); !errors.Is(err, ErrRunning) {
		t.Fatalf("overlapping run = %v, want ErrRunning", err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled run = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled pipeline did not exit")
	}
	if len(ledger.started) != 1 || len(ledger.finished) != 1 {
		t.Fatalf("ledger = %d started, %d finished", len(ledger.started), len(ledger.finished))
	}
	run := ledger.finished[0]
	if run.ID != ledger.started[0].ID || run.Status != Cancelled || run.Rows != 3 ||
		run.FinishedAt.Before(run.StartedAt) || run.Duration <= 0 || run.ErrorSummary == "" {
		t.Fatalf("cancelled ledger record = %+v", run)
	}
	batch.Tasks = []Task{func(context.Context, Window) (int64, error) { return 1, nil }}
	run, err = runner.Run(t.Context(), batch, window)
	if err != nil || run.Status != Succeeded || run.Rows != 1 {
		t.Fatalf("retry = %+v, %v", run, err)
	}
}

func TestPipelineConcurrencyAndFailure(t *testing.T) {
	runner, err := New(new(memoryLedger), 2, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var running atomic.Int32
	entered := make(chan struct{}, 4)
	release := make(chan struct{})
	task := func(ctx context.Context, _ Window) (int64, error) {
		defer running.Add(-1)
		if running.Add(1) > 2 {
			t.Error("exceeded shared concurrency limit")
		}
		entered <- struct{}{}
		select {
		case <-release:
			return 2, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	done := make(chan error, 2)
	for _, name := range []string{"source_a", "source_b"} {
		go func() {
			run, err := runner.Run(ctx, Batch{Name: name, ContractRevision: "test", Tasks: []Task{task, task}}, testWindow())
			if err == nil && (run.Status != Succeeded || run.Rows != 4) {
				t.Errorf("successful run = %+v", run)
			}
			done <- err
		}()
	}
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("pipeline workers did not run concurrently")
		}
	}
	close(release)
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	batch := Batch{Name: "failing", ContractRevision: "test", Tasks: []Task{
		func(context.Context, Window) (int64, error) { return 1, errors.New("private source payload") },
	}}
	run, err := runner.Run(t.Context(), batch, testWindow())
	if !errors.Is(err, errTaskFailed) || run.Status != Failed || run.Rows != 1 || run.ErrorSummary != "pipeline task failed" {
		t.Fatalf("failed run = %+v, %v", run, err)
	}
}

func TestScheduleRunsAndStops(t *testing.T) {
	runner, err := New(new(memoryLedger), 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	batch := Batch{Name: "scheduled", ContractRevision: "test", Tasks: []Task{
		func(context.Context, Window) (int64, error) { return 1, nil },
	}}
	runs := 0
	err = runner.Schedule(ctx, batch, time.Millisecond, time.Hour, func(run Run, err error) {
		runs++
		if err != nil || run.Status != Succeeded || run.Rows != 1 || run.Window.End.Sub(run.Window.Start) != time.Hour {
			t.Errorf("scheduled run = %+v, %v", run, err)
		}
		cancel()
	})
	if !errors.Is(err, context.Canceled) || runs != 1 {
		t.Fatalf("scheduler = %d runs, %v", runs, err)
	}
}

func testWindow() Window {
	now := time.Now().UTC()
	return Window{Start: now.Add(-time.Hour), End: now}
}

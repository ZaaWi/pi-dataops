package pipelines

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"dataops/internal/config"
)

func TestRuntimeTickerResetAndManualSingleFlight(t *testing.T) {
	t.Setenv("DATAOPS_QUERY_TIMEOUT", "5s")
	t.Setenv("DATAOPS_MAX_HISTORY_RUNS", "10")
	t.Setenv("DATAOPS_PIPELINE_INTERVAL", "1m")
	t.Setenv("DATAOPS_PIPELINE_ENABLED", "true")
	t.Setenv("DATAOPS_RUN_ON_START", "false")
	synctest.Test(t, func(t *testing.T) {
		store, err := config.OpenStore(config.BootstrapSettings{})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		scheduler := NewScheduler(ctx)
		runs := make(chan config.RuntimeSettings, 8)
		release := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- scheduler.Run(store, func(ctx context.Context, _ time.Time, settings config.RuntimeSettings) {
				runs <- settings
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
		}()
		defer func() {
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}()
		synctest.Wait()

		time.Sleep(30 * time.Second)
		next := store.Current()
		next.PipelineIntervalSeconds = 120
		next.RunOnStart = true
		next, err = store.Update(next)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(119 * time.Second)
		synctest.Wait()
		if len(runs) != 0 {
			t.Fatal("ticker fired before the reset interval")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		select {
		case received := <-runs:
			if received != next {
				t.Fatalf("tick used the wrong settings: %+v", received)
			}
		default:
			t.Fatal("reset interval did not produce a run")
		}
		if err := scheduler.Trigger(); !errors.Is(err, ErrRunning) {
			t.Fatalf("manual trigger during scheduled run returned %v", err)
		}

		next.PipelineEnabled = false
		next, err = store.Update(next)
		if err != nil {
			t.Fatal(err)
		}
		release <- struct{}{}
		synctest.Wait()
		time.Sleep(240 * time.Second)
		synctest.Wait()
		if len(runs) != 0 {
			t.Fatal("disabled ticker produced a run")
		}
		if err := scheduler.Trigger(); err != nil {
			t.Fatal(err)
		}
		if err := scheduler.Trigger(); !errors.Is(err, ErrRunning) {
			t.Fatalf("second manual trigger returned %v", err)
		}
		synctest.Wait()
		select {
		case received := <-runs:
			if received != next {
				t.Fatalf("manual run used the wrong settings: %+v", received)
			}
		default:
			t.Fatal("manual collection did not start while scheduling was disabled")
		}
	})
}

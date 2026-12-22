package pipelines

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestScheduleBootIntervalAndCancellation(t *testing.T) {
	for _, name := range []string{"boot", "interval"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ticks := make(chan time.Time, 2)
			done := make(chan error, 1)
			interval := 10 * time.Millisecond
			boot := name == "boot"
			if boot {
				interval = time.Hour
			}
			started := time.Now()
			go func() {
				done <- Schedule(ctx, interval, boot, func(at time.Time) {
					ticks <- at
					<-ctx.Done()
				})
			}()

			select {
			case at := <-ticks:
				if !boot && at.Before(started.Add(interval)) {
					t.Fatalf("interval tick arrived early: %v", at)
				}
			case <-time.After(time.Second):
				t.Fatal("expected scheduled tick")
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("schedule returned %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("schedule did not stop after cancel")
			}
			if len(ticks) != 0 {
				t.Fatal("unexpected tick after cancellation")
			}
		})
	}
}

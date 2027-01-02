package task

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestStopInFlight(t *testing.T) {
	for _, grace := range []time.Duration{0, 2 * time.Second} {
		t.Run(grace.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started := make(chan struct{})
				finished := false
				task := &Task{Interval: time.Minute, StopGrace: grace, ReloadCh: make(chan struct{}, 1)}
				task.Execute = func(ctx context.Context) error {
					close(started)
					<-ctx.Done()
					finished = true
					return ctx.Err()
				}
				task.Start(true)
				<-started
				start := time.Now()
				task.Close()
				task.Wait()
				if !finished || len(task.ReloadCh) > 0 || time.Since(start) != grace {
					t.Fatalf("finished=%t reloads=%d elapsed=%v", finished, len(task.ReloadCh), time.Since(start))
				}
			})
		})
	}
}

func TestStopAllowsConfirmation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		task := &Task{Interval: time.Minute, StopGrace: 2 * time.Second}
		task.Execute = func(ctx context.Context) error {
			close(started)
			time.Sleep(time.Second)
			if ctx.Err() != nil {
				t.Error("in-flight report cancelled before confirmation")
			}
			return nil
		}
		task.Start(true)
		<-started
		start := time.Now()
		task.Close()
		task.Wait()
		if time.Since(start) != time.Second {
			t.Fatal("did not return on confirmation")
		}
	})
}

package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRecoveryConfiguration(t *testing.T) {
	first, second := NewConfig("first", ""), NewConfig("second", "")
	if first.Name == second.Name {
		t.Fatal("shared profile service name")
	}
	for key, want := range map[string]any{
		"RunAtLoad": true, "KeepAlive": true, "Restart": "always", "StartType": "automatic",
		"OnFailure": "restart", "OnFailureDelayDuration": "5s", "OnFailureResetPeriod": 60,
	} {
		if first.Option[key] != want {
			t.Errorf("option %s = %v, want %v", key, first.Option[key], want)
		}
	}
}

func TestRunnerRestartAndDrain(t *testing.T) {
	var active, unexpected atomic.Int32
	p := &program{onUnexpectedExit: func() { unexpected.Add(1) }, run: func(ctx context.Context) error {
		if active.Add(1) != 1 {
			t.Error("overlapping workers")
		}
		defer active.Add(-1)
		<-ctx.Done()
		return nil
	}}
	for range 20 {
		if err := p.Start(nil); err != nil {
			t.Fatal(err)
		}
		if p.Start(nil) == nil {
			t.Fatal("accepted a duplicate start")
		}
		var group sync.WaitGroup
		for range 8 {
			group.Go(func() {
				if err := p.Stop(nil); err != nil {
					t.Error(err)
				}
			})
		}
		group.Wait()
		if active.Load() != 0 || unexpected.Load() != 0 {
			t.Fatal("runner leaked or treated graceful stop as failure")
		}
	}
}

func TestUnexpectedWorkerExitSignalsManager(t *testing.T) {
	for _, cause := range []error{nil, errors.New("startup failed")} {
		notified := make(chan struct{})
		p := &program{onUnexpectedExit: func() { close(notified) }, run: func(context.Context) error { return cause }}
		if err := p.Start(nil); err != nil {
			t.Fatal(err)
		}
		select {
		case <-notified:
		case <-time.After(2 * time.Second):
			t.Fatal("worker exited while manager was left waiting")
		}
		if err := p.Stop(nil); !errors.Is(err, cause) {
			t.Fatalf("returned %v want %v", err, cause)
		}
	}
}

func TestRunForegroundRetainsCallerContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := Run(ctx, "test", "", func(ctx context.Context) error { return ctx.Err() }); !errors.Is(err, context.Canceled) {
		t.Errorf("foreground result %v", err)
	}
}

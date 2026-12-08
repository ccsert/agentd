package events

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
)

func TestBusPublish(t *testing.T) {
	bus := NewBus()
	bus.Subscribe(nil)
	ctx := t.Context()
	occurred := time.Now().Add(-time.Hour)
	var calls int
	for range 2 {
		bus.Subscribe(func(actual context.Context, ev spi.Event) {
			calls++
			if actual != ctx || ev.RunID != "fixture" || ev.OccurredAt.IsZero() {
				t.Errorf("event = %+v", ev)
			}
			if ev.Seq == 2 && !ev.OccurredAt.Equal(occurred) {
				t.Error("publisher timestamp was overwritten")
			}
		})
	}
	bus.Publish(ctx, spi.Event{RunID: "fixture", Seq: 1})
	bus.Publish(ctx, spi.Event{RunID: "fixture", Seq: 2, OccurredAt: occurred})
	if calls != 4 {
		t.Fatalf("got %d callbacks", calls)
	}
}

func TestBusConcurrentSubscribeAndPublish(t *testing.T) {
	bus := NewBus()
	var calls atomic.Int64
	bus.Subscribe(func(context.Context, spi.Event) { calls.Add(1) })
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() { bus.Subscribe(func(context.Context, spi.Event) {}) })
		wg.Go(func() { bus.Publish(t.Context(), spi.Event{}) })
	}
	wg.Wait()
	if got := calls.Load(); got != 32 {
		t.Fatalf("got %d callbacks", got)
	}
}

package events

import (
	"context"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
)

// Bus is a lightweight, thread-safe in-process EventBus mirroring Arka's event
// architecture so observers (OTel, audit, tunnel relays) stay decoupled from core.
type Bus struct {
	mu       sync.RWMutex
	handlers []spi.EventHandler
}

func NewBus() *Bus {
	return &Bus{}
}

func (b *Bus) Subscribe(handler spi.EventHandler) {
	if handler == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.handlers = append(b.handlers, handler)
}

func (b *Bus) Publish(ctx context.Context, ev spi.Event) {
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = time.Now().UTC()
	}
	b.mu.RLock()
	handlers := make([]spi.EventHandler, len(b.handlers))
	copy(handlers, b.handlers)
	b.mu.RUnlock()

	for _, h := range handlers {
		h(ctx, ev)
	}
}

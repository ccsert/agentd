package acp

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"sync"
)

// Keep only fixed diagnostic messages. SDK records can contain whole frames.
type streamDiagnostics struct {
	slog.Handler
	mu     sync.Mutex
	reason string
	closed chan struct{}
}

func (d *streamDiagnostics) Enabled(context.Context, slog.Level) bool { return true }

func (d *streamDiagnostics) Handle(_ context.Context, record slog.Record) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch record.Message {
	case "failed to parse incoming message", "received message with neither id nor method",
		"failed to canonicalize inbound request id", "failed to canonicalize response id":
		d.reason = "ACP stream aborted after an invalid JSON-RPC frame"
	case "connection closed":
		record.Attrs(func(attr slog.Attr) bool {
			if attr.Key == "cause" {
				switch attr.Value.String() {
				case bufio.ErrTooLong.Error():
					d.reason = "ACP stream aborted: incoming frame exceeds the SDK scanner limit"
				case "peer connection closed":
				default:
					d.reason = "ACP stream aborted due to a transport or protocol error"
				}
			}
			return true
		})
		close(d.closed)
	}
	return nil
}

func (d *streamDiagnostics) message() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.reason
}

// The SDK launches its reader during construction. Gate the first read so
// early frames are covered by the diagnostic handler as well.
type diagnosticReader struct {
	io.Reader
	ready <-chan struct{}
}

func (r diagnosticReader) Read(p []byte) (int, error) {
	<-r.ready
	return r.Reader.Read(p)
}

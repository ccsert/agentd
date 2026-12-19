package spi

import "context"

// ProcessPreparer can initialize a fresh, unbound process in a private
// directory. It must not start a session or issue any model requests.
type ProcessPreparer interface {
	SupportsProcessPreparation() bool
	PrepareProcess(ctx context.Context, scratchDir string) (PreparedProcess, error)
}

// PreparedProcess transfers ownership once, after normal run admission.
// Only ErrWarmUnavailable certifies that cold startup is still safe.
type PreparedProcess interface {
	OpenSession(ctx context.Context, req OpenRequest) (RuntimeSession, error)
	Discard()
}

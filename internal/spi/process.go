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

// AssistantPreviewSource exposes replaceable visible text outside the durable
// event stream. Read all three values atomically. A nil channel disables it.
// A change closes the returned channel. Callers must re-read the snapshot.
type AssistantPreviewSource interface {
	AssistantPreview() (text string, revision uint64, changed <-chan struct{})
}

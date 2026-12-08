package spi

import (
	"context"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

// EventKind categorizes typed micro-kernel lifecycle events published on EventBus.
type EventKind string

const (
	EventPluginReloaded           EventKind = "plugin.reloaded"
	EventRunStarted               EventKind = "run.started"
	EventRunCompleted             EventKind = "run.completed"
	EventCommandAcked             EventKind = "command.acked"
	EventRecordAppended           EventKind = "record.appended"
	EventCollaborationUpdated     EventKind = "collaboration.updated"
	EventCapabilityBundleUpdated  EventKind = "capability_bundle.updated"
	EventControlPlaneStateChanged EventKind = "control_plane.state_changed"
)

// Event is a strongly-typed kernel lifecycle notification (zero map[string]any).
type Event struct {
	Kind                    EventKind
	RunID                   string
	SessionID               string
	StreamID                string
	RuntimeID               string
	Seq                     uint64
	State                   agentdv1.RunState
	OccurredAt              time.Time
	CapabilityBundleVersion string
	ConnectedToControlPlane bool
	CollaborationMode       agentdv1.CollaborationMode
}

// EventHandler reacts to kernel lifecycle events subscribed on EventBus.
type EventHandler func(ctx context.Context, ev Event)

// EventBus decouples observability, audit exporters, and control-plane relays
// from the core execution engine.
type EventBus interface {
	Subscribe(handler EventHandler)
	Publish(ctx context.Context, ev Event)
}

// RecordHook intercepts every RecordEnvelope before persistence to SQLite WAL
// and fan-out to subscribers. Security redaction runs as the mandatory first hook.
type RecordHook interface {
	Name() string
	Process(ctx context.Context, env *agentdv1.RecordEnvelope) error
}

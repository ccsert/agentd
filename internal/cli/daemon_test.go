package cli_test

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/transport"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestCLIWithRealDaemonAndWAL(t *testing.T) {
	directory := t.TempDir()
	store, err := sqlite.Open(t.Context(), filepath.Join(directory, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(cliFakeDriver{})
	kernel := core.NewKernel(runtimes, spi.NewWorkspaceRegistry(agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR), store, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := kernel.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	server := httptest.NewServer(transport.NewDaemonServer(config.Config{DataDir: directory, Profile: "local"}, "machine", kernel).Handler())
	t.Cleanup(server.Close)

	out, _, err := execCLI(t, server.URL, nil, "run", "--runtime", "test-runtime", "--run-id", "persistent-run", "ping")
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "fake reply: ping", "[turn ended]")
	out, _, err = execCLI(t, server.URL, nil, "watch", "persistent-run", "--after-seq", "1", "--json")
	if err != nil {
		t.Fatal(err)
	}
	records := decodeRecords(t, out)
	if len(records) != 2 || records[0].GetSeq() != 2 || records[1].GetSeq() != 3 ||
		records[1].GetControlEvent().GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL ||
		records[1].GetControlEvent().GetRunState() != agentdv1.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("unexpected WAL replay: %v", records)
	}
}

type cliFakeDriver struct{}

func (cliFakeDriver) ID() string { return "test-runtime" }
func (cliFakeDriver) Family() agentdv1.ProtocolFamily {
	return agentdv1.ProtocolFamily_PROTOCOL_FAMILY_ACP
}
func (cliFakeDriver) Source() string { return "test" }
func (d cliFakeDriver) Probe(context.Context, agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	return &agentdv1.RuntimeDescriptor{RuntimeId: d.ID(), Installed: true}, nil
}
func (cliFakeDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	events := make(chan *agentdv1.RecordEnvelope, 2)
	events <- textRecord(0, "fake reply: "+req.Spec.GetPrompt())
	events <- controlRecord(0, &agentdv1.ControlEvent{
		Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, InputId: req.Spec.GetInputId(),
		RunState: agentdv1.RunState_RUN_STATE_SUCCEEDED,
	})
	close(events)
	return cliFakeSession{events: events}, nil
}

type cliFakeSession struct {
	spi.RuntimeSession
	events <-chan *agentdv1.RecordEnvelope
}

func (s cliFakeSession) Events() <-chan *agentdv1.RecordEnvelope { return s.events }
func (cliFakeSession) StreamID() string                          { return "fake-runtime-stream" }
func (cliFakeSession) NativeSessionHandle() string               { return "fake-native-session" }
func (cliFakeSession) Close(context.Context, bool) agentdv1.CleanupState {
	return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
}

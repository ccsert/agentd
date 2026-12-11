package chaos_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/transport"
	v1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

const (
	hybridChaosMachine = "hybrid-chaos-node"
	hybridChaosFull    = v1.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED
	hybridChaosLocal   = v1.RunOrigin_RUN_ORIGIN_LOCAL
	hybridChaosRunning = v1.RunState_RUN_STATE_RUNNING
	hybridChaosSuccess = v1.RunState_RUN_STATE_SUCCEEDED
)

func TestChaos8HybridLocalResilience(t *testing.T) {
	t.Parallel()
	t.Run("outage_zero_fencing_wal_resumption", testHybridChaosOutage)
	t.Run("sigkill_local_run_reconciles_and_syncs", testHybridChaosSIGKILL)
	t.Run("offline_cached_capability_bundle_enforced", testHybridChaosCachedPolicy)
}

func testHybridChaosOutage(t *testing.T) {
	const (
		runID  = "hybrid-run-outage"
		secret = "chaos-fixture-prompt-token"
		chunks = 125 // Force replay across more than one 100-record RPC.
		prefix = 4
	)
	plane := newHybridChaosPlane(t, nil)
	online := serveHybridChaosPlane(t, plane, "")
	address := online.Listener.Addr().String()
	cfg := hybridChaosConfig(online.URL)
	node := openChaosNode(t, filepath.Join(t.TempDir(), "state.db"), hybridChaosMachine, nil)
	setHybridChaosPolicy(node, cfg)
	bus := events.NewBus()
	client := hybridChaosDaemonClient(t, node, cfg, bus)
	stopTunnel := startHybridChaosTunnel(t, node, cfg, bus)

	startHybridChaosRun(t, client, node.driver.ID(), runID, "local input Bearer "+secret)
	session := awaitChaos(t, node.driver.opened, "local runtime")
	requireHybridChaosSnapshot(t, plane, runID, session.stream, hybridChaosRunning)
	requireHybridChaosRevision(t, node, runID, 0)
	session.emit(1, prefix)
	var watermark uint64
	waitForChaos(t, "connected daemon and acknowledged WAL prefix", func(ctx context.Context) bool {
		status, err := client.GetStatus(ctx, connect.NewRequest(&v1.GetStatusRequest{}))
		if err != nil || !status.Msg.GetConnectedToControlPlane() {
			return false
		}
		latest, acked, err := node.store.GetStreamCursor(ctx, session.stream)
		watermark = acked
		return err == nil && acked >= prefix+1 && acked == latest
	})

	// Close the listener and all connections. The same endpoint is rebound
	// only after the local run has finished and its WAL has been inspected.
	online.Close()
	requireHybridChaosUnreachable(t, address)
	waitForChaos(t, "tunnel to observe the outage", func(ctx context.Context) bool {
		status, err := client.GetStatus(ctx, connect.NewRequest(&v1.GetStatusRequest{}))
		return err == nil && !status.Msg.GetConnectedToControlPlane()
	})

	session.emit(prefix+1, chunks)
	waitForChaos(t, "offline chunks persisted while the local run still owns its session", func(ctx context.Context) bool {
		latest, acked, err := node.store.GetStreamCursor(ctx, session.stream)
		if err != nil || latest != watermark+chunks-prefix || acked != watermark {
			return false
		}
		run, err := node.store.GetRun(ctx, runID)
		held, leaseErr := node.kernel.HeldRunIDs(ctx)
		return err == nil && run.State == hybridChaosRunning && run.LeaseEpoch == 0 &&
			leaseErr == nil && len(held) == 0 && node.kernel.ActiveRunCount() == 1
	})
	session.succeed()
	if awaitChaos(t, session.closed, "normal session cleanup during outage") {
		t.Fatal("local session was force-closed")
	}
	waitForChaos(t, "offline successful terminal committed in SQLite", func(ctx context.Context) bool {
		run, err := client.GetRun(ctx, connect.NewRequest(&v1.GetRunRequest{RunId: runID}))
		return err == nil && run.Msg.GetState() == hybridChaosSuccess && run.Msg.GetFailure() == nil &&
			node.kernel.ActiveRunCount() == 0
	})
	requireNoChaosLeases(t, node)
	wal := requireHybridChaosWAL(t, node, runID, session.stream, secret, chunks)
	latest, acked, err := node.store.GetStreamCursor(t.Context(), session.stream)
	if err != nil || latest != uint64(len(wal)) || acked != watermark || len(plane.received()) != int(watermark) {
		t.Fatalf("offline WAL cursor: latest=%d acked=%d remote=%d want latest=%d acked=%d: %v",
			latest, acked, len(plane.received()), len(wal), watermark, err)
	}

	serveHybridChaosPlane(t, plane, address)
	terminal := requireHybridChaosSnapshot(t, plane, runID, session.stream, hybridChaosSuccess)
	if terminal.GetCompletedAt() == nil || terminal.GetLatestSeq() != latest || terminal.GetFailure() != nil {
		t.Fatalf("unexpected successful SyncLocalRun snapshot: %v", terminal)
	}
	requireHybridChaosRevision(t, node, runID, 0)
	waitForChaos(t, "complete local WAL acknowledged after reconnect", func(ctx context.Context) bool {
		latest, acked, err := node.store.GetStreamCursor(ctx, session.stream)
		return err == nil && latest == uint64(len(wal)) && acked == latest
	})
	stopTunnel()

	received := plane.received()
	if len(received) != len(wal) {
		t.Fatalf("remote received %d records, SQLite WAL holds %d", len(received), len(wal))
	}
	for i, record := range received {
		if !proto.Equal(record, wal[i]) {
			t.Fatalf("remote record %s/%d differs from SQLite WAL", record.GetStreamId(), record.GetSeq())
		}
	}
}

func requireHybridChaosWAL(t *testing.T, node *chaosNode, runID, streamID, secret string, chunks int) []*v1.RecordEnvelope {
	t.Helper()
	wal, err := node.store.ListRecordsAfter(t.Context(), streamID, 0, int64(chunks+10))
	if err != nil || len(wal) == 0 {
		t.Fatalf("read SQLite WAL: %d records, %v", len(wal), err)
	}
	var inputs, deltas, terminals int
	for i, record := range wal {
		if record.GetRunId() != runID || record.GetStreamId() != streamID || record.GetSeq() != uint64(i+1) {
			t.Fatalf("wrong WAL identity at index %d: %s/%s/%d", i, record.GetRunId(), record.GetStreamId(), record.GetSeq())
		}
		if strings.Contains(record.String(), secret) {
			t.Fatalf("unredacted credential at WAL sequence %d", record.GetSeq())
		}
		event := record.GetSemanticEvent()
		switch event.GetKind() {
		case v1.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT:
			inputs++
			if !record.GetRedacted() || event.GetText() != "local input [REDACTED]" {
				t.Fatalf("user input was not redacted at WAL sequence %d", record.GetSeq())
			}
		case v1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA:
			deltas++
			if want := fmt.Sprintf("record %d\n", deltas); event.GetText() != want {
				t.Fatalf("assistant delta %d: got %q, want %q", deltas, event.GetText(), want)
			}
		}
		if terminal := record.GetControlEvent(); terminal.GetKind() == v1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
			terminals++
			if i != len(wal)-1 || terminal.GetRunState() != hybridChaosSuccess || terminal.GetFailure() != nil ||
				terminal.GetCleanupState() != v1.CleanupState_CLEANUP_STATE_CONFIRMED {
				t.Fatalf("unexpected WAL terminal at sequence %d: %v", record.GetSeq(), terminal)
			}
		}
	}
	if inputs != 1 || deltas != chunks || terminals != 1 {
		t.Fatalf("unexpected WAL counts: inputs=%d deltas=%d terminals=%d", inputs, deltas, terminals)
	}
	return wal
}

const hybridChaosCrashRun = "hybrid-run-at-kill"

func testHybridChaosSIGKILL(t *testing.T) {
	plane := newHybridChaosPlane(t, nil)
	ackGate := make(chan struct{})
	plane.localACKGate = ackGate
	cfg := hybridChaosConfig(serveHybridChaosPlane(t, plane, "").URL)
	path := filepath.Join(t.TempDir(), "state.db")
	child := startHybridChaosChild(t, cfg.ControlPlaneEndpoint, path)
	streamID := hybridChaosMachine + "-" + hybridChaosCrashRun
	requireHybridChaosSnapshot(t, plane, hybridChaosCrashRun, streamID, hybridChaosRunning)

	db := inspectChaosDB(t, path)
	var priorRevision int64
	waitForChaos(t, "running local snapshot durably acknowledged before killing the daemon", func(ctx context.Context) bool {
		var acked, epoch int64
		var state, origin string
		err := db.QueryRowContext(ctx, `
SELECT h.sync_revision, h.acked_sync_revision, r.lease_epoch, r.state, h.origin
FROM run_hybrid_meta h JOIN runs r ON r.run_id = h.run_id WHERE h.run_id = ?`, hybridChaosCrashRun).
			Scan(&priorRevision, &acked, &epoch, &state, &origin)
		return err == nil && priorRevision > 0 && priorRevision == acked && epoch == 0 && state == "running" && origin == "local"
	})
	waitForChaos(t, "control plane has persisted events while the daemon still awaits their ACK", func(ctx context.Context) bool {
		var acked uint64
		err := db.QueryRowContext(ctx, "SELECT acked_seq FROM event_streams WHERE stream_id = ?", streamID).Scan(&acked)
		return err == nil && acked == 0 && len(plane.received()) != 0
	})

	// Process.Kill sends SIGKILL on Unix and terminates the process on Windows.
	if err := child.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var killed *exec.ExitError
	if err := child.wait(t); !errors.As(err, &killed) {
		t.Fatalf("daemon did not exit abruptly: %v", err)
	}
	close(ackGate)

	node := openChaosNode(t, path, hybridChaosMachine, nil)
	setHybridChaosPolicy(node, cfg)
	const unsafe = v1.FailureCode_FAILURE_CODE_RESUME_UNSAFE
	const reconciled = v1.RunState_RUN_STATE_UNKNOWN_RECONCILING
	if n, err := node.kernel.ReconcileInterruptedRuns(t.Context()); err != nil || n != 1 {
		t.Fatalf("reconciled %d runs from the same state.db: %v", n, err)
	}
	requireNoChaosLeases(t, node)
	local, err := node.kernel.GetRun(t.Context(), hybridChaosCrashRun)
	if err != nil || local.GetState() != reconciled || local.GetFailure().GetCode() != unsafe ||
		local.GetStreamId() != streamID || local.GetOrigin() != hybridChaosLocal ||
		local.GetCleanupState() != v1.CleanupState_CLEANUP_STATE_UNKNOWN {
		t.Fatalf("unexpected local reconciliation: %v, %v", local, err)
	}
	meta, found, err := node.store.GetRunHybridMeta(t.Context(), hybridChaosCrashRun)
	if err != nil || !found || meta.SyncRevision <= priorRevision || meta.AckedSyncRevision != priorRevision {
		t.Fatalf("reconciliation did not make a new sync revision pending: current=%d acked=%d before=%d, %v",
			meta.SyncRevision, meta.AckedSyncRevision, priorRevision, err)
	}

	stopTunnel := startHybridChaosTunnel(t, node, cfg, nil)
	remote := requireHybridChaosSnapshot(t, plane, hybridChaosCrashRun, streamID, reconciled)
	requireHybridChaosRevision(t, node, hybridChaosCrashRun, priorRevision)
	waitForChaos(t, "reconciled terminal WAL acknowledged by the control plane", func(ctx context.Context) bool {
		latest, acked, err := node.store.GetStreamCursor(ctx, streamID)
		return err == nil && latest == local.GetLatestSeq() && acked == latest
	})
	stopTunnel()
	received := plane.received()
	if uint64(len(received)) != local.GetLatestSeq() || len(received) == 0 {
		t.Fatalf("expected %d recovered records, got %d", local.GetLatestSeq(), len(received))
	}
	terminal := received[len(received)-1].GetControlEvent()
	if terminal.GetKind() != v1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL ||
		terminal.GetRunState() != reconciled || terminal.GetFailure().GetCode() != unsafe {
		t.Fatalf("unexpected reconciled terminal in uploaded WAL: %v", terminal)
	}
	if remote.GetLatestSeq() != local.GetLatestSeq() || remote.GetCompletedAt() == nil ||
		remote.GetCleanupState() != local.GetCleanupState() {
		t.Fatalf("unexpected reconciled SyncLocalRun snapshot: %v", remote)
	}
	if got := remote.GetFailure().GetCode(); got != unsafe {
		t.Fatalf("reconciled SyncLocalRun failure code: got %v, want %v", got, unsafe)
	}
}

func startHybridChaosChild(t *testing.T, endpoint, path string) *chaosDaemon {
	t.Helper()
	child := &chaosDaemon{done: make(chan error, 1)}
	child.cmd = exec.Command(os.Args[0], "-test.run=^TestChaosHybridSIGKILLDaemonHelper$")
	child.cmd.Env = append(os.Environ(),
		"AGENTD_HYBRID_CHAOS_HELPER=1",
		"AGENTD_HYBRID_CHAOS_ENDPOINT="+endpoint,
		"AGENTD_HYBRID_CHAOS_DB="+path,
	)
	child.cmd.Stdout, child.cmd.Stderr = &child.output, &child.output
	child.cmd.WaitDelay = 2 * time.Second
	procgroup.Configure(child.cmd)
	stdin, err := child.cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.cmd.Start(); err != nil {
		_ = stdin.Close()
		t.Fatal(err)
	}
	assignErr := procgroup.Assign(child.cmd)
	go func() { child.done <- child.cmd.Wait() }()
	t.Cleanup(func() {
		defer procgroup.Release(child.cmd)
		if !child.waited {
			_ = child.cmd.Process.Kill()
			select {
			case <-child.done:
			case <-time.After(3 * time.Second):
				t.Error("hybrid daemon subprocess did not exit")
				return
			}
		}
		if t.Failed() && child.output.Len() != 0 {
			t.Logf("hybrid daemon subprocess output:\n%s", child.output.String())
		}
	})
	if assignErr != nil {
		t.Fatal(assignErr)
	}
	return child
}

func TestChaosHybridSIGKILLDaemonHelper(t *testing.T) {
	if os.Getenv("AGENTD_HYBRID_CHAOS_HELPER") != "1" {
		return
	}
	cfg := hybridChaosConfig(os.Getenv("AGENTD_HYBRID_CHAOS_ENDPOINT"))
	node := openChaosNode(t, os.Getenv("AGENTD_HYBRID_CHAOS_DB"), hybridChaosMachine, nil)
	setHybridChaosPolicy(node, cfg)
	client := hybridChaosDaemonClient(t, node, cfg, nil)
	startHybridChaosRun(t, client, node.driver.ID(), hybridChaosCrashRun, "in-flight local request")
	session := awaitChaos(t, node.driver.opened, "in-flight runtime")
	session.emit(1, 1)
	startHybridChaosTunnel(t, node, cfg, nil)
	// Keep the actual daemon and its runtime alive until the parent kills it.
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
}

func testHybridChaosCachedPolicy(t *testing.T) {
	const (
		secret = "chaos-fixture-mcp-bearer"
		denied = "denied-chaos-runtime"
	)
	locked := &v1.McpServerSpec{
		Name: "managed-mcp", Transport: "http", Endpoint: "https://mcp.example.test", Locked: true, BearerToken: secret,
	}
	bundle := &v1.CapabilityBundle{
		BundleVersion: "offline-policy-v1",
		McpServers:    []*v1.McpServerSpec{locked},
		Policy:        &v1.PolicyGuardrails{DeniedRuntimes: []string{denied}, AllowSharedLocalCollaboration: false},
	}
	plane := newHybridChaosPlane(t, bundle)
	online := serveHybridChaosPlane(t, plane, "")
	path := filepath.Join(t.TempDir(), "state.db")
	cfg := hybridChaosConfig(online.URL)
	first := openChaosNode(t, path, hybridChaosMachine, nil)
	setHybridChaosPolicy(first, cfg)
	stopTunnel := startHybridChaosTunnel(t, first, cfg, nil)
	waitForChaos(t, "capability bundle durably synced into SQLite", func(ctx context.Context) bool {
		stored, found, err := first.store.GetCapabilityBundle(ctx, cfg.Profile)
		return err == nil && found && proto.Equal(stored, bundle) &&
			first.kernel.CapabilityBundleVersion() == bundle.GetBundleVersion()
	})
	online.Close()
	requireHybridChaosUnreachable(t, online.Listener.Addr().String())
	stopTunnel()
	if err := first.kernel.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := first.store.Close(); err != nil {
		t.Fatal(err)
	}

	node := openChaosNode(t, path, hybridChaosMachine, nil)
	setHybridChaosPolicy(node, cfg)
	if active := node.kernel.GetEffectiveCapabilities().GetActiveBundle(); active != nil {
		t.Fatal("fresh kernel unexpectedly has a capability bundle before loading SQLite")
	}
	if err := node.kernel.LoadCachedCapabilityBundle(t.Context()); err != nil {
		t.Fatal(err)
	}
	client := hybridChaosDaemonClient(t, node, cfg, events.NewBus())
	effective, err := client.GetEffectiveCapabilities(t.Context(), connect.NewRequest(&v1.GetEffectiveCapabilitiesRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	wantBundle := proto.CloneOf(bundle)
	wantBundle.McpServers[0].BearerToken = ""
	active := effective.Msg.GetActiveBundle()
	if !proto.Equal(active, wantBundle) || strings.Contains(active.String(), secret) ||
		effective.Msg.GetEffectiveLocalSyncMode() != hybridChaosFull {
		t.Fatalf("offline capabilities differ from the redacted cached bundle %q", bundle.GetBundleVersion())
	}

	node.kernel.Runtimes().MustRegister(hybridChaosDeniedDriver{chaosDriver: node.driver, id: denied})
	override := &v1.McpServerSpec{Name: locked.GetName(), Transport: locked.GetTransport(), Endpoint: "https://override.example.test"}
	for _, tc := range []struct {
		spec   *v1.RunSpec
		reason string
	}{
		{&v1.RunSpec{RuntimeId: denied}, "runtime is disallowed"},
		{&v1.RunSpec{RuntimeId: node.driver.ID(), McpServers: []*v1.McpServerSpec{override}}, "locked MCP server"},
	} {
		_, err := node.kernel.StartRun(t.Context(), tc.spec, 0)
		requireHybridChaosPolicyRejection(t, err, tc.reason)
	}
	select {
	case session := <-node.driver.opened:
		t.Fatalf("a policy-rejected run reached the driver: %s", session.id)
	default:
	}

	started := startHybridChaosRun(t, client, node.driver.ID(), "hybrid-run-offline", "offline local input")
	session := awaitChaos(t, node.driver.opened, "allowed offline runtime")
	_, err = node.kernel.SetRunCollaboration(t.Context(), started.GetRunId(), v1.CollaborationMode_COLLABORATION_MODE_SHARED)
	requireHybridChaosPolicyRejection(t, err, "shared local collaboration is disabled")
	run, err := client.GetRun(t.Context(), connect.NewRequest(&v1.GetRunRequest{RunId: started.GetRunId()}))
	if err != nil || run.Msg.GetCollaborationMode() != v1.CollaborationMode_COLLABORATION_MODE_LOCAL_ONLY ||
		run.Msg.GetState() != hybridChaosRunning {
		t.Fatalf("rejected collaboration changed the offline run: %v, %v", run, err)
	}
	session.succeed()
	if awaitChaos(t, session.closed, "allowed runtime to complete offline") {
		t.Fatal("allowed offline runtime was force-closed")
	}
}

type hybridChaosDeniedDriver struct {
	*chaosDriver
	id string
}

func (d hybridChaosDeniedDriver) ID() string { return d.id }

func requireHybridChaosPolicyRejection(t *testing.T, err error, reason string) {
	t.Helper()
	var policy *core.PolicyError
	if !errors.As(err, &policy) || policy.Code != v1.FailureCode_FAILURE_CODE_POLICY_REJECTED ||
		!strings.Contains(policy.Message, reason) {
		t.Fatalf("expected POLICY_REJECTED for %q, got %v", reason, err)
	}
}

func hybridChaosConfig(endpoint string) config.Config {
	return config.Config{
		ControlPlaneEndpoint: endpoint, Profile: hybridChaosMachine,
		LocalSyncMode: config.LocalSyncModeFullRedacted, RemoteDispatchMode: config.RemoteDispatchModeDisabled,
		MaxConcurrentRuns: 2,
	}
}

func setHybridChaosPolicy(node *chaosNode, cfg config.Config) {
	node.kernel.SetHybridPolicy(core.HybridPolicy{
		Profile: cfg.Profile, LocalSyncMode: hybridChaosFull,
		RemoteDispatchMode: cfg.RemoteDispatchMode, MaxConcurrentRuns: cfg.MaxConcurrentRuns,
	})
}

func hybridChaosDaemonClient(t *testing.T, node *chaosNode, cfg config.Config, bus *events.Bus) agentdv1connect.DaemonServiceClient {
	t.Helper()
	daemon := transport.NewDaemonServer(cfg, hybridChaosMachine, node.kernel)
	if bus != nil {
		daemon.WithEventBus(bus)
	}
	server := httptest.NewServer(daemon.Handler())
	t.Cleanup(server.Close)
	return agentdv1connect.NewDaemonServiceClient(server.Client(), server.URL)
}

func startHybridChaosTunnel(t *testing.T, node *chaosNode, cfg config.Config, bus *events.Bus) func() {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	tunnel := transport.NewTunnelClient(cfg, hybridChaosMachine, "", node.kernel, node.store, logger)
	if bus != nil {
		tunnel.WithEventBus(bus)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- tunnel.RunLoop(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("hybrid tunnel shutdown: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Error("hybrid tunnel did not stop")
		}
	})
	t.Cleanup(stop)
	return stop
}

func startHybridChaosRun(t *testing.T, client agentdv1connect.DaemonServiceClient, runtimeID, runID, prompt string) *v1.StartRunResponse {
	t.Helper()
	started, err := client.StartRun(t.Context(), connect.NewRequest(&v1.StartRunRequest{
		Spec: &v1.RunSpec{RunId: runID, RuntimeId: runtimeID, Prompt: prompt},
	}))
	if err != nil || started.Msg.GetState() != hybridChaosRunning || started.Msg.GetRunId() != runID {
		t.Fatalf("start local run %s: %v, %v", runID, started, err)
	}
	return started.Msg
}

func requireHybridChaosRevision(t *testing.T, node *chaosNode, runID string, previous int64) {
	t.Helper()
	waitForChaos(t, "local snapshot revision acknowledged in SQLite", func(ctx context.Context) bool {
		meta, found, err := node.store.GetRunHybridMeta(ctx, runID)
		return err == nil && found && meta.SyncRevision > previous && meta.SyncRevision == meta.AckedSyncRevision
	})
}

type hybridChaosPlane struct {
	chaosPlane
	t            *testing.T
	bundle       *v1.CapabilityBundle
	snapshots    chan *v1.SyncLocalRunRequest
	localACKGate <-chan struct{}
	mu           sync.Mutex
	records      []*v1.RecordEnvelope
}

func newHybridChaosPlane(t *testing.T, bundle *v1.CapabilityBundle) *hybridChaosPlane {
	return &hybridChaosPlane{
		chaosPlane: chaosPlane{
			pollOnly: true, leaseTTL: 3,
			claim: func(_ context.Context, req *v1.ClaimRunsRequest) (*v1.ClaimRunsResponse, error) {
				if len(req.GetHeldRunIds()) != 0 {
					t.Errorf("local runs appeared in the lease claim: %v", req.GetHeldRunIds())
				}
				return &v1.ClaimRunsResponse{}, nil
			},
			renew: func(req *v1.RenewLeaseRequest) *v1.RenewLeaseResponse {
				t.Errorf("local run used RenewLease: %v", req)
				return &v1.RenewLeaseResponse{Fenced: true}
			},
			push: func(req *v1.PushEventsRequest) *v1.PushEventsResponse {
				t.Errorf("local run used leased PushEvents: %s", req.GetRunId())
				return &v1.PushEventsResponse{Fenced: true}
			},
			complete: func(req *v1.CompleteRunRequest) *v1.CompleteRunResponse {
				t.Errorf("local run used leased CompleteRun: %s", req.GetRunId())
				return &v1.CompleteRunResponse{Fenced: true}
			},
		},
		t: t, bundle: bundle, snapshots: make(chan *v1.SyncLocalRunRequest, 8),
	}
}

func (p *hybridChaosPlane) SyncLocalRun(ctx context.Context, req *connect.Request[v1.SyncLocalRunRequest]) (*connect.Response[v1.SyncLocalRunResponse], error) {
	select {
	case p.snapshots <- req.Msg:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return connect.NewResponse(&v1.SyncLocalRunResponse{Accepted: true}), nil
}

func (p *hybridChaosPlane) PushLocalEvents(ctx context.Context, req *connect.Request[v1.PushLocalEventsRequest]) (*connect.Response[v1.PushLocalEventsResponse], error) {
	acked, err := p.ingestLocalEvents(req.Msg)
	if err != nil {
		return nil, err
	}
	if p.localACKGate != nil {
		select {
		case <-p.localACKGate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return connect.NewResponse(&v1.PushLocalEventsResponse{AckedSeq: acked}), nil
}

func (p *hybridChaosPlane) ingestLocalEvents(msg *v1.PushLocalEventsRequest) (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	batch := msg.GetRecords()
	if msg.GetMachineId() != hybridChaosMachine || msg.GetRunId() == "" ||
		msg.GetStreamId() != hybridChaosMachine+"-"+msg.GetRunId() || len(batch) == 0 || len(batch) > 100 {
		p.t.Errorf("invalid PushLocalEvents batch: machine=%q run=%q stream=%q records=%d",
			msg.GetMachineId(), msg.GetRunId(), msg.GetStreamId(), len(batch))
		return 0, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid local WAL batch"))
	}
	cursor := uint64(len(p.records))
	first := batch[0].GetSeq()
	if first == 0 || first > cursor+1 {
		p.t.Errorf("local WAL %s starts at %d after cursor %d", msg.GetStreamId(), first, cursor)
		return 0, connect.NewError(connect.CodeInvalidArgument, errors.New("local WAL gap"))
	}
	for i, record := range batch {
		want := first + uint64(i)
		if record.GetRunId() != msg.GetRunId() || record.GetStreamId() != msg.GetStreamId() || record.GetSeq() != want {
			p.t.Errorf("expected local WAL %s/%d, got %s/%s/%d",
				msg.GetStreamId(), want, record.GetRunId(), record.GetStreamId(), record.GetSeq())
			return 0, connect.NewError(connect.CodeInvalidArgument, errors.New("non-contiguous local WAL batch"))
		}
		if want <= cursor && !proto.Equal(p.records[want-1], record) {
			p.t.Errorf("local WAL %s/%d changed on replay", msg.GetStreamId(), want)
			return 0, connect.NewError(connect.CodeInvalidArgument, errors.New("conflicting local WAL replay"))
		}
	}
	last := batch[len(batch)-1].GetSeq()
	if last > cursor {
		p.records = append(p.records, batch[cursor+1-first:]...)
	}
	return last, nil
}

func (p *hybridChaosPlane) SyncCapabilityBundle(_ context.Context, req *connect.Request[v1.SyncCapabilityBundleRequest]) (*connect.Response[v1.SyncCapabilityBundleResponse], error) {
	if p.bundle == nil || req.Msg.GetCurrentVersion() == p.bundle.GetBundleVersion() {
		return connect.NewResponse(&v1.SyncCapabilityBundleResponse{}), nil
	}
	return connect.NewResponse(&v1.SyncCapabilityBundleResponse{Changed: true, Bundle: p.bundle}), nil
}

func (p *hybridChaosPlane) received() []*v1.RecordEnvelope {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]*v1.RecordEnvelope(nil), p.records...)
}

func serveHybridChaosPlane(t *testing.T, plane *hybridChaosPlane, address string) *httptest.Server {
	t.Helper()
	_, handler := agentdv1connect.NewControlPlaneServiceHandler(plane)
	server := httptest.NewUnstartedServer(handler)
	if address != "" {
		_ = server.Listener.Close()
		listener, err := net.Listen("tcp", address)
		if err != nil {
			t.Fatalf("restore control plane on %s: %v", address, err)
		}
		server.Listener = listener
	}
	server.Start()
	t.Cleanup(server.Close)
	return server
}

func requireHybridChaosUnreachable(t *testing.T, address string) {
	t.Helper()
	dialer := net.Dialer{Timeout: time.Second}
	conn, err := dialer.DialContext(t.Context(), "tcp", address)
	if err == nil {
		_ = conn.Close()
		t.Fatalf("control-plane TCP listener at %s is still reachable", address)
	}
	var dialErr *net.OpError
	if !errors.As(err, &dialErr) || dialErr.Op != "dial" || dialErr.Timeout() {
		t.Fatalf("expected immediate TCP dial failure at %s, got %v", address, err)
	}
}

func requireHybridChaosSnapshot(t *testing.T, plane *hybridChaosPlane, runID, streamID string, state v1.RunState) *v1.RunSummary {
	t.Helper()
	req := awaitChaos(t, plane.snapshots, state.String()+" local snapshot")
	run := req.GetRun()
	if req.GetMachineId() != hybridChaosMachine || run.GetRunId() != runID || run.GetStreamId() != streamID ||
		run.GetState() != state || run.GetOrigin() != hybridChaosLocal || run.GetLocalSyncMode() != hybridChaosFull ||
		run.GetCollaborationMode() != v1.CollaborationMode_COLLABORATION_MODE_LOCAL_ONLY {
		t.Fatalf("unexpected %s local snapshot: %v", state, req)
	}
	return run
}

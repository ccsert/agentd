package chaos_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/cpkit"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

func TestHostTunnelInteraction(t *testing.T) {
	for _, name := range []string{"acp", "codex", "claude", "pi"} {
		t.Run(name, func(t *testing.T) { testHostTunnel(t, name) })
	}
}

func testHostTunnel(t *testing.T, name string) {
	root := chaosProfileTempDir(t)
	for _, key := range []string{"HOME", "USERPROFILE", "CODEX_HOME", "CLAUDE_CONFIG_DIR", "PI_CODING_AGENT_DIR"} {
		t.Setenv(key, root)
	}
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	t.Setenv("AGENTD_TEST_HOST_PEER", name)
	// Shut down the tunnel before the profile's kernel, runtime and SQLite.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 30*time.Second)
	t.Cleanup(cancel)
	p := launchChaosProfile(t, ctx, root, "host-remote")
	p.connect(t, ctx)
	for _, id := range p.app.Runtimes.IDs() {
		p.app.Runtimes.Unregister(id)
	}
	driver := hostDriver(t, name)
	p.app.Runtimes.MustRegister(driver)
	kit, err := cpkit.New(cpkit.Config{Authorize: func(_ context.Context, id, auth string) bool {
		return id == p.app.MachineID && auth == "Bearer "+p.secret
	}})
	if err != nil {
		t.Fatal(err)
	}
	spec := &pb.RunSpec{
		RuntimeId: driver.ID(), Prompt: "Read the fixture", ApprovalMode: "ask",
		InteractionTimeoutSeconds: 20, CloseAfterTurn: true,
		Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL},
	}
	if name == "pi" {
		spec.UserConfigurationMode = "exclude"
	}
	runID, err := kit.StartRun(spec, p.app.MachineID)
	if err != nil {
		t.Fatal(err)
	}
	fault := &hostTunnelFault{poll: make(chan struct{}), resumed: make(chan struct{}), terminal: make(chan struct{})}
	_, handler := kit.Handler(connect.WithInterceptors(fault.interceptor(t)))
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	cfg := p.app.Config
	cfg.ControlPlaneEndpoint, cfg.MaxConcurrentRuns = server.URL, 1
	cfg.HeartbeatProbeLevel = config.HeartbeatProbeLevelNone
	tunnel := transport.NewTunnelClient(cfg, p.app.MachineID, p.secret, p.app.Kernel, p.app.Store, p.app.Logger).WithEventBus(p.app.Bus)
	runCtx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := tunnel.RunLoop(runCtx); !errors.Is(err, context.Canceled) {
			t.Errorf("tunnel exit: %v", err)
		}
	})
	t.Cleanup(func() {
		stop()
		wg.Wait()
	})
	var pending *pb.InteractionRequest
	waitForChaos(t, "remote pending interaction", func(context.Context) bool {
		run, err := kit.GetRun(runID)
		if err != nil || run.Completion != nil {
			t.Fatalf("before approval: %v, %v", run.Completion, err)
		}
		if run.State != pb.RunState_RUN_STATE_WAITING_INTERACTION || len(run.Pending) != 1 {
			return false
		}
		pending = run.Pending[0]
		return true
	})
	awaitChaos(t, fault.poll, "in-flight command poll")
	server.CloseClientConnections()
	awaitChaos(t, fault.resumed, "command polling after disconnect")
	run, err := kit.GetRun(runID)
	if err != nil || len(run.Pending) != 1 || !proto.Equal(run.Pending[0], pending) || !pending.GetExpiresAt().IsValid() {
		t.Fatalf("pending changed on reconnect: %+v, %v", run, err)
	}

	sender := &pb.ActorRef{Kind: "human", ActorId: "reviewer"}
	answer := &pb.AnswerInteractionCommand{RequestId: pending.GetRequestId(), Approved: true}
	wait, done := context.WithTimeout(ctx, 6*time.Second)
	defer done()
	receipt, err := kit.AnswerInteraction(wait, runID, "remote-decision", sender, answer)
	first := fault.lost.Load()
	if err != nil || !receipt.GetAccepted() || fault.attempts.Load() < 2 || !proto.Equal(receipt, first.GetResult()) {
		final, _ := kit.GetRun(runID)
		t.Fatalf("lost command receipt: attempts=%d original=%v received=%v terminal=%v err=%v",
			fault.attempts.Load(), first.GetResult(), receipt, final.State, err)
	}
	again, err := kit.AnswerInteraction(wait, runID, "remote-decision", sender, answer)
	if err != nil || !proto.Equal(again, receipt) {
		t.Fatalf("replayed command changed result: %v, %v", again, err)
	}
	verifyHostTunnel(t, ctx, p, kit, first, sender, pending)
	t.Logf("%d identical ACK attempts, one attributed resolution, local and remote WAL match", fault.attempts.Load())
}

type hostTunnelFault struct {
	poll, resumed, terminal chan struct{}
	polls, attempts         atomic.Int32
	lost                    atomic.Pointer[pb.AckCommandRequest]
	terminalOnce            sync.Once
}

func (f *hostTunnelFault) interceptor(t *testing.T) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			switch msg := req.Any().(type) {
			case *pb.PollCommandsRequest:
				switch f.polls.Add(1) {
				case 1:
					close(f.poll)
					<-ctx.Done()
					return nil, ctx.Err()
				case 2:
					close(f.resumed)
				}
			case *pb.AckCommandRequest:
				if f.attempts.Add(1) == 1 {
					f.lost.Store(proto.CloneOf(msg))
					// Let the final WAL reach the kit before losing this ACK.
					// The completed run is no longer in the normal polling set.
					select {
					case <-f.terminal:
						return nil, connect.NewError(connect.CodeUnavailable, errors.New("lost command acknowledgment"))
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				if !proto.Equal(msg, f.lost.Load()) {
					t.Errorf("acknowledgment changed on retry: %v", msg)
				}
			case *pb.PushEventsRequest:
				resp, err := next(ctx, req)
				if err == nil {
					for _, rec := range msg.GetRecords() {
						if rec.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
							f.terminalOnce.Do(func() { close(f.terminal) })
						}
					}
				}
				return resp, err
			}
			return next(ctx, req)
		}
	}
}

func verifyHostTunnel(t *testing.T, ctx context.Context, p *chaosProfile, kit *cpkit.Kit, ack *pb.AckCommandRequest, sender *pb.ActorRef, pending *pb.InteractionRequest) {
	t.Helper()
	id := ack.GetResult().GetRunId()
	var records []*pb.RecordEnvelope
	var report *pb.CompleteRunRequest
	err := kit.WatchRun(ctx, id, cpkit.Callbacks{
		OnRecord:   func(r *pb.RecordEnvelope) error { records = append(records, r); return nil },
		OnComplete: func(r *pb.CompleteRunRequest) error { report = r; return nil },
	})
	if err != nil || report.GetTerminalState() != pb.RunState_RUN_STATE_SUCCEEDED || ack.GetLeaseEpoch() == 0 ||
		report.GetLeaseEpoch() != ack.GetLeaseEpoch() || report.GetMachineId() != ack.GetMachineId() {
		t.Fatalf("inconsistent command and completion: %v, %v, %v", ack, report, err)
	}
	local := readHostRecords(t, ctx, p, &pb.StartRunResponse{RunId: id}, 0)
	if len(records) != len(local) {
		t.Fatalf("remote=%d local=%d", len(records), len(local))
	}
	var requests, resolutions int
	var text string
	for i, rec := range records {
		if rec.GetSeq() != uint64(i+1) || !proto.Equal(rec, local[i]) {
			t.Fatalf("WAL mismatch at %d", i+1)
		}
		if s := rec.GetSemanticEvent(); s.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
			text += s.GetText()
		}
		switch e := rec.GetControlEvent(); e.GetKind() {
		case hostRequested:
			requests++
			if !proto.Equal(e.GetInteraction(), pending) {
				t.Error("approval request changed")
			}
		case hostResolved:
			resolutions++
			if requests != 1 || e.GetInteraction().GetRequestId() != pending.GetRequestId() ||
				e.GetCommandId() != "remote-decision" || !proto.Equal(e.GetSender(), sender) {
				t.Errorf("wrong approval attribution: %v", e)
			}
		}
	}
	if requests != 1 || resolutions != 1 || text != "host-allowed" {
		t.Fatalf("requests=%d resolutions=%d output=%q", requests, resolutions, text)
	}
}

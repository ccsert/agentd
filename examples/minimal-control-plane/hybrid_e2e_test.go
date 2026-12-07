package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
)

type hybridRuntime struct {
	testDriver
	opened chan hybridOpen
}

type hybridOpen struct {
	spec    *pb.RunSpec
	session *hybridRuntimeSession
}

type hybridRuntimeSession struct {
	testSession
	sender chan *pb.ActorRef
}

func (d *hybridRuntime) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	session := &hybridRuntimeSession{
		testSession: testSession{
			runID: req.Spec.GetRunId(), events: make(chan *pb.RecordEnvelope, 8), input: make(chan *pb.DeliverInputCommand, 4),
		},
		sender: make(chan *pb.ActorRef, 4),
	}
	d.opened <- hybridOpen{spec: req.Spec, session: session}
	return session, nil
}

func (s *hybridRuntimeSession) Deliver(ctx context.Context, id string, sender *pb.ActorRef, cmd *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	s.sender <- sender
	return s.testSession.Deliver(ctx, id, sender, cmd)
}

func TestHybridDaemonControlPlaneE2E(t *testing.T) {
	for _, mode := range []string{"attach", "poll"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			cp := newMinimalCP(logger, mode == "poll")
			handler := cp.handler()
			var attachH2, pollingH1, ackH1, pauseSync atomic.Bool
			var activePolls atomic.Int32
			resumeSync := make(chan struct{})
			plane := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case agentdv1connect.ControlPlaneServiceAttachProcedure:
					attachH2.Store(r.ProtoMajor == 2)
				case agentdv1connect.ControlPlaneServicePollCommandsProcedure:
					pollingH1.Store(r.ProtoMajor == 1)
					activePolls.Add(1)
					defer activePolls.Add(-1)
				case agentdv1connect.ControlPlaneServiceAckCommandProcedure:
					ackH1.Store(r.ProtoMajor == 1)
				case agentdv1connect.ControlPlaneServiceSyncLocalRunProcedure:
					if pauseSync.Load() {
						select {
						case <-resumeSync:
						case <-r.Context().Done():
							return
						}
					}
				}
				handler.ServeHTTP(w, r)
			}))
			plane.Config.Protocols = &http.Protocols{}
			plane.Config.Protocols.SetHTTP1(true)
			plane.Config.Protocols.SetUnencryptedHTTP2(mode == "attach")
			plane.Start()
			defer plane.Close()

			const token = "fixture-platform-bearer-token"
			bundle := &pb.CapabilityBundle{
				BundleVersion:     "hybrid-v1",
				McpServers:        []*pb.McpServerSpec{{Name: "platform-mcp", Transport: "http", Endpoint: "https://mcp.example.test", Locked: true, BearerToken: token}},
				InstructionLayers: []*pb.InstructionLayer{{Id: "platform", Content: "Follow the platform instructions.", Locked: true}},
				Policy:            &pb.PolicyGuardrails{AllowSharedLocalCollaboration: true},
			}
			putBundle := func() {
				t.Helper()
				body, err := protojson.Marshal(bundle)
				if err != nil {
					t.Fatal(err)
				}
				adminJSON[json.RawMessage](t, ctx, plane.URL, "PUT", "/admin/capabilities", string(body), http.StatusOK)
			}
			putBundle()

			dir := t.TempDir()
			cfg := config.Config{
				Profile: "hybrid-e2e", DataDir: dir, ControlPlaneEndpoint: plane.URL,
				RuntimesDir: filepath.Join(dir, "runtimes.d"), PluginsDir: filepath.Join(dir, "plugins"),
				LocalSyncMode: config.LocalSyncModeFullRedacted, MaxConcurrentRuns: 2,
			}
			daemon, err := app.Compose(ctx, cfg, logger)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				drain, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				if err := daemon.Kernel.Shutdown(drain); err != nil {
					t.Error(err)
				}
				daemon.Close()
			}()
			runtime := &hybridRuntime{opened: make(chan hybridOpen, 1)}
			daemon.Runtimes.MustRegister(runtime)
			server := httptest.NewServer(transport.NewDaemonServer(cfg, daemon.MachineID, daemon.Kernel).WithEventBus(daemon.Bus).Handler())
			defer server.Close()
			client := agentdv1connect.NewDaemonServiceClient(server.Client(), server.URL)
			watch, err := client.WatchDaemonEvents(ctx, connect.NewRequest(&pb.WatchDaemonEventsRequest{}))
			if err != nil {
				t.Fatal(err)
			}
			defer watch.Close()
			awaitEvent := func(kind pb.DaemonEventKind, match func(*pb.DaemonEvent) bool) {
				t.Helper()
				for watch.Receive() {
					event := watch.Msg().GetEvent()
					if event.GetKind() == kind && match(event) {
						return
					}
				}
				t.Fatalf("missing daemon event %v: %v", kind, watch.Err())
			}

			tunnel := transport.NewTunnelClient(cfg, daemon.MachineID, "", daemon.Kernel, daemon.Store, logger).WithEventBus(daemon.Bus)
			tunnelCtx, stopTunnel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- tunnel.RunLoop(tunnelCtx) }()
			defer func() {
				stopTunnel()
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Errorf("tunnel shutdown: %v", err)
				}
			}()
			awaitEvent(pb.DaemonEventKind_DAEMON_EVENT_KIND_CAPABILITY_BUNDLE_UPDATED, func(ev *pb.DaemonEvent) bool {
				return ev.GetCapabilityBundleVersion() == "hybrid-v1"
			})
			capabilities, err := client.GetEffectiveCapabilities(ctx, connect.NewRequest(&pb.GetEffectiveCapabilitiesRequest{}))
			if err != nil {
				t.Fatal(err)
			}
			effective := capabilities.Msg.GetActiveBundle()
			servers := effective.GetMcpServers()
			if effective.GetBundleVersion() != "hybrid-v1" || len(servers) != 1 || !servers[0].GetLocked() ||
				servers[0].GetBearerToken() != "" || strings.Contains(effective.String(), token) {
				t.Fatalf("effective bundle was missing or exposed a bearer token: %v", effective)
			}
			// A new version must arrive on heartbeat. The periodic refresh takes 30 seconds.
			bundle.BundleVersion = "hybrid-v2"
			putBundle()
			eventually(t, "capability refresh triggered by heartbeat", func() bool {
				resp, err := client.GetEffectiveCapabilities(ctx, connect.NewRequest(&pb.GetEffectiveCapabilitiesRequest{}))
				return err == nil && resp.Msg.GetActiveBundle().GetBundleVersion() == "hybrid-v2"
			})
			eventually(t, "agent reports the effective capability version on "+mode, func() bool {
				machines := adminJSON[[]machineView](t, ctx, plane.URL, "GET", "/admin/machines", "", http.StatusOK)
				return len(machines) == 1 && machines[0].Mode == mode && machines[0].CapabilityBundleVersion == "hybrid-v2"
			})

			started, err := client.StartRun(ctx, connect.NewRequest(&pb.StartRunRequest{
				Spec: &pb.RunSpec{RuntimeId: runtime.ID(), Prompt: "local request " + token, SystemInstructions: "Local instructions."},
			}))
			if err != nil || started.Msg.GetState() != pb.RunState_RUN_STATE_RUNNING {
				t.Fatalf("start local run: %v, %v", started, err)
			}
			opened := receiveHybridE2E(t, ctx, runtime.opened)
			runtimeServers := opened.spec.GetMcpServers()
			if len(runtimeServers) != 1 || !runtimeServers[0].GetLocked() || runtimeServers[0].GetBearerToken() != token ||
				opened.spec.GetSystemInstructions() != "Follow the platform instructions.\n\nLocal instructions." {
				t.Fatal("runtime did not receive the injected MCP server and merged instructions")
			}
			runID := started.Msg.GetRunId()
			opened.session.emitText("assistant response")
			localOnly := pb.CollaborationMode_COLLABORATION_MODE_LOCAL_ONLY
			shared := pb.CollaborationMode_COLLABORATION_MODE_SHARED
			runViewMatches := func(collaboration pb.CollaborationMode, state pb.RunState) bool {
				runs := adminJSON[[]runView](t, ctx, plane.URL, "GET", "/admin/runs", "", http.StatusOK)
				return len(runs) == 1 && runs[0].RunID == runID && runs[0].MachineID == daemon.MachineID &&
					runs[0].LeaseEpoch == 0 && runs[0].State == state.String() &&
					runs[0].Origin == pb.RunOrigin_RUN_ORIGIN_LOCAL.String() && runs[0].CollaborationMode == collaboration.String() &&
					runs[0].LocalSyncMode == pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED.String()
			}
			running := pb.RunState_RUN_STATE_RUNNING
			eventually(t, "local-only run snapshot", func() bool { return runViewMatches(localOnly, running) })
			path := "/admin/runs/" + runID
			eventually(t, "redacted user input and assistant WAL", func() bool {
				records := adminJSON[[]json.RawMessage](t, ctx, plane.URL, "GET", path+"/events", "", http.StatusOK)
				var user, assistant bool
				for _, data := range records {
					rec := decodeRecord(t, data)
					if strings.Contains(string(data), token) {
						t.Fatal("control plane received the bearer token in WAL")
					}
					event := rec.GetSemanticEvent()
					switch event.GetKind() {
					case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT:
						user = rec.GetRedacted() && event.GetText() == "local request [REDACTED]"
					case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA:
						assistant = event.GetText() == "assistant response"
					}
				}
				return user && assistant
			})
			steerPath := path + "/steer"
			adminJSON[json.RawMessage](t, ctx, plane.URL, "POST", steerPath,
				`{"content":"blocked","sender":{"actor_id":"A"}}`, http.StatusConflict)

			set := func(collaboration pb.CollaborationMode) {
				t.Helper()
				result, err := client.SetRunCollaboration(ctx, connect.NewRequest(&pb.SetRunCollaborationRequest{RunId: runID, CollaborationMode: collaboration}))
				if err != nil || result.Msg.GetRun().GetCollaborationMode() != collaboration {
					t.Fatalf("set run collaboration: %v, %v", result, err)
				}
				awaitEvent(pb.DaemonEventKind_DAEMON_EVENT_KIND_COLLABORATION_UPDATED, func(event *pb.DaemonEvent) bool {
					return event.GetRun().GetRunId() == runID && event.GetRun().GetCollaborationMode() == collaboration
				})
			}
			set(shared)
			eventually(t, "shared run snapshot", func() bool { return runViewMatches(shared, running) })
			queue := func(body string) string {
				t.Helper()
				result := adminJSON[commandResponse](t, ctx, plane.URL, "POST", steerPath, body, http.StatusAccepted)
				return result.CommandID
			}
			receipt := func(id string) *pb.CommandResult {
				t.Helper()
				var result *pb.CommandResult
				eventually(t, "remote command receipt", func() bool {
					result = adminJSON[commandResponse](t, ctx, plane.URL, "GET", "/admin/commands/"+id, "", http.StatusOK).Result
					return result != nil
				})
				return result
			}
			command := queue(`{"content":"continue from A","mode":"now","sender":{"actor_id":"A"}}`)
			delivered := receiveHybridE2E(t, ctx, opened.session.input)
			sender := receiveHybridE2E(t, ctx, opened.session.sender)
			if delivered.GetContent() != "continue from A" || sender.GetActorId() != "A" {
				t.Fatalf("unexpected collaborative input: %v, %v", delivered, sender)
			}
			if result := receipt(command); !result.GetAccepted() || result.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_INJECTED {
				t.Fatalf("shared command receipt: %v", result)
			}

			// Keep the plane's SHARED snapshot stale while the daemon revokes access.
			if mode == "poll" {
				eventually(t, "outstanding shared-run poll", func() bool { return activePolls.Load() > 0 })
			}
			pauseSync.Store(true)
			set(localOnly)
			staleCommand := queue(`{"content":"stale remote command","sender":{"actor_id":"A"}}`)
			if result := receipt(staleCommand); result.GetAccepted() ||
				result.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_COLLABORATION_DISABLED {
				t.Fatalf("stale command was not rejected by the daemon: %v", result)
			}
			select {
			case input := <-opened.session.input:
				t.Fatalf("blocked input reached the runtime: %v", input)
			default:
			}
			close(resumeSync)
			opened.session.succeed()
			eventually(t, "terminal local snapshot", func() bool { return runViewMatches(localOnly, pb.RunState_RUN_STATE_SUCCEEDED) })
			if mode == "attach" && (!attachH2.Load() || pollingH1.Load()) {
				t.Fatal("collaboration did not use HTTP/2 Attach exclusively")
			}
			if mode == "poll" && (attachH2.Load() || !pollingH1.Load() || !ackH1.Load()) {
				t.Fatal("collaboration did not use HTTP/1.1 poll and ack")
			}
		})
	}
}

func receiveHybridE2E[T any](t *testing.T, ctx context.Context, values <-chan T) T {
	t.Helper()
	select {
	case value := <-values:
		return value
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/transport"
	"agentd.dev/agentd/internal/workspaces/ephemeral"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
)

func TestTunnelReferencePlane(t *testing.T) {
	for _, test := range []struct {
		mode     string
		pollOnly bool
	}{{"attach", false}, {"poll", true}} {
		t.Run(test.mode, func(t *testing.T) {
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			cp := newMinimalCP(logger, test.pollOnly)
			handler := cp.handler()
			var attachH2, claimH1, commandsH1, ackH1 atomic.Bool
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.ProtoMajor == 2 && r.URL.Path == agentdv1connect.ControlPlaneServiceAttachProcedure {
					attachH2.Store(true)
				}
				if r.ProtoMajor == 1 {
					switch r.URL.Path {
					case agentdv1connect.ControlPlaneServiceClaimRunsProcedure:
						claimH1.Store(true)
					case agentdv1connect.ControlPlaneServicePollCommandsProcedure:
						commandsH1.Store(true)
					case agentdv1connect.ControlPlaneServiceAckCommandProcedure:
						ackH1.Store(true)
					}
				}
				handler.ServeHTTP(w, r)
			}))
			server.Config.Protocols = &http.Protocols{}
			server.Config.Protocols.SetHTTP1(true)
			server.Config.Protocols.SetUnencryptedHTTP2(!test.pollOnly)
			server.Start()
			t.Cleanup(server.Close)
			store, driver, stop := startTunnel(t, server.URL, logger)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			eventually(t, "machine visible over "+test.mode, func() bool {
				views := adminJSON[[]machineView](t, ctx, server.URL, "GET", "/admin/machines", "", http.StatusOK)
				return len(views) == 1 && views[0].Mode == test.mode && len(views[0].GetRuntimes()) == 1 &&
					(test.pollOnly || attachH2.Load())
			})

			run := adminJSON[dispatchResponse](t, ctx, server.URL, "POST", "/admin/runs",
				`{"runtime_id":"fake","prompt":"hello","machine_id":"machine-1"}`, http.StatusCreated)
			if run.LeaseEpoch < 1 || run.SessionID == "" {
				t.Fatalf("invalid dispatch: %+v", run)
			}
			var session *testSession
			select {
			case session = <-driver.sessions:
			case <-ctx.Done():
				t.Fatal("run was not assigned")
			}
			if session.runID != run.RunID || session.prompt != "hello" {
				t.Fatalf("incorrect assignment: %q %q", session.runID, session.prompt)
			}
			session.emitText("hello")
			events := "/admin/runs/" + run.RunID + "/events"
			eventually(t, "history contains the assistant text delta", func() bool {
				records := adminJSON[[]json.RawMessage](t, ctx, server.URL, "GET", events, "", http.StatusOK)
				return slices.ContainsFunc(records, func(data json.RawMessage) bool {
					event := decodeRecord(t, data).GetSemanticEvent()
					return event.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA && event.GetText() == "hello"
				})
			})

			watch := adminRequest(t, ctx, server.URL, "GET", events+"?follow=1", "", http.StatusOK)
			defer watch.Close()
			watcher := json.NewDecoder(watch)
			readRecord := func() *pb.RecordEnvelope {
				var data json.RawMessage
				if err := watcher.Decode(&data); err != nil {
					t.Fatal(err)
				}
				return decodeRecord(t, data)
			}
			readAssistantText := func() string {
				for {
					event := readRecord().GetSemanticEvent()
					if event.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
						return event.GetText()
					}
				}
			}
			if got := readAssistantText(); got != "hello" {
				t.Fatalf("watch assistant history = %q", got)
			}
			cmd := adminJSON[commandResponse](t, ctx, server.URL, "POST", "/admin/runs/"+run.RunID+"/steer",
				`{"content":" follow-up","mode":"now"}`, http.StatusAccepted)
			select {
			case input := <-session.input:
				if input.GetContent() != " follow-up" || input.GetMode() != pb.DeliveryMode_DELIVERY_MODE_NOW {
					t.Fatalf("incorrect steer: %v", input)
				}
			case <-ctx.Done():
				t.Fatal("steer was not delivered")
			}
			eventually(t, "steer receipt", func() bool {
				got := adminJSON[commandResponse](t, ctx, server.URL, "GET", "/admin/commands/"+cmd.CommandID, "", http.StatusOK)
				return got.Result.GetAccepted() && got.Result.GetDeliveryStatus() == pb.DeliveryStatus_DELIVERY_STATUS_INJECTED
			})
			session.emitText(" follow-up")
			if got := readAssistantText(); got != " follow-up" {
				t.Fatalf("live assistant event = %q", got)
			}
			session.succeed()
			for {
				record := readRecord().GetControlEvent()
				if record.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL &&
					record.GetCleanupState() == pb.CleanupState_CLEANUP_STATE_CONFIRMED {
					break
				}
			}
			if err := watcher.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
				t.Fatalf("watch termination: %v", err)
			}
			runs := adminJSON[[]runView](t, ctx, server.URL, "GET", "/admin/runs", "", http.StatusOK)
			completion := runs[0].Completion
			if completion.GetTerminalState() != pb.RunState_RUN_STATE_SUCCEEDED ||
				completion.GetCleanupState() != pb.CleanupState_CLEANUP_STATE_CONFIRMED ||
				completion.GetUsage().GetInputTokens() != 7 || completion.GetFinalSummary() != "hello follow-up" ||
				runs[0].NativeSessionHandle != "native-test" {
				t.Fatalf("invalid terminal summary: %v", completion)
			}
			eventually(t, "SQLite WAL and terminal outbox acknowledged", func() bool {
				latest, acked, err := store.GetStreamCursor(ctx, session.StreamID())
				pending, terminalErr := store.ListPendingTerminals(ctx, 10)
				return err == nil && terminalErr == nil && latest > 2 && latest == acked && len(pending) == 0
			})
			controlRun := adminJSON[dispatchResponse](t, ctx, server.URL, "POST", "/admin/runs",
				`{"runtime_id":"fake","prompt":"check abort and cancel"}`, http.StatusCreated)
			select {
			case session = <-driver.sessions:
			case <-ctx.Done():
				t.Fatal("second run was not assigned")
			}
			controlPath := "/admin/runs/" + controlRun.RunID
			aborted := adminJSON[commandResponse](t, ctx, server.URL, "POST", controlPath+"/abort",
				`{"reason":"interrupt test"}`, http.StatusAccepted)
			select {
			case reason := <-session.aborts:
				if reason != "interrupt test" {
					t.Fatalf("abort reason: %q", reason)
				}
			case <-ctx.Done():
				t.Fatal("abort did not reach the runtime")
			}
			eventually(t, "abort receipt", func() bool {
				receipt := adminJSON[commandResponse](t, ctx, server.URL, "GET", "/admin/commands/"+aborted.CommandID, "", http.StatusOK)
				return receipt.Result.GetAccepted()
			})
			cancelled := adminJSON[commandResponse](t, ctx, server.URL, "POST", controlPath+"/cancel",
				`{"reason":"cancel test","force_kill":true}`, http.StatusAccepted)
			eventually(t, "cancel receipt and terminal state", func() bool {
				receipt := adminJSON[commandResponse](t, ctx, server.URL, "GET", "/admin/commands/"+cancelled.CommandID, "", http.StatusOK)
				runs := adminJSON[[]runView](t, ctx, server.URL, "GET", "/admin/runs", "", http.StatusOK)
				result := runs[1].Completion
				return receipt.Result.GetAccepted() && result.GetTerminalState() == pb.RunState_RUN_STATE_CANCELLED &&
					result.GetFailure().GetMessage() == "cancel test"
			})
			if test.pollOnly && !(claimH1.Load() && commandsH1.Load() && ackH1.Load()) {
				t.Fatal("expected HTTP/1.1 ClaimRuns, PollCommands, and AckCommand")
			}
			if !test.pollOnly && (claimH1.Load() || commandsH1.Load() || ackH1.Load()) {
				t.Fatal("unexpected polling while attached")
			}
			stop()
			eventually(t, "Attach removed on disconnect", func() bool {
				return cp.machineViews()[0].Mode == "poll"
			})
		})
	}
}

func TestWALAndLeaseFencing(t *testing.T) {
	cp := newMinimalCP(slog.New(slog.NewTextHandler(io.Discard, nil)), true)
	plane := httptest.NewServer(cp.handler())
	defer plane.Close()
	client := agentdv1connect.NewControlPlaneServiceClient(plane.Client(), plane.URL)
	ctx := t.Context()
	reg, err := client.RegisterMachine(ctx, connect.NewRequest(&pb.RegisterMachineRequest{
		Machine: &pb.MachineDescriptor{MachineId: "machine-1", Runtimes: []*pb.RuntimeDescriptor{{RuntimeId: "fake", Installed: true}}},
	}))
	if err != nil || reg.Msg.GetHeartbeatIntervalSeconds() != 5 || reg.Msg.GetLeaseTtlSeconds() != 60 ||
		strings.Join(reg.Msg.GetServerCapabilities(), ",") != "poll_only" {
		t.Fatalf("registration: %v %v", reg, err)
	}
	create := func() dispatchResponse {
		return adminJSON[dispatchResponse](t, ctx, plane.URL, "POST", "/admin/runs",
			`{"runtime_id":"fake","prompt":"test"}`, http.StatusCreated)
	}
	run := create()
	claim := func(held ...string) *pb.ClaimRunsResponse {
		resp, err := client.ClaimRuns(ctx, connect.NewRequest(&pb.ClaimRunsRequest{
			MachineId: "machine-1", MaxClaims: 1, HeldRunIds: held,
		}))
		if err != nil {
			t.Fatal(err)
		}
		return resp.Msg
	}
	if got := claim().GetRuns()[0].GetLease(); got.GetRunId() != run.RunID || got.GetLeaseEpoch() != run.LeaseEpoch {
		t.Fatalf("wrong lease %v", got)
	}
	push := func(epoch int64, sequences ...uint64) *pb.PushEventsResponse {
		req := &pb.PushEventsRequest{RunId: run.RunID, MachineId: "machine-1", StreamId: run.RunID + "-stream", LeaseEpoch: epoch}
		for _, seq := range sequences {
			req.Records = append(req.Records, &pb.RecordEnvelope{RunId: run.RunID, StreamId: req.StreamId, Seq: seq})
		}
		resp, err := client.PushEvents(ctx, connect.NewRequest(req))
		if err != nil {
			t.Fatal(err)
		}
		return resp.Msg
	}
	complete := func(epoch int64) (*pb.CompleteRunResponse, error) {
		resp, err := client.CompleteRun(ctx, connect.NewRequest(&pb.CompleteRunRequest{
			RunId: run.RunID, MachineId: "machine-1", LeaseEpoch: epoch, TerminalState: pb.RunState_RUN_STATE_SUCCEEDED,
		}))
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil
	}
	if got := push(run.LeaseEpoch, 2, 2); got.GetAckedSeq() != 0 {
		t.Fatalf("acked through gap: %v", got)
	}
	if got := push(run.LeaseEpoch-1, 1); !got.GetFenced() {
		t.Fatalf("accepted stale WAL: %v", got)
	}
	if got, err := complete(run.LeaseEpoch - 1); err != nil || !got.GetFenced() {
		t.Fatalf("accepted stale completion: %v %v", got, err)
	}
	for range 2 {
		if got, err := complete(run.LeaseEpoch); err != nil || !got.GetAccepted() {
			t.Fatalf("completion (including retry): %v %v", got, err)
		}
	}
	if _, err := complete(run.LeaseEpoch + 1); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("expected conflict for a different terminal epoch: %v", err)
	}
	if got := push(run.LeaseEpoch, 1, 2); got.GetAckedSeq() != 2 {
		t.Fatalf("late WAL failed to fill the gap: %v", got)
	}
	history := adminJSON[[]json.RawMessage](t, ctx, plane.URL, "GET", "/admin/runs/"+run.RunID+"/events", "", http.StatusOK)
	if len(history) != 2 || decodeRecord(t, history[0]).GetSeq() != 1 || decodeRecord(t, history[1]).GetSeq() != 2 {
		t.Fatalf("WAL history: %s", history)
	}

	run = create()
	if len(claim().GetRuns()) != 1 {
		t.Fatal("second run not claimed")
	}
	fenced := adminJSON[dispatchResponse](t, ctx, plane.URL, "POST", "/admin/runs/"+run.RunID+"/fence", "", http.StatusOK)
	if fenced.LeaseEpoch != run.LeaseEpoch+1 || !push(run.LeaseEpoch, 1).GetFenced() {
		t.Fatalf("fence failed: %+v", fenced)
	}
	if got, err := complete(run.LeaseEpoch); err != nil || !got.GetFenced() {
		t.Fatalf("accepted fenced terminal: %v %v", got, err)
	}
	released := claim(run.RunID).GetReleaseRunIds()
	if len(released) != 1 || released[0] != run.RunID {
		t.Fatalf("release reconciliation: %v", released)
	}
}

type testDriver struct{ sessions chan *testSession }

func (*testDriver) ID() string     { return "fake" }
func (*testDriver) Source() string { return "test" }
func (*testDriver) Family() pb.ProtocolFamily {
	return pb.ProtocolFamily_PROTOCOL_FAMILY_PLUGIN
}
func (d *testDriver) Probe(context.Context, pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return &pb.RuntimeDescriptor{RuntimeId: d.ID(), Installed: true}, nil
}
func (d *testDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	s := &testSession{
		runID: req.Spec.GetRunId(), prompt: req.Spec.GetPrompt(),
		events: make(chan *pb.RecordEnvelope, 8), input: make(chan *pb.DeliverInputCommand, 1), aborts: make(chan string, 1),
	}
	d.sessions <- s
	return s, nil
}

type testSession struct {
	runID, prompt string
	events        chan *pb.RecordEnvelope
	input         chan *pb.DeliverInputCommand
	aborts        chan string
	closed        sync.Once
}

func (s *testSession) StreamID() string          { return s.runID + "-stream" }
func (*testSession) NativeSessionHandle() string { return "native-test" }
func (*testSession) EffectiveCapabilities() *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{SupportsSteer: true}
}
func (s *testSession) Events() <-chan *pb.RecordEnvelope { return s.events }
func (s *testSession) Deliver(_ context.Context, _ string, _ *pb.ActorRef, input *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	s.input <- input
	return &pb.CommandResult{Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_INJECTED}, nil
}
func (s *testSession) Abort(_ context.Context, reason string) error {
	s.aborts <- reason
	return nil
}
func (*testSession) Withdraw(context.Context, string) error { return nil }
func (*testSession) AnswerInteraction(context.Context, *pb.AnswerInteractionCommand) error {
	return nil
}
func (s *testSession) Close(context.Context, bool) pb.CleanupState {
	s.closed.Do(func() { close(s.events) })
	return pb.CleanupState_CLEANUP_STATE_CONFIRMED
}
func (s *testSession) emitText(text string) {
	s.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{
		SemanticEvent: &pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: text},
	}}
}
func (s *testSession) succeed() {
	s.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{
		ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
			Usage: &pb.UsageMetrics{InputTokens: 7},
		},
	}}
}

func startTunnel(t *testing.T, endpoint string, logger *slog.Logger) (*sqlite.Store, *testDriver, func()) {
	t.Helper()
	store, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	driver := &testDriver{sessions: make(chan *testSession, 4)}
	registry := spi.NewRuntimeRegistry()
	registry.MustRegister(driver)
	workspaces := spi.NewWorkspaceRegistry(pb.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED)
	workspaces.MustRegister(ephemeral.New(filepath.Join(t.TempDir(), "scratch")))
	kernel := core.NewKernel(registry, workspaces, store, nil)
	client := transport.NewTunnelClient(config.Config{
		ControlPlaneEndpoint: endpoint, Profile: "test", MaxConcurrentRuns: 1,
	}, "machine-1", "", kernel, store, logger)
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := client.RunLoop(ctx); !errors.Is(err, context.Canceled) {
			t.Errorf("tunnel exit: %v", err)
		}
	})
	stop := func() { cancel(); wg.Wait() }
	t.Cleanup(func() {
		stop()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := kernel.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	return store, driver, stop
}

func eventually(t *testing.T, description string, condition func() bool) {
	t.Helper()
	timer := time.NewTimer(6 * time.Second)
	defer timer.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-timer.C:
			t.Fatalf("timed out waiting for %s", description)
		case <-ticker.C:
		}
	}
}

func adminJSON[T any](t *testing.T, ctx context.Context, base, method, path, body string, status int) T {
	t.Helper()
	response := adminRequest(t, ctx, base, method, path, body, status)
	defer response.Close()
	var parsed T
	if err := json.NewDecoder(response).Decode(&parsed); err != nil {
		t.Fatal(err)
	}
	return parsed
}

func adminRequest(t *testing.T, ctx context.Context, base, method, path, body string, status int) io.ReadCloser {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, base+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != status {
		data, _ := io.ReadAll(response.Body)
		response.Body.Close()
		t.Fatalf("%s %s: got %d want %d (%s)", method, path, response.StatusCode, status, data)
	}
	return response.Body
}

func decodeRecord(t *testing.T, data json.RawMessage) *pb.RecordEnvelope {
	t.Helper()
	var record pb.RecordEnvelope
	if err := protojson.Unmarshal(data, &record); err != nil {
		t.Fatal(err)
	}
	return &record
}

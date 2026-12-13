package transport_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/localnet"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/transport"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

func TestDaemonServerLocalAuth(t *testing.T) {
	_, kernel, _, driver := tunnelFixture(t, "")
	const token = "local-test-token"
	handler := transport.NewDaemonServer(config.Config{}, "machine", kernel).WithLocalAuthToken(token).Handler()
	ts := httptest.NewServer(handler)
	t.Cleanup(ts.Close)
	client := agentdv1connect.NewDaemonServiceClient(ts.Client(), ts.URL)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, bad := range [][]string{nil, {"Bearer wrong"}, {"Basic " + token}, {"Bearer " + token, "Bearer wrong"}} {
		status := connect.NewRequest(&agentdv1.GetStatusRequest{})
		status.Header()["Authorization"] = bad
		if _, err := client.GetStatus(ctx, status); connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("GetStatus with invalid credential: %v", err)
		}
		sub := connect.NewRequest(&agentdv1.SubscribeEventsRequest{StreamId: "ignored"})
		sub.Header()["Authorization"] = bad
		stream, err := client.SubscribeEvents(ctx, sub)
		if err == nil {
			if stream.Receive() {
				t.Fatal("received an event with an invalid credential")
			}
			err = stream.Err()
			_ = stream.Close()
		}
		if connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("SubscribeEvents with invalid credential: %v", err)
		}
	}
	raw := httptest.NewRecorder()
	handler.ServeHTTP(raw, httptest.NewRequest(http.MethodPost, agentdv1connect.DaemonServiceGetStatusProcedure, nil))
	if raw.Code != http.StatusUnauthorized || raw.Header().Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("unauthenticated HTTP status=%d, headers=%v", raw.Code, raw.Header())
	}
	health := httptest.NewRecorder()
	handler.ServeHTTP(health, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if health.Code != http.StatusOK {
		t.Fatalf("public health HTTP status = %d", health.Code)
	}
	assertDaemonStreamRoundTrip(t, ctx, client, driver, token, "auth-run")
}

func TestDaemonServerUnixSocket(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires Unix sockets")
	}
	_, kernel, _, driver := tunnelFixture(t, "")
	dir, err := os.MkdirTemp("/tmp", "ag-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	raw := "unix://" + filepath.Join(dir, "daemon.sock")
	ln, _, err := localnet.Listen(raw)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: transport.NewDaemonServer(config.Config{}, "machine", kernel).Handler()}
	served := make(chan error, 1)
	go func() { served <- server.Serve(ln) }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = ln.Close()
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("serve exit: %v", err)
		}
	})

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, useH2 := range []bool{false, true} {
		httpClient, base, err := localnet.NewHTTPClient(raw)
		if err != nil {
			t.Fatal(err)
		}
		runID := "unix-http1"
		options := []connect.ClientOption(nil)
		if useH2 {
			protocols := &http.Protocols{}
			protocols.SetUnencryptedHTTP2(true)
			httpClient.Transport.(*http.Transport).Protocols = protocols
			options = append(options, connect.WithGRPC())
			runID = "unix-h2c"
		}
		client := agentdv1connect.NewDaemonServiceClient(httpClient, base, options...)
		t.Cleanup(httpClient.CloseIdleConnections)
		assertDaemonStreamRoundTrip(t, ctx, client, driver, "", runID)
	}
}

func assertDaemonStreamRoundTrip(t *testing.T, ctx context.Context, client agentdv1connect.DaemonServiceClient, driver *tunnelDriver, token, runID string) {
	t.Helper()
	status := connect.NewRequest(&agentdv1.GetStatusRequest{})
	start := connect.NewRequest(&agentdv1.StartRunRequest{
		Spec: &agentdv1.RunSpec{RunId: runID, RuntimeId: driver.ID()},
	})
	sub := connect.NewRequest(&agentdv1.SubscribeEventsRequest{RunId: runID, Follow: true})
	if token != "" {
		for _, req := range []connect.AnyRequest{status, start, sub} {
			req.Header().Set("Authorization", "Bearer "+token)
		}
	}
	if resp, err := client.GetStatus(ctx, status); err != nil || resp.Msg.GetMachine().GetMachineId() != "machine" {
		t.Fatalf("status: %v, %v", resp, err)
	}
	if _, err := client.StartRun(ctx, start); err != nil {
		t.Fatal(err)
	}
	session := receive(t, driver.sessions)
	session.emitText("hello")
	stream, err := client.SubscribeEvents(ctx, sub)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if !stream.Receive() || stream.Msg().GetRecord().GetSemanticEvent().GetText() != "hello" {
		t.Fatalf("first streamed record: %v, %v", stream.Msg(), stream.Err())
	}
	session.succeed()
	if !stream.Receive() || stream.Msg().GetRecord().GetControlEvent().GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED ||
		stream.Msg().GetRecord().GetControlEvent().GetRunState() != agentdv1.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("runtime terminal record: %v, %v", stream.Msg(), stream.Err())
	}
	if !stream.Receive() || stream.Msg().GetRecord().GetControlEvent().GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL ||
		stream.Msg().GetRecord().GetControlEvent().GetCleanupState() != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Fatalf("persisted terminal record: %v, %v", stream.Msg(), stream.Err())
	}
	if stream.Receive() || stream.Err() != nil {
		t.Fatalf("stream did not end cleanly: %v", stream.Err())
	}
}

func TestDaemonServerConnectRoundtrip(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	st, err := sqlite.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	cfg := config.Config{
		Profile:           "test-profile",
		DataDir:           tmp,
		TrustTier:         "personal",
		MaxConcurrentRuns: 2,
		Labels:            map[string]string{"os": "darwin"},
		RuntimesDir:       filepath.Join(tmp, "runtimes.d"),
		PluginsDir:        filepath.Join(tmp, "plugins"),
	}
	rtReg, plugins, err := app.BuildRuntimes(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		for _, p := range plugins {
			p.Close()
		}
	}()

	wsReg := app.BuildWorkspaces(cfg)
	kernel := core.NewKernel(rtReg, wsReg, st, events.NewBus())
	srv := transport.NewDaemonServer(cfg, "mach-test-1", kernel)

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	client := agentdv1connect.NewDaemonServiceClient(ts.Client(), ts.URL)
	statusResp, err := client.GetStatus(ctx, connect.NewRequest(&agentdv1.GetStatusRequest{}))
	if err != nil {
		t.Fatalf("GetStatus RPC failed: %v", err)
	}
	if statusResp.Msg.GetMachine().GetMachineId() != "mach-test-1" || statusResp.Msg.GetMachine().GetProfileName() != "test-profile" {
		t.Fatalf("unexpected status response: %+v", statusResp.Msg)
	}

	probeResp, err := client.ProbeRuntimes(ctx, connect.NewRequest(&agentdv1.ProbeRuntimesRequest{
		Level: agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL,
	}))
	if err != nil {
		t.Fatalf("ProbeRuntimes RPC failed: %v", err)
	}
	if len(probeResp.Msg.GetRuntimes()) < 8 {
		t.Fatalf("expected built-in codex + claude + 6 ACP presets, got %d", len(probeResp.Msg.GetRuntimes()))
	}
}

func TestDaemonServerWithdrawAndAnswerRoundTrip(t *testing.T) {
	_, kernel, _, driver := tunnelFixture(t, "")
	server := httptest.NewServer(transport.NewDaemonServer(config.Config{}, "local-machine", kernel).Handler())
	t.Cleanup(server.Close)
	client := agentdv1connect.NewDaemonServiceClient(server.Client(), server.URL)
	started, err := client.StartRun(t.Context(), connect.NewRequest(&agentdv1.StartRunRequest{
		Spec: &agentdv1.RunSpec{RunId: "local", RuntimeId: driver.ID()},
	}))
	if err != nil {
		t.Fatal(err)
	}
	session := receive(t, driver.sessions)
	session.events <- &agentdv1.RecordEnvelope{Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: &agentdv1.ControlEvent{
		Kind:        agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED,
		Interaction: &agentdv1.InteractionRequest{RequestId: "approval", Kind: "approval"},
	}}}
	eventually(t, "pending approval", func() bool {
		got, err := client.GetRun(t.Context(), connect.NewRequest(&agentdv1.GetRunRequest{RunId: started.Msg.RunId}))
		return err == nil && len(got.Msg.GetPendingInteractions()) == 1
	})
	for range 2 {
		withdraw, err := client.WithdrawInput(t.Context(), connect.NewRequest(&agentdv1.WithdrawInputRequest{
			RunId: started.Msg.GetRunId(), CommandId: "withdraw", InputId: "input",
		}))
		if err != nil || !withdraw.Msg.GetResult().GetAccepted() {
			t.Fatalf("withdraw RPC: %v, %v", withdraw, err)
		}
		answer, err := client.AnswerInteraction(t.Context(), connect.NewRequest(&agentdv1.AnswerInteractionRequest{
			RunId: started.Msg.GetRunId(), CommandId: "answer",
			Answer: &agentdv1.AnswerInteractionCommand{RequestId: "approval", Approved: true},
		}))
		if err != nil || !answer.Msg.GetResult().GetAccepted() {
			t.Fatalf("answer RPC: %v, %v", answer, err)
		}
	}
	if session.withdraws.Load() != 1 || session.answers.Load() != 1 {
		t.Fatal("duplicate RPC dispatched to the session")
	}
}

func TestNonLoopbackDaemonHandlerFailsClosedWithoutToken(t *testing.T) {
	_, kernel, _, _ := tunnelFixture(t, "")
	daemon := transport.NewDaemonServer(config.Config{ListenAddr: "0.0.0.0:17420"}, "machine", kernel)
	server := httptest.NewServer(daemon.Handler())
	defer server.Close()
	client := agentdv1connect.NewDaemonServiceClient(server.Client(), server.URL)
	_, err := client.GetStatus(t.Context(), connect.NewRequest(&agentdv1.GetStatusRequest{}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("public unauthenticated handler: %v", err)
	}
}

// A stale Run ID paired with a newer stream must fail even at the end cursor,
// where checking only the returned records would miss the mismatch.
func TestDaemonSubscriptionPair(t *testing.T) {
	_, kernel, _, driver := tunnelFixture(t, "")
	srv := httptest.NewServer(transport.NewDaemonServer(config.Config{}, "machine", kernel).Handler())
	t.Cleanup(srv.Close)
	client := agentdv1connect.NewDaemonServiceClient(srv.Client(), srv.URL)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, id := range []string{"first", "second"} {
		assertDaemonStreamRoundTrip(t, ctx, client, driver, "", id)
	}
	for _, tc := range []struct {
		name, run, stream string
		after             uint64
		count             int
		code              connect.Code
	}{
		{"run", "first", "", 1, 2, 0},
		{"stream", "", "second-stream", 2, 1, 0},
		{"pair", "second", "second-stream", 0, 3, 0},
		{"empty", "first", "first-stream", 3, 0, 0},
		{"mismatch", "first", "second-stream", 0, 0, connect.CodeNotFound},
		{"mismatch-at-end", "first", "second-stream", 3, 0, connect.CodeNotFound},
		{"missing", "first", "unknown", 0, 0, connect.CodeNotFound},
		{"neither", "", "", 0, 0, connect.CodeInvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream, err := client.SubscribeEvents(ctx, connect.NewRequest(&agentdv1.SubscribeEventsRequest{
				RunId: tc.run, StreamId: tc.stream, AfterSeq: tc.after,
			}))
			count := 0
			if err == nil {
				defer stream.Close()
				for stream.Receive() {
					count++
					record := stream.Msg().GetRecord()
					if record.GetSeq() != tc.after+uint64(count) || tc.run != "" && record.GetRunId() != tc.run ||
						tc.stream != "" && record.GetStreamId() != tc.stream {
						t.Errorf("unexpected record %s/%s at %d", record.GetRunId(), record.GetStreamId(), record.GetSeq())
					}
				}
				err = stream.Err()
			}
			if count != tc.count || tc.code == 0 && err != nil || tc.code != 0 && connect.CodeOf(err) != tc.code {
				t.Fatalf("records=%d, err=%v, want %d records and status %v", count, err, tc.count, tc.code)
			}
		})
	}
}

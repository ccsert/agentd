package transport_test

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/transport"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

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

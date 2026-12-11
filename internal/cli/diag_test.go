package cli_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

type diagDaemon struct{ mockDaemon }

func (*diagDaemon) GetRun(context.Context, *connect.Request[pb.GetRunRequest]) (*connect.Response[pb.GetRunResponse], error) {
	return connect.NewResponse(&pb.GetRunResponse{
		RunId: "run-diag", RuntimeId: "fixture", StreamId: "one", LatestSeq: 3, State: pb.RunState_RUN_STATE_WAITING_INTERACTION,
		PendingInteractions: []*pb.InteractionRequest{{RequestId: "request-one", Kind: "approval", Prompt: "unprojected tool prompt"}},
		InteractionPolicy:   &pb.RunInteractionPolicy{ApprovalMode: "auto_safe", UserQuestionsMode: "host"},
		Failure:             &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_INTERNAL, Message: "call rejected Bearer fixture-dynamic-token", Evidence: "unprojected evidence"},
		WorkspaceSummary:    &pb.WorkspaceSummary{Mode: pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL, RepoUrl: "https://internal-password@example.test"},
		RecoveryHandoff:     &pb.RecoveryHandoff{HasNativeSessionHandle: true, LastAssistantExcerpt: "unprojected raw history"},
	}), nil
}

func TestDiagPrintsOnlyProjectedRunEvidence(t *testing.T) {
	daemon := &diagDaemon{}
	daemon.subscribe = func(_ context.Context, req *pb.SubscribeEventsRequest, stream *connect.ServerStream[pb.SubscribeEventsResponse]) error {
		events := []*pb.RecordEnvelope{
			{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED,
				Capabilities: &pb.RuntimeCapabilities{SupportsResume: true, RefusedOptions: map[string]string{"secret": "unprojected option"}}}}},
			{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Message: "provider warning"}}},
			{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{ToolCallId: "tool-1", ToolName: "read", IsError: true, ArgumentsJson: "unprojected tool arguments", ResultJson: "unprojected tool result"}}},
		}
		for i, rec := range events {
			rec.Seq, rec.RunId = uint64(i+1), req.GetRunId()
			if err := stream.Send(&pb.SubscribeEventsResponse{Record: rec}); err != nil {
				return err
			}
		}
		return nil
	}
	endpoint := serveCLI(t, daemon)
	for _, flags := range [][]string{{"diag", "run-diag"}, {"run", "inspect", "run-diag", "--json"}} {
		out, _, err := execCLI(t, endpoint, nil, flags...)
		if err != nil {
			t.Fatal(err)
		}
		mustContain(t, out, "run-diag", "fixture", "WORKSPACE_MODE_EPHEMERAL", "FAILURE_CODE_INTERNAL", "[REDACTED]", "provider warning", "TOOL_FAILURE", "WAITING_INTERACTION", "auto_safe", "request-one")
		for _, raw := range []string{"fixture-dynamic-token", "internal-password", "unprojected"} {
			if strings.Contains(out, raw) {
				t.Fatalf("diagnostic exposed %q", raw)
			}
		}
	}
}

type profileDiagDaemon struct{ mockDaemon }

func (*profileDiagDaemon) GetStatus(_ context.Context, req *connect.Request[pb.GetStatusRequest]) (*connect.Response[pb.GetStatusResponse], error) {
	if !req.Msg.GetSkipRuntimeProbe() {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("expected status-only probe"))
	}
	return connect.NewResponse(&pb.GetStatusResponse{
		Machine: &pb.MachineDescriptor{ProfileName: "running-profile"}, ListenEndpoint: "unix:///running.sock",
		LocalAuthEnabled: new(true), ConnectedToControlPlane: true, ControlPlaneEndpoint: "https://control.example.test",
	}), nil
}

func (*profileDiagDaemon) ProbeRuntimes(_ context.Context, req *connect.Request[pb.ProbeRuntimesRequest]) (*connect.Response[pb.ProbeRuntimesResponse], error) {
	if req.Msg.GetLevel() != pb.ProbeLevel_PROBE_LEVEL_LOCAL || !slices.Equal(req.Msg.GetRuntimeIds(), []string{"codex", "claude", "pi", "opencode"}) {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("unexpected probe: %v", req.Msg))
	}
	return connect.NewResponse(&pb.ProbeRuntimesResponse{Runtimes: []*pb.RuntimeDescriptor{
		{RuntimeId: "codex", Installed: true, Capabilities: &pb.RuntimeCapabilities{SupportedApprovalModes: []string{"auto", "unattended"}, SupportsMcpAllowedTools: true}},
		{RuntimeId: "cursor", Installed: true},
	}}), nil
}

func (*profileDiagDaemon) GetEffectiveCapabilities(context.Context, *connect.Request[pb.GetEffectiveCapabilitiesRequest]) (*connect.Response[pb.GetEffectiveCapabilitiesResponse], error) {
	return connect.NewResponse(&pb.GetEffectiveCapabilitiesResponse{ActiveBundle: &pb.CapabilityBundle{
		BundleVersion: "version-one", McpServers: []*pb.McpServerSpec{
			{Name: "protected", Locked: true, BearerToken: "fixture-secret"},
			{Name: "optional", Locked: false},
		},
	}}), nil
}

func TestProfileDiagUsesDaemonStatusAndTierOne(t *testing.T) {
	configuration := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(configuration, []byte("scratch_dir: "+t.TempDir()+"\nlocal_auth: false\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, _, err := execCLI(t, serveCLI(t, &profileDiagDaemon{}), nil, "--config", configuration, "diag", "--json")
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "running-profile", "unix:///running.sock", "\"local_auth\":true", "\"control_plane\":\"connected\"",
		"version-one", "protected", "\"scratch_writable\":true", "codex", "unattended")
	for _, omitted := range []string{"fixture-secret", "optional", "cursor"} {
		if strings.Contains(out, omitted) {
			t.Fatalf("unexpected diagnostic field %q in %s", omitted, out)
		}
	}
}

func TestInitCreatesMinimalProfileWithoutReplacingExisting(t *testing.T) {
	for _, mode := range []string{"local", "control-plane"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			args := []string{"--config", path, "init", "--mode", mode}
			if mode == "control-plane" {
				args = append(args, "--endpoint", "https://control.example.test/")
			}
			out, _, err := execCLI(t, "", nil, args...)
			if err != nil {
				t.Fatal(err)
			}
			mustContain(t, out, "AGENTD_LOCAL_TOKEN")
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			mustContain(t, string(before), "listen_addr: auto", "local_auth: true", `local_sync_mode: "off"`)
			if mode == "control-plane" {
				mustContain(t, out, "AGENTD_ENROLL_TOKEN", "AGENTD_MACHINE_TOKEN")
				mustContain(t, string(before), "control_plane_endpoint: https://control.example.test\n")
			}
			if _, _, err := execCLI(t, "", nil, args...); err == nil {
				t.Fatal("init overwrote the existing configuration")
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatalf("existing config changed: %v", err)
			}
		})
	}
}

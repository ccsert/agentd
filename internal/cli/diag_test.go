package cli_test

import (
	"context"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

type diagDaemon struct{ mockDaemon }

func (*diagDaemon) GetRun(context.Context, *connect.Request[pb.GetRunRequest]) (*connect.Response[pb.GetRunResponse], error) {
	return connect.NewResponse(&pb.GetRunResponse{
		RunId: "run-diag", RuntimeId: "fixture", StreamId: "one", LatestSeq: 3, State: pb.RunState_RUN_STATE_FAILED,
		Failure:          &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_INTERNAL, Message: "call rejected Bearer fixture-dynamic-token", Evidence: "unprojected evidence"},
		WorkspaceSummary: &pb.WorkspaceSummary{Mode: pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL, RepoUrl: "https://internal-password@example.test"},
		RecoveryHandoff:  &pb.RecoveryHandoff{HasNativeSessionHandle: true, LastAssistantExcerpt: "unprojected raw history"},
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
	for _, flags := range [][]string{{"diag", "run-diag"}, {"diag", "run-diag", "--json"}} {
		out, _, err := execCLI(t, endpoint, nil, flags...)
		if err != nil {
			t.Fatal(err)
		}
		mustContain(t, out, "run-diag", "fixture", "WORKSPACE_MODE_EPHEMERAL", "FAILURE_CODE_INTERNAL", "[REDACTED]", "provider warning", "TOOL_FAILURE")
		for _, raw := range []string{"fixture-dynamic-token", "internal-password", "unprojected"} {
			if strings.Contains(out, raw) {
				t.Fatalf("diagnostic exposed %q", raw)
			}
		}
	}
}

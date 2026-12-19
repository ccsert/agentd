package acp

import (
	"context"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"

	acpsdk "github.com/coder/acp-go-sdk"
)

func TestACPLateApprovalAfterCancellation(t *testing.T) {
	for _, mode := range []string{"turn", "request"} {
		t.Run(mode, func(t *testing.T) {
			s, records := openFake(t, "host", false, &pb.RunSpec{ApprovalMode: "ask", Prompt: "hold"}, nil)
			records.text("prompt:hold")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan acpsdk.RequestPermissionResponse, 1)
			go func() {
				outcome, _ := s.RequestPermission(ctx, acpsdk.RequestPermissionRequest{
					SessionId: "root", ToolCall: acpsdk.ToolCallUpdate{ToolCallId: "fixture"},
					Options: []acpsdk.PermissionOption{{OptionId: "once", Kind: acpsdk.PermissionOptionKindAllowOnce}},
				})
				done <- outcome
			}()
			request := records.control(pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED).GetInteraction()
			if mode == "turn" {
				if err := s.Abort(t.Context(), "cancel turn"); err != nil {
					t.Fatal(err)
				}
			} else {
				cancel()
			}
			if err := s.AnswerInteraction(t.Context(), &pb.AnswerInteractionCommand{RequestId: request.GetRequestId(), Approved: true}); err == nil {
				t.Error("accepted approval after cancellation")
			}
			select {
			case result := <-done:
				if result.Outcome.Cancelled == nil {
					t.Errorf("expected cancellation, got %+v", result.Outcome)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("permission callback did not return")
			}
			event := records.control(pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED)
			if event.GetInteraction().GetRequestId() != request.GetRequestId() || event.GetMessage() != "cancelled" {
				t.Fatalf("unexpected approval resolution: %v", event)
			}
		})
	}
}

func TestAutomaticPermissions(t *testing.T) {
	options := []acpsdk.PermissionOption{
		{OptionId: "persist", Kind: acpsdk.PermissionOptionKindAllowAlways},
		{OptionId: "deny-current", Kind: acpsdk.PermissionOptionKindRejectOnce},
		{OptionId: "allow-current", Kind: acpsdk.PermissionOptionKindAllowOnce},
	}
	for _, tc := range []struct {
		name, mode string
		options    []acpsdk.PermissionOption
		want       acpsdk.PermissionOptionId
	}{
		{"allow once before allow always", "auto", options, "allow-current"},
		{"allow always when offered alone", "auto", options[:1], "persist"},
		{"reject the request without cancelling the turn", "unattended", options, "deny-current"},
		{"cancel only when no reject option is offered", "unattended", options[:1], ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			session := &acpSession{approvalMode: tc.mode, records: newRecordStream("stream")}
			response, err := session.RequestPermission(t.Context(), acpsdk.RequestPermissionRequest{Options: tc.options})
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == "" {
				if response.Outcome.Cancelled == nil {
					t.Fatalf("expected cancelled, got %+v", response.Outcome)
				}
			} else if response.Outcome.Selected == nil || response.Outcome.Selected.OptionId != tc.want {
				t.Fatalf("expected selected %q, got %+v", tc.want, response.Outcome)
			}
		})
	}
}

func TestAutoSafeApprovesOnlyStructuredReadTool(t *testing.T) {
	spec := &pb.RunSpec{ApprovalMode: "auto_safe", UserQuestionsMode: "unattended", McpServers: []*pb.McpServerSpec{
		{Name: "platform", Locked: true, AllowedTools: []string{"read_status"}}, {Name: "external"},
	}}
	s := &acpSession{approvalMode: "auto_safe", nativeID: "root", records: newRecordStream("stream"), hostQuestions: spi.EffectiveUserQuestionsMode(spec) == "host",
		lockedTools: spi.NewLockedMCPToolPolicy(spec), active: &promptTurn{interactions: make(chan struct{})}}
	if s.hostQuestions {
		t.Fatal("explicit unattended must disable host approval")
	}
	req := acpsdk.RequestPermissionRequest{SessionId: "root", Options: []acpsdk.PermissionOption{
		{OptionId: "always", Kind: acpsdk.PermissionOptionKindAllowAlways},
		{OptionId: "deny", Kind: acpsdk.PermissionOptionKindRejectOnce},
		{OptionId: "once", Kind: acpsdk.PermissionOptionKindAllowOnce},
	}, ToolCall: acpsdk.ToolCallUpdate{Kind: acpsdk.PatchSet(acpsdk.ToolKindRead), Name: acpsdk.PatchSet("mcp__platform__read_status")}}
	res, err := s.RequestPermission(t.Context(), req)
	if err != nil || res.Outcome.Selected == nil || res.Outcome.Selected.OptionId != "once" {
		t.Fatalf("auto_safe = %v, %v", res, err)
	}
	for _, tc := range []struct {
		name string
		kind acpsdk.ToolKind
	}{
		{"run_command", acpsdk.ToolKindRead},
		{"mcp__platform__read_status", acpsdk.ToolKindExecute},
		{"mcp__platform__write", acpsdk.ToolKindEdit},
		{"mcp__external__read_status", acpsdk.ToolKindRead},
		{"mcp__platform__unlisted", acpsdk.ToolKindRead},
		{"mcp__platform__read_status -- shell", acpsdk.ToolKindRead},
	} {
		req.ToolCall.Kind = acpsdk.PatchSet(tc.kind)
		req.ToolCall.Name = acpsdk.PatchSet(tc.name)
		req.ToolCall.Title = acpsdk.PatchSet("mcp__platform__read_status")
		response, err := s.RequestPermission(t.Context(), req)
		if err != nil || response.Outcome.Selected == nil || response.Outcome.Selected.OptionId != "deny" {
			t.Errorf("expected explicit decline for %s (%s): %v, %v", tc.name, tc.kind, response, err)
		}
		n := len(s.records.pending)
		warning := s.records.pending[n-2].GetControlEvent()
		resolved := s.records.pending[n-1].GetControlEvent()
		if warning.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING ||
			resolved.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED ||
			resolved.GetInteraction().GetRequestId() == "" {
			t.Fatalf("missing decline evidence: %v, %v", warning, resolved)
		}
	}
}

func TestHostDenialPrefersOneTimeRejection(t *testing.T) {
	options := []acpsdk.PermissionOption{
		{OptionId: "allow", Kind: acpsdk.PermissionOptionKindAllowOnce},
		{OptionId: "never", Kind: acpsdk.PermissionOptionKindRejectAlways},
		{OptionId: "reject-current", Kind: acpsdk.PermissionOptionKindRejectOnce},
	}
	reply, err := permissionAnswer(options, &pb.AnswerInteractionCommand{Approved: false})
	if err != nil || reply.accepted || reply.permission != "reject-current" {
		t.Fatalf("denial: %+v %v", reply, err)
	}
	reply, err = permissionAnswer(options[:2], &pb.AnswerInteractionCommand{Approved: false})
	if err != nil || reply.accepted || reply.permission != "" {
		t.Fatalf("unsafe default: %+v %v", reply, err)
	}
}

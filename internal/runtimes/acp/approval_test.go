package acp

import (
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"

	acpsdk "github.com/coder/acp-go-sdk"
)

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
			session := &acpSession{approvalMode: tc.mode}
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
	s := &acpSession{approvalMode: "auto_safe", nativeID: "root", hostQuestions: spi.EffectiveUserQuestionsMode(spec) == "host",
		lockedTools: spi.NewLockedMCPToolPolicy(spec), active: &promptTurn{interactions: make(chan struct{})}}
	if !s.hostQuestions {
		t.Fatal("auto_safe must enable host approval")
	}
	req := acpsdk.RequestPermissionRequest{SessionId: "root", Options: []acpsdk.PermissionOption{
		{OptionId: "always", Kind: acpsdk.PermissionOptionKindAllowAlways},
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
		if s.canAutoApproveLocked(t.Context(), req) {
			t.Errorf("unexpected automatic approval for %s (%s)", tc.name, tc.kind)
		}
	}
}

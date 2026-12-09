package acp

import (
	"testing"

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

// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestBeforeStartRun(t *testing.T) {
	server := &policyServer{systemInstructions: "Use the status endpoint."}
	req := &pb.BeforeStartRunRequest{Context: &pb.HookRunContext{Metadata: map[string]string{"policy_deny": "true"}}}
	denied, err := server.BeforeStartRun(t.Context(), req)
	if err != nil || denied.GetAllow() || denied.GetDenyReason() == "" {
		t.Fatalf("denied: %v, %v", denied, err)
	}
	delete(req.Context.Metadata, "policy_deny")
	allowed, err := server.BeforeStartRun(t.Context(), req)
	if err != nil || !allowed.GetAllow() || allowed.GetPatch().GetExtraMetadata()["policy_checked"] != "true" ||
		allowed.GetPatch().GetAppendSystemInstructions() != server.systemInstructions {
		t.Fatalf("allowed: %v, %v", allowed, err)
	}
}

func TestEvaluateInteraction(t *testing.T) {
	for _, tc := range []struct {
		name, kind, prompt, marker string
		approved                   bool
	}{
		{"prompt", "approval", "Run the read-only status check?", "", true},
		{"marker", "approval", "", "true", true},
		{"write", "approval", "Do a read-only check and then write", "", false},
		{"question", "question", "Run the read-only status check?", "true", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := (&policyServer{}).EvaluateInteraction(t.Context(), &pb.EvaluateInteractionRequest{
				Context: &pb.HookRunContext{Metadata: map[string]string{"policy_read_only": tc.marker}},
				Request: &pb.InteractionRequest{Kind: tc.kind, Prompt: tc.prompt, RequestId: "req"},
			})
			if err != nil {
				t.Fatal(err)
			}
			if tc.approved {
				if got.GetAction() != pb.InteractionHookAction_INTERACTION_HOOK_ACTION_AUTO_ANSWER ||
					!got.GetAnswer().GetApproved() || got.GetAnswer().GetRequestId() != "req" ||
					got.GetResponder().GetActorId() != "hook:go-hook-policy" || got.GetResponder().GetKind() != "hook" {
					t.Fatalf("approval: %v", got)
				}
			} else if got.GetAction() != pb.InteractionHookAction_INTERACTION_HOOK_ACTION_PASS_THROUGH || got.GetAnswer() != nil {
				t.Fatalf("pass through: %v", got)
			}
		})
	}
}

func TestAfterRunCompleted(t *testing.T) {
	state := pb.RunState_RUN_STATE_SUCCEEDED
	got, err := (&policyServer{}).AfterRunCompleted(t.Context(), &pb.AfterRunCompletedRequest{Summary: &pb.RunSummary{State: state}})
	if err != nil || got.GetExtraMetadata()["hook_audited"] != "true" || got.GetExtraMetadata()["hook_terminal_state"] != state.String() {
		t.Fatalf("audit: %v, %v", got, err)
	}
}

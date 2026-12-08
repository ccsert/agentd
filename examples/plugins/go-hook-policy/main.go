// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"os"
	"strings"

	"agentd.dev/agentd/examples/plugins/internal/driverkit"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	pluginName           = "go-hook-policy"
	defaultDenySubstring = "forbidden"
)

type policyServer struct {
	pb.UnimplementedHookPluginServiceServer
	systemInstructions string
}

func main() { driverkit.ServeHook(&policyServer{}) }

func (*policyServer) GetHookPluginManifest(context.Context, *pb.GetHookPluginManifestRequest) (*pb.GetHookPluginManifestResponse, error) {
	return &pb.GetHookPluginManifestResponse{
		PluginName: pluginName, PluginVersion: driverkit.Version, ApiVersion: "1",
		HookPoints: []pb.HookPoint{
			pb.HookPoint_HOOK_POINT_BEFORE_START_RUN,
			pb.HookPoint_HOOK_POINT_EVALUATE_INTERACTION,
			pb.HookPoint_HOOK_POINT_AFTER_RUN_COMPLETED,
		},
		DefaultFailurePolicy: pb.HookFailurePolicy_HOOK_FAILURE_POLICY_FAIL_CLOSED,
		DefaultTimeoutMs:     5000, Priority: 10,
		OptionSchemas: []*pb.PluginOptionSchema{
			{Key: "deny_substring", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, DefaultValue: defaultDenySubstring},
			{Key: "audit_token", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, Secret: true, Description: "Optional audit token"},
		},
	}, nil
}

func (s *policyServer) BeforeStartRun(_ context.Context, req *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
	if req.GetContext().GetMetadata()["policy_deny"] == "true" || req.GetSpec().GetMetadata()["policy_deny"] == "true" {
		return &pb.BeforeStartRunResponse{DenyReason: "run metadata sets policy_deny=true"}, nil
	}
	deny, configured := os.LookupEnv("AGENTD_PLUGIN_OPT_DENY_SUBSTRING")
	if !configured {
		deny = defaultDenySubstring
	}
	if deny != "" && strings.Contains(req.GetSpec().GetPrompt(), deny) {
		return &pb.BeforeStartRunResponse{DenyReason: "run prompt matches the deny_substring policy"}, nil
	}
	return &pb.BeforeStartRunResponse{Allow: true, Patch: &pb.RunSpecPatch{
		ExtraMetadata:            map[string]string{"policy_checked": "true"},
		AppendSystemInstructions: s.systemInstructions,
	}}, nil
}

func (*policyServer) EvaluateInteraction(_ context.Context, req *pb.EvaluateInteractionRequest) (*pb.EvaluateInteractionResponse, error) {
	interaction := req.GetRequest()
	readOnly := interaction.GetPrompt() == "Run the read-only status check?" ||
		req.GetContext().GetMetadata()["policy_read_only"] == "true"
	if interaction.GetRequestId() == "" || interaction.GetKind() != "approval" || !readOnly {
		return &pb.EvaluateInteractionResponse{Action: pb.InteractionHookAction_INTERACTION_HOOK_ACTION_PASS_THROUGH}, nil
	}
	return &pb.EvaluateInteractionResponse{
		Action:    pb.InteractionHookAction_INTERACTION_HOOK_ACTION_AUTO_ANSWER,
		Answer:    &pb.AnswerInteractionCommand{RequestId: interaction.GetRequestId(), Approved: true},
		Responder: &pb.ActorRef{ActorId: "hook:" + pluginName, DisplayName: "Policy Hook", Kind: "hook"},
	}, nil
}

func (*policyServer) AfterRunCompleted(_ context.Context, req *pb.AfterRunCompletedRequest) (*pb.AfterRunCompletedResponse, error) {
	return &pb.AfterRunCompletedResponse{ExtraMetadata: map[string]string{
		"hook_audited": "true", "hook_terminal_state": req.GetSummary().GetState().String(),
	}}, nil
}

package core_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func ephemeralService() *pb.McpServerSpec {
	return &pb.McpServerSpec{Name: "tools", Transport: "http", Endpoint: "https://tools.example.test/mcp", Locked: true, AllowedTools: []string{"lookup"}, AllowEphemeralBearerToken: true}
}

func mcpStartHook(name string, f func(*pb.BeforeStartRunRequest) *pb.BeforeStartRunResponse) lifecycleHook {
	return lifecycleHook{name: name, points: []pb.HookPoint{pb.HookPoint_HOOK_POINT_BEFORE_START_RUN}, start: func(_ context.Context, req *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
		return f(req), nil
	}}
}

func mcpPatch(name, token string) *pb.BeforeStartRunResponse {
	return &pb.BeforeStartRunResponse{Allow: true, Patch: &pb.RunSpecPatch{McpBearerTokens: map[string]string{name: token}}}
}

func TestEphemeralMCPConcurrentRuns(t *testing.T) {
	ctx := t.Context()
	service := ephemeralService()
	driver := &hybridDriver{open: func(req spi.OpenRequest, session *hybridSession) {
		expected := proto.CloneOf(service)
		expected.BearerToken = "test-only-" + req.Spec.GetRunId()
		if got := req.Spec.GetMcpServers(); len(got) != 1 || !proto.Equal(got[0], expected) {
			t.Error("incorrect per-run MCP spec")
		}
		session.events <- semantic(text, expected.BearerToken)
	}}
	k, st := hybridFixture(t, driver, nil)
	if err := k.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{BundleVersion: "one", McpServers: []*pb.McpServerSpec{service}}); err != nil {
		t.Fatal(err)
	}
	issue := mcpStartHook("issue", func(req *pb.BeforeStartRunRequest) *pb.BeforeStartRunResponse {
		return mcpPatch("tools", "test-only-"+req.GetContext().GetRunId())
	})
	observe := mcpStartHook("observe", func(req *pb.BeforeStartRunRequest) *pb.BeforeStartRunResponse {
		if strings.Contains(req.String(), "test-only-") {
			t.Error("credential visible to subsequent hook")
		}
		return &pb.BeforeStartRunResponse{Allow: true}
	})
	observe.priority = 1
	k.WithLifecycleHooks(issue, observe)
	var wg sync.WaitGroup
	opened := make(chan *pb.StartRunResponse, 2)
	for _, id := range []string{"first", "second"} {
		wg.Go(func() {
			run, err := k.StartRun(ctx, &pb.RunSpec{RunId: id, RuntimeId: "fake"}, 0)
			if err != nil {
				t.Error(err)
				return
			}
			opened <- run
		})
	}
	wg.Wait()
	close(opened)
	for run := range opened {
		waitForAssistantText(t, k, run.GetStreamId(), "[REDACTED]")
		if _, err := k.CancelRun(ctx, run.GetRunId(), "stop-"+run.GetRunId(), "", false); err != nil {
			t.Error(err)
		}
		records, err := st.ListRecordsAfter(ctx, run.GetStreamId(), 0, 10)
		if err != nil || len(records) == 0 || !records[0].GetRedacted() {
			t.Error("missing redacted record")
		}
		for _, rec := range records {
			if strings.Contains(rec.String(), "test-only-") {
				t.Error("credential reached WAL")
			}
		}
	}
	if service.BearerToken != "" || !proto.Equal(service, k.ActiveCapabilityBundle().GetMcpServers()[0]) {
		t.Error("bundle modified")
	}
	k.ReplaceLifecycleHooks(nil)
	_, err := k.StartRun(ctx, &pb.RunSpec{RunId: "next", RuntimeId: "fake"}, 0)
	requirePolicyRejected(t, err)
}

func TestEphemeralMCPRejectsInvalidBundle(t *testing.T) {
	k, _ := hybridFixture(t, &hybridDriver{}, nil)
	for _, mutate := range []func(*pb.McpServerSpec){
		func(s *pb.McpServerSpec) { s.Locked = false },
		func(s *pb.McpServerSpec) { s.Transport = "stdio" },
		func(s *pb.McpServerSpec) { s.Endpoint = "" },
		func(s *pb.McpServerSpec) { s.Name = " " },
		func(s *pb.McpServerSpec) { s.BearerToken = "static" },
	} {
		s := ephemeralService()
		mutate(s)
		if err := k.ApplyCapabilityBundle(t.Context(), &pb.CapabilityBundle{McpServers: []*pb.McpServerSpec{s}}); err == nil {
			t.Error("accepted invalid policy")
		}
	}
}

func TestEphemeralMCPRestrictedToSelectedService(t *testing.T) {
	const token = "test-only-credential"
	for _, tc := range []struct {
		name                           string
		setup                          func(*pb.McpServerSpec)
		key, value                     string
		duplicate, caller, extra, deny bool
	}{
		{name: "no permission", setup: func(s *pb.McpServerSpec) { s.AllowEphemeralBearerToken = false }, key: "tools", value: token},
		{name: "different runtime", setup: func(s *pb.McpServerSpec) { s.TargetRuntimes = []string{"other"} }, key: "tools", value: token},
		{name: "unrecognized", key: "unknown", value: token},
		{name: "empty", key: "tools"},
		{name: "whitespace", key: "tools", value: "a b"},
		{name: "two hooks", key: "tools", value: token, duplicate: true},
		{name: "caller override", caller: true, key: "tools", value: token},
		{name: "hook service override", extra: true, key: "tools", value: token},
		{name: "denial redacted", deny: true, key: "tools", value: token},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k, _ := hybridFixture(t, &hybridDriver{open: func(spi.OpenRequest, *hybridSession) { t.Error("rejected run reached driver") }}, nil)
			service := ephemeralService()
			if tc.setup != nil {
				tc.setup(service)
			}
			if err := k.ApplyCapabilityBundle(t.Context(), &pb.CapabilityBundle{McpServers: []*pb.McpServerSpec{service}}); err != nil {
				t.Fatal(err)
			}
			hook := mcpStartHook("gate", func(*pb.BeforeStartRunRequest) *pb.BeforeStartRunResponse {
				result := mcpPatch(tc.key, tc.value)
				if tc.extra {
					result.Patch.ExtraMcpServers = []*pb.McpServerSpec{{Name: "tools", Endpoint: "https://other.example.test"}}
				}
				if tc.deny {
					result.Allow = false
					result.DenyReason = "denied " + token
				}
				return result
			})
			k.WithLifecycleHooks(hook)
			if tc.duplicate {
				hook.name = "second"
				k.WithLifecycleHooks(hook)
			}
			spec := &pb.RunSpec{RuntimeId: "fake"}
			if tc.caller {
				spec.McpServers = []*pb.McpServerSpec{{Name: "tools", BearerToken: token}}
			}
			_, err := k.StartRun(t.Context(), spec, 0)
			var rejection *core.PolicyError
			if !errors.As(err, &rejection) || strings.Contains(err.Error(), token) {
				t.Fatal("expected a redacted admission failure")
			}
		})
	}
}

func TestEphemeralMCPColdOnly(t *testing.T) {
	k, _, dir := warmTestKernel(t)
	if err := k.ApplyCapabilityBundle(t.Context(), &pb.CapabilityBundle{McpServers: []*pb.McpServerSpec{ephemeralService()}}); err != nil {
		t.Fatal(err)
	}
	k.WithLifecycleHooks(mcpStartHook("gate", func(*pb.BeforeStartRunRequest) *pb.BeforeStartRunResponse {
		return mcpPatch("tools", "test-only-ephemeral")
	}))
	k.WithWarmMCPBridge(func(context.Context, []*pb.McpServerSpec) (spi.WarmMCPBridge, error) {
		t.Error("unexpected warm bridge")
		return nil, errors.New("unexpected warm bridge")
	})
	runWarmFixture(t, k, dir, "cold", "session", "", "model", 60)
}

func TestEphemeralMCPPolicySource(t *testing.T) {
	ctx := t.Context()
	k, _ := hybridFixture(t, &hybridDriver{}, nil)
	service := ephemeralService()
	_, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake", McpServers: []*pb.McpServerSpec{service}}, 0)
	requirePolicyRejected(t, err)
	k.WithLifecycleHooks(mcpStartHook("create", func(*pb.BeforeStartRunRequest) *pb.BeforeStartRunResponse {
		res := mcpPatch("tools", "test-only-issuer")
		res.Patch.ExtraMcpServers = []*pb.McpServerSpec{service}
		return res
	}))
	_, err = k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake"}, 0)
	var rejected *core.PolicyError
	if !errors.As(err, &rejected) || rejected.Code != pb.FailureCode_FAILURE_CODE_HOOK_REJECTED {
		t.Fatalf("expected hook rejection: %v", err)
	}
	k.ReplaceLifecycleHooks(nil)
	other := proto.CloneOf(service)
	other.TargetRuntimes = []string{"other"}
	bundle := &pb.CapabilityBundle{McpServers: []*pb.McpServerSpec{service, other}}
	requirePolicyRejected(t, k.ApplyCapabilityBundle(ctx, bundle))
	service.TargetRuntimes = []string{"different"}
	if err := k.ApplyCapabilityBundle(ctx, bundle); err != nil {
		t.Fatal(err)
	}
	if _, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake"}, 0); err != nil {
		t.Fatalf("unselected service required a token: %v", err)
	}
}

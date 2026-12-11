package acp

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"google.golang.org/protobuf/proto"
)

func runLegacyModelAgent(scenario string) {
	conn := acpsdk.NewConnection(func(_ context.Context, method string, raw json.RawMessage) (any, *acpsdk.RequestError) {
		switch method {
		case acpsdk.AgentMethodInitialize:
			if scenario == "legacy-model-handshake-aliases" {
				return json.RawMessage(`{"protocolVersion":1,"agentCapabilities":{
					"load_session":true,"mcpCapabilities":{"http":true},"promptCapabilities":{"image":true},
					"sessionCapabilities":{"fork":{},"list":{},"resume":{},"steering":{"supported":true}}
				}}`), nil
			}
			return json.RawMessage(`{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"sessionCapabilities":{"resume":{}}}}`), nil
		case acpsdk.AgentMethodSessionNew:
			return json.RawMessage(`{"sessionId":"legacy","models":{"currentModelId":"auto","availableModels":[{"modelId":"auto","name":"Auto"},{"modelId":"grok-4.5","name":"Grok"}]}}`), nil
		case acpsdk.AgentMethodSessionResume:
			if scenario == "legacy-model-load" || scenario == "legacy-model-handshake-aliases" {
				return nil, acpsdk.NewMethodNotFound(method)
			}
			fallthrough
		case acpsdk.AgentMethodSessionLoad:
			return json.RawMessage(`{"models":{"currentModelId":"auto","availableModels":[{"modelId":"grok-4.5","name":"Grok"}]}}`), nil
		case "session/set_model":
			var req struct {
				ID    string `json:"sessionId"`
				Model string `json:"modelId"`
			}
			if json.Unmarshal(raw, &req) != nil || req.ID != "legacy" || req.Model != "grok-4.5" ||
				scenario == "legacy-model-current" || scenario == "legacy-model-rejected" {
				return nil, acpsdk.NewInvalidParams("fixture-token-should-never-escape")
			}
			return struct{}{}, nil
		default:
			return nil, acpsdk.NewMethodNotFound(method)
		}
	}, os.Stdout, os.Stdin)
	<-conn.Done()
}

func TestACPLegacyModelSelection(t *testing.T) {
	for _, tc := range []struct {
		scenario, model, handle string
		want                    pb.FailureCode
	}{
		{scenario: "legacy-model-current", model: "auto"},
		{scenario: "legacy-model-selected", model: "grok-4.5"},
		{scenario: "legacy-model-resumed", model: "grok-4.5", handle: "legacy"},
		{scenario: "legacy-model-load", model: "grok-4.5", handle: "legacy"},
		{scenario: "legacy-model-rejected", model: "grok-4.5", want: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			s, err := fakeDriver(t, tc.scenario, false).OpenSession(t.Context(), spi.OpenRequest{
				Spec: &pb.RunSpec{Model: tc.model, NativeSessionHandle: tc.handle}, ResolvedWorkdir: t.TempDir(),
			})
			if tc.want != 0 {
				assertStartupFailure(t, err, tc.want)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			assertClose(t, s.(*acpSession), &recordReader{t: t, events: s.Events(), streamID: s.StreamID()})
		})
	}
}

func TestACPStartupFailureCodes(t *testing.T) {
	t.Run("authentication", func(t *testing.T) {
		_, err := fakeDriver(t, "auth-required", false).OpenSession(t.Context(), spi.OpenRequest{
			Spec: &pb.RunSpec{}, ResolvedWorkdir: t.TempDir(),
		})
		assertStartupFailure(t, err, pb.FailureCode_FAILURE_CODE_AUTH_EXPIRED)
	})
	t.Run("cold resume miss confirmed by load", func(t *testing.T) {
		_, err := fakeDriver(t, "resume-cold-miss", false).OpenSession(t.Context(), spi.OpenRequest{
			Spec: &pb.RunSpec{NativeSessionHandle: "missing-handle"}, ResolvedWorkdir: t.TempDir(),
		})
		assertStartupFailure(t, err, pb.FailureCode_FAILURE_CODE_RESUME_REJECTED)
	})
	t.Run("generic RPC error does not invalidate handle", func(t *testing.T) {
		_, err := fakeDriver(t, "resume-generic-error", false).OpenSession(t.Context(), spi.OpenRequest{
			Spec: &pb.RunSpec{NativeSessionHandle: "unverified-handle"}, ResolvedWorkdir: t.TempDir(),
		})
		var startup *spi.StartupError
		if err == nil || errors.As(err, &startup) || !rpcErrorCode(err, -32603) {
			t.Fatalf("expected a generic ACP failure, got %v", err)
		}
	})
	t.Run("valid restore after five seconds", func(t *testing.T) {
		req := spi.OpenRequest{Spec: &pb.RunSpec{NativeSessionHandle: "valid-slow-handle"}, ResolvedWorkdir: t.TempDir()}
		session, err := fakeDriver(t, "delayed-valid-resume", false).OpenSession(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close(t.Context(), true)
		if session.NativeSessionHandle() != req.Spec.GetNativeSessionHandle() {
			t.Fatalf("unexpected restored handle: %q", session.NativeSessionHandle())
		}
	})
	t.Run("native restore deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), resumeTimeout+4*time.Second)
		defer cancel()
		_, err := fakeDriver(t, "slow-resume", false).OpenSession(ctx, spi.OpenRequest{
			Spec: &pb.RunSpec{NativeSessionHandle: "foreign-handle"}, ResolvedWorkdir: t.TempDir(),
		})
		assertStartupFailure(t, err, pb.FailureCode_FAILURE_CODE_TIMEOUT)
		if ctx.Err() != nil || !strings.Contains(err.Error(), "restore deadline") {
			t.Fatalf("expected native restore budget to expire before the caller's deadline: %v", err)
		}
	})
}

func assertStartupFailure(t *testing.T, err error, want pb.FailureCode) {
	t.Helper()
	var startup *spi.StartupError
	if !errors.As(err, &startup) || startup.Code != want || strings.Contains(err.Error(), "fixture-token") {
		t.Fatalf("expected scrubbed %s startup error, got %v", want, err)
	}
}

func TestACPHandshakeCapabilitiesMatchProbeAndOpenSession(t *testing.T) {
	d := fakeDriver(t, "legacy-model-handshake-aliases", false)
	d.spec.VersionArgs = []string{"-test.run=^$"}
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	desc, err := d.Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_ACCOUNT)
	if err != nil || desc.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN {
		t.Fatalf("probe: %v, %v", desc, err)
	}
	caps := desc.GetCapabilities()
	if !caps.GetSupportsResume() || !caps.GetSupportsFork() || !caps.GetSupportsSessionList() ||
		!caps.GetSupportsSteer() || !caps.GetSupportsMcpHttp() || !caps.GetSupportsImageInput() {
		t.Fatalf("missing handshake capabilities: %v", caps)
	}
	session, err := d.OpenSession(t.Context(), spi.OpenRequest{
		Spec: &pb.RunSpec{NativeSessionHandle: "fixture"}, ResolvedWorkdir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close(t.Context(), true)
	if !proto.Equal(caps, session.EffectiveCapabilities()) || session.NativeSessionHandle() != "fixture" {
		t.Fatalf("open projection differs from probe: %v", session.EffectiveCapabilities())
	}
}

func TestACPRejectsIncompatibleHandshakeVersion(t *testing.T) {
	d := fakeDriver(t, "invalid-protocol", false)
	d.spec.VersionArgs = []string{"-test.run=^$"}
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	desc, err := d.Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_ACCOUNT)
	const message = "unsupported ACP protocol version 2"
	if err != nil || desc.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED ||
		!strings.Contains(desc.GetProbeError(), message) {
		t.Fatalf("probe %v, %v", desc, err)
	}
	workdir := t.TempDir()
	s, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: &pb.RunSpec{}, ResolvedWorkdir: workdir})
	if s != nil || err == nil || !strings.Contains(err.Error(), message) {
		t.Fatalf("open %v, %v", s, err)
	}
	if _, _, err := d.ListSessions(t.Context(), workdir, 1, ""); err == nil || !strings.Contains(err.Error(), message) {
		t.Fatalf("list %v", err)
	}
}

func TestACPRefusalsDescribeDriverLimits(t *testing.T) {
	for _, tc := range []struct {
		key, want string
		spec      *pb.RunSpec
	}{
		{"mcp_allowed_tools", "ACP MCP projection cannot enforce allowed_tools", &pb.RunSpec{
			McpServers: []*pb.McpServerSpec{{Name: "fixture", Transport: "stdio", AllowedTools: []string{"read"}}},
		}},
		{"user_configuration_exclude", "generic ACP driver has not implemented per-run user configuration isolation", &pb.RunSpec{UserConfigurationMode: "exclude"}},
		{"model_provider_headers", "ACP provider adapter has not implemented model_provider.headers", &pb.RunSpec{
			ModelProvider: &pb.ModelProviderConfig{BaseUrl: "https://fixture.invalid", Headers: map[string]string{"X-Key": "fixture-token"}},
		}},
	} {
		t.Run(tc.key, func(t *testing.T) {
			d := fakeDriver(t, "unused", false)
			if message := d.capabilities().GetRefusedOptions()[tc.key]; !strings.Contains(message, tc.want) {
				t.Fatalf("capability refusal = %q", message)
			}
			session, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: tc.spec, ResolvedWorkdir: t.TempDir()})
			if session != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("open %v, %v", session, err)
			}
			assertStartupFailure(t, err, pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION)
		})
	}
}

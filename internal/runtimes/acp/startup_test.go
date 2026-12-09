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
)

func runLegacyModelAgent(scenario string) {
	conn := acpsdk.NewConnection(func(_ context.Context, method string, raw json.RawMessage) (any, *acpsdk.RequestError) {
		switch method {
		case acpsdk.AgentMethodInitialize:
			return json.RawMessage(`{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"sessionCapabilities":{"resume":{}}}}`), nil
		case acpsdk.AgentMethodSessionNew:
			return json.RawMessage(`{"sessionId":"legacy","models":{"currentModelId":"auto","availableModels":[{"modelId":"auto","name":"Auto"},{"modelId":"grok-4.5","name":"Grok"}]}}`), nil
		case acpsdk.AgentMethodSessionResume:
			if scenario == "legacy-model-load" {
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

package hooks

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	goplugin "github.com/hashicorp/go-plugin"
	"google.golang.org/protobuf/proto"
)

type testHookServer struct {
	pb.UnimplementedHookPluginServiceServer
}

func (testHookServer) GetHookPluginManifest(context.Context, *pb.GetHookPluginManifestRequest) (*pb.GetHookPluginManifestResponse, error) {
	if path := os.Getenv("HOOK_TEST_MARKER"); path != "" {
		if err := os.WriteFile(path, []byte(fmt.Sprint(os.Getpid())), 0600); err != nil {
			return nil, err
		}
	}
	version := "1"
	if value, ok := os.LookupEnv("HOOK_TEST_VERSION"); ok {
		version = value
	}
	return &pb.GetHookPluginManifestResponse{ApiVersion: version, HookPoints: []pb.HookPoint{1, 2, 3, 4, 5}, DefaultFailurePolicy: pb.HookFailurePolicy_HOOK_FAILURE_POLICY_FAIL_OPEN, DefaultTimeoutMs: 300, Priority: 7}, nil
}

func TestMain(m *testing.M) {
	if os.Getenv(HandshakeConfig.MagicCookieKey) == HandshakeConfig.MagicCookieValue {
		goplugin.Serve(&goplugin.ServeConfig{
			HandshakeConfig: HandshakeConfig,
			Plugins:         map[string]goplugin.Plugin{PluginKey: &GRPCPlugin{Impl: testHookServer{}}},
			GRPCServer:      goplugin.DefaultGRPCServer,
		})
		return
	}
	os.Exit(m.Run())
}

func copyTestBinary(t *testing.T, path string) string {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(self)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	dst, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0700)
	if err != nil {
		t.Fatal(err)
	}
	_, copyErr := io.Copy(dst, src)
	if err := dst.Close(); err != nil {
		t.Fatal(err)
	}
	if copyErr != nil {
		t.Fatal(copyErr)
	}
	sum, err := fileSHA256(path)
	if err != nil {
		t.Fatal(err)
	}
	return sum
}

func TestDiscoverAndLoad(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if got, err := DiscoverAndLoad(ctx, filepath.Join(dir, "missing"), nil); len(got) != 0 || err != nil {
		t.Fatalf("missing directory: %v, %v", got, err)
	}
	good := "agentd-hook-a.exe"
	bad := "agentd-hook-b.exe"
	digest := copyTestBinary(t, filepath.Join(dir, good))
	if err := os.WriteFile(filepath.Join(dir, bad), []byte("invalid plugin"), 0700); err != nil {
		t.Fatal(err)
	}
	listed, err := DiscoverAndLoad(ctx, dir, map[string]string{good: strings.ToUpper(digest)})
	if err != nil || len(listed) != 1 {
		t.Fatalf("load: %v, %v", listed, err)
	}
	plugin := listed[0]
	defer plugin.Close()
	assertHookInfo(t, plugin.Hook, good, 300*time.Millisecond)
	assertHookCalls(t, plugin.Hook)
	plugin.Close()
	plugin.Close()
	if !plugin.Client.Exited() {
		t.Fatal("plugin did not exit")
	}

	for _, tc := range []struct{ name, hash, message string }{
		{"empty", "", "empty sha256"},
		{"mismatch", strings.Repeat("0", 64), "sha256 mismatch"},
		{"load error", mustHash(t, filepath.Join(dir, bad)), "connect plugin"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "pid")
			t.Setenv("HOOK_TEST_MARKER", marker)
			got, err := DiscoverAndLoad(ctx, dir, map[string]string{good: digest, bad: tc.hash})
			if got != nil || err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("rollback: %v, %v", got, err)
			}
			assertProcessExited(t, marker)
		})
	}
}

func mustHash(t *testing.T, path string) string {
	t.Helper()
	sum, err := fileSHA256(path)
	if err != nil {
		t.Fatal(err)
	}
	return sum
}

func assertHookInfo(t *testing.T, h spi.LifecycleHook, name string, timeout time.Duration) {
	t.Helper()
	if h.Name() != name || h.Timeout() != timeout || h.Priority() != 7 ||
		h.FailurePolicy() != pb.HookFailurePolicy_HOOK_FAILURE_POLICY_FAIL_OPEN || len(h.Points()) != 5 {
		t.Fatalf("unexpected metadata: %s %s %d %s %v", h.Name(), h.Timeout(), h.Priority(), h.FailurePolicy(), h.Points())
	}
	for i, point := range h.Points() {
		if point != pb.HookPoint(i+1) {
			t.Fatalf("unexpected point: %s", point)
		}
	}
}

func assertResponse(t *testing.T, got, want proto.Message, err error) {
	t.Helper()
	if err != nil || !proto.Equal(got, want) {
		t.Fatalf("response %v, want %v, error %v", got, want, err)
	}
}

type hookTestMethod struct {
	point     pb.HookPoint
	req, want proto.Message
}

func hookTestMethods() []hookTestMethod {
	ctx := &pb.HookRunContext{RunId: "test-run"}
	return []hookTestMethod{
		{1, &pb.BeforeStartRunRequest{Context: ctx}, &pb.BeforeStartRunResponse{Allow: true}},
		{2, &pb.AfterWorkspacePrepareRequest{Context: ctx}, &pb.AfterWorkspacePrepareResponse{Allow: true}},
		{3, &pb.BeforeDeliverInputRequest{Context: ctx}, &pb.BeforeDeliverInputResponse{Allow: true}},
		{4, &pb.EvaluateInteractionRequest{Context: ctx}, &pb.EvaluateInteractionResponse{Action: pb.InteractionHookAction_INTERACTION_HOOK_ACTION_PASS_THROUGH}},
		{5, &pb.AfterRunCompletedRequest{Context: ctx}, &pb.AfterRunCompletedResponse{ExtraMetadata: map[string]string{"archived": "yes"}}},
	}
}

func assertHookCalls(t *testing.T, h spi.LifecycleHook) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	methods := hookTestMethods()
	got0, err := h.BeforeStartRun(ctx, methods[0].req.(*pb.BeforeStartRunRequest))
	assertResponse(t, got0, methods[0].want, err)
	got1, err := h.AfterWorkspacePrepare(ctx, methods[1].req.(*pb.AfterWorkspacePrepareRequest))
	assertResponse(t, got1, methods[1].want, err)
	got2, err := h.BeforeDeliverInput(ctx, methods[2].req.(*pb.BeforeDeliverInputRequest))
	assertResponse(t, got2, methods[2].want, err)
	got3, err := h.EvaluateInteraction(ctx, methods[3].req.(*pb.EvaluateInteractionRequest))
	assertResponse(t, got3, methods[3].want, err)
	got4, err := h.AfterRunCompleted(ctx, methods[4].req.(*pb.AfterRunCompletedRequest))
	assertResponse(t, got4, methods[4].want, err)
}

func (testHookServer) BeforeStartRun(_ context.Context, req *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
	method := hookTestMethods()[0]
	if !proto.Equal(req, method.req) {
		return nil, fmt.Errorf("unexpected request for %s", method.point)
	}
	return method.want.(*pb.BeforeStartRunResponse), nil
}

func (testHookServer) AfterWorkspacePrepare(_ context.Context, req *pb.AfterWorkspacePrepareRequest) (*pb.AfterWorkspacePrepareResponse, error) {
	method := hookTestMethods()[1]
	if !proto.Equal(req, method.req) {
		return nil, fmt.Errorf("unexpected request for %s", method.point)
	}
	return method.want.(*pb.AfterWorkspacePrepareResponse), nil
}

func (testHookServer) BeforeDeliverInput(_ context.Context, req *pb.BeforeDeliverInputRequest) (*pb.BeforeDeliverInputResponse, error) {
	method := hookTestMethods()[2]
	if !proto.Equal(req, method.req) {
		return nil, fmt.Errorf("unexpected request for %s", method.point)
	}
	return method.want.(*pb.BeforeDeliverInputResponse), nil
}

func (testHookServer) EvaluateInteraction(_ context.Context, req *pb.EvaluateInteractionRequest) (*pb.EvaluateInteractionResponse, error) {
	method := hookTestMethods()[3]
	if !proto.Equal(req, method.req) {
		return nil, fmt.Errorf("unexpected request for %s", method.point)
	}
	return method.want.(*pb.EvaluateInteractionResponse), nil
}

func (testHookServer) AfterRunCompleted(_ context.Context, req *pb.AfterRunCompletedRequest) (*pb.AfterRunCompletedResponse, error) {
	method := hookTestMethods()[4]
	if !proto.Equal(req, method.req) {
		return nil, fmt.Errorf("unexpected request for %s", method.point)
	}
	return method.want.(*pb.AfterRunCompletedResponse), nil
}

func TestRejectsUnsupportedAPIVersion(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []string{"", "2"} {
		t.Run("version="+version, func(t *testing.T) {
			t.Setenv("HOOK_TEST_VERSION", version)
			loaded, err := LoadFromBinary(t.Context(), bin, "")
			if loaded != nil {
				loaded.Close()
			}
			if loaded != nil || err == nil || !strings.Contains(err.Error(), "api_version mismatch") {
				t.Fatalf("expected api_version mismatch, got %v, %v", loaded, err)
			}
		})
	}
}

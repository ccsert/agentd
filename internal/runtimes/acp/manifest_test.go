package acp

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func cursorManifest(t *testing.T) Spec {
	t.Helper()
	manifests, err := config.LoadRuntimeManifests("../../../examples/runtimes.d")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range manifests {
		if m.Metadata.ID == "cursor-sdk" {
			return SpecFromManifest(m)
		}
	}
	t.Fatal("missing Cursor bridge")
	return Spec{}
}

func TestManifestMCPRestriction(t *testing.T) {
	spec := cursorManifest(t)
	spec.Executable = filepath.Join(t.TempDir(), "not-installed")
	d := New(spec)
	caps := d.capabilities()
	if caps.GetSupportsMcpHttp() || caps.GetSupportsMcpStdio() {
		t.Fatal("manifest advertised disabled MCP")
	}
	for _, transport := range []string{"stdio", "http"} {
		_, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: &pb.RunSpec{McpServers: []*pb.McpServerSpec{{Name: "server", Transport: transport}}}})
		var startup *spi.StartupError
		if !errors.As(err, &startup) || startup.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
			t.Fatalf("expected refusal before process start, got %v", err)
		}
	}
}

// Runs the separately installed SDK without login or a model turn.
func TestCursorSDKLocalLifecycle(t *testing.T) {
	exe := os.Getenv("AGENTD_TEST_CURSOR_SDK")
	if exe == "" {
		t.Skip("set AGENTD_TEST_CURSOR_SDK to the installed adapter path")
	}
	spec := cursorManifest(t)
	spec.Executable = exe
	driver := New(spec)
	for _, key := range []string{"HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME"} {
		t.Setenv(key, t.TempDir())
	}
	t.Setenv("CURSOR_API_KEY", "")
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	request := spi.OpenRequest{ResolvedWorkdir: t.TempDir(), Spec: &pb.RunSpec{
		RuntimeId:  spec.ID,
		McpServers: []*pb.McpServerSpec{{Name: "optional", Transport: "stdio", Optional: true}},
	}}
	for round := 0; round < 2; round++ {
		session, err := driver.OpenSession(ctx, request)
		if err != nil {
			t.Fatalf("open %d: %v", round, err)
		}
		handle, caps := session.NativeSessionHandle(), session.EffectiveCapabilities()
		if state := session.Close(ctx, false); state != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
			t.Fatalf("cleanup %v", state)
		}
		if handle == "" || round > 0 && handle != request.Spec.NativeSessionHandle || !caps.GetSupportsResume() || !caps.GetSupportsSteer() || caps.GetSupportsMcpStdio() || caps.GetSupportsMcpHttp() {
			t.Fatalf("unexpected handshake in round %d: %v", round, caps)
		}
		request.Spec.NativeSessionHandle = handle
	}
	if len(request.Spec.McpServers) != 1 {
		t.Fatal("mutated caller request")
	}
}

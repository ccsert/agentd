package plugin

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	goplugin "github.com/hashicorp/go-plugin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type workspaceFixture struct {
	pb.UnimplementedWorkspacePluginServiceServer
	scenario string
}

func (f workspaceFixture) GetWorkspacePluginManifest(context.Context, *pb.GetWorkspacePluginManifestRequest) (*pb.GetWorkspacePluginManifestResponse, error) {
	names := []string{"first", "second"}
	switch f.scenario {
	case "empty":
		names = nil
	case "blank":
		names = []string{"first", " "}
	}
	version := "1"
	if value, ok := os.LookupEnv("AGENTD_WORKSPACE_TEST_VERSION"); ok {
		version = value
	}
	return &pb.GetWorkspacePluginManifestResponse{ApiVersion: version,
		DriverNames: names, SupportsInspect: f.scenario != "cleanup" && f.scenario != "neither",
		SupportsCleanup: f.scenario != "inspect" && f.scenario != "neither",
	}, nil
}

func (f workspaceFixture) PreparePluginWorkspace(_ context.Context, req *pb.PreparePluginWorkspaceRequest) (*pb.PreparePluginWorkspaceResponse, error) {
	if req.GetSessionId() != "session" || req.GetSpec().GetPluginDriver() != req.GetDriverName() ||
		req.GetSpec().GetPluginOptions()["size"] != "large" {
		return nil, status.Error(codes.InvalidArgument, "unexpected prepare request")
	}
	return &pb.PreparePluginWorkspaceResponse{
		Path: "/" + req.GetDriverName(), Branch: "branch", HeadSha: "head",
		ManagedWorktree: true, ContainerId: "container", ContainerWorkdir: "/work",
	}, nil
}

func (f workspaceFixture) InspectPluginWorkspace(_ context.Context, req *pb.InspectPluginWorkspaceRequest) (*pb.InspectPluginWorkspaceResponse, error) {
	if f.scenario == "unimplemented" {
		return nil, status.Error(codes.Unimplemented, "inspect")
	}
	if req.GetPath() != "/"+req.GetDriverName() {
		return nil, status.Error(codes.InvalidArgument, "unexpected inspect request")
	}
	return &pb.InspectPluginWorkspaceResponse{Summary: &pb.WorkspaceSummary{CheckoutBranch: "final"}}, nil
}

func (f workspaceFixture) CleanupPluginWorkspace(_ context.Context, req *pb.CleanupPluginWorkspaceRequest) (*pb.CleanupPluginWorkspaceResponse, error) {
	if f.scenario == "unimplemented" {
		return nil, status.Error(codes.Unimplemented, "cleanup")
	}
	if req.GetPath() != "/"+req.GetDriverName() || req.GetContainerId() != "container" || req.GetSessionId() != "session" {
		return nil, status.Error(codes.InvalidArgument, "unexpected cleanup request")
	}
	switch f.scenario {
	case "refused":
		return &pb.CleanupPluginWorkspaceResponse{Message: "container busy"}, nil
	case "silent":
		return &pb.CleanupPluginWorkspaceResponse{}, nil
	default:
		return &pb.CleanupPluginWorkspaceResponse{Cleaned: true}, nil
	}
}

func TestMain(m *testing.M) {
	if os.Getenv(HandshakeConfig.MagicCookieKey) == HandshakeConfig.MagicCookieValue {
		if marker := os.Getenv("AGENTD_WORKSPACE_TEST_MARKER"); marker != "" {
			if err := os.WriteFile(marker, []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
				panic(err)
			}
		}
		goplugin.Serve(&goplugin.ServeConfig{
			HandshakeConfig: HandshakeConfig, GRPCServer: goplugin.DefaultGRPCServer,
			Plugins: map[string]goplugin.Plugin{PluginKey: &GRPCPlugin{Impl: workspaceFixture{scenario: os.Getenv("AGENTD_WORKSPACE_TEST_SCENARIO")}}},
		})
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func fixtureBinary(t *testing.T, dir, name string) string {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, data, 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestWorkspaceCapabilities(t *testing.T) {
	bin := fixtureBinary(t, t.TempDir(), "agentd-workspace-fixture.exe")
	for _, tc := range []struct {
		name             string
		inspect, cleanup bool
		cleanupError     string
	}{
		{"both", true, true, ""},
		{"inspect", true, false, ""},
		{"cleanup", false, true, ""},
		{"neither", false, false, ""},
		{"unimplemented", true, true, "declared cleanup support"},
		{"refused", true, true, "container busy"},
		{"silent", true, true, "plugin did not confirm cleanup"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("AGENTD_WORKSPACE_TEST_SCENARIO", tc.name)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			loaded, err := LoadFromBinary(ctx, bin, "")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(loaded.Close)
			if len(loaded.Providers) != 2 {
				t.Fatalf("provider count = %d", len(loaded.Providers))
			}
			for i, name := range []string{"first", "second"} {
				p := loaded.Providers[i]
				if p.Name() != name || p.Mode() != pb.WorkspaceMode_WORKSPACE_MODE_PLUGIN {
					t.Fatalf("unexpected provider: %q, %v", p.Name(), p.Mode())
				}
				got, err := p.Prepare(ctx, "session", &pb.WorkspaceSpec{PluginDriver: name, PluginOptions: map[string]string{"size": "large"}})
				want := spi.PreparedWorkspace{Driver: name, Path: "/" + name, Branch: "branch", HeadSHA: "head", ManagedWT: true, ContainerID: "container", ContainerWorkdir: "/work"}
				if err != nil || got != want {
					t.Fatalf("prepare = %+v, %v", got, err)
				}
				inspector, hasInspect := p.(spi.WorkspaceInspector)
				cleaner, hasCleanup := p.(spi.WorkspaceCleaner)
				if hasInspect != tc.inspect || hasCleanup != tc.cleanup {
					t.Fatalf("optional interfaces: inspect=%v, cleanup=%v", hasInspect, hasCleanup)
				}
				if hasInspect {
					summary, err := inspector.Inspect(ctx, got.Path)
					if err != nil || (tc.name == "unimplemented" && summary != nil) ||
						(tc.name != "unimplemented" && (summary.GetDriver() != name || summary.GetMode() != p.Mode() || summary.GetCheckoutBranch() != "final")) {
						t.Fatalf("inspect = %v, %v", summary, err)
					}
				}
				if hasCleanup {
					err := cleaner.Cleanup(ctx, "session", got)
					if (tc.cleanupError == "" && err != nil) ||
						(tc.cleanupError != "" && (err == nil || !strings.Contains(err.Error(), tc.cleanupError))) {
						t.Fatalf("cleanup = %v, want %q", err, tc.cleanupError)
					}
				}
			}
			loaded.Close()
			loaded.Close()
			if !loaded.Client.Exited() {
				t.Fatal("plugin still running after Close")
			}
		})
	}
}

func TestWorkspaceRejectsInvalidManifest(t *testing.T) {
	bin := fixtureBinary(t, t.TempDir(), "agentd-workspace-fixture.exe")
	for _, scenario := range []string{"empty", "blank"} {
		t.Run(scenario, func(t *testing.T) {
			t.Setenv("AGENTD_WORKSPACE_TEST_SCENARIO", scenario)
			loaded, err := LoadFromBinary(t.Context(), bin, "")
			if loaded != nil {
				loaded.Close()
			}
			if loaded != nil || err == nil || !strings.Contains(err.Error(), "driver name") {
				t.Fatalf("invalid manifest: %v, %v", loaded, err)
			}
		})
	}
}

func TestWorkspaceDiscovery(t *testing.T) {
	dir := t.TempDir()
	const first = "agentd-workspace-first.exe"
	const second = "agentd-workspace-second.exe"
	bin := fixtureBinary(t, dir, first)
	digest, err := fileSHA256(bin)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, second), []byte("tampered"), 0o700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	loaded, err := DiscoverAndLoad(ctx, dir, map[string]string{first: strings.ToUpper(digest)})
	for _, p := range loaded {
		p.Close()
	}
	if err != nil || len(loaded) != 1 || loaded[0].Path != bin {
		t.Fatalf("discover with unlisted binary: %v, %v", loaded, err)
	}
	for _, tc := range []struct{ hash, want string }{{digest, "sha256 mismatch"}, {"", "empty sha256"}} {
		loaded, err := DiscoverAndLoad(ctx, dir, map[string]string{second: tc.hash})
		for _, p := range loaded {
			p.Close()
		}
		if len(loaded) != 0 || err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("discover denied binary: %v, %v", loaded, err)
		}
	}
}

func TestWorkspaceDiscoveryRollsBack(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("process exit assertion uses signal 0")
	}
	dir := t.TempDir()
	const first = "agentd-workspace-first"
	const second = "agentd-workspace-second"
	bin := fixtureBinary(t, dir, first)
	digest, err := fileSHA256(bin)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, second), []byte("tampered"), 0o700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(dir, "pid")
	t.Setenv("AGENTD_WORKSPACE_TEST_MARKER", marker)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	loaded, err := DiscoverAndLoad(ctx, dir, map[string]string{first: digest, second: digest})
	for _, p := range loaded {
		p.Close()
	}
	if len(loaded) != 0 || err == nil || !strings.Contains(err.Error(), "sha256 mismatch") {
		t.Fatalf("discover rollback: %v, %v", loaded, err)
	}
	raw, err := os.ReadFile(marker)
	if err != nil {
		t.Fatalf("first plugin did not start: %v", err)
	}
	pid, err := strconv.Atoi(string(raw))
	if err != nil {
		t.Fatal(err)
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = process.Release() }()
	if err := process.Signal(syscall.Signal(0)); !errors.Is(err, os.ErrProcessDone) {
		_ = process.Kill()
		t.Fatalf("expected first plugin to be gone, signal result: %v", err)
	}
}

func TestRejectsUnsupportedAPIVersion(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []string{"", "2"} {
		t.Run("version="+version, func(t *testing.T) {
			t.Setenv("AGENTD_WORKSPACE_TEST_VERSION", version)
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

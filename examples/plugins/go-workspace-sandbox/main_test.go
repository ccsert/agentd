// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSandboxTierSchema(t *testing.T) {
	manifest, err := (&sandboxServer{}).GetWorkspacePluginManifest(t.Context(), &pb.GetWorkspacePluginManifestRequest{})
	schemas := manifest.GetOptionSchemas()
	if err != nil || len(schemas) != 1 {
		t.Fatalf("manifest: %v, %v", manifest, err)
	}
	tier := schemas[0]
	if tier.GetKey() != "sandbox_tier" || tier.GetType() != pb.PluginOptionType_PLUGIN_OPTION_TYPE_ENUM ||
		tier.GetDefaultValue() != "standard" || tier.GetSecret() || tier.GetRequired() ||
		!slices.Equal(tier.GetAllowedValues(), []string{"standard", "strict"}) {
		t.Fatalf("sandbox tier schema: %v", tier)
	}
}

func TestWorkspaceLifecycle(t *testing.T) {
	root, err := openSandbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	server := &sandboxServer{root: root}
	ctx := t.Context()
	req := &pb.PreparePluginWorkspaceRequest{SessionId: "session", Spec: &pb.WorkspaceSpec{PluginOptions: map[string]string{"label": "example"}}}
	first, err := server.PreparePluginWorkspace(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	second, err := server.PreparePluginWorkspace(ctx, req)
	if err != nil || second.GetPath() == first.GetPath() {
		t.Fatalf("distinct workspace: %v, %v", second, err)
	}
	path := first.GetPath()
	content, err := os.ReadFile(filepath.Join(path, "label.txt"))
	if err != nil || string(content) != "example" {
		t.Fatalf("label: %q, %v", content, err)
	}
	inspect, err := server.InspectPluginWorkspace(ctx, &pb.InspectPluginWorkspaceRequest{Path: path})
	if err != nil || inspect.GetSummary().GetWorkspaceRef() != filepath.Base(path) ||
		inspect.GetSummary().GetDriver() != driverName || inspect.GetSummary().GetMode() != pb.WorkspaceMode_WORKSPACE_MODE_PLUGIN {
		t.Fatalf("inspect: %v, %v", inspect, err)
	}
	for range 2 {
		cleaned, err := server.CleanupPluginWorkspace(ctx, &pb.CleanupPluginWorkspaceRequest{Path: path})
		if err != nil || !cleaned.GetCleaned() {
			t.Fatalf("cleanup: %v, %v", cleaned, err)
		}
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("workspace still present or inaccessible: %v", err)
	}
}

func TestCleanupRejectsTraversal(t *testing.T) {
	root, err := openSandbox(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	server := &sandboxServer{root: root}
	outside := t.TempDir()
	for _, path := range []string{outside, root.Name(), root.Name() + "/../" + uuid.NewString()} {
		if _, err := server.CleanupPluginWorkspace(t.Context(), &pb.CleanupPluginWorkspaceRequest{Path: path}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("cleanup %q: %v", path, err)
		}
	}
	link := filepath.Join(root.Name(), uuid.NewString())
	if err := os.Symlink(outside, link); err != nil {
		t.Logf("symlink unavailable: %v", err)
		return
	}
	cleaned, err := server.CleanupPluginWorkspace(t.Context(), &pb.CleanupPluginWorkspaceRequest{Path: link})
	if err != nil || !cleaned.GetCleaned() {
		t.Fatalf("cleanup symlink: %v, %v", cleaned, err)
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("symlink target affected: %v", err)
	}
}

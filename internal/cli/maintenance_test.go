package cli_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
)

type maintenanceDaemon struct {
	mockDaemon
	merge func(*pb.ApplyWorkspaceMergeRequest) bool
	gc    func(*pb.RunGCRequest)
}

func (d *maintenanceDaemon) ApplyWorkspaceMerge(_ context.Context, req *connect.Request[pb.ApplyWorkspaceMergeRequest]) (*connect.Response[pb.ApplyWorkspaceMergeResponse], error) {
	return connect.NewResponse(&pb.ApplyWorkspaceMergeResponse{Applied: d.merge(req.Msg), MergedTreeSha: "tree", Message: "fixture response"}), nil
}

func (d *maintenanceDaemon) RunGC(_ context.Context, req *connect.Request[pb.RunGCRequest]) (*connect.Response[pb.RunGCResponse], error) {
	d.gc(req.Msg)
	return connect.NewResponse(&pb.RunGCResponse{
		DeletedRuns: 2, PrunedWorktrees: 3, PrunedRepoCaches: 4, PrunedSkillCaches: 5, Warnings: []string{"fixture warning"},
	}), nil
}

func TestMergeApplyCLI(t *testing.T) {
	addr := serveCLI(t, &maintenanceDaemon{merge: func(req *pb.ApplyWorkspaceMergeRequest) bool {
		if req.GetExpectedMergedTreeSha() != "tree" || req.GetTargetBaseRef() != "base" || strings.Join(req.GetRunIds(), ",") != "first,second" {
			t.Errorf("request = %v", req)
		}
		if req.GetIdempotencyKey() == "retry-key" {
			return true
		}
		if id, err := uuid.Parse(req.GetIdempotencyKey()); err != nil || id.Version() != 7 {
			t.Errorf("invalid generated UUIDv7: %q", req.GetIdempotencyKey())
		}
		return false
	}})
	args := []string{"merge-apply", "first", "second", "--base", "base"}
	if _, _, err := execCLI(t, addr, nil, args...); err == nil {
		t.Fatal("missing --expected-tree succeeded")
	}
	args = append(args, "--expected-tree", "tree")
	out, _, err := execCLI(t, addr, nil, append(args, "--json")...)
	var resp pb.ApplyWorkspaceMergeResponse
	if err == nil || protojson.Unmarshal([]byte(out), &resp) != nil || resp.GetApplied() || resp.GetMessage() != "fixture response" {
		t.Fatalf("rejected merge: %q, %v", out, err)
	}
	out, _, err = execCLI(t, addr, nil, append(args, "--idempotency-key", "retry-key")...)
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "APPLIED", "true", "fixture response")
}

func TestGCCLI(t *testing.T) {
	for _, custom := range []bool{false, true} {
		addr := serveCLI(t, &maintenanceDaemon{gc: func(req *pb.RunGCRequest) {
			if custom {
				if req.GetOlderThanSeconds() != 604800 || !req.GetDryRun() || req.GetPruneWorktrees() {
					t.Errorf("custom request = %v", req)
				}
			} else if req.GetOlderThanSeconds() != 0 || req.GetDryRun() || !req.GetPruneWorktrees() {
				t.Errorf("default request = %v", req)
			}
		}})
		args := []string{"gc"}
		if custom {
			args = append(args, "--older-than", "168h", "--dry-run", "--prune-worktrees=false", "--json")
		}
		out, _, err := execCLI(t, addr, nil, args...)
		if err != nil {
			t.Fatal(err)
		}
		if custom {
			var resp pb.RunGCResponse
			if err := protojson.Unmarshal([]byte(out), &resp); err != nil || resp.GetDeletedRuns() != 2 ||
				resp.GetPrunedWorktrees() != 3 || resp.GetPrunedRepoCaches() != 4 || resp.GetPrunedSkillCaches() != 5 {
				t.Fatalf("GC JSON %q: %v", out, err)
			}
		} else {
			mustContain(t, out, "DRY RUN", "PRUNED REPO CACHES", "PRUNED SKILL CACHES", "fixture warning")
			if got := strings.Join(strings.Fields(strings.Split(out, "\n")[1]), " "); got != "false 2 0 3 4 5 0" {
				t.Fatalf("GC summary = %q", got)
			}
		}
	}
}

func TestVersionJSON(t *testing.T) {
	out, _, err := execCLI(t, "", nil, "version", "--json")
	var fields map[string]string
	if err != nil || json.Unmarshal([]byte(out), &fields) != nil || fields["version"] == "" || fields["commit"] == "" || len(fields) != 2 {
		t.Fatalf("version: %q, %v", out, err)
	}
}

func TestPluginCLI(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "plugins")
	hooks := filepath.Join(root, "hooks")
	runtimes := filepath.Join(root, "runtimes")
	cfg := filepath.Join(root, "config.yaml")
	marker := filepath.Join(root, "executed")
	for _, path := range []string{dir, hooks, runtimes} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	write := func(path, body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0700); err != nil {
			t.Fatal(err)
		}
	}
	binary := fmt.Sprintf("#!/bin/sh\ntouch %q\n", marker)
	for _, name := range []string{"agentd-driver-good", "agentd-workspace-other", "agentd-hook-bad", "agentd-driver-empty"} {
		write(filepath.Join(dir, name), binary)
	}
	write(filepath.Join(hooks, "test.yaml"), "apiVersion: v1\nkind: HookManifest\nmetadata: {id: sample-hook}\nspec: {executable: unknown, hookPoints: [BEFORE_START_RUN]}\n")
	write(filepath.Join(runtimes, "test.yaml"), "metadata: {id: sample-acp}\nspec: {executable: unknown, protocolFamily: acp}\n")
	config := fmt.Sprintf("plugins_dir: %q\nhooks_dir: %q\nruntimes_dir: %q\n", dir, hooks, runtimes)
	allow := fmt.Sprintf("plugin_sha256_allowlist:\n  agentd-driver-good: %q\n", fmt.Sprintf("%x", sha256.Sum256([]byte(binary))))
	write(cfg, config+allow)
	run := func(action string, extra ...string) (string, error) {
		t.Helper()
		out, _, err := execCLI(t, "", nil, append([]string{"--config", cfg, "plugin", action}, extra...)...)
		return out, err
	}
	if _, err := run("verify"); err != nil {
		t.Fatal(err)
	}
	write(cfg, config+allow+"  agentd-hook-bad: wrong\n  agentd-driver-empty: ''\n  agentd-workspace-missing: wrong\n")
	out, err := run("list")
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "NAME", "ALLOWLIST", " allowed", "unlisted", "mismatch", "empty-hash", "sample-hook", "hook-manifest", "sample-acp", "acp-manifest")
	out, err = run("list", "--json")
	var entries []map[string]string
	if err != nil || json.Unmarshal([]byte(out), &entries) != nil || len(entries) != 6 {
		t.Fatalf("list: %q, %v", out, err)
	}
	if _, err := run("verify"); err == nil {
		t.Fatal("verification accepted bad allowlist")
	} else {
		mustContain(t, err.Error(), "agentd-hook-bad", "agentd-driver-empty", "agentd-workspace-missing")
	}
	write(cfg, config)
	write(filepath.Join(hooks, "invalid.yaml"), "kind: invalid\n")
	write(filepath.Join(runtimes, "invalid.yaml"), "spec: {}\n")
	if _, err := run("verify"); err == nil {
		t.Fatal("verification accepted invalid manifests")
	} else {
		mustContain(t, err.Error(), hooks, runtimes)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("plugin script executed: %v", err)
	}
}

package transport_test

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func TestLocalConcurrencyAdmissionAndPersistence(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("# preserved\nlabels:\n  zone: local\nmax_concurrent_runs: 4\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load("desktop", path)
	if err != nil {
		t.Fatal(err)
	}
	_, kernel, _, driver := tunnelFixture(t, "")
	kernel.SetHybridPolicy(core.HybridPolicy{Profile: "desktop", MaxConcurrentRuns: cfg.MaxConcurrentRuns})
	s := transport.NewDaemonServer(cfg, "local", kernel)
	set := func(old, limit int32) error {
		_, err := s.SetLocalConcurrency(ctx, connect.NewRequest(&pb.SetLocalConcurrencyRequest{
			ExpectedMaxConcurrentRuns: old, MaxConcurrentRuns: limit,
		}))
		return err
	}
	if err := set(4, 9); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatal("unauthenticated mutation", err)
	}
	s.WithLocalAuthToken("operator")
	for _, n := range []int32{-1, 0, 65} {
		if err := set(4, n); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal("invalid limit", n, err)
		}
	}
	start := func(id string) error {
		_, err := s.StartRun(ctx, connect.NewRequest(&pb.StartRunRequest{Spec: &pb.RunSpec{RunId: id, RuntimeId: driver.ID()}}))
		return err
	}
	for _, id := range []string{"active", "second"} {
		if err := start(id); err != nil {
			t.Fatal(err)
		}
	}
	if err := set(4, 1); err != nil {
		t.Fatal(err)
	}
	status, err := s.GetStatus(ctx, connect.NewRequest(&pb.GetStatusRequest{SkipRuntimeProbe: true}))
	if err != nil || !status.Msg.CanSetLocalConcurrency || status.Msg.Machine.GetMaxConcurrentRuns() != 1 || status.Msg.ActiveRunCount != 2 {
		t.Fatal("lowering must preserve resident runs", status, err)
	}
	if err := start("over"); err == nil {
		t.Fatal("admitted above limit")
	}
	if err := set(4, 6); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal("stale update", err)
	}
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for _, n := range []int32{5, 7} {
		wg.Go(func() { results <- set(1, n) })
	}
	wg.Wait()
	first, second := <-results, <-results
	if first != nil {
		first, second = second, first
	}
	if first != nil || connect.CodeOf(second) != connect.CodeAborted {
		t.Fatal(first, second)
	}
	if err := start("admitted"); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		(<-driver.sessions).succeed()
	}
	reloaded, err := config.Load("desktop", path)
	raw, _ := os.ReadFile(path)
	if err != nil || reloaded.MaxConcurrentRuns != kernel.MaxConcurrentRuns() || reloaded.Labels["zone"] != "local" || !strings.Contains(string(raw), "# preserved") {
		t.Fatal("restart mismatch", err)
	}
	t.Setenv("AGENTD_MAX_CONCURRENT_RUNS", "8")
	if err := set(int32(reloaded.MaxConcurrentRuns), 6); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatal("overwrote environment", err)
	}
}

func TestLocalConcurrencyFirstWrite(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cfg, err := config.Load("desktop", "")
	if err != nil {
		t.Fatal(err)
	}
	if err = cfg.SaveLocalConcurrency(4, 6); err != nil {
		t.Fatal(err)
	}
	again, err := config.Load("desktop", "")
	if err != nil || again.MaxConcurrentRuns != 6 {
		t.Fatal("new profile setting", err)
	}
	if err = cfg.SaveLocalConcurrency(4, 7); err == nil {
		t.Fatal("overwrote concurrent change")
	}
	again.ControlPlaneEndpoint = "https://example.invalid"
	if again.CanSetLocalConcurrency() {
		t.Fatal("allowed enrolled node")
	}
}

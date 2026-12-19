package pi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func fakePiCatalog(t *testing.T, scenario string, args []string) {
	t.Helper()
	if os.Getenv("PI_OFFLINE") != "1" {
		t.Fatal("probe must be offline")
	}
	dir := os.Getenv("PI_CODING_AGENT_DIR")
	mark := func(name string) {
		if err := os.WriteFile(filepath.Join(dir, name+".pid"), []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	switch {
	case slices.Equal(args, []string{"--version"}):
		mark("version")
		fmt.Println("0.84.1")
		return
	case args[0] == "--agent-dir":
		mark("auth")
		if scenario == "auth-timeout" {
			time.Sleep(30 * time.Second)
		}
		fakeAuthCheck(t, scenario, args)
		return
	}
	dec := json.NewDecoder(os.Stdin)
	var req request
	if dec.Decode(&req) != nil || req.Type != "get_state" {
		t.Fatal("expected get_state")
	}
	switch scenario {
	case "state-error":
		fakeReply(req, "", "raw-secret")
	case "no-provider":
		fakeReply(req, "{}", "")
	default:
		fakeReply(req, `{"model":{"id":"test-model","provider":"local"}}`, "")
	}
	if dec.Decode(&req) != nil || req.Type != "get_available_models" {
		t.Fatal("expected get_available_models")
	}
	mark("rpc")
	switch scenario {
	case "timeout", "cancel":
		time.Sleep(30 * time.Second)
	case "rejected":
		fakeReply(req, "", "raw-secret")
	case "exit":
		return
	case "missing":
		fakeReply(req, `{"unexpected":"raw-secret"}`, "")
	case "invalid":
		fakeReply(req, `{"models":"raw-secret"}`, "")
	case "null":
		fakeReply(req, `{"models":null}`, "")
	case "bad-entries":
		fakeReply(req, `{"models":[null,{},{"id":" "},{"id":5}]}`, "")
	case "partial":
		fakeReply(req, `{"models":[null,{"id":"test-model","provider":"local"},{"id":5}]}`, "")
	case "empty":
		fakeReply(req, `{"models":[]}`, "")
	default:
		fakeReply(req, `{"models":[{"id":"test-model","provider":"local"}]}`, "")
	}
	time.Sleep(30 * time.Second)
}

func TestPiModelCatalog(t *testing.T) {
	const (
		available     = pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
		failed        = pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED
		invalid       = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_INVALID_RESPONSE
		requestFailed = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED
		ready         = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
		authFailed    = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
	)
	for _, tc := range []struct {
		scenario string
		state    pb.ModelCatalogState
		issue    pb.ModelCatalogIssue
		auth     pb.RuntimeAuthState
		models   int
	}{
		{"empty", pb.ModelCatalogState_MODEL_CATALOG_STATE_EMPTY, 0, ready, 0},
		{"missing", failed, pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_NOT_REPORTED, ready, 0},
		{"invalid", failed, invalid, ready, 0},
		{"null", failed, invalid, ready, 0},
		{"bad-entries", failed, invalid, ready, 0},
		{"partial", pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL, invalid, ready, 1},
		{"rejected", failed, requestFailed, ready, 0},
		{"exit", failed, requestFailed, ready, 0},
		{"timeout", failed, pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT, ready, 0},
		{"state-error", available, 0, ready, 1},
		{"no-provider", available, 0, pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN, 1},
		{"auth-invalid", available, 0, authFailed, 1},
		{"auth-timeout", available, 0, authFailed, 1},
		{"unauthenticated", available, 0, pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED, 1},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("PI_CODING_AGENT_DIR", dir)
			if tc.scenario != "rejected" && tc.scenario != "no-provider" {
				writeFixture(t, filepath.Join(dir, "settings.json"), `{"defaultProvider":"local"}`)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			desc, err := fakeDriver(t, "catalog-"+tc.scenario).Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS)
			if err != nil || ctx.Err() != nil || desc.GetModelCatalogState() != tc.state || desc.GetModelCatalogIssue() != tc.issue ||
				desc.GetAuthState() != tc.auth || desc.GetAuthenticated() != (tc.auth == ready) || len(desc.GetModels()) != tc.models ||
				strings.Contains(desc.String(), "raw-secret") || (desc.GetProbeError() != "") != (tc.auth == authFailed) {
				t.Fatalf("probe = %v, err=%v, deadline=%v", desc, err, ctx.Err())
			}
			want := "local/test-model"
			if tc.scenario == "state-error" || tc.scenario == "no-provider" {
				want = ""
			}
			if desc.GetDefaultModel() != want || (tc.models > 0 && desc.Models[0].GetIsDefault() != (want != "")) {
				t.Fatalf("default model = %v", desc)
			}
			assertPiProbeReaped(t, filepath.Join(dir, "version.pid"))
			assertPiProbeReaped(t, filepath.Join(dir, "rpc.pid"))
			if tc.scenario != "no-provider" {
				assertPiProbeReaped(t, filepath.Join(dir, "auth.pid"))
			} else if _, err := os.Stat(filepath.Join(dir, "auth.pid")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("used a catalog entry as account evidence: %v", err)
			}
		})
	}
}

func TestPiModelCatalogCancellation(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PI_CODING_AGENT_DIR", dir)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pidFile := filepath.Join(dir, "rpc.pid")
	var waiter sync.WaitGroup
	waiter.Go(func() {
		ticks := time.NewTicker(10 * time.Millisecond)
		defer ticks.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticks.C:
				if data, err := os.ReadFile(pidFile); err == nil && len(data) > 0 {
					cancel()
					return
				}
			}
		}
	})
	desc, err := fakeDriver(t, "catalog-cancel").Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS)
	waiter.Wait()
	if err != nil || ctx.Err() != context.Canceled || desc.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED {
		t.Fatalf("cancelled probe = %v, %v, %v", desc, err, ctx.Err())
	}
	assertPiProbeReaped(t, pidFile)
	if _, err := os.Stat(filepath.Join(dir, "auth.pid")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("started a new probe after cancellation: %v", err)
	}
}

func assertPiProbeReaped(t *testing.T, file string) {
	t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(string(raw))
	if err != nil || pid <= 0 {
		t.Fatalf("invalid PID %q", raw)
	}
	process, err := os.FindProcess(pid)
	if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(87)) {
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	defer process.Release()
	if runtime.GOOS == "windows" || !errors.Is(process.Signal(syscall.Signal(0)), os.ErrProcessDone) {
		t.Fatalf("probe process %d was not reaped", pid)
	}
}

func TestCatalogOnlySkipsAuthCheck(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PI_CODING_AGENT_DIR", dir)
	ctx, cancel := context.WithTimeout(spi.WithCatalogOnly(t.Context()), 3*time.Second)
	defer cancel()
	d, err := fakeDriver(t, "catalog-auth-timeout").Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS)
	if err != nil || d.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED || len(d.GetModels()) != 1 || d.GetDefaultModel() != "local/test-model" {
		t.Fatalf("catalog: %v auth=%v count=%d", err, d.GetAuthState(), len(d.GetModels()))
	}
	if _, err := os.Stat(filepath.Join(dir, "auth.pid")); !os.IsNotExist(err) {
		t.Fatal("started auth command")
	}
}

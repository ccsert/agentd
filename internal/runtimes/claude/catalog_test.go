package claude

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func runCatalogFixture(scenario, pidFile string, dec *json.Decoder) int {
	account := `{"tokenSource":"oauth"}`
	models := `,"models":[{"value":"selected","isDefault":true}]`
	applied := ""
	switch scenario {
	case "missing", "settings-only":
		models = ""
		if scenario == "settings-only" {
			applied = "selected"
		}
	case "empty", "empty-settings-only":
		models = `,"models":[]`
		if scenario == "empty-settings-only" {
			applied = "selected"
		}
	case "null":
		models = `,"models":null`
	case "invalid", "invalid-settings-only":
		models = `,"models":"raw-secret"`
		if scenario == "invalid-settings-only" {
			applied = "selected"
		}
	case "bad-entries":
		models = `,"models":[null,42,{"value":" "}]`
	case "partial":
		models = `,"models":[{"value":23},{"value":"selected","isDefault":true},null]`
	case "auth-failed", "auth-timeout":
		account = "null"
	case "malformed-account":
		account = `"raw-secret"`
	case "usage-timeout":
		applied = "selected"
	}
	fmt.Printf(`{"type":"control_response","response":{"request_id":"probe-init","subtype":"success","response":{"account":%s%s}}}`+"\n", account, models)
	var req wireRequest
	if dec.Decode(&req) != nil || req.Request.Subtype != "get_settings" {
		return 2
	}
	if scenario == "settings-timeout" || scenario == "cancel" {
		if os.WriteFile(pidFile+".settings", []byte(strconv.Itoa(os.Getpid())), 0600) != nil {
			return 2
		}
		time.Sleep(30 * time.Second)
	}
	fmt.Printf(`{"type":"control_response","response":{"request_id":%q,"subtype":"success","response":{"applied":{"model":%q}}}}`+"\n", req.RequestID, applied)
	if applied != "" {
		if dec.Decode(&req) != nil || req.Request.Subtype != "get_context_usage" {
			return 2
		}
		if scenario == "usage-timeout" {
			time.Sleep(30 * time.Second)
		}
		fmt.Printf(`{"type":"control_response","response":{"request_id":%q,"subtype":"success","response":{"model":%q,"maxTokens":64000}}}`+"\n", req.RequestID, applied)
	}
	time.Sleep(30 * time.Second)
	return 0
}

func catalogFixture(t *testing.T, scenario string) (*Driver, string) {
	t.Helper()
	dir := t.TempDir()
	pid := filepath.Join(dir, "probe.pid")
	t.Setenv("HOME", dir)
	t.Setenv("USERPROFILE", dir)
	t.Setenv(probeFixtureEnv, pid)
	t.Setenv("AGENTD_TEST_CLAUDE_PROBE_SCENARIO", "catalog-"+scenario)
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return New(exe), pid
}

func TestClaudeModelCatalog(t *testing.T) {
	const (
		available  = pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
		partial    = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL
		failed     = pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED
		unknown    = pb.ModelCatalogState_MODEL_CATALOG_STATE_UNKNOWN
		invalid    = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_INVALID_RESPONSE
		missing    = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_NOT_REPORTED
		ready      = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
		authFailed = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
	)
	for _, tc := range []struct {
		scenario string
		state    pb.ModelCatalogState
		issue    pb.ModelCatalogIssue
		auth     pb.RuntimeAuthState
		models   int
	}{
		{"valid", available, 0, ready, 1},
		{"empty", pb.ModelCatalogState_MODEL_CATALOG_STATE_EMPTY, 0, ready, 0},
		{"missing", unknown, missing, ready, 0},
		{"null", failed, invalid, ready, 0},
		{"invalid", failed, invalid, ready, 0},
		{"bad-entries", failed, invalid, ready, 0},
		{"partial", partial, invalid, ready, 1},
		{"settings-only", partial, missing, ready, 1},
		{"empty-settings-only", partial, 0, ready, 1},
		{"invalid-settings-only", partial, invalid, ready, 1},
		{"auth-failed", available, 0, authFailed, 1},
		{"malformed-account", available, 0, authFailed, 1},
		{"auth-timeout", available, 0, authFailed, 1},
		{"settings-timeout", available, 0, ready, 1},
		{"usage-timeout", available, 0, ready, 1},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			d, pid := catalogFixture(t, tc.scenario)
			ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
			defer cancel()
			desc, err := d.Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS)
			if err != nil || ctx.Err() != nil || desc.GetModelCatalogState() != tc.state || desc.GetModelCatalogIssue() != tc.issue ||
				len(desc.GetModels()) != tc.models || desc.GetAuthState() != tc.auth || desc.GetAuthenticated() != (tc.auth == ready) ||
				strings.Contains(desc.String(), "raw-secret") || (desc.GetProbeError() != "") != (tc.auth == authFailed) {
				t.Fatalf("probe = %v, err=%v, deadline=%v", desc, err, ctx.Err())
			}
			if tc.models > 0 && (!desc.Models[0].GetIsDefault() || desc.Models[0].GetId() != "selected" || desc.GetDefaultModel() != "selected") {
				t.Fatalf("default model = %v", desc)
			}
			if strings.HasSuffix(tc.scenario, "settings-only") && desc.Models[0].GetContextWindow() != 64000 {
				t.Fatalf("missing settings observation = %v", desc)
			}
			assertProbeReaped(t, pid)
			if tc.scenario == "auth-timeout" {
				assertProbeReaped(t, pid+".auth")
			}
		})
	}
}

func TestClaudeModelCatalogCancellation(t *testing.T) {
	d, pid := catalogFixture(t, "cancel")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var waiter sync.WaitGroup
	waiter.Go(func() {
		ticks := time.NewTicker(10 * time.Millisecond)
		defer ticks.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticks.C:
				if data, err := os.ReadFile(pid + ".settings"); err == nil && len(data) > 0 {
					cancel()
					return
				}
			}
		}
	})
	desc, err := d.Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS)
	waiter.Wait()
	if err != nil || ctx.Err() != context.Canceled || desc.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE ||
		len(desc.GetModels()) != 1 || !desc.GetAuthenticated() {
		t.Fatalf("cancelled probe = %v, %v, %v", desc, err, ctx.Err())
	}
	assertProbeReaped(t, pid)
}

func TestCatalogOnlySkipsAuthStatus(t *testing.T) {
	driver, pid := catalogFixture(t, "auth-timeout")
	ctx, cancel := context.WithTimeout(spi.WithCatalogOnly(t.Context()), 3*time.Second)
	defer cancel()
	d, err := driver.Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS)
	if err != nil || d.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED || len(d.GetModels()) != 1 || d.GetProbeError() != "" {
		t.Fatalf("catalog: %v auth=%v count=%d", err, d.GetAuthState(), len(d.GetModels()))
	}
	if _, err := os.Stat(pid + ".auth"); !os.IsNotExist(err) {
		t.Fatal("started auth command")
	}
}

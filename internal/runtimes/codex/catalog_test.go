package codex

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func (s *fakeServer) catalogReply(msg rpcMessage) bool {
	fail := func(code int) {
		s.send(rpcMessage{ID: msg.ID, Error: &rpcError{Code: code, Message: "raw-secret must not be advertised"}})
	}
	switch msg.Method {
	case "account/read":
		switch s.scenario {
		case "catalog-account-error":
			fail(-32603)
		case "catalog-account-missing":
			s.reply(msg.ID, struct{}{})
		case "catalog-account-stall": // Do not reply, but keep serving the catalog.
		default:
			return false
		}
	case "account/rateLimits/read":
		s.reply(msg.ID, struct{}{})
	case "config/read":
		if s.scenario == "catalog-config-stall" {
			return true
		}
		if s.scenario != "catalog-config-only" {
			return false
		}
		s.reply(msg.ID, json.RawMessage(`{"config":{"model":"configured"}}`))
	case "model/list":
		var p struct{ Cursor string }
		if err := json.Unmarshal(msg.Params, &p); err != nil {
			s.t.Fatal(err)
		}
		switch s.scenario {
		case "catalog-empty":
			s.reply(msg.ID, json.RawMessage(`{"data":[],"nextCursor":null}`))
		case "catalog-invalid":
			s.reply(msg.ID, json.RawMessage(`{"data":"raw-secret"}`))
		case "catalog-missing":
			s.reply(msg.ID, struct{}{})
		case "catalog-null":
			s.reply(msg.ID, json.RawMessage(`{"data":null}`))
		case "catalog-bad-ids":
			s.reply(msg.ID, json.RawMessage(`{"data":[null,{},{"id":"  "},{"model":3}]}`))
		case "catalog-mixed":
			s.reply(msg.ID, json.RawMessage(`{"data":[{"id":"one"},null,{"id":3},{"model":" two "}]}`))
		case "catalog-invalid-cursor":
			s.reply(msg.ID, json.RawMessage(`{"data":[{"id":"one"}],"nextCursor":12}`))
		case "catalog-no-result":
			s.send(rpcMessage{ID: msg.ID})
		case "catalog-config-only", "catalog-rejected":
			fail(-32603)
		case "catalog-unsupported":
			fail(-32601)
		case "catalog-first-timeout":
			return true
		case "catalog-page-limit", "catalog-complete-at-limit":
			s.turns++
			if s.scenario == "catalog-complete-at-limit" && s.turns == 16 {
				s.reply(msg.ID, json.RawMessage(`{"data":[{"id":"last"}]}`))
				return true
			}
			s.reply(msg.ID, json.RawMessage(fmt.Sprintf(`{"data":[{"id":"page%d"}],"nextCursor":"next%d"}`, s.turns, s.turns)))
		case "catalog-interrupted", "catalog-cycle", "catalog-timeout", "catalog-late-invalid":
			if p.Cursor == "" {
				s.reply(msg.ID, json.RawMessage(`{"data":[{"model":"one","isDefault":true}],"nextCursor":"page"}`))
			} else if s.scenario == "catalog-cycle" {
				s.reply(msg.ID, json.RawMessage(`{"data":[{"id":"two"}],"nextCursor":"page"}`))
			} else if s.scenario == "catalog-interrupted" {
				fail(-32603)
			} else if s.scenario == "catalog-late-invalid" {
				s.reply(msg.ID, json.RawMessage(`{"data":null}`))
			} else if target := os.Getenv("AGENTD_CODEX_PROBE_PID"); target != "" {
				if err := os.WriteFile(target, []byte(fmt.Sprint(os.Getpid())), 0o600); err != nil {
					s.t.Fatal(err)
				}
			}
		default:
			return false
		}
	default:
		return false
	}
	return true
}

func TestCodexCatalog(t *testing.T) {
	const (
		available = pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
		partial   = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL
		failed    = pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED
		invalid   = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_INVALID_RESPONSE
		request   = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED
		truncated = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TRUNCATED
	)
	for _, tc := range []struct {
		scenario string
		state    pb.ModelCatalogState
		issue    pb.ModelCatalogIssue
		models   int
	}{
		{"online", available, 0, 2},
		{"unauthenticated", available, 0, 2},
		{"catalog-account-error", available, 0, 2},
		{"catalog-account-missing", available, 0, 2},
		{"initialize-error", failed, pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_HANDSHAKE_FAILED, 0},
		{"catalog-unsupported", pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSUPPORTED, 0, 0},
		{"catalog-empty", pb.ModelCatalogState_MODEL_CATALOG_STATE_EMPTY, 0, 0},
		{"catalog-invalid", failed, invalid, 0},
		{"catalog-null", failed, invalid, 0},
		{"catalog-missing", failed, invalid, 0},
		{"catalog-no-result", failed, invalid, 0},
		{"catalog-bad-ids", failed, invalid, 0},
		{"catalog-mixed", partial, invalid, 2},
		{"catalog-invalid-cursor", partial, invalid, 1},
		{"catalog-rejected", failed, request, 0},
		{"catalog-config-only", failed, request, 0},
		{"catalog-interrupted", partial, request, 1},
		{"catalog-late-invalid", partial, invalid, 1},
		{"catalog-cycle", partial, truncated, 2},
		{"catalog-page-limit", partial, truncated, 16},
		{"catalog-complete-at-limit", available, 0, 16},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			desc, err := fakeDriver(t, tc.scenario).Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_MODELS)
			if err != nil || desc.GetModelCatalogState() != tc.state || desc.GetModelCatalogIssue() != tc.issue || len(desc.GetModels()) != tc.models {
				t.Fatalf("state=%s issue=%s models=%d err=%v", desc.GetModelCatalogState(), desc.GetModelCatalogIssue(), len(desc.GetModels()), err)
			}
			auth := pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
			switch tc.scenario {
			case "initialize-error", "catalog-account-error", "catalog-account-missing":
				auth = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
			case "unauthenticated":
				auth = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
			case "catalog-config-only":
				if desc.GetDefaultModel() != "configured" {
					t.Fatal("lost independent default")
				}
			case "catalog-mixed":
				if desc.Models[0].Id != "one" || desc.Models[1].Id != "two" {
					t.Fatal("invalid record affected valid siblings")
				}
			case "catalog-cycle", "catalog-interrupted", "catalog-late-invalid":
				if desc.GetDefaultModel() != "one" || !desc.Models[0].GetIsDefault() {
					t.Fatal("lost first page default")
				}
			}
			if desc.GetAuthState() != auth || desc.GetAuthenticated() != (auth == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED) ||
				(desc.GetProbeError() != "") != (auth == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED) ||
				strings.Contains(desc.String(), "raw-secret") {
				t.Fatalf("wrong independent account result: %s", desc.GetAuthState())
			}
		})
	}
}

func TestCodexCatalogNotProbed(t *testing.T) {
	for _, level := range []pb.ProbeLevel{pb.ProbeLevel_PROBE_LEVEL_LOCAL, pb.ProbeLevel_PROBE_LEVEL_ACCOUNT, pb.ProbeLevel_PROBE_LEVEL_MODELS} {
		driver := fakeDriver(t, "online")
		if level == pb.ProbeLevel_PROBE_LEVEL_MODELS {
			driver = New(filepath.Join(t.TempDir(), "absent"))
		}
		got, err := driver.Probe(t.Context(), level)
		if err != nil || got.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED || got.GetModelCatalogIssue() != 0 {
			t.Fatalf("%v reported a catalog: %v %v", level, got, err)
		}
	}
}

func TestCodexCatalogShortBudget(t *testing.T) {
	for _, scenario := range []string{"catalog-account-stall", "catalog-timeout", "catalog-first-timeout", "catalog-config-stall"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			d, err := fakeDriver(t, scenario).Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS)
			if err != nil || ctx.Err() != nil {
				t.Fatalf("no time for cleanup: %v, %v", err, ctx.Err())
			}
			switch scenario {
			case "catalog-config-stall":
				if !d.GetAuthenticated() || len(d.GetModels()) != 2 || d.GetDefaultModel() != "model" || d.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE {
					t.Fatal("optional configuration stalled a complete catalog")
				}
			case "catalog-first-timeout":
				if !d.GetAuthenticated() || len(d.GetModels()) != 0 || d.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED || d.GetModelCatalogIssue() != pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT {
					t.Fatal("first page timeout masked the verified account or reported an empty list")
				}
			case "catalog-account-stall":
				if d.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED || len(d.GetModels()) != 2 || d.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE {
					t.Fatal("slow account lost catalog")
				}
			case "catalog-timeout":
				if !d.GetAuthenticated() || len(d.GetModels()) != 1 || d.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL ||
					d.GetModelCatalogIssue() != pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT || d.GetDefaultModel() != "one" {
					t.Fatal("timeout discarded a successful page or account")
				}
			}
		})
	}
}

func TestCatalogPriority(t *testing.T) {
	result := catalogResult{seen: make(map[string]bool)}
	for _, tc := range []struct {
		raw  string
		want bool
	}{
		{`{"id":"a","serviceTiers":[{"id":"priority"}]}`, true},
		{`{"id":"b","additionalSpeedTiers":["fast"]}`, true},
		{`{"id":"c","serviceTiers":[{"id":"flex"}],"additionalSpeedTiers":["fast"]}`, false},
		{`{"id":"d"}`, false},
	} {
		if !result.add(json.RawMessage(tc.raw)) || result.models[len(result.models)-1].GetSupportsPriority() != tc.want {
			t.Fatal(tc.raw)
		}
	}
}

func TestCodexCatalogOnlySkipsAccountAndQuota(t *testing.T) {
	for _, scenario := range []string{"catalog-account-error", "quota-rpc", "online"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := spi.WithCatalogOnly(t.Context())
			d, err := fakeDriver(t, scenario).Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS)
			if err != nil || d.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED || d.GetAccountLabel() != "" || d.GetAuthenticated() || len(d.GetQuotaWindows()) > 0 || d.GetProbeError() != "" {
				t.Fatalf("catalog depended on account lookup: %v auth=%v", err, d.GetAuthState())
			}
			if len(d.GetModels()) != 2 || d.GetDefaultModel() == "" || d.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE {
				t.Fatalf("lost catalog metadata: %v", d.GetModelCatalogState())
			}
		})
	}
}

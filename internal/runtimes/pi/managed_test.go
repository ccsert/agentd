package pi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestPiManagedFakeProcess(t *testing.T) {
	for _, scenario := range []string{"managed-mcp", "managed-missing-ready"} {
		t.Run(scenario, func(t *testing.T) {
			d := fakeDriver(t, scenario)
			scratch, store, workdir := t.TempDir(), t.TempDir(), t.TempDir()
			t.Setenv("AGENTD_TEST_PI_STORE", filepath.Join(store, "pi"))
			t.Setenv("AGENTD_TEST_PI_SCRATCH", filepath.Join(scratch, "runtime-cfg"))
			t.Setenv("NODE_OPTIONS", "--synthetic-option")
			host := &providerHost{}
			spec := &pb.RunSpec{UserConfigurationMode: "exclude", Prompt: "managed fixture"}
			if scenario == "managed-mcp" {
				spec.McpServers = []*pb.McpServerSpec{
					{Name: "one", Transport: "stdio", Command: "stdio-command", Args: []string{"!literal", "$VARIABLE"},
						Env: map[string]string{"PRIVATE": piTestLiteral, "EMPTY": ""}, AllowedTools: []string{"echo.$literal"}},
					{Name: "two", Transport: "http", Endpoint: "http://127.0.0.1:1234/mcp", BearerToken: piTestBearer},
				}
			}
			s, err := d.OpenSession(t.Context(), spi.OpenRequest{
				Spec: spec, ScratchDir: scratch, SessionStoreDir: store, ResolvedWorkdir: workdir, Host: host,
			})
			if scenario == "managed-mcp" {
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close(context.Background(), true)
				consumeTestTurn(t, t.Context(), s, nil)
				s.Close(t.Context(), false)
				if !slices.Contains(host.secrets, piTestLiteral) || !slices.Contains(host.secrets, piTestBearer) {
					t.Fatal("MCP credentials did not reach the host redactor")
				}
			} else {
				var startup *spi.StartupError
				if s != nil || !errors.As(err, &startup) ||
					!strings.Contains(err.Error(), "confirm the managed extension protocol") {
					t.Fatalf("open without readiness: %v, %v", s, err)
				}
			}
			if files, err := os.ReadDir(filepath.Join(scratch, "runtime-cfg")); err != nil || len(files) != 0 {
				t.Fatalf("managed configuration survived close: %v, %v", files, err)
			}
		})
	}
}

func TestPiMCPRejectsUnsafeOptions(t *testing.T) {
	for _, tc := range []struct {
		name, mode, reason string
		servers            []*pb.McpServerSpec
	}{
		{"legacy-sse", "", "legacy SSE", []*pb.McpServerSpec{{Name: "fixture", Transport: "sse"}}},
		{"wildcard", "", "exact toolExposure", []*pb.McpServerSpec{{Name: "fixture", Transport: "stdio", Command: "fixture", AllowedTools: []string{"echo*"}}}},
		{"ambiguous-server", "", "normalized namespace", []*pb.McpServerSpec{
			{Name: "a-b", Transport: "stdio", Command: "fixture"}, {Name: "a_b", Transport: "stdio", Command: "fixture"},
		}},
		{"unrestricted-include", "include", "private agent directory",
			[]*pb.McpServerSpec{{Name: "fixture", Transport: "stdio", Command: "fixture"}}},
		{"allowlist-include", "include", "arbitrary extensions",
			[]*pb.McpServerSpec{{Name: "fixture", Transport: "stdio", Command: "fixture", AllowedTools: []string{"echo"}}}},
		{"locked-include", "include", "arbitrary extensions",
			[]*pb.McpServerSpec{{Name: "fixture", Transport: "stdio", Command: "fixture", Locked: true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := New(filepath.Join(t.TempDir(), "missing"))
			scratch := t.TempDir()
			s, err := d.OpenSession(t.Context(), spi.OpenRequest{ScratchDir: scratch, Spec: &pb.RunSpec{
				UserConfigurationMode: tc.mode, McpServers: tc.servers,
			}})
			var startup *spi.StartupError
			if s != nil || !errors.As(err, &startup) || startup.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION ||
				!strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("open = %v, %v", s, err)
			}
			files, _ := os.ReadDir(filepath.Join(scratch, "runtime-cfg"))
			if len(files) > 0 {
				t.Fatal("setup failure left private configuration")
			}
		})
	}
}

func TestPiInteractionsConcurrent(t *testing.T) {
	s := openFake(t, "managed-concurrent", &pb.RunSpec{ApprovalMode: "ask", Prompt: "host interactions"})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	first := nextTestInteraction(t, ctx, s)
	second := nextTestInteraction(t, ctx, s)
	if first.GetRequestId() == second.GetRequestId() || first.GetKind() != "approval" ||
		second.GetKind() != "question" || !second.GetAllowFreeText() ||
		!strings.Contains(first.GetPrompt(), "Allow fixture?") {
		t.Fatalf("bad dialog descriptors: %v, %v", first, second)
	}
	done := make(chan error, 3)
	for _, answer := range []*pb.AnswerInteractionCommand{
		{RequestId: first.GetRequestId(), Approved: true},
		{RequestId: first.GetRequestId(), Approved: true},
		{RequestId: second.GetRequestId(), AnswerText: "fixture answer"},
	} {
		go func() { done <- s.AnswerInteraction(ctx, answer) }()
	}
	errorsSeen := 0
	for range 3 {
		if err := <-done; err != nil {
			errorsSeen++
		}
	}
	if errorsSeen != 1 {
		t.Fatalf("expected one rejected duplicate, got %d", errorsSeen)
	}
	turn := consumeTestTurn(t, ctx, s, nil)
	if turn.resolved != 2 || turn.requests != 0 {
		t.Fatalf("bad interaction records: %+v", turn)
	}
}

func TestPiInteractionTerminalPaths(t *testing.T) {
	for _, tc := range []struct {
		mode   string
		action func(t *testing.T, s spi.RuntimeSession)
		want   string
	}{
		{"managed-abort", func(t *testing.T, s spi.RuntimeSession) {
			if err := s.Abort(t.Context(), "fixture"); err != nil {
				t.Fatal(err)
			}
		}, "closed"},
		{"managed-eof", func(*testing.T, spi.RuntimeSession) {}, "closed"},
		{"managed-close", func(t *testing.T, s spi.RuntimeSession) { s.Close(t.Context(), true) }, "closed"},
		{"managed-timeout", func(*testing.T, spi.RuntimeSession) {}, "timed out"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			s := openFake(t, tc.mode, &pb.RunSpec{ApprovalMode: "ask", Prompt: "pending interaction"})
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			pending := nextTestInteraction(t, ctx, s)
			tc.action(t, s)
			for {
				select {
				case record, ok := <-s.Events():
					if !ok {
						t.Fatal("end of stream without an interaction resolution")
					}
					ev := record.GetControlEvent()
					if ev.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED {
						continue
					}
					if ev.GetInteraction().GetRequestId() != pending.GetRequestId() || !strings.Contains(ev.GetMessage(), tc.want) {
						t.Fatalf("bad resolution: %v", ev)
					}
					if err := s.AnswerInteraction(ctx, &pb.AnswerInteractionCommand{RequestId: pending.GetRequestId(), Approved: true}); err == nil {
						t.Fatal("accepted a late approval")
					}
					return
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
		})
	}
}

func nextTestInteraction(t *testing.T, ctx context.Context, s spi.RuntimeSession) *pb.InteractionRequest {
	t.Helper()
	for {
		select {
		case record, ok := <-s.Events():
			if !ok {
				t.Fatal("end of stream without an interaction")
			}
			if ev := record.GetControlEvent(); ev.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED {
				return ev.GetInteraction()
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func fakeManagedProcess(t *testing.T, scenario string, args []string) {
	t.Helper()
	agentArg := slices.Index(args, "--agent-dir")
	if agentArg < 0 || agentArg+1 >= len(args) {
		t.Fatalf("no --agent-dir in %v", args)
	}
	dir := args[agentArg+1]
	data, err := os.ReadFile(filepath.Join(dir, "policy.json"))
	var policy managedPolicy
	if err != nil || json.Unmarshal(data, &policy) != nil || policy.Token == "" {
		t.Fatalf("invalid managed policy: %v", err)
	}
	if scenario == "managed-mcp" || scenario == "managed-missing-ready" {
		verifyManagedArgs(t, scenario, args, dir)
	}
	if scenario != "managed-missing-ready" {
		fmt.Printf("{\"type\":\"extension_ui_request\",\"method\":\"setStatus\",\"statusKey\":%q,\"statusText\":%q}\n", managedProtocol, policy.Token)
	}
	lines := bufio.NewScanner(os.Stdin)
	responses := 0
	for lines.Scan() {
		var req request
		if json.Unmarshal(lines.Bytes(), &req) != nil || req.ID == "" {
			os.Exit(20)
		}
		switch req.Type {
		case "get_state":
			fakeReply(req, `{"sessionId":"managed-fixture"}`, "")
			if scenario == "managed-missing-ready" {
				os.Exit(0)
			}
		case "prompt":
			fakeReply(req, `{"disposition":"started"}`, "")
			fmt.Println(`{"type":"agent_start"}`)
			switch scenario {
			case "managed-mcp":
				fmt.Println(`{"type":"agent_settled"}`)
			case "managed-concurrent":
				fmt.Println(`{"type":"extension_ui_request","id":"wire-1","method":"confirm","title":"Allow fixture?"}`)
				fmt.Println(`{"type":"extension_ui_request","id":"wire-2","method":"input","title":"Provide a value"}`)
				fmt.Println(`{"type":"extension_ui_request","id":"wire-1","method":"confirm","title":"Duplicate"}`)
			case "managed-timeout":
				fmt.Println(`{"type":"extension_ui_request","id":"wire-timeout","method":"confirm","timeout":25}`)
			default:
				fmt.Println(`{"type":"extension_ui_request","id":"wire-1","method":"confirm"}`)
				if scenario == "managed-eof" {
					os.Exit(0)
				}
			}
		case "extension_ui_response":
			switch req.ID {
			case "wire-1":
				if req.Confirmed == nil || !*req.Confirmed {
					os.Exit(21)
				}
			case "wire-2":
				if req.Value == nil || *req.Value != "fixture answer" {
					os.Exit(22)
				}
			case "wire-timeout":
				if !req.Cancelled {
					os.Exit(23)
				}
				fmt.Println(`{"type":"agent_settled"}`)
			default:
				os.Exit(24)
			}
			responses++
			if responses == 2 {
				fmt.Println(`{"type":"agent_settled"}`)
			}
		case "abort":
			fakeReply(req, "", "")
			fmt.Println(`{"type":"agent_settled","aborted":true}`)
		default:
			os.Exit(25)
		}
	}
	os.Exit(0)
}

func verifyManagedArgs(t *testing.T, scenario string, args []string, dir string) {
	t.Helper()
	store := os.Getenv("AGENTD_TEST_PI_STORE")
	root := os.Getenv("AGENTD_TEST_PI_SCRATCH")
	want := []string{"--mode", "rpc", "--session-dir", store, "--agent-dir", dir,
		"--no-approve", "--no-extensions", "--no-skills", "--no-context-files", "--no-prompt-templates", "--no-themes",
		"-e", filepath.Join(dir, "managed.ts")}
	modes := map[string]os.FileMode{dir: 0700, root: 0700, filepath.Join(dir, "policy.json"): 0600, filepath.Join(dir, "managed.ts"): 0600}
	if scenario == "managed-mcp" {
		want = append(want, "-e", "builtin:mcp", "-e", "builtin:codemode")
		path := filepath.Join(dir, "mcp.json")
		modes[path] = 0600
		raw, err := os.ReadFile(path)
		var config mcpConfig
		if err != nil || json.Unmarshal(raw, &config) != nil ||
			strings.Contains(string(raw), piTestLiteral) || strings.Contains(string(raw), piTestBearer) {
			t.Fatalf("invalid or non-private MCP config: %v", err)
		}
		stdio, http := config.Servers["one"], config.Servers["two"]
		if stdio.Command != "stdio-command" || !slices.Equal(stdio.Args, []string{"!literal", "$VARIABLE"}) ||
			stdio.Exposure != "hidden" || stdio.ToolExposure["echo.$literal"] != "direct" ||
			stdio.Env["PRIVATE"] != "${AGENTD_PI_MCP_1_1}" || len(stdio.Env) != 4 ||
			stdio.Env["EMPTY"] != "" || stdio.Env["AGENTD_PI_MCP_1_1"] != "" || stdio.Env["AGENTD_PI_MCP_2_1"] != "" ||
			os.Getenv("AGENTD_PI_MCP_1_1") != piTestLiteral ||
			http.Type != "streamable-http" || http.URL != "http://127.0.0.1:1234/mcp" ||
			http.Headers["Authorization"] != "Bearer ${AGENTD_PI_MCP_2_1}" || os.Getenv("AGENTD_PI_MCP_2_1") != piTestBearer {
			t.Fatal("MCP child configuration did not match projection")
		}
	} else {
		want = append(want, "--no-mcp")
	}
	if !slices.Equal(args, want) || filepath.Dir(dir) != root || os.Getenv("NODE_OPTIONS") != "" {
		t.Fatalf("wrong isolation flags or process environment: %v", args)
	}
	if _, err := os.Lstat(filepath.Join(dir, "auth.json")); !os.IsNotExist(err) {
		t.Fatalf("copied or linked host login file: %v", err)
	}
	for path, mode := range modes {
		info, err := os.Stat(path)
		if err != nil || (runtime.GOOS != "windows" && info.Mode().Perm() != mode) {
			t.Fatalf("mode %s: %v, %v", path, info, err)
		}
	}
}

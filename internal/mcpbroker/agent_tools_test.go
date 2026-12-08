package mcpbroker

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type providerCall struct {
	tool, requester, target, commandID, content string
	limit                                       int
	includePatch                                bool
}

type recordingProvider struct {
	calls chan providerCall
}

func (p recordingProvider) SelfContext(_ context.Context, runID string) (*pb.RunSummary, error) {
	p.calls <- providerCall{tool: "self", requester: runID}
	return &pb.RunSummary{RunId: runID, WorkspaceGroup: "group"}, nil
}

func (p recordingProvider) ListSiblings(_ context.Context, runID string, limit int) (*pb.ListSiblingRunsResponse, error) {
	p.calls <- providerCall{tool: "list", requester: runID, limit: limit}
	return &pb.ListSiblingRunsResponse{WorkspaceGroup: "group", Siblings: []*pb.SiblingRunInfo{{RunId: "peer"}}}, nil
}

func (p recordingProvider) SiblingDiff(_ context.Context, runID, target string, includePatch bool, maxBytes int) (*pb.GetRunDiffResponse, error) {
	p.calls <- providerCall{tool: "diff", requester: runID, target: target, limit: maxBytes, includePatch: includePatch}
	return &pb.GetRunDiffResponse{RunId: target, Dirty: true, Patch: "+line"}, nil
}

func (p recordingProvider) ReadSiblingTail(_ context.Context, runID, target string, limit int) ([]*pb.RecordEnvelope, error) {
	p.calls <- providerCall{tool: "tail", requester: runID, target: target, limit: limit}
	if limit == 1 {
		return nil, nil
	}
	return []*pb.RecordEnvelope{{RunId: target, Seq: 17}, {RunId: target, Seq: 18}}, nil
}

func (p recordingProvider) MessageSibling(_ context.Context, runID, target, commandID, content string) (*pb.CommandResult, error) {
	p.calls <- providerCall{tool: "message", requester: runID, target: target, commandID: commandID, content: content}
	return &pb.CommandResult{RunId: target, CommandId: commandID, Accepted: true}, nil
}

type bearerTransport string

func (token bearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+string(token))
	return http.DefaultTransport.RoundTrip(req)
}

func TestAgentTools(t *testing.T) {
	for _, tc := range []struct {
		name       string
		visibility pb.AgentVisibility
	}{
		{"readonly", pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY},
		{"collaborate", pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_COLLABORATE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			provider := recordingProvider{calls: make(chan providerCall, 20)}
			broker, err := NewAgentBrokerFactory().Open(ctx, "self", "group", tc.visibility, provider)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := broker.Close(ctx); err != nil {
					t.Error(err)
				}
			}()
			spec := broker.MCPServer()
			if spec.Name != "agentd-host" || spec.Transport != "http" || !spec.Optional || spec.BearerToken == "" {
				t.Fatalf("unexpected MCP spec metadata: name=%q transport=%q optional=%v", spec.Name, spec.Transport, spec.Optional)
			}
			client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
			session, err := client.Connect(ctx, &mcp.StreamableClientTransport{
				Endpoint:   spec.Endpoint,
				MaxRetries: -1,
				HTTPClient: &http.Client{Transport: bearerTransport(spec.BearerToken)},
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()

			list, err := session.ListTools(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, tool := range list.Tools {
				names = append(names, tool.Name)
			}
			want := []string{"agentd_list_siblings", "agentd_read_sibling_tail", "agentd_self_context", "agentd_sibling_diff"}
			if tc.name == "collaborate" {
				want = append(want, "agentd_message_sibling")
			}
			slices.Sort(names)
			slices.Sort(want)
			if !slices.Equal(names, want) {
				t.Fatalf("tools = %v, want %v", names, want)
			}

			call := func(name string, args any, wantError bool) string {
				t.Helper()
				result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				if result.IsError != wantError || len(result.Content) != 1 {
					t.Fatalf("%s: unexpected result %+v", name, result)
				}
				content, ok := result.Content[0].(*mcp.TextContent)
				if !ok {
					t.Fatalf("%s: unexpected content %T", name, result.Content[0])
				}
				return content.Text
			}
			expectCall := func(want providerCall) {
				t.Helper()
				want.requester = "self"
				select {
				case got := <-provider.calls:
					if got != want {
						t.Fatalf("provider call = %+v, want %+v", got, want)
					}
				default:
					t.Fatalf("missing provider call %+v", want)
				}
			}

			assertProto(t, call("agentd_self_context", nil, false), &pb.RunSummary{}, &pb.RunSummary{RunId: "self", WorkspaceGroup: "group"})
			expectCall(providerCall{tool: "self"})
			assertProto(t, call("agentd_list_siblings", listSiblingsInput{Limit: 7}, false), &pb.ListSiblingRunsResponse{},
				&pb.ListSiblingRunsResponse{WorkspaceGroup: "group", Siblings: []*pb.SiblingRunInfo{{RunId: "peer"}}})
			expectCall(providerCall{tool: "list", limit: 7})
			assertProto(t, call("agentd_sibling_diff", siblingDiffInput{TargetRunID: "peer", IncludePatch: true, MaxPatchBytes: 900}, false), &pb.GetRunDiffResponse{},
				&pb.GetRunDiffResponse{RunId: "peer", Dirty: true, Patch: "+line"})
			expectCall(providerCall{tool: "diff", target: "peer", limit: 900, includePatch: true})
			var records []json.RawMessage
			tail := call("agentd_read_sibling_tail", siblingTailInput{TargetRunID: "peer", Limit: 3}, false)
			if err := json.Unmarshal([]byte(tail), &records); err != nil || len(records) != 2 {
				t.Fatalf("tail = %q, error = %v", tail, err)
			}
			for i, record := range records {
				assertProto(t, string(record), &pb.RecordEnvelope{}, &pb.RecordEnvelope{RunId: "peer", Seq: uint64(17 + i)})
			}
			expectCall(providerCall{tool: "tail", target: "peer", limit: 3})
			if tail := call("agentd_read_sibling_tail", siblingTailInput{TargetRunID: "peer", Limit: 1}, false); tail != "[]" {
				t.Fatalf("empty tail = %q", tail)
			}
			expectCall(providerCall{tool: "tail", target: "peer", limit: 1})
			call("agentd_sibling_diff", siblingDiffInput{}, true)
			call("agentd_read_sibling_tail", siblingTailInput{}, true)

			if tc.name == "collaborate" {
				call("agentd_message_sibling", messageSiblingInput{Content: "hello"}, true)
				call("agentd_message_sibling", messageSiblingInput{TargetRunID: "peer"}, true)
				for _, id := range []string{"explicit-id", ""} {
					output := call("agentd_message_sibling", messageSiblingInput{TargetRunID: "peer", Content: "hello", CommandID: id}, false)
					if id == "" {
						var result pb.CommandResult
						if err := protojson.Unmarshal([]byte(output), &result); err != nil {
							t.Fatal(err)
						}
						id = result.CommandId
						if parsed, err := uuid.Parse(id); err != nil || parsed.Version() != 7 {
							t.Fatalf("generated command ID is not a UUIDv7: %q", id)
						}
					}
					assertProto(t, output, &pb.CommandResult{}, &pb.CommandResult{RunId: "peer", CommandId: id, Accepted: true})
					expectCall(providerCall{tool: "message", target: "peer", commandID: id, content: "hello"})
				}
			}
			select {
			case got := <-provider.calls:
				t.Fatalf("unexpected provider call %+v", got)
			default:
			}
			if err := broker.Close(ctx); err != nil {
				t.Fatalf("close with connected client: %v", err)
			}
		})
	}
}

func assertProto(t *testing.T, output string, got, want proto.Message) {
	t.Helper()
	if err := protojson.Unmarshal([]byte(output), got); err != nil {
		t.Fatalf("invalid ProtoJSON %q: %v", output, err)
	}
	if !proto.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestAgentBrokerSecurityAndClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	factory := NewAgentBrokerFactory()
	session, err := factory.Open(ctx, "self", "group", pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY, recordingProvider{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close(ctx)
	other, err := factory.Open(ctx, "peer", "group", pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY, recordingProvider{})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close(ctx)
	spec := session.MCPServer()
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	for _, tc := range []struct {
		name, authorization, origin string
		status                      int
	}{
		{"missing", "", "", http.StatusUnauthorized},
		{"wrong", "Bearer wrong", "", http.StatusUnauthorized},
		{"raw-token", spec.BearerToken, "", http.StatusUnauthorized},
		{"other-run-token", "Bearer " + other.MCPServer().BearerToken, "", http.StatusUnauthorized},
		{"foreign-origin", "Bearer " + spec.BearerToken, "https://evil.example", http.StatusForbidden},
		{"lookalike-origin", "Bearer " + spec.BearerToken, "http://localhost.evil.example", http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, spec.Endpoint, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", tc.authorization)
			req.Header.Set("Origin", tc.origin)
			res, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			if res.StatusCode != tc.status {
				t.Fatalf("status = %d, want %d", res.StatusCode, tc.status)
			}
		})
	}

	var closers sync.WaitGroup
	for range 2 {
		closers.Go(func() {
			if err := session.Close(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	closers.Wait()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, spec.Endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.Do(req)
	if err == nil {
		res.Body.Close()
		t.Fatalf("closed broker still responded with status %d", res.StatusCode)
	}
	if ctx.Err() != nil {
		t.Fatalf("listener check timed out: %v", ctx.Err())
	}
}

func TestBrokerRejectsOversizedRequest(t *testing.T) {
	broker, err := Start("size-limit", "1", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close(t.Context())
	for _, chunked := range []bool{false, true} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, broker.Endpoint(), strings.NewReader(strings.Repeat(" ", (1<<20)+1)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+broker.BearerToken())
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		if chunked {
			req.ContentLength = -1
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusRequestEntityTooLarge {
			t.Errorf("chunked=%v: HTTP %d", chunked, resp.StatusCode)
		}
	}
}

package mcpbroker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestWarmBridgeRotatesCredentialsAndRejectsIdleCalls(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var a, b atomic.Int32
	blocked := make(chan struct{})
	upstream := func(token, label string, count *atomic.Int32) *httptest.Server {
		m := mcp.NewServer(&mcp.Implementation{Name: "test", Version: "1"}, nil)
		mcp.AddTool(m, &mcp.Tool{Name: "read", Description: "test tool"}, func(ctx context.Context, req *mcp.CallToolRequest, in struct {
			Wait bool `json:"wait"`
		}) (*mcp.CallToolResult, any, error) { count.Add(1); if in.Wait {
			close(blocked)
			<-ctx.Done()
			return nil, nil, ctx.Err()
		}; return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: label}}}, nil, nil })
		handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return m }, nil)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+token {
				http.Error(w, "wrong auth", 401)
				return
			}
			handler.ServeHTTP(w, r)
		}))
		t.Cleanup(server.Close)
		return server
	}
	one := upstream("first-runtime-credential", "first", &a)
	two := upstream("second-runtime-credential", "second", &b)
	specs := func(s *httptest.Server, token string) []*pb.McpServerSpec {
		return []*pb.McpServerSpec{{Name: "locked", Transport: "http", Endpoint: s.URL, BearerToken: token, Locked: true}}
	}
	bridge, err := OpenWarmMCPBridge(ctx, specs(one, "first-runtime-credential"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bridge.Close(context.Background()) })
	server := bridge.Servers()[0]
	if server.GetBearerToken() == "first-runtime-credential" || server.GetEndpoint() == one.URL {
		t.Fatal("upstream MCP exposed to runtime")
	}
	client, err := mcp.NewClient(&mcp.Implementation{Name: "client", Version: "1"}, nil).Connect(ctx,
		&mcp.StreamableClientTransport{Endpoint: server.GetEndpoint(), HTTPClient: &http.Client{
			Transport: &warmCredentialTransport{active: true, token: server.GetBearerToken()},
		}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	call := func(wait bool) (*mcp.CallToolResult, error) {
		return client.CallTool(ctx, &mcp.CallToolParams{Name: "read", Arguments: map[string]bool{"wait": wait}})
	}
	verify := func(want string) {
		t.Helper()
		res, err := call(false)
		if err != nil || len(res.Content) != 1 {
			t.Fatalf("call %q: %v %v", want, res, err)
		}
		if got := res.Content[0].(*mcp.TextContent).Text; got != want {
			t.Fatalf("call got %q, want %q", got, want)
		}
	}
	verify("first")
	inFlight := make(chan error, 1)
	go func() { _, err := call(true); inFlight <- err }()
	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	bridge.Revoke()
	if res, err := call(false); err == nil && !res.IsError {
		t.Fatal("idle bridge forwarded a tool call")
	}
	select {
	case err := <-inFlight:
		if err == nil {
			t.Fatal("in-flight request succeeded after revocation")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := bridge.Activate(ctx, specs(two, "second-runtime-credential")); err != nil {
		t.Fatal(err)
	}
	verify("second")
	if a.Load() != 2 || b.Load() != 1 {
		t.Fatalf("upstream calls: first=%d second=%d", a.Load(), b.Load())
	}
}

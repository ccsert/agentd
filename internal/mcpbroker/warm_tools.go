package mcpbroker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sort"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/protobuf/proto"
)

// ToolApproval runs after discovery but before each upstream tools/call.
// It must approve this exact server, tool and input, without persisting grants.
type ToolApproval func(ctx context.Context, server, tool string, args json.RawMessage) bool

type warmBridge struct {
	approve    ToolApproval
	gate       sync.RWMutex
	forwarding bool
	slots      []*warmToolSlot
	servers    []*pb.McpServerSpec
}

type warmToolSlot struct {
	name    string
	bridge  *warmBridge
	mu      sync.RWMutex
	active  *warmToolRun
	catalog []byte
	broker  *Broker
}

type warmToolRun struct {
	client    *mcp.ClientSession
	transport *warmCredentialTransport
	cancel    context.CancelFunc
	done      <-chan struct{}
}

type warmCredentialTransport struct {
	mu     sync.RWMutex
	token  string
	active bool
}

func (t *warmCredentialTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.mu.RLock()
	active, token := t.active, t.token
	t.mu.RUnlock()
	if !active {
		return nil, errors.New("MCP run credentials were revoked")
	}
	req = req.Clone(req.Context())
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return http.DefaultTransport.RoundTrip(req)
}

func OpenWarmMCPBridge(ctx context.Context, servers []*pb.McpServerSpec) (spi.WarmMCPBridge, error) {
	return openToolBridge(ctx, servers, nil)
}

// OpenApprovalBridge exposes a tool catalog through a private loopback endpoint.
// Credentials and permission decisions never become part of the tool catalog.
func OpenApprovalBridge(ctx context.Context, server *pb.McpServerSpec, approve ToolApproval) (spi.WarmMCPBridge, error) {
	if approve == nil || server.GetTransport() != "http" {
		return nil, errors.New("HTTP MCP approval requires a host callback")
	}
	return openToolBridge(ctx, []*pb.McpServerSpec{server}, approve)
}

func openToolBridge(ctx context.Context, servers []*pb.McpServerSpec, approve ToolApproval) (spi.WarmMCPBridge, error) {
	b := &warmBridge{approve: approve}
	for _, spec := range servers {
		slot := &warmToolSlot{bridge: b, name: spec.GetName()}
		b.slots = append(b.slots, slot)
		tools, err := slot.connect(ctx, spec)
		if err == nil {
			slot.broker, err = startBroker(spec.GetName(), "1", func(srv *mcp.Server) {
				for _, tool := range tools {
					srv.AddTool(tool, slot.call)
				}
			}, 20*time.Minute)
		}
		if err != nil {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer cancel()
			_ = b.Close(cleanup)
			return nil, err
		}
		local := proto.CloneOf(spec)
		local.Endpoint, local.BearerToken = slot.broker.Endpoint(), slot.broker.BearerToken()
		b.servers = append(b.servers, local)
	}
	b.setForwarding(true)
	return b, nil
}

func (s *warmToolSlot) connect(ctx context.Context, spec *pb.McpServerSpec) ([]*mcp.Tool, error) {
	endpoint, err := url.Parse(spec.GetEndpoint())
	if err != nil || endpoint.Host == "" || endpoint.User != nil || (endpoint.Scheme != "https" && endpoint.Scheme != "http") {
		return nil, errors.New("unsupported warm MCP endpoint")
	}
	ctx, timeout := context.WithTimeout(ctx, 4*time.Second)
	defer timeout()
	runCtx, cancel := context.WithCancel(context.Background())
	creds := &warmCredentialTransport{active: true, token: spec.GetBearerToken()}
	run := &warmToolRun{transport: creds, cancel: cancel, done: runCtx.Done()}
	installed := false
	defer func() {
		if !installed {
			run.revoke()
		}
	}()
	client := mcp.NewClient(&mcp.Implementation{Name: "agentd", Version: "1"}, nil)
	run.client, err = client.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: spec.GetEndpoint(), HTTPClient: &http.Client{
			Transport: creds, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil)
	if err != nil {
		return nil, errors.New("could not connect warm MCP upstream")
	}
	caps := run.client.InitializeResult().Capabilities
	if caps == nil || caps.Tools == nil {
		return nil, errors.New("MCP upstream does not advertise tools")
	}
	// A single-session approval bridge exports only tools. Warm sessions
	// must still refuse capabilities that cannot be safely rotated.
	if s.bridge.approve == nil && (caps.Resources != nil || caps.Prompts != nil || caps.Completions != nil) {
		return nil, errors.New("warm MCP requires a tool-only upstream")
	}
	var tools []*mcp.Tool
	for tool, err := range run.client.Tools(ctx, nil) {
		if err != nil || len(tools) >= 512 {
			return nil, errors.New("could not read bounded warm MCP tool catalog")
		}
		tools = append(tools, tool)
	}
	sort.Slice(tools, func(i, j int) bool { return tools[i].Name < tools[j].Name })
	catalog, err := json.Marshal(tools)
	token := spec.GetBearerToken()
	if err != nil || len(catalog) > 1<<20 || (token != "" && bytes.Contains(catalog, []byte(token))) {
		return nil, errors.New("invalid warm MCP tool catalog")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.catalog != nil && !bytes.Equal(s.catalog, catalog) {
		return nil, errors.New("warm MCP tool catalog changed")
	}
	s.catalog, s.active = catalog, run
	installed = true
	return tools, nil
}

func (s *warmToolSlot) call(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	s.bridge.gate.RLock()
	s.mu.RLock()
	run, forwarding := s.active, s.bridge.forwarding
	s.mu.RUnlock()
	s.bridge.gate.RUnlock()
	if !forwarding || run == nil {
		return nil, errors.New("no active MCP run")
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(warmRunSignal{run.done}, cancel)
	defer stop()
	defer cancel()
	if approve := s.bridge.approve; approve != nil {
		if !approve(ctx, s.name, req.Params.Name, req.Params.Arguments) || ctx.Err() != nil {
			return nil, errors.New("MCP tool call declined by host")
		}
	}
	result, err := run.client.CallTool(ctx, &mcp.CallToolParams{Name: req.Params.Name, Arguments: req.Params.Arguments})
	select {
	case <-run.done:
		return nil, errors.New("MCP run ended")
	default:
	}
	if err != nil {
		return nil, errors.New("upstream MCP tool call failed")
	}
	return result, nil
}

func (r *warmToolRun) revoke() {
	r.disable()
	r.close()
}

func (r *warmToolRun) disable() {
	r.transport.mu.Lock()
	r.transport.active, r.transport.token = false, ""
	r.cancel()
	r.transport.mu.Unlock()
}

func (r *warmToolRun) close() {
	if r.client != nil {
		_ = r.client.Close()
	}
}

type warmRunSignal struct{ done <-chan struct{} }

func (c warmRunSignal) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c warmRunSignal) Done() <-chan struct{}       { return c.done }
func (c warmRunSignal) Err() error {
	select {
	case <-c.done:
		return context.Canceled
	default:
		return nil
	}
}
func (c warmRunSignal) Value(any) any { return nil }

func (b *warmBridge) Servers() []*pb.McpServerSpec { return b.servers }
func (b *warmBridge) Activate(ctx context.Context, servers []*pb.McpServerSpec) error {
	b.Revoke()
	if len(servers) != len(b.slots) {
		return errors.New("warm MCP topology changed")
	}
	for i, s := range b.slots {
		if servers[i].GetName() != b.servers[i].GetName() || servers[i].GetTransport() != "http" {
			b.Revoke()
			return errors.New("warm MCP topology changed")
		}
		if _, err := s.connect(ctx, servers[i]); err != nil {
			b.Revoke()
			return err
		}
	}
	b.setForwarding(true)
	return nil
}

func (b *warmBridge) setForwarding(active bool) {
	b.gate.Lock()
	b.forwarding = active
	b.gate.Unlock()
}

func (b *warmBridge) Revoke() {
	b.setForwarding(false)
	var retired []*warmToolRun
	for _, s := range b.slots {
		s.mu.Lock()
		run := s.active
		s.active = nil
		s.mu.Unlock()
		if run != nil {
			run.disable()
			retired = append(retired, run)
		}
	}
	for _, run := range retired {
		run.close()
	}
}
func (b *warmBridge) Close(ctx context.Context) error {
	b.Revoke()
	var err error
	for _, s := range b.slots {
		if s.broker != nil {
			err = errors.Join(err, s.broker.Close(ctx))
		}
	}
	return err
}

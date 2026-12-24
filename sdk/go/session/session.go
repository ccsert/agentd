// Package session provides a concise, high-level Go client for running
// single-turn and multi-turn agentd sessions (including container-isolated
// sandboxes, unified gateway model injection, and cross-container cold resume).
package session

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"sync"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

// GatewayConfig configures per-Run model gateway injection. Leaving WireAPI
// unset (MODEL_WIRE_API_UNSPECIFIED) enables unified gateway auto-adaptation
// across claude, codex, opencode (ACP), and pi.
type GatewayConfig struct {
	BaseURL    string
	APIKey     string
	ProviderID string
	WireAPI    pb.ModelWireAPI
	Headers    map[string]string
}

// Mount describes an additional host directory mounted into the sandbox
// container (such as a shared team workspace).
type Mount struct {
	HostPath      string
	ContainerPath string
	ReadOnly      bool
}

// SandboxConfig configures isolated container execution (WORKSPACE_MODE_DOCKER).
type SandboxConfig struct {
	Image             string
	Runtime           string
	Network           string
	Workdir           string
	ScopeID           string
	Lifecycle         pb.SandboxLifecycleMode
	IdleTTL           time.Duration
	ExtraMounts       []Mount
	MemoryMB          int64
	CPUs              float64
	PidsLimit         int32
	ReadOnlyRootfs    *bool
	ForceNewContainer bool
}

// Options configures a single turn or stateful multi-turn session.
type Options struct {
	Runtime             string
	Model               string
	ReasoningEffort     string
	SystemInstructions  string
	ApprovalMode        string
	UserQuestionsMode   string
	Workdir             string
	Gateway             *GatewayConfig
	Sandbox             *SandboxConfig
	Skills              []*pb.SkillSpec
	MCPServers          []*pb.McpServerSpec
	RunCredentials      map[string]string
	SessionID           string
	NativeSessionHandle string
}

// TurnResult summarizes one completed turn, including the NativeSessionHandle
// needed for cross-container cold resume.
type TurnResult struct {
	RunID               string
	SessionID           string
	StreamID            string
	NativeSessionHandle string
	Text                string
	State               pb.RunState
	CleanupState        pb.CleanupState
	Failure             *pb.FailureDetail
	Usage               *pb.UsageMetrics
}

// Client wraps a DaemonServiceClient with ergonomic session execution helpers.
type Client struct {
	raw agentdv1connect.DaemonServiceClient
}

// NewClient connects to an agentd daemon endpoint with an optional Bearer token.
func NewClient(endpoint, token string, httpClient ...*http.Client) *Client {
	hc := http.DefaultClient
	if len(httpClient) > 0 && httpClient[0] != nil {
		hc = httpClient[0]
	}
	var opts []connect.ClientOption
	if strings.TrimSpace(token) != "" {
		opts = append(opts, connect.WithInterceptors(&bearerAuth{token: token}))
	}
	return &Client{raw: agentdv1connect.NewDaemonServiceClient(hc, endpoint, opts...)}
}

// FromDaemonClient wraps an existing generated DaemonServiceClient.
func FromDaemonClient(raw agentdv1connect.DaemonServiceClient) *Client {
	return &Client{raw: raw}
}

// Raw returns the underlying generated Connect client for advanced RPCs.
func (c *Client) Raw() agentdv1connect.DaemonServiceClient { return c.raw }

// Status queries daemon readiness and NodeResources without triggering a full runtime probe.
func (c *Client) Status(ctx context.Context) (*pb.GetStatusResponse, error) {
	if c == nil || c.raw == nil {
		return nil, errors.New("session client is not initialized")
	}
	resp, err := c.raw.GetStatus(ctx, connect.NewRequest(&pb.GetStatusRequest{SkipRuntimeProbe: true}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// RunTurn starts one isolated turn, streams events until RUN_TERMINAL, and
// returns the aggregated assistant text and native session handle.
func (c *Client) RunTurn(ctx context.Context, opts Options, prompt string, onDelta ...func(string)) (*TurnResult, error) {
	if c == nil || c.raw == nil {
		return nil, errors.New("session client is not initialized")
	}
	spec, err := buildRunSpec(opts, prompt)
	if err != nil {
		return nil, err
	}
	started, err := c.raw.StartRun(ctx, connect.NewRequest(&pb.StartRunRequest{Spec: spec}))
	if err != nil {
		return nil, fmt.Errorf("start run: %w", err)
	}
	runID := started.Msg.GetRunId()
	streamID := started.Msg.GetStreamId()
	sessionID := started.Msg.GetSessionId()

	stream, err := c.raw.SubscribeEvents(ctx, connect.NewRequest(&pb.SubscribeEventsRequest{
		RunId:    runID,
		StreamId: streamID,
		AfterSeq: 0,
		Follow:   true,
	}))
	if err != nil {
		return nil, fmt.Errorf("subscribe events: %w", err)
	}
	defer stream.Close()

	var deltaCb func(string)
	if len(onDelta) > 0 {
		deltaCb = onDelta[0]
	}
	var text strings.Builder
	res := &TurnResult{RunID: runID, SessionID: sessionID, StreamID: streamID}
	sawTerminal := false
	for stream.Receive() {
		rec := stream.Msg().GetRecord()
		if rec == nil || len(rec.GetAgentPath()) > 0 {
			continue
		}
		if sem := rec.GetSemanticEvent(); sem != nil && sem.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
			chunk := sem.GetText()
			text.WriteString(chunk)
			if deltaCb != nil && chunk != "" {
				deltaCb(chunk)
			}
		}
		if ctrl := rec.GetControlEvent(); ctrl != nil && ctrl.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
			res.State = ctrl.GetRunState()
			res.CleanupState = ctrl.GetCleanupState()
			res.Failure = proto.CloneOf(ctrl.GetFailure())
			res.Usage = proto.CloneOf(ctrl.GetUsage())
			sawTerminal = true
			break
		}
	}
	if err := stream.Err(); err != nil && !sawTerminal {
		return nil, fmt.Errorf("read run event stream: %w", err)
	}
	res.Text = strings.TrimSpace(text.String())
	if getResp, err := c.raw.GetRun(ctx, connect.NewRequest(&pb.GetRunRequest{RunId: runID})); err == nil {
		res.NativeSessionHandle = getResp.Msg.GetNativeSessionHandle()
		if !sawTerminal {
			res.State = getResp.Msg.GetState()
			res.CleanupState = getResp.Msg.GetCleanupState()
			res.Failure = proto.CloneOf(getResp.Msg.GetFailure())
			res.Usage = proto.CloneOf(getResp.Msg.GetUsage())
		}
	}
	if !sawTerminal && res.State == pb.RunState_RUN_STATE_UNSPECIFIED {
		return res, errors.New("event stream closed before RUN_TERMINAL")
	}
	return res, nil
}

// Session tracks a logical session ID and NativeSessionHandle across turns so
// subsequent Send calls automatically resume (including across recreated containers).
type Session struct {
	client *Client
	mu     sync.Mutex
	opts   Options
}

// Open creates a stateful Session handle without starting a container yet.
func (c *Client) Open(opts Options) *Session {
	if strings.TrimSpace(opts.SessionID) == "" {
		opts.SessionID = uuid.NewString()
	}
	return &Session{client: c, opts: opts}
}

// SessionID returns the logical session ID.
func (s *Session) SessionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.opts.SessionID
}

// NativeSessionHandle returns the latest native handle recorded for cold resume.
func (s *Session) NativeSessionHandle() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.opts.NativeSessionHandle
}

// Send executes one turn and updates the tracked NativeSessionHandle on return.
func (s *Session) Send(ctx context.Context, prompt string, onDelta ...func(string)) (*TurnResult, error) {
	s.mu.Lock()
	opts := s.opts
	s.mu.Unlock()

	res, err := s.client.RunTurn(ctx, opts, prompt, onDelta...)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if res.NativeSessionHandle != "" {
		s.opts.NativeSessionHandle = res.NativeSessionHandle
	}
	if res.SessionID != "" {
		s.opts.SessionID = res.SessionID
	}
	s.mu.Unlock()
	return res, nil
}

func buildRunSpec(opts Options, prompt string) (*pb.RunSpec, error) {
	runtimeID := strings.TrimSpace(opts.Runtime)
	if runtimeID == "" {
		return nil, errors.New("runtime ID is required")
	}
	sessionID := strings.TrimSpace(opts.SessionID)
	if sessionID == "" {
		sessionID = uuid.NewString()
	}
	approval := strings.TrimSpace(opts.ApprovalMode)
	if approval == "" {
		approval = "auto"
	}
	questions := strings.TrimSpace(opts.UserQuestionsMode)
	if questions == "" {
		questions = "unattended"
	}
	spec := &pb.RunSpec{
		RunId:               uuid.NewString(),
		SessionId:           sessionID,
		InputId:             uuid.NewString(),
		RuntimeId:           runtimeID,
		Model:               strings.TrimSpace(opts.Model),
		ReasoningEffort:     strings.TrimSpace(opts.ReasoningEffort),
		SystemInstructions:  opts.SystemInstructions,
		ApprovalMode:        approval,
		UserQuestionsMode:   questions,
		Prompt:              prompt,
		NativeSessionHandle: strings.TrimSpace(opts.NativeSessionHandle),
		CloseAfterTurn:      true,
		Skills:              opts.Skills,
		McpServers:          opts.MCPServers,
		RunCredentials:      maps.Clone(opts.RunCredentials),
	}
	if opts.Gateway != nil && strings.TrimSpace(opts.Gateway.BaseURL) != "" {
		providerID := strings.TrimSpace(opts.Gateway.ProviderID)
		if providerID == "" {
			providerID = "gateway"
		}
		spec.ModelProvider = &pb.ModelProviderConfig{
			ProviderId: providerID,
			BaseUrl:    strings.TrimSpace(opts.Gateway.BaseURL),
			ApiKey:     opts.Gateway.APIKey,
			WireApi:    opts.Gateway.WireAPI,
			Headers:    maps.Clone(opts.Gateway.Headers),
		}
	}
	if opts.Sandbox != nil {
		sb := opts.Sandbox
		ws := &pb.WorkspaceSpec{
			Mode:             pb.WorkspaceMode_WORKSPACE_MODE_DOCKER,
			LocalPath:        strings.TrimSpace(opts.Workdir),
			ContainerImage:   strings.TrimSpace(sb.Image),
			NetworkMode:      strings.TrimSpace(sb.Network),
			ContainerWorkdir: strings.TrimSpace(sb.Workdir),
			Sandbox: &pb.ContainerSandboxSpec{
				ContainerRuntime:  strings.TrimSpace(sb.Runtime),
				LifecycleMode:     sb.Lifecycle,
				IdleTtlSeconds:    int32(sb.IdleTTL / time.Second),
				SandboxScopeId:    strings.TrimSpace(sb.ScopeID),
				ForceNewContainer: sb.ForceNewContainer,
			},
		}
		if sb.MemoryMB > 0 || sb.CPUs > 0 || sb.PidsLimit > 0 || sb.ReadOnlyRootfs != nil {
			ws.Sandbox.Limits = &pb.ContainerResourceLimits{
				MemoryMb:       sb.MemoryMB,
				Cpus:           sb.CPUs,
				PidsLimit:      sb.PidsLimit,
				ReadOnlyRootfs: sb.ReadOnlyRootfs,
			}
		}
		for _, m := range sb.ExtraMounts {
			ws.Sandbox.ExtraMounts = append(ws.Sandbox.ExtraMounts, &pb.SandboxMount{
				HostPath:      m.HostPath,
				ContainerPath: m.ContainerPath,
				ReadOnly:      m.ReadOnly,
			})
		}
		spec.Workspace = ws
	} else if strings.TrimSpace(opts.Workdir) != "" {
		spec.Workspace = &pb.WorkspaceSpec{
			Mode:      pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR,
			LocalPath: strings.TrimSpace(opts.Workdir),
		}
	}
	return spec, nil
}

type bearerAuth struct{ token string }

func (b *bearerAuth) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		req.Header().Set("Authorization", "Bearer "+b.token)
		return next(ctx, req)
	}
}

func (b *bearerAuth) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		conn := next(ctx, spec)
		conn.RequestHeader().Set("Authorization", "Bearer "+b.token)
		return conn
	}
}

func (b *bearerAuth) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return next
}

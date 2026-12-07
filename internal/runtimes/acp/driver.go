package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.RuntimeDriver = (*Driver)(nil)

// Spec describes an ACP-compatible CLI runtime (built-in preset or declarative
// zero-code YAML loaded from ~/.agentd/runtimes.d/*.yaml).
type Spec struct {
	ID            string
	DisplayName   string
	Executable    string
	Args          []string
	VersionArgs   []string
	Source        string // "builtin" or "manifest"
	SupportsSteer bool
	Attribution   agentdv1.AttributionTier
}

// BuiltinPresets returns the built-in ACP-family runtimes supported out of the box.
func BuiltinPresets() []Spec {
	return []Spec{
		{
			ID: "opencode", DisplayName: "OpenCode (ACP)", Executable: "opencode",
			Args: []string{"acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: true, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_NESTED,
		},
		{
			ID: "antigravity", DisplayName: "Antigravity (ACP)", Executable: "agy",
			Args: []string{"acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: true, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		},
		{
			ID: "kimi", DisplayName: "Kimi CLI (ACP)", Executable: "kimi",
			Args: []string{"acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: false, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		},
		{
			ID: "grok", DisplayName: "Grok CLI (ACP)", Executable: "grok",
			Args: []string{"agent", "stdio"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: true, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_NESTED,
		},
		{
			ID: "devin", DisplayName: "Devin CLI (ACP)", Executable: "devin",
			Args: []string{"acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: false, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		},
		{
			ID: "codebuddy", DisplayName: "CodeBuddy (ACP)", Executable: "codebuddy",
			Args: []string{"acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: false, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		},
	}
}

// SpecFromManifest converts a declarative YAML RuntimeManifest into an ACP Spec.
func SpecFromManifest(m config.RuntimeManifest) Spec {
	tier := agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE
	switch strings.ToLower(m.Spec.Capabilities.AttributionTier) {
	case "none":
		tier = agentdv1.AttributionTier_ATTRIBUTION_TIER_NONE
	case "attributed":
		tier = agentdv1.AttributionTier_ATTRIBUTION_TIER_ATTRIBUTED
	case "nested":
		tier = agentdv1.AttributionTier_ATTRIBUTION_TIER_NESTED
	}
	name := m.Metadata.DisplayName
	if name == "" {
		name = m.Metadata.ID
	}
	vArgs := m.Spec.VersionArgs
	if len(vArgs) == 0 {
		vArgs = []string{"--version"}
	}
	return Spec{
		ID:            m.Metadata.ID,
		DisplayName:   name,
		Executable:    m.Spec.Executable,
		Args:          m.Spec.Args,
		VersionArgs:   vArgs,
		Source:        "manifest",
		SupportsSteer: m.Spec.Capabilities.SupportsSteer,
		Attribution:   tier,
	}
}

// Driver drives any Agent Client Protocol (ACP) CLI using the Apache-2.0
// github.com/coder/acp-go-sdk over an isolated stdio subprocess.
type Driver struct {
	spec Spec
}

func New(spec Spec) *Driver {
	return &Driver{spec: spec}
}

func (d *Driver) ID() string                     { return d.spec.ID }
func (d *Driver) Family() agentdv1.ProtocolFamily { return agentdv1.ProtocolFamily_PROTOCOL_FAMILY_ACP }
func (d *Driver) Source() string                 { return d.spec.Source }

func (d *Driver) Probe(ctx context.Context, _ agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	path, err := exec.LookPath(d.spec.Executable)
	installed := err == nil
	ver := ""
	if installed {
		ver = probeVersion(ctx, path, d.spec.VersionArgs...)
	}
	return &agentdv1.RuntimeDescriptor{
		RuntimeId:      d.spec.ID,
		DisplayName:    d.spec.DisplayName,
		ProtocolFamily: d.Family(),
		Installed:      installed,
		Version:        ver,
		ExecutablePath: path,
		Capabilities:   d.capabilities(),
		Source:         d.spec.Source,
	}, nil
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if req.Spec == nil {
		return nil, errors.New("run spec is required")
	}
	if req.Spec.GetUserConfigurationMode() == "exclude" {
		return nil, fmt.Errorf("unsupported option user_configuration=exclude on ACP runtime %s", d.spec.ID)
	}
	binPath, err := exec.LookPath(d.spec.Executable)
	if err != nil {
		return nil, fmt.Errorf("acp runtime %s executable %q not found: %w", d.spec.ID, d.spec.Executable, err)
	}

	cmd := exec.Command(binPath, d.spec.Args...)
	if req.ResolvedWorkdir != "" {
		cmd.Dir = req.ResolvedWorkdir
	}
	procgroup.Configure(cmd)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("open acp stdin: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("open acp stdout: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start acp process %s: %w", d.spec.Executable, err)
	}

	streamID := uuid.NewString()
	sess := &acpSession{
		spec:     d.spec,
		cmd:      cmd,
		streamID: streamID,
		caps:     d.capabilities(),
		events:   make(chan *agentdv1.RecordEnvelope, 128),
	}

	conn := acpsdk.NewClientSideConnection(sess, stdin, stdout)
	sess.conn = conn

	if _, err := conn.Initialize(ctx, acpsdk.InitializeRequest{
		ProtocolVersion: acpsdk.ProtocolVersionNumber,
		ClientInfo:      &acpsdk.Implementation{Name: "agentd", Version: "0.1.0"},
	}); err != nil {
		_ = procgroup.Terminate(cmd, 2*time.Second)
		return nil, fmt.Errorf("acp initialize failed: %w", err)
	}

	cwd := req.ResolvedWorkdir
	if cwd == "" {
		cwd = "."
	}
	var nativeID acpsdk.SessionId
	if handle := strings.TrimSpace(req.Spec.GetNativeSessionHandle()); handle != "" {
		if _, err := conn.ResumeSession(ctx, acpsdk.ResumeSessionRequest{
			SessionId:  acpsdk.SessionId(handle),
			Cwd:        cwd,
			McpServers: []acpsdk.McpServer{},
		}); err != nil {
			_ = procgroup.Terminate(cmd, 2*time.Second)
			return nil, fmt.Errorf("acp resume session %s failed: %w", handle, err)
		}
		nativeID = acpsdk.SessionId(handle)
	} else {
		newResp, err := conn.NewSession(ctx, acpsdk.NewSessionRequest{
			Cwd:        cwd,
			McpServers: []acpsdk.McpServer{},
		})
		if err != nil {
			_ = procgroup.Terminate(cmd, 2*time.Second)
			return nil, fmt.Errorf("acp new session failed: %w", err)
		}
		nativeID = newResp.SessionId
	}
	sess.nativeID = nativeID

	sess.emit(&agentdv1.RecordEnvelope{
		NativeSessionId: string(nativeID),
		Payload: &agentdv1.RecordEnvelope_ControlEvent{
			ControlEvent: &agentdv1.ControlEvent{
				Kind:         agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED,
				Capabilities: sess.caps,
				RunState:     agentdv1.RunState_RUN_STATE_RUNNING,
			},
		},
	})

	if prompt := strings.TrimSpace(req.Spec.GetPrompt()); prompt != "" {
		sess.startPrompt(req.Spec.GetInputId(), req.Spec.GetSender(), prompt)
	}
	return sess, nil
}

func (d *Driver) capabilities() *agentdv1.RuntimeCapabilities {
	return &agentdv1.RuntimeCapabilities{
		SupportsResume:        true,
		SupportsSteer:         d.spec.SupportsSteer,
		SupportsWithdraw:      true,
		DurableNativeQueue:    false,
		SupportsCompact:       false,
		SupportsUserQuestions: false,
		SupportsMcpHttp:       true,
		SupportsMcpStdio:      true,
		AttributionTier:       d.spec.Attribution,
		RefusedOptions: map[string]string{
			"user_configuration_exclude": "ACP runtimes do not guarantee isolated user-config exclusion without altering HOME.",
		},
	}
}

type acpSession struct {
	spec     Spec
	cmd      *exec.Cmd
	conn     *acpsdk.ClientSideConnection
	streamID string
	nativeID acpsdk.SessionId
	caps     *agentdv1.RuntimeCapabilities
	events   chan *agentdv1.RecordEnvelope

	seq       atomic.Uint64
	busy      atomic.Bool
	wg        sync.WaitGroup
	closeOnce sync.Once
}

func (s *acpSession) StreamID() string            { return s.streamID }
func (s *acpSession) NativeSessionHandle() string { return string(s.nativeID) }
func (s *acpSession) EffectiveCapabilities() *agentdv1.RuntimeCapabilities {
	return s.caps
}
func (s *acpSession) Events() <-chan *agentdv1.RecordEnvelope { return s.events }

func (s *acpSession) emit(env *agentdv1.RecordEnvelope) {
	env.StreamId = s.streamID
	env.Seq = s.seq.Add(1)
	if env.ObservedAt == nil {
		env.ObservedAt = timestamppb.Now()
	}
	if env.NativeSessionId == "" {
		env.NativeSessionId = string(s.nativeID)
	}
	select {
	case s.events <- env:
	default:
	}
}

func (s *acpSession) startPrompt(inputID string, sender *agentdv1.ActorRef, prompt string) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.runPrompt(context.Background(), inputID, sender, prompt)
	}()
}

func (s *acpSession) runPrompt(ctx context.Context, inputID string, sender *agentdv1.ActorRef, prompt string) {
	s.busy.Store(true)
	defer s.busy.Store(false)

	s.emit(&agentdv1.RecordEnvelope{
		Payload: &agentdv1.RecordEnvelope_SemanticEvent{
			SemanticEvent: &agentdv1.SemanticEvent{
				Kind:   agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT,
				Text:   prompt,
				Sender: sender,
			},
		},
	})
	s.emit(&agentdv1.RecordEnvelope{
		Payload: &agentdv1.RecordEnvelope_ControlEvent{
			ControlEvent: &agentdv1.ControlEvent{
				Kind:    agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED,
				InputId: inputID,
				Sender:  sender,
			},
		},
	})

	_, err := s.conn.Prompt(ctx, acpsdk.PromptRequest{
		SessionId: s.nativeID,
		Prompt:    []acpsdk.ContentBlock{acpsdk.TextBlock(prompt)},
	})
	ce := &agentdv1.ControlEvent{
		Kind:    agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED,
		InputId: inputID,
	}
	if err != nil {
		ce.Failure = &agentdv1.FailureDetail{
			Code:    agentdv1.FailureCode_FAILURE_CODE_INTERNAL,
			Message: err.Error(),
		}
	}
	s.emit(&agentdv1.RecordEnvelope{
		Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: ce},
	})
}

func (s *acpSession) Deliver(ctx context.Context, commandID string, sender *agentdv1.ActorRef, cmd *agentdv1.DeliverInputCommand) (*agentdv1.CommandResult, error) {
	if cmd == nil {
		return nil, errors.New("deliver command is required")
	}
	switch cmd.GetMode() {
	case agentdv1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE:
		if s.busy.Load() {
			return &agentdv1.CommandResult{
				CommandId:      commandID,
				Accepted:       false,
				DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY,
				ProcessedAt:    timestamppb.Now(),
			}, nil
		}
		s.startPrompt(cmd.GetInputId(), sender, cmd.GetContent())
		return &agentdv1.CommandResult{
			CommandId:      commandID,
			Accepted:       true,
			DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED,
			ProcessedAt:    timestamppb.Now(),
		}, nil

	case agentdv1.DeliveryMode_DELIVERY_MODE_NOW:
		if !s.caps.GetSupportsSteer() {
			return &agentdv1.CommandResult{
				CommandId:      commandID,
				Accepted:       false,
				DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED,
				ProcessedAt:    timestamppb.Now(),
			}, nil
		}
		if !s.busy.Load() {
			return &agentdv1.CommandResult{
				CommandId:      commandID,
				Accepted:       false,
				DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN,
				ProcessedAt:    timestamppb.Now(),
			}, nil
		}
		s.startPrompt(cmd.GetInputId(), sender, cmd.GetContent())
		return &agentdv1.CommandResult{
			CommandId:      commandID,
			Accepted:       true,
			DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_INJECTED,
			ProcessedAt:    timestamppb.Now(),
		}, nil

	case agentdv1.DeliveryMode_DELIVERY_MODE_INTERRUPT:
		_ = s.Abort(ctx, "interrupted by new input")
		s.startPrompt(cmd.GetInputId(), sender, cmd.GetContent())
		return &agentdv1.CommandResult{
			CommandId:      commandID,
			Accepted:       true,
			DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED,
			ProcessedAt:    timestamppb.Now(),
		}, nil

	default:
		if !s.busy.Load() {
			s.startPrompt(cmd.GetInputId(), sender, cmd.GetContent())
			return &agentdv1.CommandResult{
				CommandId:      commandID,
				Accepted:       true,
				DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED,
				ProcessedAt:    timestamppb.Now(),
			}, nil
		}
		return &agentdv1.CommandResult{
			CommandId:      commandID,
			Accepted:       true,
			DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL,
			ProcessedAt:    timestamppb.Now(),
		}, nil
	}
}

func (s *acpSession) Abort(ctx context.Context, _ string) error {
	return s.conn.Cancel(ctx, acpsdk.CancelNotification{SessionId: s.nativeID})
}

func (s *acpSession) Withdraw(_ context.Context, _ string) error                              { return nil }
func (s *acpSession) AnswerInteraction(_ context.Context, _ *agentdv1.AnswerInteractionCommand) error { return nil }

func (s *acpSession) Close(_ context.Context, _ bool) agentdv1.CleanupState {
	state := procgroup.Terminate(s.cmd, 3*time.Second)
	s.wg.Wait()
	s.closeOnce.Do(func() { close(s.events) })
	return state
}

// --- acpsdk.Client callbacks ---

func (s *acpSession) SessionUpdate(_ context.Context, params acpsdk.SessionNotification) error {
	if raw, err := json.Marshal(params); err == nil {
		s.emit(&agentdv1.RecordEnvelope{
			NativeSessionId: string(params.SessionId),
			Payload: &agentdv1.RecordEnvelope_NativeFrame{
				NativeFrame: &agentdv1.NativeFrame{
					ProtocolFamily: agentdv1.ProtocolFamily_PROTOCOL_FAMILY_ACP,
					Direction:      agentdv1.FrameDirection_FRAME_DIRECTION_INBOUND,
					FrameType:      "session/update",
					RawJson:        string(raw),
				},
			},
		})
	}
	u := params.Update
	if u.AgentMessageChunk != nil && u.AgentMessageChunk.Content.Text != nil {
		s.emit(&agentdv1.RecordEnvelope{
			NativeSessionId: string(params.SessionId),
			Payload: &agentdv1.RecordEnvelope_SemanticEvent{
				SemanticEvent: &agentdv1.SemanticEvent{
					Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
					Text: u.AgentMessageChunk.Content.Text.Text,
				},
			},
		})
	}
	if u.AgentThoughtChunk != nil && u.AgentThoughtChunk.Content.Text != nil {
		s.emit(&agentdv1.RecordEnvelope{
			NativeSessionId: string(params.SessionId),
			Payload: &agentdv1.RecordEnvelope_SemanticEvent{
				SemanticEvent: &agentdv1.SemanticEvent{
					Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA,
					Text: u.AgentThoughtChunk.Content.Text.Text,
				},
			},
		})
	}
	if u.ToolCall != nil {
		s.emit(&agentdv1.RecordEnvelope{
			NativeSessionId: string(params.SessionId),
			Payload: &agentdv1.RecordEnvelope_SemanticEvent{
				SemanticEvent: &agentdv1.SemanticEvent{
					Kind:       agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED,
					ToolCallId: string(u.ToolCall.ToolCallId),
					ToolName:   u.ToolCall.Title,
				},
			},
		})
	}
	if u.ToolCallUpdate != nil {
		s.emit(&agentdv1.RecordEnvelope{
			NativeSessionId: string(params.SessionId),
			Payload: &agentdv1.RecordEnvelope_SemanticEvent{
				SemanticEvent: &agentdv1.SemanticEvent{
					Kind:       agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_DELTA,
					ToolCallId: string(u.ToolCallUpdate.ToolCallId),
				},
			},
		})
	}
	return nil
}

func (s *acpSession) RequestPermission(_ context.Context, _ acpsdk.RequestPermissionRequest) (acpsdk.RequestPermissionResponse, error) {
	return acpsdk.RequestPermissionResponse{Outcome: acpsdk.NewRequestPermissionOutcomeCancelled()}, nil
}

func (s *acpSession) CreateElicitation(_ context.Context, _ acpsdk.CreateElicitationRequest) (acpsdk.CreateElicitationResponse, error) {
	return acpsdk.CreateElicitationResponse{Decline: &acpsdk.CreateElicitationDecline{}}, nil
}

func (s *acpSession) CompleteElicitation(_ context.Context, _ acpsdk.CompleteElicitationNotification) error {
	return nil
}

func (s *acpSession) ReadTextFile(_ context.Context, _ acpsdk.ReadTextFileRequest) (acpsdk.ReadTextFileResponse, error) {
	return acpsdk.ReadTextFileResponse{}, errors.New("client fs.readTextFile disabled by host policy")
}

func (s *acpSession) WriteTextFile(_ context.Context, _ acpsdk.WriteTextFileRequest) (acpsdk.WriteTextFileResponse, error) {
	return acpsdk.WriteTextFileResponse{}, errors.New("client fs.writeTextFile disabled by host policy")
}

func (s *acpSession) CreateTerminal(_ context.Context, _ acpsdk.CreateTerminalRequest) (acpsdk.CreateTerminalResponse, error) {
	return acpsdk.CreateTerminalResponse{}, errors.New("client terminal capability disabled by host policy")
}

func (s *acpSession) KillTerminal(_ context.Context, _ acpsdk.KillTerminalRequest) (acpsdk.KillTerminalResponse, error) {
	return acpsdk.KillTerminalResponse{}, errors.New("client terminal capability disabled")
}

func (s *acpSession) TerminalOutput(_ context.Context, _ acpsdk.TerminalOutputRequest) (acpsdk.TerminalOutputResponse, error) {
	return acpsdk.TerminalOutputResponse{}, errors.New("client terminal capability disabled")
}

func (s *acpSession) ReleaseTerminal(_ context.Context, _ acpsdk.ReleaseTerminalRequest) (acpsdk.ReleaseTerminalResponse, error) {
	return acpsdk.ReleaseTerminalResponse{}, errors.New("client terminal capability disabled")
}

func (s *acpSession) WaitForTerminalExit(_ context.Context, _ acpsdk.WaitForTerminalExitRequest) (acpsdk.WaitForTerminalExitResponse, error) {
	return acpsdk.WaitForTerminalExitResponse{}, errors.New("client terminal capability disabled")
}

func probeVersion(ctx context.Context, path string, args ...string) string {
	if len(args) == 0 {
		args = []string{"--version"}
	}
	pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out, err := exec.CommandContext(pctx, path, args...).CombinedOutput()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(strings.Split(strings.TrimSpace(string(out)), "\n")[0])
}

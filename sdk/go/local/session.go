package local

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

// SessionOptions contains the user's choices, never paths supplied by a model.
type SessionOptions struct {
	Runtime         string
	Model           string
	ReasoningEffort string
	// Directory is an absolute project directory explicitly selected by the
	// user. The SDK may grant it for this process. Empty uses a private scratch dir.
	Directory             string
	ApprovalMode          string
	UserQuestionsMode     string
	UserConfigurationMode string
	SingleTurn            bool
	// ContinueRunID explicitly resumes native context in a new Run. For
	// reconnecting to an existing Run (including replay), use Host.Resume.
	ContinueRunID string
}

// Cursor identifies the last event handed to the caller, scoped to one stream.
type Cursor struct {
	RunID    string
	StreamID string
	AfterSeq uint64
}

type Session struct {
	host           *Host
	sendMu         sync.Mutex
	opening        *pb.RunSpec
	openingInputID string
	singleTurn     bool
	reading        atomic.Bool
	mu             sync.RWMutex
	cursor         Cursor
	ended          bool
}

// NewSession prepares the workspace. No runtime process is opened until Send.
func (h *Host) NewSession(ctx context.Context, opts SessionOptions) (*Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id := strings.TrimSpace(opts.Runtime)
	if id == "" {
		return nil, ErrRuntimeRequired
	}
	spec := &pb.RunSpec{
		RunId: uuid.NewString(), SessionId: uuid.NewString(), RuntimeId: id, InputId: uuid.NewString(),
		Model: strings.TrimSpace(opts.Model), ReasoningEffort: strings.TrimSpace(opts.ReasoningEffort),
		ApprovalMode: opts.ApprovalMode, UserQuestionsMode: opts.UserQuestionsMode, UserConfigurationMode: opts.UserConfigurationMode,
		CloseAfterTurn: opts.SingleTurn, CollaborationMode: pb.CollaborationMode_COLLABORATION_MODE_LOCAL_ONLY,
		LocalSyncMode: pb.LocalSyncMode_LOCAL_SYNC_MODE_OFF,
		Workspace:     &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL},
	}
	if opts.Directory != "" {
		path, err := selectedDirectory(opts.Directory)
		if err != nil {
			return nil, err
		}
		spec.Workspace = &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: path}
	}
	if opts.ContinueRunID != "" {
		if err := h.continueRun(ctx, opts.ContinueRunID, spec); err != nil {
			return nil, err
		}
	}
	// Automatic operations may still require answers to user questions.
	if spec.ApprovalMode == "auto" && spec.UserQuestionsMode == "" {
		spec.UserQuestionsMode = "host"
	}
	if path := spec.Workspace.GetLocalPath(); path != "" && h.Status.GetWorkspaceGrantsEnabled() {
		checked, err := h.Client.CheckWorkspaceAccess(ctx, connect.NewRequest(&pb.CheckWorkspaceAccessRequest{Path: path}))
		if err != nil {
			return nil, diagnose(err)
		}
		if checked.Msg.GetPath() != path {
			return nil, fmt.Errorf("%w: project path changed during selection", ErrWorkspaceDenied)
		}
		if !checked.Msg.GetAllowed() {
			grant, err := h.Grant(ctx, path, false)
			if err != nil {
				return nil, diagnose(err)
			}
			if grant.GetRoot() != path {
				return nil, fmt.Errorf("%w: project path changed during grant", ErrWorkspaceDenied)
			}
		}
	}
	return &Session{host: h, opening: spec, singleTurn: opts.SingleTurn}, nil
}

func selectedDirectory(path string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", errors.New("select an absolute project directory")
	}
	real, err := filepath.EvalSymlinks(filepath.Clean(path))
	if err != nil {
		return "", err
	}
	info, err := os.Stat(real)
	if err != nil {
		return "", err
	}
	if !info.IsDir() || filepath.Dir(real) == real {
		return "", errors.New("select a project directory below the filesystem root")
	}
	return real, nil
}

func (h *Host) continueRun(ctx context.Context, id string, spec *pb.RunSpec) error {
	run, err := h.getRun(ctx, id)
	if err != nil {
		return err
	}
	if !terminal(run.State) || run.State == pb.RunState_RUN_STATE_UNKNOWN_RECONCILING || run.RuntimeId != spec.RuntimeId || run.NativeSessionHandle == "" || run.SessionId == "" {
		return errors.New("native continuation requires a finished run with the same runtime and a native session handle")
	}
	if spec.Workspace.GetLocalPath() == "" || run.ResolvedWorkdir != spec.Workspace.GetLocalPath() || run.WorkspaceSummary.GetMode() != pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR {
		return errors.New("native continuation requires the original local directory")
	}
	spec.SessionId = run.SessionId
	spec.NativeSessionHandle = run.NativeSessionHandle
	if spec.Model == "" {
		spec.Model = run.Model
	}
	policy := run.GetInteractionPolicy()
	if spec.ApprovalMode == "" {
		spec.ApprovalMode = policy.GetApprovalMode()
	}
	if spec.UserQuestionsMode == "" {
		spec.UserQuestionsMode = policy.GetUserQuestionsMode()
	}
	if spec.UserConfigurationMode == "" {
		spec.UserConfigurationMode = policy.GetUserConfigurationMode()
	}
	return nil
}

// Resume attaches to an existing run without sending input or launching a new
// runtime. A RunID alone requests replay of its current stream from the start.
func (h *Host) Resume(ctx context.Context, c Cursor) (*Session, error) {
	if c.AfterSeq > 0 && c.StreamID == "" {
		return nil, ErrStreamMismatch
	}
	run, err := h.getRun(ctx, c.RunID)
	if err != nil {
		return nil, err
	}
	if run.StreamId == "" || c.StreamID != "" && run.StreamId != c.StreamID || c.AfterSeq > run.LatestSeq {
		return nil, ErrStreamMismatch
	}
	c.StreamID = run.StreamId
	return &Session{host: h, cursor: c, ended: terminal(run.State)}, nil
}

func (h *Host) getRun(ctx context.Context, id string) (*pb.GetRunResponse, error) {
	if id == "" {
		return nil, ErrNotStarted
	}
	resp, err := h.Client.GetRun(ctx, connect.NewRequest(&pb.GetRunRequest{RunId: id}))
	if err != nil {
		return nil, diagnose(err)
	}
	if resp.Msg.GetRunId() != id {
		return nil, ErrStreamMismatch
	}
	return resp.Msg, nil
}

func (s *Session) Cursor() Cursor {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cursor
}

// Status includes pending interaction summaries. Their prompts and options
// are in the corresponding interaction events.
func (s *Session) Status(ctx context.Context) (*pb.GetRunResponse, error) {
	return s.host.getRun(ctx, s.Cursor().RunID)
}

func terminal(state pb.RunState) bool {
	switch state {
	case pb.RunState_RUN_STATE_SUCCEEDED, pb.RunState_RUN_STATE_FAILED, pb.RunState_RUN_STATE_CANCELLED, pb.RunState_RUN_STATE_UNKNOWN_RECONCILING:
		return true
	}
	return false
}

func (s *Session) Send(ctx context.Context, text string) error {
	return s.SendInput(ctx, &pb.DeliverInputCommand{Content: text})
}

// SendInput starts the first turn or delivers a subsequent input. The default
// delivery mode queues behind an active turn. Supply InputId for explicit retries.
func (s *Session) SendInput(ctx context.Context, input *pb.DeliverInputCommand) error {
	if strings.TrimSpace(input.GetContent()) == "" && len(input.GetParts()) == 0 {
		return errors.New("message or input parts required")
	}
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	msg := proto.CloneOf(input)
	if s.opening != nil {
		spec := proto.CloneOf(s.opening)
		if msg.InputId != "" {
			spec.InputId = msg.InputId
		}
		spec.Prompt, spec.InputParts = msg.Content, msg.Parts
		res, err := s.host.Client.StartRun(ctx, connect.NewRequest(&pb.StartRunRequest{Spec: spec, IdempotencyKey: spec.RunId}))
		if err != nil {
			return diagnose(err)
		}
		if res.Msg.GetRunId() != spec.RunId || res.Msg.GetStreamId() == "" {
			return ErrStreamMismatch
		}
		s.mu.Lock()
		s.cursor = Cursor{RunID: res.Msg.RunId, StreamID: res.Msg.StreamId}
		s.ended = terminal(res.Msg.State)
		s.mu.Unlock()
		s.openingInputID = spec.InputId
		s.opening = nil
		return nil
	}
	// The opening input used StartRun, so the daemon's DeliverInput
	// deduplication table does not cover retries crossing that boundary.
	if msg.InputId != "" && msg.InputId == s.openingInputID {
		return nil
	}
	if s.singleTurn {
		return ErrEnded
	}
	runID, err := s.activeRun()
	if err != nil {
		return err
	}
	if msg.InputId == "" {
		msg.InputId = uuid.NewString()
	}
	if msg.Mode == pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED {
		msg.Mode = pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN
	}
	reply, err := s.host.Client.DeliverInput(ctx, connect.NewRequest(&pb.DeliverInputRequest{
		RunId: runID, CommandId: runID + "/input/" + msg.InputId, Input: msg,
	}))
	if err != nil {
		return diagnose(err)
	}
	return accepted(reply.Msg.GetResult())
}

func (s *Session) activeRun() (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.cursor.RunID == "" {
		return "", ErrNotStarted
	}
	if s.ended {
		return "", ErrEnded
	}
	return s.cursor.RunID, nil
}

// Activity returns the daemon's current root turn and action hints.
// An older daemon cannot distinguish an idle run from a generating one.
func (s *Session) Activity(ctx context.Context) (*pb.SessionActivity, error) {
	status, err := s.Status(ctx)
	if err != nil {
		return nil, err
	}
	activity := status.GetActivity()
	if activity.GetPhase() == pb.SessionPhase_SESSION_PHASE_UNSPECIFIED {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("daemon does not report session activity"))
	}
	return activity, nil
}
